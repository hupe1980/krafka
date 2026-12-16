use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use krafka::consumer::{Consumer, ConsumerRecord, InFlight, OffsetTracker};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Records a partition's worker may queue before reading pauses.
const QUEUE: usize = 64;

/// Process each partition in order and partitions in parallel. Commit, every
/// `commit_every`, only what finished. On `shutdown`, stop reading, let the
/// workers finish what they hold and commit it.
pub async fn run<H, F>(
    consumer: Arc<Consumer>,
    commit_every: Duration,
    shutdown: impl Future<Output = ()>,
    handle: H,
) -> krafka::Result<()>
where
    H: Fn(ConsumerRecord) -> F + Clone + Send + 'static,
    F: Future<Output = ()> + Send,
{
    let tracker = OffsetTracker::new(&consumer)?;
    let mut records = consumer.clone().into_stream();
    let mut workers: HashMap<_, mpsc::Sender<(ConsumerRecord, InFlight)>> = HashMap::new();
    let mut tasks = JoinSet::new();
    let mut commit = tokio::time::interval(commit_every);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            _ = commit.tick() => tracker.commit().await?,
            record = records.next() => {
                let Some(record) = record else { break };
                let record = record?;
                let in_flight = tracker.track(&record);
                let worker = workers
                    .entry((record.topic.clone(), record.partition))
                    .or_insert_with(|| {
                        let (queue, mut work) = mpsc::channel::<(ConsumerRecord, InFlight)>(QUEUE);
                        let handle = handle.clone();
                        tasks.spawn(async move {
                            while let Some((record, in_flight)) = work.recv().await {
                                handle(record).await;
                                in_flight.done();
                            }
                        });
                        queue
                    });
                // Waits while this partition's worker is QUEUE records behind.
                let _ = worker.send((record, in_flight)).await;
            }
        }
    }
    drop(workers);
    while let Some(ended) = tasks.join_next().await {
        if let Err(panic) = ended {
            std::panic::resume_unwind(panic.into_panic());
        }
    }
    tracker.commit().await
}
