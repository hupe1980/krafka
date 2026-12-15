use krafka::producer::{DeliveryHandle, Producer, RecordMetadata};
use krafka::{KrafkaError, Record, Result};
use std::collections::VecDeque;
use tokio::time::{Instant, timeout_at};

pub const LIMIT: usize = 1024;

// In input order: completed prefix, accepted but unobserved, never queued.
// Keep the page in the caller so cancelling either wait preserves ownership.
#[derive(Default)]
pub struct Page {
    pub outcomes: Vec<Result<RecordMetadata>>,
    pending: VecDeque<DeliveryHandle>,
    pub unsent: VecDeque<Record>,
}

impl Page {
    pub fn new(records: Vec<Record>) -> Self {
        Self {
            unsent: records.into(),
            ..Self::default()
        }
    }

    pub async fn admit(&mut self, producer: &Producer, deadline: Instant) -> Result<()> {
        if self.unsent.len() + self.pending.len() + self.outcomes.len() > LIMIT {
            return Err(KrafkaError::config("split pages larger than 1024 records"));
        }
        while let Some(record) = self.unsent.front() {
            // Tokio may poll an immediately ready operation even at expiry.
            if Instant::now() >= deadline {
                return Err(KrafkaError::timeout("page admission"));
            }
            // enqueue consumes its input even on rejection. Retain the original
            // until admission succeeds. Bytes payloads share their storage.
            let handle = timeout_at(deadline, producer.enqueue(record.clone()))
                .await
                .map_err(|_| KrafkaError::timeout("page admission"))??;
            self.pending.push_back(handle);
            self.unsent.pop_front();
        }
        Ok(())
    }

    pub async fn settle(&mut self) {
        while let Some(handle) = self.pending.front_mut() {
            self.outcomes.push(handle.await);
            self.pending.pop_front();
        }
    }
}
