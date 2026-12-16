//! Async [`Stream`] adapter for the consumer.
//!
//! [`ConsumerStream`] drives a [`Consumer`](super::Consumer)'s or a typed consumer's `recv`
//! and implements [`futures_core::Stream`], yielding one record per item.
//! This enables interop with the `tokio-stream` combinator ecosystem
//! (`.map()`, `.filter()`, `.take()`, `.buffer_unordered()`, etc.).
//!
//! # Example
//!
//! ```rust,no_run
//! use futures::StreamExt;
//!
//! # async fn example(consumer: krafka::consumer::Consumer) -> krafka::Result<()> {
//! let mut stream = consumer.stream();
//! while let Some(result) = stream.next().await {
//!     let record = result?;
//!     println!("{}: {}", record.topic, record.offset);
//! }
//! # Ok(()) }
//! ```
//!
//! [`Stream`]: futures_core::Stream

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_core::stream::FusedStream;
use tokio_util::sync::ReusableBoxFuture;

use super::record::ConsumerRecord;
use crate::error::Result;

/// Async stream of records from a [`Consumer`](super::Consumer) or a
/// [`TypedConsumer`](super::TypedConsumer).
///
/// Created by [`Consumer::stream`](super::Consumer::stream) and [`TypedConsumer::stream`](super::TypedConsumer::stream),
/// which borrow the consumer, or by [`Consumer::into_stream`](super::Consumer::into_stream) and
/// [`TypedConsumer::into_stream`](super::TypedConsumer::into_stream), which
/// hold an `Arc` and are `'static`, so the stream can move into
/// `tokio::spawn`. Each item comes from `recv`, which polls the broker,
/// buffers, auto-commits, rebalances and detects shutdown.
///
/// The stream ends (`None`) when the consumer is closed. Errors are yielded as
/// `Some(Err(..))` and the stream continues.
///
/// It implements [`FusedStream`], so combinators such as
/// `futures::stream::select` see the end without an extra poll.
///
/// # Cancel safety
///
/// This type is cancel safe. Each item comes from `recv`: dropping the
/// stream, or a pending `next()`, loses no record and moves no position.
#[must_use = "streams do nothing unless polled"]
pub struct ConsumerStream<'a, T = ConsumerRecord> {
    /// The in-progress `recv()`. The box is reused for the next call because
    /// every call returns the same future type.
    fut: ReusableBoxFuture<'a, Result<Option<T>>>,
    /// Starts the next `recv()` in `fut`.
    restart: Restart<'a, T>,
    /// Set once `recv()` returns `Ok(None)`.
    done: bool,
}

type Restart<'a, T> = Box<dyn Fn(&mut ReusableBoxFuture<'a, Result<Option<T>>>) + Send + Sync + 'a>;

impl<'a, T: 'a> ConsumerStream<'a, T> {
    /// A stream that calls `recv` for each item.
    pub(super) fn new<F, Fut>(recv: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'a,
        Fut: Future<Output = Result<Option<T>>> + Send + 'a,
    {
        Self {
            fut: ReusableBoxFuture::new(recv()),
            restart: Box::new(move |fut| fut.set(recv())),
            done: false,
        }
    }
}

impl<T> std::fmt::Debug for ConsumerStream<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerStream")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl<T> Stream for ConsumerStream<'_, T> {
    type Item = Result<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if this.done {
            return Poll::Ready(None);
        }

        match this.fut.poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => match result {
                Ok(Some(record)) => {
                    // Reuse the allocation for the next recv() call.
                    (this.restart)(&mut this.fut);
                    Poll::Ready(Some(Ok(record)))
                }
                Ok(None) => {
                    // Consumer closed — fuse the stream.
                    this.done = true;
                    Poll::Ready(None)
                }
                Err(e) => {
                    // Reuse the allocation for the next recv() call.
                    (this.restart)(&mut this.fut);
                    Poll::Ready(Some(Err(e)))
                }
            },
        }
    }
}

impl<T> FusedStream for ConsumerStream<'_, T> {
    /// Returns `true` after the consumer has been closed.
    ///
    /// Stream combinators (e.g. `select`, `merge`) use this to short-circuit
    /// polling after the consumer shuts down.
    fn is_terminated(&self) -> bool {
        self.done
    }
}
