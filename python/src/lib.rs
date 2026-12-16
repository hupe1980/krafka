//! The native module `krafka._native`: the crate behind the typed asyncio layer in
//! `python/krafka/`.
//!
//! Every awaitable is a Rust future on one shared Tokio runtime, converted with
//! `pyo3-async-runtimes`: the Rust side runs without the GIL and takes it only to convert the
//! result. Cancelling the Python awaitable drops the Rust future, so each call inherits the
//! cancel safety of the krafka method it wraps.

mod admin;
mod config;
mod consumer;
mod errors;
mod producer;
mod testing;

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::FutureExt;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

/// Run `fut` on the shared runtime and return an `asyncio.Future` for its result. A krafka
/// error becomes the matching `krafka.errors` exception.
pub(crate) fn spawn<'py, T, F>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = krafka::Result<T>> + Send + 'static,
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        fut.await
            .map_err(|e| Python::attach(|py| errors::to_py(py, &e)))
    })
}

/// Poll `fut` once on the calling thread, inside the shared runtime's context. Only for
/// cancel-safe krafka methods: a pending future is dropped, and the caller falls back to
/// [`spawn`].
pub(crate) fn probe<T>(fut: impl Future<Output = T>) -> Option<T> {
    let _runtime = pyo3_async_runtimes::tokio::get_runtime().enter();
    fut.now_or_never()
}

/// A timeout in seconds as a `Duration`; a negative, NaN or too large value is a ValueError.
pub(crate) fn seconds(value: f64, what: &str) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value).map_err(|_| {
        PyValueError::new_err(format!("{what} must be a non-negative number of seconds"))
    })
}

/// A started client, shared by the Python object and its in-flight calls.
pub(crate) type Slot<T> = Arc<OnceLock<Arc<T>>>;

/// The started client in `slot`, or the error for a client used before `start()`.
pub(crate) fn started<T>(py: Python<'_>, slot: &Slot<T>, what: &str) -> PyResult<Arc<T>> {
    slot.get()
        .cloned()
        .ok_or_else(|| errors::to_py(py, &config::not_started(what)))
}

/// The native module.
#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<producer::Record>()?;
    m.add_class::<producer::RecordMetadata>()?;
    m.add_class::<producer::Delivery>()?;
    m.add_class::<producer::Producer>()?;
    m.add_class::<producer::TransactionalProducer>()?;
    m.add_class::<consumer::ConsumerRecord>()?;
    m.add_class::<consumer::Consumer>()?;
    m.add_class::<admin::NewTopic>()?;
    m.add_class::<admin::PartitionDescription>()?;
    m.add_class::<admin::TopicDescription>()?;
    m.add_class::<admin::BrokerDescription>()?;
    m.add_class::<admin::ClusterDescription>()?;
    m.add_class::<admin::AdminClient>()?;
    m.add_class::<testing::FakeBroker>()?;
    Ok(())
}

/// `s` as Python's `repr` writes a plain string.
pub(crate) fn quote(s: &str) -> String {
    if s.contains(['\'', '\\']) || s.chars().any(char::is_control) {
        format!("{s:?}")
    } else {
        format!("'{s}'")
    }
}

/// An optional value as Python's `repr` writes it.
pub(crate) fn opt<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "None".to_string(), |v| v.to_string())
}
