//! `FakeBroker`: krafka's in-process broker, for tests without Docker.

use std::sync::Mutex;

use krafka::testing::FakeBroker as RsBroker;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

use crate::{quote, spawn};

/// An in-process Kafka cluster on loopback TCP ports.
#[pyclass(module = "krafka._native", frozen)]
pub struct FakeBroker {
    bootstrap_servers: String,
    inner: Mutex<Option<RsBroker>>,
}

#[pymethods]
impl FakeBroker {
    #[staticmethod]
    #[pyo3(signature = (brokers = 1))]
    fn start(py: Python<'_>, brokers: usize) -> PyResult<Bound<'_, PyAny>> {
        spawn(py, async move {
            let broker = RsBroker::start_cluster(brokers).await?;
            Ok(Self {
                bootstrap_servers: broker.bootstrap_servers(),
                inner: Mutex::new(Some(broker)),
            })
        })
    }

    #[getter]
    fn bootstrap_servers(&self) -> &str {
        &self.bootstrap_servers
    }

    /// Create `name` with `partitions` partitions; `False` if it exists.
    #[pyo3(signature = (name, partitions = 1))]
    fn create_topic(&self, name: &str, partitions: i32) -> PyResult<bool> {
        let inner = self.lock()?;
        let broker = inner
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("the fake broker is closed"))?;
        Ok(broker.create_topic(name, partitions))
    }

    /// Stop every listener. Idempotent.
    fn close(&self) -> PyResult<()> {
        let broker = self.lock()?.take();
        if let Some(broker) = broker {
            // Dropping aborts the broker's tasks, which needs the runtime's context.
            let _runtime = pyo3_async_runtimes::tokio::get_runtime().enter();
            drop(broker);
        }
        Ok(())
    }

    #[getter]
    fn closed(&self) -> PyResult<bool> {
        Ok(self.lock()?.is_none())
    }

    fn __repr__(&self) -> String {
        format!(
            "FakeBroker(bootstrap_servers={})",
            quote(&self.bootstrap_servers)
        )
    }
}

impl FakeBroker {
    fn lock(&self) -> PyResult<std::sync::MutexGuard<'_, Option<RsBroker>>> {
        self.inner
            .lock()
            .map_err(|_| PyRuntimeError::new_err("fake broker state poisoned"))
    }
}
