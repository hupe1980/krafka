//! `Record`, `RecordMetadata`, `Delivery`, `Producer` and `TransactionalProducer`.

use std::future::Future;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use krafka::producer::{
    DeliveryHandle, Producer as RsProducer, Record as RsRecord, RecordMetadata as RsMetadata,
    TopicPartitionOffset, TransactionalProducer as RsTransactional,
};
use krafka::{CloseOptions, Kafka, KrafkaError, Properties};
use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

use crate::config;
use crate::consumer::Consumer;
use crate::{Slot, errors, opt, probe, quote, seconds, spawn, started};

/// A record to produce.
#[pyclass(module = "krafka._native", frozen)]
pub struct Record {
    pub(crate) inner: RsRecord,
}

#[pymethods]
impl Record {
    #[new]
    #[pyo3(signature = (topic, value, *, key = None, headers = None, partition = None, timestamp = None))]
    fn new(
        topic: String,
        value: Option<&Bound<'_, PyAny>>,
        key: Option<&Bound<'_, PyAny>>,
        headers: Option<&Bound<'_, PyAny>>,
        partition: Option<i32>,
        timestamp: Option<i64>,
    ) -> PyResult<Self> {
        let mut record = match config::optional_payload(value, "value")? {
            Some(value) => RsRecord::new(topic, value),
            None => RsRecord::new(topic, bytes::Bytes::new()).without_value(),
        };
        if let Some(key) = config::optional_payload(key, "key")? {
            record = record.key(key);
        }
        if let Some(headers) = headers.filter(|h| !h.is_none()) {
            record = record.headers(config::headers(headers)?);
        }
        if let Some(partition) = partition {
            record = record.partition(partition);
        }
        if let Some(timestamp) = timestamp {
            record = record.timestamp(timestamp);
        }
        Ok(Self { inner: record })
    }

    #[getter]
    fn topic(&self) -> &str {
        &self.inner.topic
    }

    #[getter]
    fn key<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.inner.key.as_ref().map(|k| PyBytes::new(py, k))
    }

    #[getter]
    fn value<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.inner.value.as_ref().map(|v| PyBytes::new(py, v))
    }

    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        config::headers_to_py(py, &self.inner.headers)
    }

    #[getter]
    fn partition(&self) -> Option<i32> {
        self.inner.partition
    }

    #[getter]
    fn timestamp(&self) -> Option<i64> {
        self.inner.timestamp
    }

    fn __repr__(&self) -> String {
        let r = &self.inner;
        format!(
            "Record(topic={}, partition={}, key={}, value={}, headers={})",
            quote(&r.topic),
            opt(r.partition),
            size(r.key.as_ref()),
            size(r.value.as_ref()),
            r.headers.len()
        )
    }
}

/// A payload's size for a `repr`: the bytes themselves may be sensitive.
pub(crate) fn size(payload: Option<&bytes::Bytes>) -> String {
    payload.map_or_else(|| "None".to_string(), |p| format!("<{} bytes>", p.len()))
}

/// Where the broker wrote a record.
#[pyclass(module = "krafka._native", frozen)]
pub struct RecordMetadata {
    inner: RsMetadata,
}

#[pymethods]
impl RecordMetadata {
    #[getter]
    fn topic(&self) -> &str {
        &self.inner.topic
    }

    #[getter]
    fn partition(&self) -> i32 {
        self.inner.partition
    }

    #[getter]
    fn offset(&self) -> i64 {
        self.inner.offset
    }

    #[getter]
    fn timestamp(&self) -> i64 {
        self.inner.timestamp
    }

    fn __repr__(&self) -> String {
        format!(
            "RecordMetadata(topic={}, partition={}, offset={})",
            quote(&self.inner.topic),
            self.inner.partition,
            self.inner.offset
        )
    }
}

fn metadata(result: krafka::Result<RsMetadata>) -> krafka::Result<RecordMetadata> {
    result.map(|inner| RecordMetadata { inner })
}

enum DeliveryState {
    /// Not awaited yet.
    Pending(DeliveryHandle),
    /// Awaited before the broker answered: the `asyncio.Future` every await shares.
    Awaited(Py<PyAny>),
    /// Answered when first awaited.
    Done(Result<Py<RecordMetadata>, PyErr>),
}

/// A queued record's acknowledgement; await it for the `RecordMetadata`.
#[pyclass(module = "krafka._native", frozen)]
pub struct Delivery {
    partition: i32,
    state: Mutex<DeliveryState>,
}

impl Delivery {
    fn new(handle: DeliveryHandle) -> Self {
        Self {
            partition: handle.partition(),
            state: Mutex::new(DeliveryState::Pending(handle)),
        }
    }
}

#[pymethods]
impl Delivery {
    /// The partition the record was queued for.
    #[getter]
    fn partition(&self) -> i32 {
        self.partition
    }

    fn __await__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("delivery state poisoned"))?;
        // An answered handle completes without a round trip through the event loop.
        if let DeliveryState::Pending(handle) = &mut *state
            && let Some(result) = handle.now_or_never()
        {
            *state = DeliveryState::Done(match result {
                Ok(inner) => Ok(Py::new(py, RecordMetadata { inner })?),
                Err(e) => Err(errors::to_py(py, &e)),
            });
        }
        let future = match &*state {
            DeliveryState::Done(outcome) => {
                let outcome = match outcome {
                    Ok(metadata) => Ok(metadata.clone_ref(py).into_any()),
                    Err(e) => Err(e.clone_ref(py)),
                };
                return Ok(Bound::new(py, Ready::new(outcome))?.into_any());
            }
            DeliveryState::Awaited(future) => future.bind(py).clone(),
            DeliveryState::Pending(_) => {
                let pending = std::mem::replace(&mut *state, DeliveryState::Awaited(py.None()));
                let DeliveryState::Pending(handle) = pending else {
                    return Err(PyRuntimeError::new_err("delivery state changed"));
                };
                let future = spawn(py, async move { metadata(handle.await) })?;
                *state = DeliveryState::Awaited(future.clone().unbind());
                future
            }
        };
        future.call_method0("__await__")
    }

    fn __repr__(&self) -> String {
        format!("Delivery(partition={})", self.partition)
    }
}

/// The iterator `__await__` returns for an outcome that is already known: its first step
/// finishes the `await` with the outcome.
#[pyclass(module = "krafka._native", frozen)]
pub struct Ready {
    outcome: Mutex<Option<PyResult<Py<PyAny>>>>,
}

impl Ready {
    fn new(outcome: PyResult<Py<PyAny>>) -> Self {
        Self {
            outcome: Mutex::new(Some(outcome)),
        }
    }
}

#[pymethods]
impl Ready {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self) -> PyResult<Py<PyAny>> {
        let outcome = self
            .outcome
            .lock()
            .map_err(|_| PyRuntimeError::new_err("outcome poisoned"))?
            .take();
        match outcome {
            Some(Ok(value)) => Err(PyStopIteration::new_err((value,))),
            Some(Err(e)) => Err(e),
            None => Err(PyStopIteration::new_err(())),
        }
    }
}

/// The list `send_many` returns: metadata, or with `return_exceptions` the exception in a
/// failed record's place.
struct Outcomes(Vec<krafka::Result<RsMetadata>>);

impl<'py> IntoPyObject<'py> for Outcomes {
    type Target = PyList;
    type Output = Bound<'py, PyList>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let list = PyList::empty(py);
        for outcome in self.0 {
            match outcome {
                Ok(inner) => list.append(RecordMetadata { inner })?,
                Err(e) => list.append(errors::to_py(py, &e).into_value(py))?,
            }
        }
        Ok(list)
    }
}

/// Enqueue every record in order, then wait for every acknowledgement.
async fn send_all<F, Fut>(records: Vec<RsRecord>, enqueue: F) -> Vec<krafka::Result<RsMetadata>>
where
    F: Fn(RsRecord) -> Fut,
    Fut: Future<Output = krafka::Result<DeliveryHandle>>,
{
    let mut handles = Vec::with_capacity(records.len());
    for record in records {
        handles.push(enqueue(record).await);
    }
    let mut outcomes = Vec::with_capacity(handles.len());
    for handle in handles {
        outcomes.push(match handle {
            Ok(handle) => handle.await,
            Err(e) => Err(e),
        });
    }
    outcomes
}

fn records(records: &Bound<'_, PyAny>) -> PyResult<Vec<RsRecord>> {
    let mut out = Vec::with_capacity(records.len().unwrap_or(0));
    for item in records.try_iter()? {
        out.push(item?.cast::<Record>()?.get().inner.clone());
    }
    Ok(out)
}

fn finish(
    outcomes: Vec<krafka::Result<RsMetadata>>,
    return_exceptions: bool,
) -> krafka::Result<Outcomes> {
    if !return_exceptions && let Some(Err(e)) = outcomes.iter().find(|o| o.is_err()) {
        return Err(e.clone());
    }
    Ok(Outcomes(outcomes))
}

fn close_options(timeout: Option<f64>) -> PyResult<CloseOptions> {
    let mut options = CloseOptions::new();
    if let Some(timeout) = timeout {
        options = options.timeout(seconds(timeout, "timeout")?);
    }
    Ok(options)
}

/// An asynchronous producer.
#[pyclass(module = "krafka._native", frozen)]
pub struct Producer {
    props: Properties,
    slot: Slot<RsProducer>,
}

#[pymethods]
impl Producer {
    #[new]
    fn new(py: Python<'_>, config: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self {
            props: config::properties(py, config)?,
            slot: Arc::default(),
        })
    }

    fn start<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let props = self.props.clone();
        let slot = Arc::clone(&self.slot);
        spawn(py, async move {
            if slot.get().is_none() {
                let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
                let producer = kafka.producer().properties(&props)?.build().await?;
                let _ = slot.set(Arc::new(producer));
            }
            Ok(())
        })
    }

    fn send<'py>(&self, py: Python<'py>, record: &Record) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "producer")?;
        let record = record.inner.clone();
        spawn(py, async move { metadata(producer.send(record).await) })
    }

    /// The `Delivery` when the record is queued at once; `None` when it has to wait.
    fn try_enqueue(&self, py: Python<'_>, record: &Record) -> PyResult<Option<Delivery>> {
        let producer = started(py, &self.slot, "producer")?;
        match probe(producer.enqueue(record.inner.clone())) {
            Some(result) => errors::check(py, result).map(|h| Some(Delivery::new(h))),
            None => Ok(None),
        }
    }

    fn enqueue<'py>(&self, py: Python<'py>, record: &Record) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "producer")?;
        let record = record.inner.clone();
        spawn(py, async move {
            producer.enqueue(record).await.map(Delivery::new)
        })
    }

    fn send_many<'py>(
        &self,
        py: Python<'py>,
        records: &Bound<'py, PyAny>,
        return_exceptions: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "producer")?;
        let records = self::records(records)?;
        spawn(py, async move {
            let outcomes = send_all(records, |r| producer.enqueue(r)).await;
            finish(outcomes, return_exceptions)
        })
    }

    fn flush<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "producer")?;
        spawn(py, async move { producer.flush().await })
    }

    #[pyo3(signature = (timeout = None))]
    fn close<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Bound<'py, PyAny>> {
        let options = close_options(timeout)?;
        let producer = self.slot.get().cloned();
        spawn(py, async move {
            match producer {
                Some(producer) => producer.close_with(options).await,
                None => Ok(()),
            }
        })
    }

    #[getter]
    fn closed(&self) -> bool {
        self.slot.get().is_some_and(|p| p.is_closed())
    }

    fn prometheus_text(&self, py: Python<'_>) -> PyResult<String> {
        Ok(started(py, &self.slot, "producer")?
            .metrics()
            .prometheus_text())
    }

    fn __repr__(&self) -> String {
        repr(
            "Producer",
            &self.props,
            self.slot.get().map(|p| p.is_closed()),
        )
    }
}

/// `Name(client_id='…', state)`; never a configuration value other than the client id.
pub(crate) fn repr(name: &str, props: &Properties, closed: Option<bool>) -> String {
    let state = match closed {
        None => "not started",
        Some(false) => "started",
        Some(true) => "closed",
    };
    match props.get("client.id") {
        Some(id) => format!("{name}(client_id={}, {state})", quote(id)),
        None => format!("{name}({state})"),
    }
}

/// A transactional producer.
#[pyclass(module = "krafka._native", frozen)]
pub struct TransactionalProducer {
    props: Properties,
    transactional_id: String,
    slot: Slot<RsTransactional>,
}

#[pymethods]
impl TransactionalProducer {
    #[new]
    fn new(py: Python<'_>, config: &Bound<'_, PyAny>, transactional_id: String) -> PyResult<Self> {
        Ok(Self {
            props: config::properties(py, config)?,
            transactional_id,
            slot: Arc::default(),
        })
    }

    #[getter]
    fn transactional_id(&self) -> &str {
        &self.transactional_id
    }

    fn start<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let props = self.props.clone();
        let id = self.transactional_id.clone();
        let slot = Arc::clone(&self.slot);
        spawn(py, async move {
            if slot.get().is_none() {
                let kafka = Kafka::builder_from_properties(&props)?.connect().await?;
                let producer = kafka
                    .producer()
                    .properties(&props)?
                    .build_transactional(id)
                    .await?;
                let _ = slot.set(Arc::new(producer));
            }
            Ok(())
        })
    }

    fn begin(&self, py: Python<'_>) -> PyResult<()> {
        let producer = started(py, &self.slot, "transactional producer")?;
        errors::check(py, producer.begin())
    }

    fn send<'py>(&self, py: Python<'py>, record: &Record) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "transactional producer")?;
        let record = record.inner.clone();
        spawn(py, async move { metadata(producer.send(record).await) })
    }

    fn send_many<'py>(
        &self,
        py: Python<'py>,
        records: &Bound<'py, PyAny>,
        return_exceptions: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "transactional producer")?;
        let records = self::records(records)?;
        spawn(py, async move {
            let outcomes = send_all(records, |r| producer.enqueue(r)).await;
            finish(outcomes, return_exceptions)
        })
    }

    fn send_offsets<'py>(
        &self,
        py: Python<'py>,
        offsets: Vec<(String, i32, i64)>,
        consumer: &Consumer,
    ) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "transactional producer")?;
        let consumer = consumer.started(py)?;
        let offsets: Vec<TopicPartitionOffset> = offsets
            .into_iter()
            .map(|(topic, partition, next)| TopicPartitionOffset::new(topic, partition, next))
            .collect();
        spawn(py, async move {
            let group = consumer.group_metadata().await.ok_or_else(|| {
                KrafkaError::config("send_offsets needs a consumer with a group.id")
            })?;
            producer.send_offsets(&offsets, &group).await
        })
    }

    fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "transactional producer")?;
        spawn(py, async move { producer.commit().await })
    }

    fn abort<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "transactional producer")?;
        spawn(py, async move { producer.abort().await })
    }

    fn flush<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let producer = started(py, &self.slot, "transactional producer")?;
        spawn(py, async move { producer.flush().await })
    }

    #[pyo3(signature = (timeout = None))]
    fn close<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Bound<'py, PyAny>> {
        let options = close_options(timeout)?;
        let producer = self.slot.get().cloned();
        spawn(py, async move {
            match producer {
                Some(producer) => producer.close_with(options).await,
                None => Ok(()),
            }
        })
    }

    #[getter]
    fn closed(&self) -> bool {
        self.slot.get().is_some_and(|p| p.is_closed())
    }

    fn prometheus_text(&self, py: Python<'_>) -> PyResult<String> {
        Ok(started(py, &self.slot, "transactional producer")?
            .metrics()
            .prometheus_text())
    }

    fn __repr__(&self) -> String {
        let base = repr(
            "TransactionalProducer",
            &self.props,
            self.slot.get().map(|p| p.is_closed()),
        );
        format!(
            "{}, transactional_id={})",
            base.trim_end_matches(')'),
            quote(&self.transactional_id)
        )
    }
}
