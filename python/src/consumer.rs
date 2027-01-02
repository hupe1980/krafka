//! `ConsumerRecord` and `Consumer`.

use std::sync::Arc;

use krafka::consumer::{
    Consumer as RsConsumer, ConsumerRecord as RsRecord, OffsetAndMetadata, TopicPartition,
};
use krafka::{CloseOptions, Properties, TimestampType};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

use crate::producer::{repr, size};
use crate::{Slot, config, errors, probe, quote, seconds, spawn, started};

/// A consumed record.
#[pyclass(module = "krafka._native", frozen)]
pub struct ConsumerRecord {
    inner: RsRecord,
}

/// A next offset as Python passes it: topic, partition, offset, leader epoch.
pub(crate) type NextOffset = (String, i32, i64, Option<i32>);

pub(crate) fn next_offsets(
    offsets: Vec<NextOffset>,
) -> impl Iterator<Item = (TopicPartition, OffsetAndMetadata)> {
    offsets
        .into_iter()
        .map(|(topic, partition, offset, epoch)| {
            let mut next = OffsetAndMetadata::new(offset);
            next.leader_epoch = epoch;
            (TopicPartition::new(topic, partition), next)
        })
}

fn wrap(records: Vec<RsRecord>) -> Vec<ConsumerRecord> {
    records
        .into_iter()
        .map(|inner| ConsumerRecord { inner })
        .collect()
}

#[pymethods]
impl ConsumerRecord {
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

    #[getter]
    fn timestamp_type(&self) -> &'static str {
        match self.inner.timestamp_type {
            TimestampType::LogAppendTime => "LogAppendTime",
            _ => "CreateTime",
        }
    }

    #[getter]
    fn leader_epoch(&self) -> Option<i32> {
        self.inner.leader_epoch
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

    fn __repr__(&self) -> String {
        let r = &self.inner;
        format!(
            "ConsumerRecord(topic={}, partition={}, offset={}, key={}, value={}, headers={})",
            quote(&r.topic),
            r.partition,
            r.offset,
            size(r.key.as_ref()),
            size(r.value.as_ref()),
            r.headers.len()
        )
    }
}

/// An asynchronous consumer.
#[pyclass(module = "krafka._native", frozen)]
pub struct Consumer {
    props: Properties,
    topics: Vec<String>,
    slot: Slot<RsConsumer>,
}

impl Consumer {
    pub(crate) fn started(&self, py: Python<'_>) -> PyResult<Arc<RsConsumer>> {
        started(py, &self.slot, "consumer")
    }
}

#[pymethods]
impl Consumer {
    #[new]
    #[pyo3(signature = (config, topics = None))]
    fn new(
        py: Python<'_>,
        config: &Bound<'_, PyAny>,
        topics: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let props = config::properties(py, config)?;
        errors::check(py, config::consumer(&props).and_then(|b| b.validate()))?;
        Ok(Self {
            props,
            topics: topics.unwrap_or_default(),
            slot: Arc::default(),
        })
    }

    fn start<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let props = self.props.clone();
        let topics = self.topics.clone();
        let slot = Arc::clone(&self.slot);
        spawn(py, async move {
            if slot.get().is_none() {
                let consumer = config::consumer(&props)?.build().await?;
                if !topics.is_empty() {
                    consumer.subscribe(&topics).await?;
                }
                let _ = slot.set(Arc::new(consumer));
            }
            Ok(())
        })
    }

    fn subscribe<'py>(&self, py: Python<'py>, topics: Vec<String>) -> PyResult<Bound<'py, PyAny>> {
        let consumer = self.started(py)?;
        spawn(py, async move { consumer.subscribe(&topics).await })
    }

    fn assign<'py>(
        &self,
        py: Python<'py>,
        topic: String,
        partitions: Vec<i32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let consumer = self.started(py)?;
        spawn(py, async move { consumer.assign(&topic, partitions).await })
    }

    fn seek<'py>(
        &self,
        py: Python<'py>,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let consumer = self.started(py)?;
        spawn(
            py,
            async move { consumer.seek(&topic, partition, offset).await },
        )
    }

    /// The next record when one is buffered; `None` when the call has to wait.
    fn try_recv(&self, py: Python<'_>) -> PyResult<Option<ConsumerRecord>> {
        let consumer = self.started(py)?;
        match probe(consumer.recv()) {
            Some(result) => Ok(errors::check(py, result)?.map(|inner| ConsumerRecord { inner })),
            None => Ok(None),
        }
    }

    fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let consumer = self.started(py)?;
        spawn(py, async move {
            Ok(consumer.recv().await?.map(|inner| ConsumerRecord { inner }))
        })
    }

    fn poll<'py>(&self, py: Python<'py>, timeout: f64) -> PyResult<Bound<'py, PyAny>> {
        let consumer = self.started(py)?;
        let timeout = seconds(timeout, "timeout")?;
        spawn(py, async move { Ok(wrap(consumer.poll(timeout).await?)) })
    }

    #[pyo3(signature = (offsets = None))]
    fn commit<'py>(
        &self,
        py: Python<'py>,
        offsets: Option<Vec<NextOffset>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let consumer = self.started(py)?;
        spawn(py, async move {
            match offsets {
                None => consumer.commit().await,
                Some(offsets) => consumer.commit_offsets(next_offsets(offsets)).await,
            }
        })
    }

    fn wakeup(&self, py: Python<'_>) -> PyResult<()> {
        self.started(py)?.wakeup();
        Ok(())
    }

    #[pyo3(signature = (timeout = None))]
    fn close<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Bound<'py, PyAny>> {
        let mut options = CloseOptions::new();
        if let Some(timeout) = timeout {
            options = options.timeout(seconds(timeout, "timeout")?);
        }
        let consumer = self.slot.get().cloned();
        spawn(py, async move {
            match consumer {
                Some(consumer) => consumer.close_with(options).await,
                None => Ok(()),
            }
        })
    }

    #[getter]
    fn closed(&self) -> bool {
        self.slot.get().is_some_and(|c| c.is_closed())
    }

    fn prometheus_text(&self, py: Python<'_>) -> PyResult<String> {
        Ok(self.started(py)?.metrics().prometheus_text())
    }

    fn __repr__(&self) -> String {
        let base = repr(
            "Consumer",
            &self.props,
            self.slot.get().map(|c| c.is_closed()),
        );
        match self.props.get("group.id") {
            Some(group) => format!("{}, group_id={})", base.trim_end_matches(')'), quote(group)),
            None => base,
        }
    }
}
