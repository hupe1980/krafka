//! `AdminClient` for topics and the cluster, and its result types.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;

use krafka::admin::{
    AdminClient as RsAdmin, CreateTopicsOptions, DeleteTopicsOptions, DescribeClusterOptions,
    DescribeTopicsOptions, ListTopicsOptions, NewTopic as RsNewTopic,
};
use krafka::{Kafka, KrafkaError, Properties};
use pyo3::prelude::*;

use crate::producer::repr;
use crate::{Slot, config, errors, opt, quote, spawn, started};

/// A topic to create.
#[pyclass(module = "krafka._native", frozen)]
pub struct NewTopic {
    inner: RsNewTopic,
}

#[pymethods]
impl NewTopic {
    #[new]
    #[pyo3(signature = (name, *, partitions = None, replication_factor = None, config = None))]
    fn new(
        py: Python<'_>,
        name: String,
        partitions: Option<i32>,
        replication_factor: Option<i16>,
        config: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let mut inner = errors::check(
            py,
            RsNewTopic::new(
                name,
                partitions.unwrap_or(-1),
                replication_factor.unwrap_or(-1),
            ),
        )?;
        inner.configs = config.unwrap_or_default();
        Ok(Self { inner })
    }

    #[getter]
    fn name(&self) -> &str {
        &self.inner.name
    }

    #[getter]
    fn partitions(&self) -> Option<i32> {
        (self.inner.num_partitions >= 0).then_some(self.inner.num_partitions)
    }

    #[getter]
    fn replication_factor(&self) -> Option<i16> {
        (self.inner.replication_factor >= 0).then_some(self.inner.replication_factor)
    }

    #[getter]
    fn config(&self) -> HashMap<String, String> {
        self.inner.configs.clone()
    }

    fn __repr__(&self) -> String {
        format!(
            "NewTopic(name={}, partitions={}, replication_factor={})",
            quote(&self.inner.name),
            opt(self.partitions()),
            opt(self.replication_factor())
        )
    }
}

/// One partition of a described topic.
#[pyclass(module = "krafka._native", frozen, get_all)]
pub struct PartitionDescription {
    partition: i32,
    leader: Option<i32>,
    replicas: Vec<i32>,
    isr: Vec<i32>,
}

#[pymethods]
impl PartitionDescription {
    fn __repr__(&self) -> String {
        format!(
            "PartitionDescription(partition={}, leader={}, replicas={:?}, isr={:?})",
            self.partition,
            opt(self.leader),
            self.replicas,
            self.isr
        )
    }
}

/// A described topic.
#[pyclass(module = "krafka._native", frozen, get_all)]
pub struct TopicDescription {
    name: String,
    topic_id: String,
    is_internal: bool,
    partitions: Vec<Py<PartitionDescription>>,
    authorized_operations: Option<Py<pyo3::types::PyFrozenSet>>,
}

#[pymethods]
impl TopicDescription {
    fn __repr__(&self) -> String {
        format!(
            "TopicDescription(name={}, partitions={})",
            quote(&self.name),
            self.partitions.len()
        )
    }
}

/// A broker of the cluster.
#[pyclass(module = "krafka._native", frozen, get_all)]
pub struct BrokerDescription {
    id: i32,
    host: String,
    port: i32,
    rack: Option<String>,
}

#[pymethods]
impl BrokerDescription {
    fn __repr__(&self) -> String {
        format!(
            "BrokerDescription(id={}, host={}, port={}, rack={})",
            self.id,
            quote(&self.host),
            self.port,
            opt(self.rack.as_deref().map(quote))
        )
    }
}

/// The cluster: its id, controller and brokers.
#[pyclass(module = "krafka._native", frozen, get_all)]
pub struct ClusterDescription {
    cluster_id: String,
    controller_id: i32,
    brokers: Vec<Py<BrokerDescription>>,
}

#[pymethods]
impl ClusterDescription {
    fn __repr__(&self) -> String {
        format!(
            "ClusterDescription(cluster_id={}, controller_id={}, brokers={})",
            quote(&self.cluster_id),
            self.controller_id,
            self.brokers.len()
        )
    }
}

/// A topic id as 32 lowercase hex digits.
fn hex(id: &[u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

/// A failed call; `topic` names the topic a per-topic error belongs to.
struct Failure {
    topic: Option<String>,
    error: KrafkaError,
}

impl From<KrafkaError> for Failure {
    fn from(error: KrafkaError) -> Self {
        Self { topic: None, error }
    }
}

/// The first failed topic, by name, as the call's error.
fn per_topic<T>(results: HashMap<String, krafka::Result<T>>) -> Result<(), Failure> {
    let failed: BTreeMap<String, KrafkaError> = results
        .into_iter()
        .filter_map(|(name, result)| result.err().map(|e| (name, e)))
        .collect();
    match failed.into_iter().next() {
        Some((topic, error)) => Err(Failure {
            topic: Some(topic),
            error,
        }),
        None => Ok(()),
    }
}

/// Run `fut` on the shared runtime and convert its value with the GIL held.
fn run<'py, T, U, F, C>(py: Python<'py>, fut: F, convert: C) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = Result<T, Failure>> + Send + 'static,
    T: Send + 'static,
    C: FnOnce(Python<'_>, T) -> PyResult<U> + Send + 'static,
    U: for<'a> IntoPyObject<'a> + Send + 'static,
{
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let result = fut.await;
        Python::attach(|py| match result {
            Ok(value) => convert(py, value),
            Err(Failure {
                topic: Some(topic),
                error,
            }) => Err(errors::with_message(
                py,
                &error,
                format!("{topic}: {error}"),
            )),
            Err(Failure { topic: None, error }) => Err(errors::to_py(py, &error)),
        })
    })
}

/// An admin client for topics and the cluster.
#[pyclass(module = "krafka._native", frozen)]
pub struct AdminClient {
    props: Properties,
    slot: Slot<RsAdmin>,
}

#[pymethods]
impl AdminClient {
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
                let admin = kafka.admin().properties(&props)?;
                let _ = slot.set(Arc::new(admin));
            }
            Ok(())
        })
    }

    fn create_topics<'py>(
        &self,
        py: Python<'py>,
        topics: Vec<PyRef<'py, NewTopic>>,
        validate_only: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let admin = started(py, &self.slot, "admin client")?;
        let topics: Vec<RsNewTopic> = topics.iter().map(|t| t.inner.clone()).collect();
        let options = CreateTopicsOptions::default().validate_only(validate_only);
        let future = async move { per_topic(admin.create_topics(topics, options).await?) };
        run(py, future, |_, ()| Ok(()))
    }

    fn delete_topics<'py>(
        &self,
        py: Python<'py>,
        names: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let admin = started(py, &self.slot, "admin client")?;
        let future = async move {
            per_topic(
                admin
                    .delete_topics(names, DeleteTopicsOptions::default())
                    .await?,
            )
        };
        run(py, future, |_, ()| Ok(()))
    }

    fn list_topics<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let admin = started(py, &self.slot, "admin client")?;
        spawn(py, async move {
            admin.list_topics(ListTopicsOptions::default()).await
        })
    }

    fn describe_topics<'py>(
        &self,
        py: Python<'py>,
        names: Vec<String>,
        include_authorized_operations: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let admin = started(py, &self.slot, "admin client")?;
        let options = DescribeTopicsOptions::default()
            .include_authorized_operations(include_authorized_operations);
        let future = async move {
            let results = admin.describe_topics(names, options).await?;
            let mut described = Vec::with_capacity(results.len());
            let mut failed = HashMap::new();
            for (name, result) in results {
                match result {
                    Ok(topic) => described.push(topic),
                    Err(e) => {
                        failed.insert(name, Err::<(), _>(e));
                    }
                }
            }
            per_topic(failed)?;
            Ok::<_, Failure>(described)
        };
        run(py, future, |py, described| {
            let mut out = BTreeMap::new();
            for topic in described {
                let partitions = topic
                    .partitions
                    .iter()
                    .map(|p| {
                        Py::new(
                            py,
                            PartitionDescription {
                                partition: p.partition,
                                leader: p.leader,
                                replicas: p.replicas.clone(),
                                isr: p.isr.clone(),
                            },
                        )
                    })
                    .collect::<PyResult<Vec<_>>>()?;
                let description = TopicDescription {
                    name: topic.name.clone(),
                    topic_id: hex(&topic.topic_id),
                    is_internal: topic.is_internal,
                    partitions,
                    authorized_operations: topic
                        .authorized_operations
                        .map(|ops| {
                            pyo3::types::PyFrozenSet::new(py, ops.iter().map(|op| op.as_str()))
                                .map(Bound::unbind)
                        })
                        .transpose()?,
                };
                out.insert(topic.name, Py::new(py, description)?);
            }
            Ok(out)
        })
    }

    fn describe_cluster<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let admin = started(py, &self.slot, "admin client")?;
        let future = async move {
            Ok::<_, Failure>(
                admin
                    .describe_cluster(DescribeClusterOptions::default())
                    .await?,
            )
        };
        run(py, future, |py, cluster| {
            let brokers = cluster
                .brokers
                .into_iter()
                .map(|b| {
                    Py::new(
                        py,
                        BrokerDescription {
                            id: b.id,
                            host: b.host,
                            port: b.port,
                            rack: b.rack,
                        },
                    )
                })
                .collect::<PyResult<Vec<_>>>()?;
            Ok(ClusterDescription {
                cluster_id: cluster.cluster_id,
                controller_id: cluster.controller_id,
                brokers,
            })
        })
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let admin = self.slot.get().cloned();
        spawn(py, async move {
            match admin {
                Some(admin) => admin.close().await,
                None => Ok(()),
            }
        })
    }

    fn __repr__(&self) -> String {
        repr("AdminClient", &self.props, self.slot.get().map(|_| false))
    }
}
