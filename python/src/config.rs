//! Python values to krafka's: the configuration mapping, payloads and headers.

use bytes::Bytes;
use krafka::{Headers, Kafka, KrafkaError, Properties};
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyString};

use crate::errors;

/// From this size a `bytes` payload is shared with Python instead of copied.
const SHARE_FROM: usize = 64 * 1024;

/// A mapping of Kafka property names to values, as `krafka::Properties`. Values may be `str`,
/// `int`, `float` or `bool`; an error names the key, never the value.
pub(crate) fn properties(py: Python<'_>, config: &Bound<'_, PyAny>) -> PyResult<Properties> {
    let mut props = Properties::new();
    for item in config.call_method0("items")?.try_iter()? {
        let (key, value): (Bound<'_, PyAny>, Bound<'_, PyAny>) = item?.extract()?;
        let key: String = key
            .extract()
            .map_err(|_| PyTypeError::new_err("configuration keys must be str"))?;
        let text = if value.is_instance_of::<PyBool>() {
            if value.is_truthy()? { "true" } else { "false" }.to_string()
        } else if value.is_instance_of::<PyString>()
            || value.is_instance_of::<PyInt>()
            || value.is_instance_of::<PyFloat>()
        {
            value.str()?.to_string()
        } else {
            let kind = value.get_type().name()?;
            return Err(PyTypeError::new_err(format!(
                "the value of {key} must be str, int, float or bool, not {kind}"
            )));
        };
        props.insert(key, text);
    }
    // Unknown and unsupported keys fail here, before anything connects.
    errors::check(py, Kafka::builder_from_properties(&props).map(drop))?;
    Ok(props)
}

/// The producer `props` describe, on a connection of its own.
pub(crate) fn producer(props: &Properties) -> krafka::Result<krafka::producer::ProducerBuilder> {
    Kafka::builder_from_properties(props)?
        .producer()
        .properties(props)
}

/// The consumer `props` describe: in `group.id` if set, else without a group.
pub(crate) fn consumer(props: &Properties) -> krafka::Result<krafka::consumer::ConsumerBuilder> {
    let kafka = Kafka::builder_from_properties(props)?;
    match props.get("group.id") {
        Some(group) => kafka.consumer(group),
        None => kafka.consumer_without_group(),
    }
    .properties(props)
}

/// `bytes`, `bytearray` or `str` (UTF-8) as `Bytes`.
pub(crate) fn payload(value: &Bound<'_, PyAny>, what: &str) -> PyResult<Bytes> {
    if let Ok(bytes) = value.cast::<PyBytes>() {
        let data = bytes.as_bytes();
        if data.len() < SHARE_FROM {
            return Ok(Bytes::copy_from_slice(data));
        }
        return Ok(Bytes::from_owner(value.extract::<PyBackedBytes>()?));
    }
    if let Ok(text) = value.cast::<PyString>() {
        return Ok(Bytes::copy_from_slice(text.to_str()?.as_bytes()));
    }
    if let Ok(array) = value.cast::<PyByteArray>() {
        return Ok(Bytes::from(array.to_vec()));
    }
    let kind = value.get_type().name()?;
    Err(PyTypeError::new_err(format!(
        "{what} must be bytes, bytearray or str, not {kind}"
    )))
}

/// `None` or a payload.
pub(crate) fn optional_payload(
    value: Option<&Bound<'_, PyAny>>,
    what: &str,
) -> PyResult<Option<Bytes>> {
    match value {
        Some(value) if !value.is_none() => payload(value, what).map(Some),
        _ => Ok(None),
    }
}

/// A mapping or an iterable of `(str, bytes | str | None)` pairs as `Headers`.
pub(crate) fn headers(value: &Bound<'_, PyAny>) -> PyResult<Headers> {
    let pairs = if value.is_instance_of::<PyDict>() {
        value.call_method0("items")?
    } else {
        value.clone()
    };
    let mut headers = Headers::new();
    for item in pairs.try_iter()? {
        let (key, value): (String, Bound<'_, PyAny>) = item?
            .extract()
            .map_err(|_| PyTypeError::new_err("headers must be (str, bytes | str | None) pairs"))?;
        let value = optional_payload(Some(&value), "a header value")?;
        headers.append(key, value);
    }
    Ok(headers)
}

/// Headers as a list of `(str, bytes | None)` tuples.
pub(crate) fn headers_to_py<'py>(
    py: Python<'py>,
    headers: &Headers,
) -> PyResult<Bound<'py, pyo3::types::PyList>> {
    let items: Vec<(&str, Option<Bound<'py, PyBytes>>)> = headers
        .iter()
        .map(|(k, v)| (k, v.map(|v| PyBytes::new(py, v))))
        .collect();
    pyo3::types::PyList::new(py, items)
}

/// The error for a client used before `start()`.
pub(crate) fn not_started(what: &str) -> KrafkaError {
    KrafkaError::illegal_state(format!(
        "the {what} is not started: use `async with` or await start() first"
    ))
}
