//! `KrafkaError` to the exception classes of `krafka.errors`.

use krafka::KrafkaError;
use krafka::error::ErrorCode;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyType};

/// The `krafka.errors` class for `e`.
fn class_name(e: &KrafkaError) -> &'static str {
    match e {
        KrafkaError::Config { .. } => "ConfigError",
        KrafkaError::Network(_) => "NetworkError",
        KrafkaError::Timeout { .. } | KrafkaError::DeliveryTimeout { .. } => "KafkaTimeoutError",
        KrafkaError::Auth { .. } => "AuthenticationError",
        KrafkaError::Fenced { .. } => "FencedError",
        KrafkaError::TransactionAbortable { .. } => "TransactionAbortableError",
        KrafkaError::Closed { .. } => "ClosedError",
        KrafkaError::UnknownTopic { .. } => "UnknownTopicError",
        KrafkaError::Broker { code, .. } => {
            if e.is_authentication_error() {
                "AuthenticationError"
            } else if e.is_authorization_error() {
                "AuthorizationError"
            } else {
                match code {
                    ErrorCode::UnknownTopicOrPartition => "UnknownTopicError",
                    ErrorCode::ProducerFenced | ErrorCode::InvalidProducerEpoch => "FencedError",
                    _ => "BrokerError",
                }
            }
        }
        _ => "KafkaError",
    }
}

/// The exception for `e`. Its message is krafka's, which never contains a configuration value.
pub(crate) fn to_py(py: Python<'_>, e: &KrafkaError) -> PyErr {
    with_message(py, e, e.to_string())
}

/// The exception for `e`, with `message` in place of krafka's.
pub(crate) fn with_message(py: Python<'_>, e: &KrafkaError, message: String) -> PyErr {
    let code = match e {
        KrafkaError::Broker { code, .. } => Some(code.to_i16()),
        _ => None,
    };
    build(
        py,
        class_name(e),
        message.clone(),
        e.is_retriable(),
        e.is_fatal(),
        code,
    )
    .unwrap_or_else(|_| PyRuntimeError::new_err(message))
}

fn build(
    py: Python<'_>,
    class: &str,
    message: String,
    retriable: bool,
    fatal: bool,
    code: Option<i16>,
) -> PyResult<PyErr> {
    let class = py
        .import("krafka.errors")?
        .getattr(class)?
        .cast_into::<PyType>()?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("retriable", retriable)?;
    kwargs.set_item("fatal", fatal)?;
    kwargs.set_item("code", code)?;
    let exception = class.call((message,), Some(&kwargs))?;
    Ok(PyErr::from_value(exception))
}

/// Map a krafka result, with the GIL held.
pub(crate) fn check<T>(py: Python<'_>, result: krafka::Result<T>) -> PyResult<T> {
    result.map_err(|e| to_py(py, &e))
}
