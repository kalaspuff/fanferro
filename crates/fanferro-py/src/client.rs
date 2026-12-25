//! `CoreClient`: publishing, provisioning, events and metrics; plus the in-memory broker.

use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;

use fanferro_core::backend::aws::AwsConfig;
use fanferro_core::backend::memory::faults::{Fault, FaultState};
use fanferro_core::backend::memory::{MemoryBroker, MemoryOptions};
use fanferro_core::backend::{BackendKind, ReceivedMessage};
use fanferro_core::consumer::{ConsumerConfig, ConsumerEngine};
use fanferro_core::events::{Event, EventKind, FieldValue};
use fanferro_core::provision::{
    Drift, QueueInfo, QueueSpec, Report, SubscriptionInfo, SubscriptionSpec, SubscriptionTargets, TopicInfo, TopicSpec,
};
use fanferro_core::publish::{Destination, OutgoingMessage, Receipt};
use fanferro_core::redrive::{
    DeleteOptions, DeleteReport, MessageFilter, NotMoved, PeekOptions, RedriveOptions, RedriveReport,
    dead_letter_source,
};
use fanferro_core::transport::claim_check::PointerFormat;
use fanferro_core::transport::{OffloadSettings, PayloadPointer, Transport};
use fanferro_core::{Client, ClientConfig};
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};
use pythonize::depythonize;

use crate::consumer::PyConsumerEngine;
use crate::convert::{Repr, StringMap, attributes_to_py, seconds, string_map_to_py, time_to_py};
use crate::envelopes::{builtin, builtin_set};
use crate::errors::{ConfigurationError, ShutdownError, ValidationError, to_py_err, to_py_err_with};
use crate::once::interned;
use crate::runtime::{convert, future_into_py, handle};
use crate::types::PyWireMessage;

fn config_error(what: &str, err: impl std::fmt::Display) -> PyErr {
    ConfigurationError::new_err(format!("invalid {what}: {err}"))
}

/// Builds a `dict` describing an offloaded payload pointer.
pub fn pointer_to_py<'py>(py: Python<'py>, pointer: &PayloadPointer) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("bucket", pointer.bucket.clone())?;
    dict.set_item("key", pointer.key.clone())?;
    dict.set_item("url", pointer.url.clone())?;
    dict.set_item("size", pointer.size)?;
    dict.set_item("sha256", pointer.sha256.clone())?;
    dict.set_item(
        "format",
        match pointer.format {
            PointerFormat::Fanferro => "fanferro",
            PointerFormat::AwsExtended => "aws_extended",
        },
    )?;
    Ok(dict)
}

fn receipt_to_py(py: Python<'_>, receipt: &Receipt) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("message_id", &receipt.message_id)?;
    dict.set_item("transport_message_id", &receipt.transport_message_id)?;
    dict.set_item("sequence_number", receipt.sequence_number.clone())?;
    dict.set_item("size", receipt.size)?;
    dict.set_item("trace_left_out", &receipt.trace_left_out)?;
    match &receipt.offloaded {
        Some(pointer) => dict.set_item("offloaded", pointer_to_py(py, pointer)?)?,
        None => dict.set_item("offloaded", py.None())?,
    }
    dict.into_py_any(py)
}

fn drift_to_py<'py>(py: Python<'py>, drift: &[Drift]) -> PyResult<Bound<'py, PyList>> {
    let list = PyList::empty(py);
    for item in drift {
        let dict = PyDict::new(py);
        dict.set_item("attribute", &item.attribute)?;
        dict.set_item("expected", &item.expected)?;
        dict.set_item("actual", item.actual.clone())?;
        dict.set_item("mutable", item.mutable)?;
        list.append(dict)?;
    }
    Ok(list)
}

fn report_to_py<T>(
    py: Python<'_>,
    report: &Report<T>,
    resource: impl Fn(Python<'_>, &T) -> PyResult<Py<PyAny>>,
) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("kind", report.kind.as_str())?;
    dict.set_item("name", &report.name)?;
    dict.set_item("status", report.status.as_str())?;
    match &report.resource {
        Some(value) => dict.set_item("resource", resource(py, value)?)?,
        None => dict.set_item("resource", py.None())?,
    }
    dict.set_item("drift", drift_to_py(py, &report.drift)?)?;
    dict.set_item("actions", PyList::new(py, &report.actions)?)?;
    match &report.error {
        Some(error) => dict.set_item("error", to_py_err_with(py, error).into_value(py))?,
        None => dict.set_item("error", py.None())?,
    }
    match &report.dead_letter {
        Some(dead_letter) => dict.set_item("dead_letter", report_to_py(py, dead_letter, queue_info_to_py)?)?,
        None => dict.set_item("dead_letter", py.None())?,
    }
    dict.into_py_any(py)
}

fn queue_info_to_py(py: Python<'_>, queue: &QueueInfo) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &queue.name)?;
    dict.set_item("url", &queue.url)?;
    dict.set_item("arn", &queue.arn)?;
    dict.set_item("fifo", queue.fifo)?;
    dict.set_item("attributes", string_map_to_py(py, &queue.attributes)?)?;
    dict.into_py_any(py)
}

fn topic_info_to_py(py: Python<'_>, topic: &TopicInfo) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &topic.name)?;
    dict.set_item("arn", &topic.arn)?;
    dict.set_item("fifo", topic.fifo)?;
    dict.set_item("attributes", string_map_to_py(py, &topic.attributes)?)?;
    dict.into_py_any(py)
}

fn subscription_info_to_py(py: Python<'_>, subscription: &SubscriptionInfo) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("arn", &subscription.arn)?;
    dict.set_item("topic_arn", &subscription.topic_arn)?;
    dict.set_item("queue_arn", &subscription.queue_arn)?;
    dict.set_item("attributes", string_map_to_py(py, &subscription.attributes)?)?;
    dict.into_py_any(py)
}

/// Converts a received (peeked) message into a `dict`.
fn received_message_to_py(py: Python<'_>, message: &ReceivedMessage) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    let system = &message.system;
    dict.set_item("sqs_message_id", &message.message_id)?;
    dict.set_item("body", &message.body)?;
    dict.set_item("raw_attributes", attributes_to_py(py, &message.attributes)?)?;
    dict.set_item("receive_count", system.approximate_receive_count)?;
    dict.set_item("sent_at", system.sent_timestamp.map(|t| time_to_py(py, t)).transpose()?)?;
    dict.set_item(
        "first_received_at",
        system.approximate_first_receive_timestamp.map(|t| time_to_py(py, t)).transpose()?,
    )?;
    dict.set_item("group_id", system.message_group_id.as_deref())?;
    dict.set_item("deduplication_id", system.message_deduplication_id.as_deref())?;
    dict.set_item("sequence_number", system.sequence_number.as_deref())?;
    dict.set_item("trace_header", system.aws_trace_header.as_deref())?;
    dict.set_item("dead_letter_source_arn", system.dead_letter_queue_source_arn.as_deref())?;
    dict.set_item("source", dead_letter_source(message))?;
    dict.into_py_any(py)
}

/// The filter of a redrive or a delete (`None` without a condition). The core reads types with the
/// built-in envelopes up to the first one implemented in Python, which it cannot call.
fn message_filter(
    types: Option<Vec<String>>,
    reason: Option<String>,
    envelopes: Option<Vec<Bound<'_, PyAny>>>,
) -> PyResult<Option<MessageFilter>> {
    if types.is_none() && reason.is_none() {
        return Ok(None);
    }
    let mut filter =
        MessageFilter { types: types.map(|types| types.into_iter().collect()), reason, ..Default::default() };
    if let Some(envelopes) = envelopes {
        let known = envelopes.iter().take_while(|envelope| builtin(envelope).is_some()).count();
        filter.envelopes = builtin_set(&envelopes[..known])?;
        filter.custom_envelopes = known < envelopes.len();
    }
    Ok(Some(filter))
}

/// Converts the messages a redrive did not move (or delete) into a list of `dict`s.
fn not_moved_to_py(py: Python<'_>, entries: &[NotMoved]) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for entry in entries {
        let dict = PyDict::new(py);
        dict.set_item("sqs_message_id", &entry.sqs_message_id)?;
        dict.set_item("destination", entry.destination.as_deref())?;
        dict.set_item("error", to_py_err_with(py, &entry.error).into_value(py))?;
        list.append(dict)?;
    }
    list.into_py_any(py)
}

/// Converts a redrive report into a `dict`.
fn redrive_report_to_py(py: Python<'_>, report: &RedriveReport) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("moved", report.moved)?;
    dict.set_item("destinations", &report.destinations)?;
    dict.set_item("not_moved", not_moved_to_py(py, &report.not_moved)?)?;
    dict.set_item("not_deleted", not_moved_to_py(py, &report.not_deleted)?)?;
    dict.set_item("skipped", report.skipped)?;
    dict.set_item("unreached", report.unreached)?;
    dict.set_item("unreleased", report.unreleased)?;
    dict.set_item("error", report.error.as_ref().map(|error| to_py_err_with(py, error).into_value(py)))?;
    dict.into_py_any(py)
}

/// Converts the report of a filtered delete into a `dict`.
fn delete_report_to_py(py: Python<'_>, report: &DeleteReport) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("matched", &report.matched)?;
    dict.set_item("deleted", report.deleted)?;
    dict.set_item("skipped", report.skipped)?;
    dict.set_item("not_deleted", not_moved_to_py(py, &report.not_deleted)?)?;
    dict.set_item("unreached", report.unreached)?;
    dict.set_item("unreleased", report.unreleased)?;
    dict.set_item("error", report.error.as_ref().map(|error| to_py_err_with(py, error).into_value(py)))?;
    dict.into_py_any(py)
}

/// Converts an event into a `dict`.
pub fn event_to_py(py: Python<'_>, event: &Event) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("kind", event.kind.as_str())?;
    dict.set_item("level", event.level.as_str())?;
    dict.set_item("message", &event.message)?;
    dict.set_item("time", time_to_py(py, event.time)?)?;
    let fields = PyDict::new(py);
    for (name, value) in &event.fields {
        match value {
            FieldValue::Str(text) => fields.set_item(name, text)?,
            FieldValue::Int(number) => fields.set_item(name, number)?,
            FieldValue::Float(number) => fields.set_item(name, number)?,
            FieldValue::Bool(flag) => fields.set_item(name, flag)?,
        }
    }
    dict.set_item("fields", fields)?;
    match &event.error {
        Some(error) => {
            let info = PyDict::new(py);
            info.set_item("category", &error.category)?;
            info.set_item("message", &error.message)?;
            info.set_item("retryable", error.retryable)?;
            info.set_item("code", error.code.clone())?;
            info.set_item("request_id", error.request_id.clone())?;
            dict.set_item("error", info)?;
        }
        None => dict.set_item("error", py.None())?,
    }
    dict.into_py_any(py)
}

/// Transport settings for a destination (per-destination large payload overrides).
#[pyclass(name = "Transport", module = "fanferro._core", frozen)]
pub struct PyTransport {
    pub inner: Arc<Transport>,
}

/// Where messages go: a queue or a topic, converted once (see `CoreClient.destination`).
#[pyclass(name = "Destination", module = "fanferro._core", frozen)]
pub struct PyDestination {
    inner: Arc<Destination>,
}

#[pymethods]
impl PyDestination {
    /// The queue URL or topic ARN.
    #[getter]
    fn address(&self) -> &str {
        self.inner.address()
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(Repr::new(py, "Destination").value(self.inner.address())?.finish())
    }
}

/// A destination object, or a destination mapping (converted on every call).
fn destination_from(destination: &Bound<'_, PyAny>) -> PyResult<Arc<Destination>> {
    if let Ok(destination) = destination.cast::<PyDestination>() {
        return Ok(destination.get().inner.clone());
    }
    depythonize(destination).map(Arc::new).map_err(|err| config_error("destination", err))
}

#[pymethods]
impl PyTransport {
    /// Whether large payload offloading is enabled.
    #[getter]
    fn offloading(&self) -> bool {
        self.inner.offload_settings().is_some()
    }
}

/// A fault injected into a `MemoryBroker` (`MemoryBroker.fail()`): what it does and has done.
/// As a context manager, it clears the fault on exit.
#[pyclass(name = "InjectedFault", module = "fanferro._core", frozen)]
pub struct PyInjectedFault {
    broker: MemoryBroker,
    id: u64,
    fault: Fault,
    pid: u32,
}

impl PyInjectedFault {
    fn state(&self) -> PyResult<FaultState> {
        Ok(broker_of(&self.broker, self.pid)?.fault_state(self.id).unwrap_or_default())
    }
}

#[pymethods]
impl PyInjectedFault {
    /// The IAM action whose calls fail.
    #[getter]
    fn action(&self) -> &str {
        &self.fault.action
    }

    /// The AWS error code calls fail with.
    #[getter]
    fn code(&self) -> &str {
        &self.fault.code
    }

    /// The queue, topic or bucket whose calls fail (`None`: every one).
    #[getter]
    fn resource(&self) -> Option<&str> {
        self.fault.resource.as_deref()
    }

    /// How many calls fail (`None`: every one until the fault is cleared).
    #[getter]
    fn times(&self) -> Option<u32> {
        self.fault.times
    }

    /// How many matching calls succeed before the first one fails.
    #[getter]
    fn after(&self) -> u32 {
        self.fault.after
    }

    /// Calls that matched the fault's action and resource so far, failed or not.
    #[getter]
    fn calls(&self) -> PyResult<u32> {
        Ok(self.state()?.calls)
    }

    /// Calls the fault failed so far.
    #[getter]
    fn failures(&self) -> PyResult<u32> {
        Ok(self.state()?.failures)
    }

    /// Whether the fault may still fail calls (not cleared, `times` not used up).
    #[getter]
    fn active(&self) -> PyResult<bool> {
        Ok(self.state()?.active)
    }

    /// Clears the fault: calls no longer fail because of it.
    fn clear(&self) -> PyResult<()> {
        broker_of(&self.broker, self.pid)?.clear_fault(self.id);
        Ok(())
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (*_exc_info))]
    fn __exit__(&self, _exc_info: &Bound<'_, pyo3::types::PyTuple>) {
        // Nothing to clear in a child forked in the block: the broker is the parent's.
        if let Ok(broker) = broker_of(&self.broker, self.pid) {
            broker.clear_fault(self.id);
        }
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let repr = Repr::new(py, "InjectedFault")
            .value(self.fault.action.as_str())?
            .field("code", self.fault.code.as_str())?
            .optional("resource", self.fault.resource.as_deref())?
            .optional("times", self.fault.times)?
            .field("after", self.fault.after)?;
        let repr = match self.state() {
            Ok(state) => {
                repr.field("calls", state.calls)?.field("failures", state.failures)?.field("active", state.active)?
            }
            Err(_) => repr.raw("<created before fork()>"),
        };
        Ok(repr.finish())
    }
}

/// The in-memory broker (SQS/SNS/S3 semantics in-process, for tests).
///
/// `MemoryBroker(region="us-east-1", account_id="000000000000", *, orphaned_polls=False, in_flight_limit=120_000)`:
/// `account_id` owns what clients without an account of their own create. With `orphaned_polls`, long polls whose
/// client aborted them go on until their wait time ends, as on SQS. `in_flight_limit` is how many messages of a queue
/// can be in flight before receives return no more. Pass the broker to `fanferro.testing.memory_client(broker=...)`.
#[pyclass(name = "MemoryBroker", module = "fanferro._core", frozen)]
pub struct PyMemoryBroker {
    inner: MemoryBroker,
    region: String,
    account_id: String,
    pid: u32,
}

impl PyMemoryBroker {
    /// The broker, unless this process is a child forked after the broker was created: a runtime
    /// thread of the parent may have held the broker's lock when it forked, and nothing would
    /// release it in the child.
    pub fn inner(&self) -> PyResult<&MemoryBroker> {
        broker_of(&self.inner, self.pid)
    }
}

/// How far reads of a broker lag, from the number of seconds Python gave.
fn lag_from(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds).map_err(|_| {
        pyo3::exceptions::PyValueError::new_err(format!("seconds must be a finite number of 0 or more, got {seconds}"))
    })
}

/// `broker`, unless this process is not the one (`pid`) that created it.
fn broker_of(broker: &MemoryBroker, pid: u32) -> PyResult<&MemoryBroker> {
    if std::process::id() != pid {
        return Err(ShutdownError::new_err(
            "this MemoryBroker was created before fork(); create a new one (and its clients) in the child process",
        ));
    }
    Ok(broker)
}

#[pymethods]
impl PyMemoryBroker {
    #[new]
    #[pyo3(signature = (region="us-east-1".to_string(), account_id="000000000000".to_string(), *, orphaned_polls=false, in_flight_limit=120_000))]
    fn new(region: String, account_id: String, orphaned_polls: bool, in_flight_limit: i64) -> PyResult<Self> {
        let in_flight_limit = usize::try_from(in_flight_limit).ok().filter(|limit| *limit > 0).ok_or_else(|| {
            ValidationError::new_err(format!("in_flight_limit must be at least 1, got {in_flight_limit}"))
        })?;
        let options = MemoryOptions { orphaned_polls, in_flight_limit };
        Ok(Self {
            inner: MemoryBroker::with_options(region.clone(), account_id.clone(), options),
            region,
            account_id,
            pid: std::process::id(),
        })
    }

    /// How many messages of a queue can be in flight before receives return no more (SQS: 120,000).
    #[getter]
    fn in_flight_limit(&self) -> usize {
        self.inner.options().in_flight_limit
    }

    /// Whether long polls whose client aborted them go on until their wait time ends, as on SQS.
    #[getter]
    fn orphaned_polls(&self) -> bool {
        self.inner.options().orphaned_polls
    }

    /// Region of the broker.
    #[getter]
    fn region(&self) -> &str {
        &self.region
    }

    /// Account id of the broker.
    #[getter]
    fn account_id(&self) -> &str {
        &self.account_id
    }

    /// Messages currently stored in a queue (as dicts).
    fn queue_messages<'py>(&self, py: Python<'py>, queue_url: &str) -> PyResult<Bound<'py, PyList>> {
        let messages = self.inner()?.queue_messages(queue_url).map_err(to_py_err)?;
        let list = PyList::empty(py);
        for message in messages {
            let dict = PyDict::new(py);
            dict.set_item("message_id", message.message_id)?;
            dict.set_item("body", message.body)?;
            dict.set_item("attributes", attributes_to_py(py, &message.attributes)?)?;
            dict.set_item("receive_count", message.receive_count)?;
            dict.set_item("in_flight", message.in_flight)?;
            dict.set_item("delayed", message.delayed)?;
            dict.set_item("group_id", message.group_id)?;
            list.append(dict)?;
        }
        Ok(list)
    }

    /// URLs of all queues.
    fn queue_urls(&self) -> PyResult<Vec<String>> {
        Ok(self.inner()?.queue_urls())
    }

    /// Signs an SNS document (a notification or subscription confirmation, as JSON) as the broker
    /// signs those it delivers, so that consumers verifying SNS signatures accept it.
    #[staticmethod]
    fn sign_sns_document(py: Python<'_>, document: &str) -> PyResult<String> {
        // Taken while attached, so that no thread forks meanwhile. Detached to sign: the first one makes
        // a key, and one that waits for a fork must not keep it waiting.
        let sign = MemoryBroker::sns_document_signer();
        py.detach(|| sign(document)).map_err(to_py_err)
    }

    /// Creates a queue, owned by `owner` (the broker's account by default); its URL.
    #[pyo3(signature = (name, *, owner=None, attributes=None))]
    fn create_queue(&self, name: &str, owner: Option<&str>, attributes: Option<StringMap>) -> PyResult<String> {
        self.inner()?.create_queue(name, owner, &attributes.unwrap_or_default().0).map_err(to_py_err)
    }

    /// Creates a topic, owned by `owner` (the broker's account by default); its ARN.
    #[pyo3(signature = (name, *, owner=None, attributes=None))]
    fn create_topic(&self, name: &str, owner: Option<&str>, attributes: Option<StringMap>) -> PyResult<String> {
        self.inner()?.create_topic(name, owner, &attributes.unwrap_or_default().0).map_err(to_py_err)
    }

    /// Creates an S3 bucket, owned by `owner` (the broker's account by default).
    #[pyo3(signature = (bucket, *, owner=None))]
    fn create_bucket(&self, bucket: &str, owner: Option<&str>) -> PyResult<()> {
        self.inner()?.create_bucket(bucket, owner).map_err(to_py_err)
    }

    /// Stores an object in a bucket.
    fn put_object(&self, bucket: &str, key: &str, data: &[u8]) -> PyResult<()> {
        self.inner()?.put_object(bucket, key, Bytes::copy_from_slice(data)).map_err(to_py_err)
    }

    /// The data of an object, or `None` if there is none with the key.
    fn get_object<'py>(&self, py: Python<'py>, bucket: &str, key: &str) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let data = self.inner()?.get_object(bucket, key).map_err(to_py_err)?;
        Ok(data.map(|data| PyBytes::new(py, &data)))
    }

    /// Keys of a bucket's objects that start with `prefix`, in order.
    #[pyo3(signature = (bucket, prefix=""))]
    fn object_keys(&self, bucket: &str, prefix: &str) -> PyResult<Vec<String>> {
        self.inner()?.object_keys(bucket, prefix).map_err(to_py_err)
    }

    /// Deletes every queue, topic, subscription and bucket, and clears every fault.
    fn reset(&self) -> PyResult<()> {
        self.inner()?.reset();
        Ok(())
    }

    /// Makes calls of an IAM action fail with an AWS error code (see `fanferro.testing`).
    #[pyo3(signature = (action, *, code, message=None, status=None, resource=None, times=None, after=0))]
    #[allow(clippy::too_many_arguments)]
    fn fail(
        &self,
        action: String,
        code: String,
        message: Option<String>,
        status: Option<u16>,
        resource: Option<String>,
        times: Option<u32>,
        after: u32,
    ) -> PyResult<PyInjectedFault> {
        let fault = Fault { action, code, message, status, resource, times, after };
        let id = self.inner()?.fail(fault.clone()).map_err(to_py_err)?;
        Ok(PyInjectedFault { broker: self.inner.clone(), id, fault, pid: self.pid })
    }

    /// Clears every fault.
    fn clear_faults(&self) -> PyResult<()> {
        self.inner()?.clear_faults();
        Ok(())
    }

    /// Makes `GetQueueAttributes` answer with the attributes a queue had `seconds` ago, as SQS may
    /// for up to a minute after `SetQueueAttributes` (0 turns it off).
    fn lag_queue_attributes(&self, seconds: f64) -> PyResult<()> {
        self.inner()?.lag_queue_attributes(lag_from(seconds)?);
        Ok(())
    }

    /// Makes `GetQueueAttributes` answer with the message counts a queue had `seconds` ago, as SQS may
    /// for about a minute (0 turns it off).
    fn lag_message_counts(&self, seconds: f64) -> PyResult<()> {
        self.inner()?.lag_message_counts(lag_from(seconds)?);
        Ok(())
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let repr = Repr::new(py, "MemoryBroker").value(self.region.as_str())?.value(self.account_id.as_str())?;
        let repr = match self.inner() {
            Ok(inner) => {
                let counts = inner.resource_counts();
                repr.raw(&format!(
                    "<{} queues, {} topics, {} subscriptions, {} buckets>",
                    counts.queues, counts.topics, counts.subscriptions, counts.buckets
                ))
            }
            Err(_) => repr.raw("<created before fork()>"),
        };
        let options = self.inner.options();
        let repr = if options.orphaned_polls { repr.field("orphaned_polls", true)? } else { repr };
        let lowered = options.in_flight_limit != MemoryOptions::default().in_flight_limit;
        Ok(if lowered { repr.field("in_flight_limit", options.in_flight_limit)? } else { repr }.finish())
    }
}

/// The core client.
#[pyclass(name = "CoreClient", module = "fanferro._core", frozen)]
pub struct PyCoreClient {
    client: Client,
    pid: u32,
}

impl PyCoreClient {
    fn client(&self) -> PyResult<Client> {
        if std::process::id() != self.pid {
            return Err(ShutdownError::new_err(
                "this fanferro client was created before fork(); create a new Client in the child process",
            ));
        }
        Ok(self.client.clone())
    }
}

/// References to the bodies of messages being published, held until the outcome is converted (or
/// discarded) on the event loop's thread: a body may share a Python `bytes` object (see
/// [`crate::convert::body_from_py`]), whose last reference should go while the thread is attached
/// to the interpreter, not on a runtime thread. (A cancelled call drops it with its aborted task on
/// a runtime thread, like the task's reference to its awaitable.)
struct BodyKeeper(#[allow(dead_code)] Vec<Bytes>);

#[allow(clippy::too_many_arguments)]
fn message_from_kwargs(
    wire: &Bound<'_, PyWireMessage>,
    message_id: String,
    group_id: Option<String>,
    deduplication_id: Option<String>,
    delay: Option<f64>,
    subject: Option<String>,
    trace_header: Option<String>,
    trace_attributes: Vec<String>,
) -> PyResult<OutgoingMessage> {
    Ok(OutgoingMessage {
        wire: wire.get().inner.clone(),
        message_id,
        group_id,
        deduplication_id,
        delay: seconds(delay, "delay")?,
        subject,
        trace_header,
        trace_attributes,
    })
}

fn message_from_dict<'py>(item: &Bound<'py, PyAny>) -> PyResult<OutgoingMessage> {
    let py = item.py();
    let dict = item.cast::<PyDict>().map_err(|_| ValidationError::new_err("batch entries must be dicts"))?;
    // Interned keys: no string is created per lookup (this runs for every batch entry).
    let get = |key: &Bound<'py, PyString>| dict.get_item(key);
    let wire = get(interned!(py, "wire"))?.ok_or_else(|| ValidationError::new_err("batch entry is missing 'wire'"))?;
    let wire = wire.cast::<PyWireMessage>().map_err(|_| ValidationError::new_err("'wire' must be a WireMessage"))?;
    let text = |key: &Bound<'py, PyString>| -> PyResult<Option<String>> {
        match get(key)? {
            Some(value) if !value.is_none() => value.extract().map(Some),
            _ => Ok(None),
        }
    };
    let delay = match get(interned!(py, "delay"))? {
        Some(value) if !value.is_none() => Some(value.extract::<f64>()?),
        _ => None,
    };
    message_from_kwargs(
        wire,
        text(interned!(py, "message_id"))?
            .ok_or_else(|| ValidationError::new_err("batch entry is missing 'message_id'"))?,
        text(interned!(py, "group_id"))?,
        text(interned!(py, "deduplication_id"))?,
        delay,
        text(interned!(py, "subject"))?,
        text(interned!(py, "trace_header"))?,
        match get(interned!(py, "trace_attributes"))? {
            Some(names) => names.extract()?,
            None => Vec::new(),
        },
    )
}

#[pymethods]
impl PyCoreClient {
    /// Connects to AWS or an AWS-compatible endpoint. Returns an awaitable `CoreClient`.
    #[staticmethod]
    fn connect<'py>(
        py: Python<'py>,
        aws_config: &Bound<'py, PyAny>,
        client_config: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let aws: AwsConfig = depythonize(aws_config).map_err(|err| config_error("AWS configuration", err))?;
        let config: ClientConfig =
            depythonize(client_config).map_err(|err| config_error("client configuration", err))?;
        future_into_py(py, async move {
            Client::connect(&aws, config).await.map(|client| PyCoreClient { client, pid: std::process::id() })
        })
    }

    /// Creates a client backed by an in-memory broker, acting as `account_id` (the broker's
    /// account by default).
    #[staticmethod]
    #[pyo3(signature = (broker, client_config, account_id=None))]
    fn memory(
        broker: &Bound<'_, PyMemoryBroker>,
        client_config: &Bound<'_, PyAny>,
        account_id: Option<&str>,
    ) -> PyResult<Self> {
        let config: ClientConfig =
            depythonize(client_config).map_err(|err| config_error("client configuration", err))?;
        let broker = broker.get();
        let backend = broker.inner()?.backend_for(account_id.unwrap_or(&broker.account_id));
        let client = Client::with_backend(backend, config).map_err(to_py_err)?;
        Ok(Self { client, pid: std::process::id() })
    }

    /// Region of the backend.
    #[getter]
    fn region(&self) -> String {
        self.client.region().to_string()
    }

    /// Custom endpoint, if any.
    #[getter]
    fn endpoint_url(&self) -> Option<String> {
        self.client.backend().endpoint_url.clone()
    }

    /// `"aws"` or `"memory"`.
    #[getter]
    fn backend(&self) -> &'static str {
        match self.client.backend().kind {
            BackendKind::Aws => "aws",
            BackendKind::Memory => "memory",
        }
    }

    /// Account id of the caller (awaitable).
    fn account_id<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.account_id().await })
    }

    /// Builds a transport with destination-specific offload settings (`None` disables).
    fn transport(&self, offload: &Bound<'_, PyAny>) -> PyResult<PyTransport> {
        let client = self.client()?;
        let offload: Option<OffloadSettings> = if offload.is_none() {
            None
        } else {
            Some(depythonize(offload).map_err(|err| config_error("large payload settings", err))?)
        };
        let inner = client.transport().with_offload(offload).map_err(to_py_err)?;
        Ok(PyTransport { inner: Arc::new(inner) })
    }

    /// Converts a destination mapping once, for calls that publish to it again and again.
    fn destination(&self, destination: &Bound<'_, PyAny>) -> PyResult<PyDestination> {
        Ok(PyDestination { inner: destination_from(destination)? })
    }

    /// Refuses a message that `publish` would refuse before it calls AWS, without sending it.
    #[pyo3(signature = (destination, wire, message_id, *, group_id=None, deduplication_id=None, delay=None, subject=None, trace_header=None, transport=None))]
    #[allow(clippy::too_many_arguments)]
    fn check<'py>(
        &self,
        destination: &Bound<'py, PyAny>,
        wire: &Bound<'py, PyWireMessage>,
        message_id: String,
        group_id: Option<String>,
        deduplication_id: Option<String>,
        delay: Option<f64>,
        subject: Option<String>,
        trace_header: Option<String>,
        transport: Option<&Bound<'py, PyTransport>>,
    ) -> PyResult<bool> {
        let destination = destination_from(destination)?;
        let message =
            message_from_kwargs(wire, message_id, group_id, deduplication_id, delay, subject, trace_header, vec![])?;
        let transport = transport.map(|transport| transport.get().inner.as_ref());
        self.client()?.check(transport, &destination, &message).map_err(to_py_err)
    }

    /// Sends/publishes one message (awaitable receipt dict).
    #[pyo3(signature = (destination, wire, message_id, *, group_id=None, deduplication_id=None, delay=None, subject=None, trace_header=None, trace_attributes=vec![], transport=None))]
    #[allow(clippy::too_many_arguments)]
    fn publish<'py>(
        &self,
        py: Python<'py>,
        destination: &Bound<'py, PyAny>,
        wire: &Bound<'py, PyWireMessage>,
        message_id: String,
        group_id: Option<String>,
        deduplication_id: Option<String>,
        delay: Option<f64>,
        subject: Option<String>,
        trace_header: Option<String>,
        trace_attributes: Vec<String>,
        transport: Option<&Bound<'py, PyTransport>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let destination = destination_from(destination)?;
        let message = message_from_kwargs(
            wire,
            message_id,
            group_id,
            deduplication_id,
            delay,
            subject,
            trace_header,
            trace_attributes,
        )?;
        let transport = transport.map(|transport| transport.get().inner.clone());
        let body = BodyKeeper(vec![message.wire.body.clone()]);
        future_into_py(py, async move {
            let receipt = match &transport {
                Some(transport) => client.publish_with(transport, &destination, message).await,
                None => client.publish(&destination, message).await,
            };
            convert(receipt, move |py, receipt| {
                drop(body);
                receipt_to_py(py, &receipt)
            })
        })
    }

    /// Sends/publishes many messages; resolves to a list of receipt dicts or exceptions.
    #[pyo3(signature = (destination, messages, *, transport=None))]
    fn publish_batch<'py>(
        &self,
        py: Python<'py>,
        destination: &Bound<'py, PyAny>,
        messages: &Bound<'py, PyAny>,
        transport: Option<&Bound<'py, PyTransport>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let destination = destination_from(destination)?;
        let messages = messages.try_iter()?.map(|item| message_from_dict(&item?)).collect::<PyResult<Vec<_>>>()?;
        let transport = transport.map(|transport| transport.get().inner.clone());
        let bodies = BodyKeeper(messages.iter().map(|message| message.wire.body.clone()).collect());
        future_into_py(py, async move {
            let results = match &transport {
                Some(transport) => client.publish_batch_with(transport, &destination, messages).await,
                None => client.publish_batch(&destination, messages).await,
            };
            convert(results, move |py, results| {
                drop(bodies);
                let list = PyList::empty(py);
                for result in &results {
                    match result {
                        Ok(receipt) => list.append(receipt_to_py(py, receipt)?)?,
                        Err(error) => list.append(to_py_err_with(py, error).into_value(py))?,
                    }
                }
                list.into_py_any(py)
            })
        })
    }

    /// Provisions a queue (awaitable report dict).
    fn ensure_queue<'py>(&self, py: Python<'py>, spec: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let spec: QueueSpec = depythonize(spec).map_err(|err| config_error("queue spec", err))?;
        future_into_py(py, async move {
            let report = client.ensure_queue(&spec).await;
            convert(report, |py, report| report_to_py(py, &report, queue_info_to_py))
        })
    }

    /// Provisions a topic (awaitable report dict).
    fn ensure_topic<'py>(&self, py: Python<'py>, spec: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let spec: TopicSpec = depythonize(spec).map_err(|err| config_error("topic spec", err))?;
        future_into_py(py, async move {
            let report = client.ensure_topic(&spec).await;
            convert(report, |py, report| report_to_py(py, &report, topic_info_to_py))
        })
    }

    /// Provisions a subscription (awaitable report dict).
    fn ensure_subscription<'py>(&self, py: Python<'py>, spec: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let spec: SubscriptionSpec = depythonize(spec).map_err(|err| config_error("subscription spec", err))?;
        future_into_py(py, async move {
            let report = client.ensure_subscription(&spec).await;
            convert(report, |py, report| report_to_py(py, &report, subscription_info_to_py))
        })
    }

    /// Ensures a bucket exists, owned by `owner` (the client's account when `None`), as an
    /// awaitable report dict.
    #[pyo3(signature = (bucket, create, owner=None))]
    fn ensure_bucket<'py>(
        &self,
        py: Python<'py>,
        bucket: String,
        create: bool,
        owner: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move {
            let report = client.ensure_bucket(&bucket, create, owner.as_deref()).await;
            convert(report, |py, report| report_to_py(py, &report, |py, name| name.into_py_any(py)))
        })
    }

    /// Deletes a queue.
    fn delete_queue<'py>(&self, py: Python<'py>, url: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.delete_queue(&url).await })
    }

    /// Deletes a topic.
    fn delete_topic<'py>(&self, py: Python<'py>, arn: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.delete_topic(&arn).await })
    }

    /// Removes a subscription.
    fn unsubscribe<'py>(&self, py: Python<'py>, arn: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.unsubscribe(&arn).await })
    }

    /// Removes a subscription and, given `revoke` (`{"topic_arn", "queue_arns"}`: the targets the
    /// caller knows, used when SNS no longer knows the subscription), the statements fanferro added
    /// for its topic to its queues' policies (awaitable list of the queue ARNs whose statement went).
    #[pyo3(signature = (arn, revoke=None))]
    fn delete_subscription<'py>(
        &self,
        py: Python<'py>,
        arn: String,
        revoke: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let revoke: Option<SubscriptionTargets> = revoke
            .map(|targets| depythonize(targets).map_err(|err| config_error("subscription targets", err)))
            .transpose()?;
        future_into_py(py, async move { client.delete_subscription(&arn, revoke.as_ref()).await })
    }

    /// Removes the statements fanferro added to a queue's policy for topics that no longer deliver
    /// to it (awaitable list of their ARNs).
    fn prune_topic_permissions<'py>(
        &self,
        py: Python<'py>,
        queue_url: String,
        queue_arn: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.prune_topic_permissions(&queue_url, &queue_arn).await })
    }

    /// Deletes all messages of a queue.
    fn purge_queue<'py>(&self, py: Python<'py>, url: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.purge_queue(&url).await })
    }

    /// Up to `limit` messages of a queue, made visible again (awaitable list of dicts).
    #[pyo3(signature = (url, *, limit=10, visibility_timeout=30.0, wait_time=1.0))]
    fn peek<'py>(
        &self,
        py: Python<'py>,
        url: String,
        limit: usize,
        visibility_timeout: f64,
        wait_time: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let options = PeekOptions {
            limit,
            visibility_timeout: seconds(Some(visibility_timeout), "visibility_timeout")?.unwrap_or_default(),
            wait_time: seconds(Some(wait_time), "wait_time")?.unwrap_or_default(),
        };
        future_into_py(py, async move {
            let result = client.peek(&url, &options).await;
            convert(result, |py, messages| {
                let list = PyList::empty(py);
                for message in &messages {
                    list.append(received_message_to_py(py, message)?)?;
                }
                list.into_py_any(py)
            })
        })
    }

    /// Moves the messages of a dead-letter queue to their source or `to` (awaitable dict).
    /// `types` and `reason` limit it to the messages they match, `envelopes` (those consumers try, in
    /// order) read the types.
    #[pyo3(signature = (url, *, to=None, types=None, reason=None, envelopes=None, limit=None, max_per_second=None, reset_attempts=true, visibility_timeout=60.0, wait_time=1.0))]
    #[allow(clippy::too_many_arguments)]
    fn redrive<'py>(
        &self,
        py: Python<'py>,
        url: String,
        to: Option<String>,
        types: Option<Vec<String>>,
        reason: Option<String>,
        envelopes: Option<Vec<Bound<'py, PyAny>>>,
        limit: Option<usize>,
        max_per_second: Option<f64>,
        reset_attempts: bool,
        visibility_timeout: f64,
        wait_time: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let options = RedriveOptions {
            to,
            filter: message_filter(types, reason, envelopes)?,
            limit,
            max_per_second,
            reset_attempts,
            visibility_timeout: seconds(Some(visibility_timeout), "visibility_timeout")?.unwrap_or_default(),
            wait_time: seconds(Some(wait_time), "wait_time")?.unwrap_or_default(),
        };
        // Called here, not in the task: a client closed from now on stops it.
        let run = client.redrive(&url, &options);
        future_into_py(py, async move {
            let result = run.await;
            convert(result, |py, report| redrive_report_to_py(py, &report))
        })
    }

    /// Deletes the messages of a queue that `types` and `reason` match (awaitable dict).
    #[pyo3(signature = (url, *, types=None, reason=None, envelopes=None, limit=None, dry_run=false, visibility_timeout=60.0, wait_time=1.0))]
    #[allow(clippy::too_many_arguments)]
    fn delete_messages<'py>(
        &self,
        py: Python<'py>,
        url: String,
        types: Option<Vec<String>>,
        reason: Option<String>,
        envelopes: Option<Vec<Bound<'py, PyAny>>>,
        limit: Option<usize>,
        dry_run: bool,
        visibility_timeout: f64,
        wait_time: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let options = DeleteOptions {
            // Without a condition the core refuses the filter.
            filter: message_filter(types, reason, envelopes)?.unwrap_or_default(),
            limit,
            dry_run,
            visibility_timeout: seconds(Some(visibility_timeout), "visibility_timeout")?.unwrap_or_default(),
            wait_time: seconds(Some(wait_time), "wait_time")?.unwrap_or_default(),
        };
        let run = client.delete_messages(&url, &options);
        future_into_py(py, async move {
            let result = run.await;
            convert(result, |py, report| delete_report_to_py(py, &report))
        })
    }

    /// Waits until redrives and deletes that were cancelled released their messages (awaitable).
    fn stop_background<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move {
            client.stop_background().await;
            fanferro_core::Result::Ok(())
        })
    }

    /// Reads queue attributes (awaitable dict).
    fn queue_attributes<'py>(&self, py: Python<'py>, url: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.queue_attributes(&url).await })
    }

    /// Receives up to `max_messages` messages of a queue as the records of an SQS event that
    /// AWS Lambda would hand a function (awaitable list of dicts; for tests).
    #[pyo3(signature = (queue_url, queue_arn, max_messages=10, wait_time=0.0, visibility_timeout=None))]
    fn receive_records<'py>(
        &self,
        py: Python<'py>,
        queue_url: String,
        queue_arn: String,
        max_messages: u8,
        wait_time: f64,
        visibility_timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let wait_time = seconds(Some(wait_time), "wait_time")?.unwrap_or_default();
        let visibility_timeout = seconds(visibility_timeout, "visibility_timeout")?;
        future_into_py(py, async move {
            let records = fanferro_core::consumer::records::receive_records(
                &client,
                &queue_url,
                &queue_arn,
                max_messages,
                wait_time,
                visibility_timeout,
            )
            .await;
            convert(records, |py, records| {
                pythonize::pythonize(py, &records)
                    .map(Bound::unbind)
                    .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))
            })
        })
    }

    /// Deletes messages by receipt handle, as an event source mapping deletes the records a
    /// function processed (awaitable; for tests).
    fn delete_records<'py>(
        &self,
        py: Python<'py>,
        queue_url: String,
        receipt_handles: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move {
            fanferro_core::consumer::records::delete_records(&client, &queue_url, receipt_handles).await
        })
    }

    /// Reads topic attributes (awaitable dict).
    fn topic_attributes<'py>(&self, py: Python<'py>, arn: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        future_into_py(py, async move { client.topic_attributes(&arn).await })
    }

    /// Allows payload pointers to name `bucket`, one that a destination of the client offloads
    /// payloads to, while `allowed_buckets` is not configured.
    /// `owner` is the account that owns it, when that is not the client's own.
    #[pyo3(signature = (bucket, owner=None))]
    fn add_own_payload_bucket(&self, bucket: &str, owner: Option<&str>) -> PyResult<()> {
        self.client()?.transport().add_own_bucket(bucket, owner);
        Ok(())
    }

    /// Deletes an offloaded payload object (refused for buckets outside `allowed_buckets`).
    fn delete_payload<'py>(&self, py: Python<'py>, bucket: String, key: String) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let pointer = PayloadPointer { bucket: Some(bucket), key: Some(key), ..PayloadPointer::default() };
        future_into_py(py, async move { client.transport().delete_payload(&pointer).await })
    }

    /// Creates a consumer engine for a queue (call `start()` on it). With `envelopes` (built-in
    /// envelopes only), the engine unwraps received messages while decoding them (see
    /// `Delivery.parts`).
    #[pyo3(signature = (config, envelopes=None))]
    fn consumer(
        &self,
        config: &Bound<'_, PyAny>,
        envelopes: Option<Vec<Bound<'_, PyAny>>>,
    ) -> PyResult<PyConsumerEngine> {
        let client = self.client()?;
        let config: ConsumerConfig = depythonize(config).map_err(|err| config_error("consumer configuration", err))?;
        let envelopes = envelopes.map(|envelopes| builtin_set(&envelopes)).transpose()?;
        let runtime = handle()?;
        let _guard = runtime.enter();
        let engine = ConsumerEngine::with_envelopes(&client, config, envelopes).map_err(to_py_err)?;
        Ok(PyConsumerEngine::new(engine, self.pid))
    }

    /// Enables exactly the given event kinds (by dotted name) for emission from Rust.
    fn set_event_filter(&self, kinds: Vec<String>) -> PyResult<()> {
        let parsed = kinds
            .iter()
            .map(|name| {
                EventKind::parse(name).ok_or_else(|| ValidationError::new_err(format!("unknown event kind {name:?}")))
            })
            .collect::<PyResult<Vec<_>>>()?;
        self.client.events().set_enabled(&parsed);
        Ok(())
    }

    /// Waits up to `timeout` seconds for events; resolves to a list of event dicts.
    #[pyo3(signature = (max=256, timeout=1.0))]
    fn next_events<'py>(&self, py: Python<'py>, max: usize, timeout: f64) -> PyResult<Bound<'py, PyAny>> {
        let client = self.client()?;
        let timeout = seconds(Some(timeout), "timeout")?.unwrap_or(Duration::from_secs(1));
        future_into_py(py, async move {
            let events = client.events().next_batch(max, timeout).await;
            convert(Ok(events), |py, events| {
                let list = PyList::empty(py);
                for event in &events {
                    list.append(event_to_py(py, event)?)?;
                }
                list.into_py_any(py)
            })
        })
    }

    /// Returns buffered events without waiting.
    #[pyo3(signature = (max=1024))]
    fn drain_events<'py>(&self, py: Python<'py>, max: usize) -> PyResult<Bound<'py, PyList>> {
        let list = PyList::empty(py);
        if std::process::id() != self.pid {
            return Ok(list); // the parent's events
        }
        for event in self.client.events().drain(max) {
            list.append(event_to_py(py, &event)?)?;
        }
        Ok(list)
    }

    /// Makes a pending `next_events` call (or the next one) return right away.
    fn wake_events(&self) {
        self.client.events().wake();
    }

    /// Number of events dropped because the buffer was full since the last call.
    fn take_dropped_events(&self) -> u64 {
        self.client.events().take_dropped()
    }

    /// Client metrics snapshot.
    fn metrics(&self) -> PyResult<std::collections::BTreeMap<&'static str, i64>> {
        Ok(self.client()?.metrics().snapshot())
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(Repr::new(py, "CoreClient")
            .field("backend", self.backend())?
            .field("region", self.client.region())?
            .finish())
    }
}
