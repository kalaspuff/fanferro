//! `ConsumerEngine` and `Delivery` bindings.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use fanferro_core::consumer::records::SqsEventRecord;
use fanferro_core::consumer::{ConsumerEngine, Delivery, ReceiveFailure, Unwrapped};
use fanferro_core::types::reserved;
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use tokio::time::Instant;

use crate::client::pointer_to_py;
use crate::convert::{Repr, StringMap, attributes_to_py, message_time_to_py, seconds, time_to_py};
use crate::errors::{EnvelopeError, ShutdownError, ValidationError, to_py_err, to_py_err_with};
use crate::runtime::{Convert, future_into_py, handle, pending_future};
use crate::types::{PyAttributeValue, PyPayload, wire_to_py};

/// Receives messages from one queue.
#[pyclass(name = "ConsumerEngine", module = "fanferro._core", frozen)]
pub struct PyConsumerEngine {
    engine: ConsumerEngine,
    pid: u32,
}

impl PyConsumerEngine {
    pub fn new(engine: ConsumerEngine, pid: u32) -> Self {
        Self { engine, pid }
    }

    fn engine(&self) -> PyResult<ConsumerEngine> {
        if std::process::id() != self.pid {
            return Err(ShutdownError::new_err(
                "this consumer was created before fork(); create a new one in the child process",
            ));
        }
        Ok(self.engine.clone())
    }
}

fn deliveries_to_py(py: Python<'_>, deliveries: Vec<Delivery>) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    let pid = std::process::id();
    for delivery in deliveries {
        list.append(Py::new(py, PyDelivery { inner: Arc::new(delivery), pid })?)?;
    }
    list.into_py_any(py)
}

#[pymethods]
impl PyConsumerEngine {
    /// Starts receiving.
    fn start(&self) -> PyResult<()> {
        let engine = self.engine()?;
        let runtime = handle()?;
        let _guard = runtime.enter();
        engine.start().map_err(to_py_err)
    }

    /// Waits up to `timeout` seconds for deliveries; resolves to a list of `Delivery`.
    #[pyo3(signature = (max, timeout=1.0))]
    fn next_batch<'py>(&self, py: Python<'py>, max: usize, timeout: f64) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine()?;
        let timeout = seconds(Some(timeout), "timeout")?.unwrap_or(Duration::from_secs(1));
        future_into_py(py, async move {
            let deliveries = engine.next_batch(max, timeout).await;
            Convert(move |py: Python<'_>| deliveries_to_py(py, deliveries))
        })
    }

    /// Leases the records of an SQS event an AWS Lambda event source mapping received
    /// (`event["Records"]`, engines configured with `external` only) and begins to decode them. Returns each
    /// one's message group and an awaitable of its delivery (`None` for an SNS subscription confirmation, which is
    /// handled here), in their order. What is not fetched after `timeout` seconds cannot be fetched for now.
    #[pyo3(signature = (records, timeout=None))]
    fn accept_records<'py>(
        &self,
        py: Python<'py>,
        records: &Bound<'py, PyAny>,
        timeout: Option<f64>,
    ) -> PyResult<Vec<(Option<String>, Bound<'py, PyAny>)>> {
        let engine = self.engine()?;
        let until = seconds(timeout, "timeout")?.and_then(|timeout| Instant::now().checked_add(timeout));
        let records: Vec<SqsEventRecord> = pythonize::depythonize(records)
            .map_err(|err| ValidationError::new_err(format!("invalid SQS event records: {err}")))?;
        let messages = records.into_iter().map(SqsEventRecord::into_received).collect::<Result<Vec<_>, _>>();
        let messages = messages.map_err(|error| to_py_err_with(py, &error))?;
        let pid = std::process::id();
        let accepted = engine.accept_records(messages).map_err(|error| to_py_err_with(py, &error))?;
        accepted
            .into_iter()
            .map(|record| {
                let group = record.message().system.message_group_id.clone();
                let delivery = future_into_py(py, async move {
                    let delivery = record.decode(until).await;
                    Convert(move |py: Python<'_>| {
                        delivery
                            .map(|inner| Py::new(py, PyDelivery { inner: Arc::new(inner), pid }))
                            .transpose()?
                            .into_py_any(py)
                    })
                })?;
                Ok((group, delivery))
            })
            .collect()
    }

    /// Takes the receipt handles of the accepted records settled with a delete since the last
    /// call (acked, dead-lettered, requeued).
    fn take_deleted(&self) -> PyResult<Vec<String>> {
        Ok(self.engine()?.take_deleted())
    }

    /// Waits until settlements running in the background completed (awaitable).
    fn wait_settlements<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine()?;
        future_into_py(py, async move {
            engine.wait_settlements().await;
            fanferro_core::Result::Ok(())
        })
    }

    /// Returns buffered deliveries without waiting.
    fn drain_buffered<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine()?;
        deliveries_to_py(py, engine.drain_buffered()).map(|list| list.into_bound(py))
    }

    /// Pauses receiving.
    fn pause(&self) -> PyResult<()> {
        self.engine()?.pause();
        Ok(())
    }

    /// Resumes receiving.
    fn resume(&self) -> PyResult<()> {
        self.engine()?.resume();
        Ok(())
    }

    /// Whether receiving is paused.
    #[getter]
    fn paused(&self) -> PyResult<bool> {
        Ok(self.engine()?.is_paused())
    }

    /// `"created"`, `"running"`, `"stopping"` or `"stopped"`.
    #[getter]
    fn state(&self) -> PyResult<&'static str> {
        Ok(self.engine()?.state().as_str())
    }

    /// The queue URL.
    #[getter]
    fn queue_url(&self) -> String {
        self.engine.queue_url().to_string()
    }

    /// Stops receiving (awaitable). `abort=True` also aborts a long poll in flight.
    #[pyo3(signature = (abort=false))]
    fn stop_receiving<'py>(&self, py: Python<'py>, abort: bool) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine()?;
        future_into_py(py, async move {
            engine.stop_receiving(abort).await;
            fanferro_core::Result::Ok(())
        })
    }

    /// From now on, deliveries dropped without a settlement are left to time out instead of
    /// released.
    fn leave_unsettled(&self) -> PyResult<()> {
        self.engine()?.leave_unsettled();
        Ok(())
    }

    /// From now on settlements have the last seconds that a closing engine waits for them (no handler runs any more,
    /// and none will).
    fn begin_grace(&self) -> PyResult<()> {
        self.engine()?.begin_grace();
        Ok(())
    }

    /// Closes the engine (awaitable); releases unsettled messages when requested.
    fn close<'py>(&self, py: Python<'py>, release_unsettled: bool) -> PyResult<Bound<'py, PyAny>> {
        let engine = self.engine()?;
        future_into_py(py, async move {
            engine.close(release_unsettled).await;
            fanferro_core::Result::Ok(())
        })
    }

    /// Statistics snapshot.
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let stats = self.engine()?.stats();
        let dict = PyDict::new(py);
        dict.set_item("state", stats.state.as_str())?;
        dict.set_item("paused", stats.paused)?;
        dict.set_item("leases", stats.leases)?;
        dict.set_item("available_permits", stats.available_permits)?;
        dict.set_item("metrics", stats.metrics)?;
        Ok(dict)
    }

    /// How receiving goes: `last_receive_at`, `receive_gap` (seconds), `consecutive_failures`,
    /// `last_error` (the exception) and `last_error_at`; and fetching payloads: `payload_failures`,
    /// `payload_failing_since`, `last_payload_error` and `last_payload_error_at`, and likewise the certificates of SNS
    /// signatures (`sns_certificate_failures`...; `foreign_certificate_failures`... for those of other regions).
    fn receive_health<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let health = self.engine()?.receive_health();
        let dict = PyDict::new(py);
        dict.set_item("last_receive_at", health.last_receive_at.map(|at| time_to_py(py, at)).transpose()?)?;
        dict.set_item("receive_gap", health.receive_gap.as_secs_f64())?;
        dict.set_item("consecutive_failures", health.consecutive_failures)?;
        let set_error = |name: &str, failure: Option<ReceiveFailure>| {
            let (error, at) = failure.map(|failure| (failure.error, failure.at)).unzip();
            dict.set_item(name, error.map(|error| to_py_err_with(py, &error).into_value(py)))?;
            dict.set_item(format!("{name}_at"), at.map(|at| time_to_py(py, at)).transpose()?)
        };
        set_error("last_error", health.last_error)?;
        for (name, fetches) in [
            ("payload", health.payloads),
            ("sns_certificate", health.sns_certificates),
            ("foreign_certificate", health.foreign_certificates),
        ] {
            dict.set_item(format!("{name}_failures"), fetches.failures)?;
            let since = fetches.failing_since.map(|at| time_to_py(py, at)).transpose()?;
            dict.set_item(format!("{name}_failing_since"), since)?;
            set_error(&format!("last_{name}_error"), fetches.last_error)?;
        }
        Ok(dict)
    }
}

/// A received message and its lease.
#[pyclass(name = "Delivery", module = "fanferro._core", frozen)]
pub struct PyDelivery {
    inner: Arc<Delivery>,
    pid: u32,
}

impl Drop for PyDelivery {
    fn drop(&mut self) {
        if std::process::id() != self.pid {
            // The lease is the parent's, and its lock may be held for good: leak it.
            std::mem::forget(self.inner.clone());
        }
    }
}

impl PyDelivery {
    /// The delivery, to settle it or ask for its lease, unless this process is a child forked after
    /// it was received: the parent holds the lease and settles it.
    fn leased(&self) -> PyResult<&Arc<Delivery>> {
        if std::process::id() != self.pid {
            return Err(ShutdownError::new_err(
                "this message was received before fork(); only the parent process can settle it",
            ));
        }
        Ok(&self.inner)
    }

    /// Starts a settlement in the background (tracked by the engine) and returns an asyncio
    /// future that is resolved with its outcome, batched with other completed settlements.
    fn settle<'py, Settle, Fut>(&self, py: Python<'py>, settle: Settle) -> PyResult<Bound<'py, PyAny>>
    where
        Settle: FnOnce(Arc<Delivery>) -> Fut + Send + 'static,
        Fut: Future<Output = fanferro_core::Result<()>> + Send + 'static,
    {
        let delivery = self.leased()?;
        let (future, pending) = pending_future(py)?;
        delivery.spawn_settlement(settle, move |result| pending.complete(result));
        Ok(future)
    }
}

#[pymethods]
impl PyDelivery {
    /// SQS message id.
    #[getter]
    fn sqs_message_id(&self) -> &str {
        &self.inner.message().message_id
    }

    /// Receipt handle of this receive.
    #[getter]
    fn receipt_handle(&self) -> &str {
        &self.inner.message().receipt_handle
    }

    /// The SQS body exactly as received.
    #[getter]
    fn raw_body(&self) -> &str {
        &self.inner.message().body
    }

    /// The SQS message attributes exactly as received.
    #[getter]
    fn raw_attributes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        attributes_to_py(py, &self.inner.message().attributes)
    }

    /// `ApproximateReceiveCount`.
    #[getter]
    fn receive_count(&self) -> u32 {
        self.inner.message().system.approximate_receive_count
    }

    /// When the message was sent.
    #[getter]
    fn sent_at<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.inner.message().system.sent_timestamp.map(|t| time_to_py(py, t)).transpose()
    }

    /// When the message was first received.
    #[getter]
    fn first_received_at<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.inner.message().system.approximate_first_receive_timestamp.map(|t| time_to_py(py, t)).transpose()
    }

    /// When this delivery was received by the consumer.
    #[getter]
    fn received_at<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        time_to_py(py, self.inner.received_at)
    }

    /// FIFO message group id.
    #[getter]
    fn group_id(&self) -> Option<&str> {
        self.inner.message().system.message_group_id.as_deref()
    }

    /// FIFO deduplication id.
    #[getter]
    fn deduplication_id(&self) -> Option<&str> {
        self.inner.message().system.message_deduplication_id.as_deref()
    }

    /// FIFO sequence number.
    #[getter]
    fn sequence_number(&self) -> Option<&str> {
        self.inner.message().system.sequence_number.as_deref()
    }

    /// Sender principal.
    #[getter]
    fn sender_id(&self) -> Option<&str> {
        self.inner.message().system.sender_id.as_deref()
    }

    /// X-Ray trace header (`AWSTraceHeader`).
    #[getter]
    fn aws_trace_header(&self) -> Option<&str> {
        self.inner.message().system.aws_trace_header.as_deref()
    }

    /// Source queue ARN when SQS moved the message to a dead-letter queue.
    #[getter]
    fn dead_letter_source_arn(&self) -> Option<&str> {
        self.inner.message().system.dead_letter_queue_source_arn.as_deref()
    }

    /// SNS metadata when the message arrived as an SNS notification.
    #[getter]
    fn sns<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(info) = &self.inner.sns else { return Ok(None) };
        let dict = PyDict::new(py);
        dict.set_item("message_id", &info.message_id)?;
        dict.set_item("topic_arn", &info.topic_arn)?;
        dict.set_item("verified", info.verified)?;
        dict.set_item("subject", info.subject.clone())?;
        dict.set_item("timestamp", message_time_to_py(py, info.timestamp)?)?;
        dict.set_item("sequence_number", info.sequence_number.clone())?;
        Ok(Some(dict))
    }

    /// The decoded wire message (`None` if decoding failed).
    #[getter]
    fn wire(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        match &self.inner.decoded {
            Ok(decoded) => wire_to_py(py, decoded.wire.clone()).map(Some),
            Err(_) => Ok(None),
        }
    }

    /// What a handler needs: `(payload, envelope, attributes, visible attributes)`. `payload` and
    /// `envelope` (the position of the envelope that recognised the message) are `None` unless the
    /// engine unwraps envelopes; the visible attributes leave out fanferro's internal ones.
    ///
    /// Raises the decoding error, or the error of the envelope that recognised the message.
    fn parts<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        let decoded = self.inner.decoded.as_ref().map_err(|error| to_py_err_with(py, error))?;
        let (payload, envelope) = match &self.inner.unwrapped {
            Unwrapped::Payload { payload, envelope } => (
                Py::new(py, PyPayload { inner: payload.clone() })?.into_any(),
                envelope.into_pyobject(py)?.into_any().unbind(),
            ),
            Unwrapped::NotAttempted => (py.None(), py.None()),
            Unwrapped::Failed(error) => return Err(to_py_err_with(py, error)),
            Unwrapped::Unrecognised { tried } => {
                // Worded (and raised) as when Python unwraps the message.
                return Err(EnvelopeError::new_err(format!(
                    "no configured envelope recognised the message (tried {})",
                    if tried.is_empty() { "none" } else { tried }
                )));
            }
        };
        let attributes = PyDict::new(py);
        let visible = PyDict::new(py);
        for (name, value) in &decoded.wire.attributes {
            let value = Py::new(py, PyAttributeValue { inner: value.clone() })?;
            if !reserved::is_internal(name) {
                visible.set_item(name, &value)?;
            }
            attributes.set_item(name, value)?;
        }
        PyTuple::new(py, [payload, envelope, attributes.into_any().unbind(), visible.into_any().unbind()])
    }

    /// The decoding error, if decoding failed.
    #[getter]
    fn decode_error(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        match &self.inner.decoded {
            Ok(_) => None,
            Err(error) => Some(to_py_err_with(py, error).into_value(py).into_any()),
        }
    }

    /// Whether the payload, or the certificate of the SNS signature, could not be fetched for a reason that may pass.
    #[getter]
    fn unfetched(&self) -> bool {
        self.inner.unfetched()
    }

    /// Whether it was not even asked for, since the source has been silent.
    #[getter]
    fn unasked(&self) -> bool {
        self.inner.unasked()
    }

    /// Whether SNS wrapped it: a copy sent back to the queue does not name its first SQS id then.
    #[getter]
    fn is_wrapped(&self) -> bool {
        self.inner.lease.is_wrapped()
    }

    /// The claim-check pointer when the payload was offloaded.
    #[getter]
    fn pointer<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        match &self.inner.decoded {
            Ok(decoded) => decoded.pointer.as_ref().map(|pointer| pointer_to_py(py, pointer)).transpose(),
            Err(_) => Ok(None),
        }
    }

    /// Lease state: buffered, active, settling, lost, expired or settled.
    #[getter]
    fn lease_status(&self) -> PyResult<&'static str> {
        Ok(self.leased()?.lease.status().as_str())
    }

    /// Whether settlement has happened (or started).
    #[getter]
    fn settled(&self) -> PyResult<bool> {
        Ok(self.leased()?.lease.is_settled())
    }

    /// Seconds until the message becomes visible to other consumers.
    #[getter]
    fn remaining_visibility(&self) -> PyResult<f64> {
        Ok(self.leased()?.lease.remaining_visibility().as_secs_f64())
    }

    /// Marks the message as being processed.
    fn mark_active(&self) -> PyResult<()> {
        self.leased()?.lease.mark_active();
        Ok(())
    }

    /// Notes that a handler (or a FIFO message group) waits for the next settlement;
    /// `waiting_handlers`: how many settlements are awaited when everything that could settle
    /// waits (the batch is then sent once it holds all of them).
    #[pyo3(signature = (waiting_handlers=None))]
    fn mark_awaited(&self, waiting_handlers: Option<usize>) -> PyResult<()> {
        self.leased()?.lease.mark_awaited(waiting_handlers);
        Ok(())
    }

    /// Stops protecting the message without settling it: heartbeats stop and it becomes visible
    /// again when its visibility timeout runs out (it can still be settled until then).
    fn leave(&self) -> PyResult<()> {
        self.leased()?.lease.leave();
        Ok(())
    }

    /// Deletes the message in the background (not awaitable; the engine tracks the delete and
    /// reports failures as events and metrics).
    fn ack_in_background(&self) -> PyResult<()> {
        self.leased()?.ack_in_background().map_err(to_py_err)
    }

    /// Deletes the message (awaitable).
    fn ack<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let delivery = self.leased()?;
        let (future, pending) = pending_future(py)?;
        delivery.spawn_ack(move |result| pending.complete(result));
        Ok(future)
    }

    /// Makes the message visible again after `delay` seconds (awaitable).
    fn nack<'py>(&self, py: Python<'py>, delay: f64) -> PyResult<Bound<'py, PyAny>> {
        let delay = seconds(Some(delay), "delay")?.unwrap_or_default();
        self.settle(py, move |delivery| async move { delivery.lease.nack(delay).await })
    }

    /// Makes the message visible again immediately (awaitable).
    fn release<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.settle(py, |delivery| async move { delivery.lease.release().await })
    }

    /// Sets the visibility timeout to `timeout` seconds from now (awaitable).
    fn extend<'py>(&self, py: Python<'py>, timeout: f64) -> PyResult<Bound<'py, PyAny>> {
        let timeout = seconds(Some(timeout), "timeout")?.unwrap_or_default();
        self.settle(py, move |delivery| async move { delivery.lease.extend(timeout).await })
    }

    /// Forwards the message to the dead-letter queue, then deletes it (awaitable). A `patient` one is tried again
    /// for two minutes while the queue is out.
    #[pyo3(signature = (reason, details=None, *, patient=true))]
    fn dead_letter<'py>(
        &self,
        py: Python<'py>,
        reason: String,
        details: Option<StringMap>,
        patient: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let StringMap(details) = details.unwrap_or_default();
        self.settle(py, move |delivery| async move {
            if patient {
                delivery.lease.dead_letter(&reason, &details).await
            } else {
                delivery.lease.dead_letter_at_once(&reason, &details).await
            }
        })
    }

    /// Re-enqueues a copy with `fanferro.attempt=attempt`, then deletes the original (awaitable). When SQS refuses
    /// the copy for its size, the message itself becomes visible after `otherwise` seconds (default: `delay`), see
    /// `copy_refused`.
    #[pyo3(signature = (attempt, delay=None, *, otherwise=None))]
    fn requeue<'py>(
        &self,
        py: Python<'py>,
        attempt: u32,
        delay: Option<f64>,
        otherwise: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let (delay, otherwise) = (seconds(delay, "delay")?, seconds(otherwise, "otherwise")?);
        self.settle(py, move |delivery| async move { delivery.lease.requeue(delay, attempt, otherwise).await })
    }

    /// Whether `requeue` made the message itself visible again, as SQS refused its copy for its size.
    #[getter]
    fn copy_refused(&self) -> PyResult<bool> {
        Ok(self.leased()?.lease.copy_refused())
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let message = self.inner.message();
        Ok(Repr::new(py, "Delivery")
            .field("sqs_message_id", message.message_id.as_str())?
            .field("receive_count", message.system.approximate_receive_count)?
            .field("lease_status", self.lease_status().unwrap_or("received before fork()"))?
            .finish())
    }
}
