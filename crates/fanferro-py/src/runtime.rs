//! The Tokio runtime behind every awaitable returned by `fanferro._core`, and the bridge that
//! hands the outcomes of Rust futures to asyncio.
//!
//! The runtime is created lazily and is fork-aware: a process forked from a parent that
//! already started the runtime gets a fresh runtime (the parent's threads do not exist in
//! the child; the inherited runtime is leaked instead of dropped, because dropping it
//! would wait for threads that are gone). Clients created before a fork refuse to work in
//! the child (see `CoreClient::check_process`).
//!
//! The runtime is shut down by an `atexit` hook ([`shutdown`]), before the interpreter
//! starts finalizing: a thread that attaches to the interpreter while it finalizes is killed by
//! CPython 3.12 (`pthread_exit`), which crashes the process.
//!
//! # The bridge
//!
//! An awaitable is a [`RustFuture`](RUST_FUTURE) (an `asyncio.Future` whose `cancel()` also
//! aborts the Rust work) driven by one Tokio task. Outcomes are converted into Python objects on
//! the event loop's thread, in batches: a completed task queues its outcome on the
//! [`LoopBridge`] of the future's event loop, and the first outcome of a batch wakes the loop.
//!
//! * On Unix the loop watches one end of a socket pair (`loop.add_reader`), and a Tokio thread
//!   wakes it by writing a byte to the other end: runtime threads never attach to the
//!   interpreter, so they never wait for the GIL and never compete with the event loop for it (nor
//!   hold up a garbage collection, which stops every attached thread, where there is no GIL).
//! * Elsewhere (the proactor event loop on Windows, loops without `add_reader`), a blocking task
//!   attaches once per batch and schedules the batch with `loop.call_soon_threadsafe`.
//!
//! Either way the loop then resolves every future of the batch in one callback.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::FutureExt as _;
use parking_lot::Mutex;
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyMapping, PySequence, PyType};
use tokio::runtime::{Builder, Handle, Runtime};

use crate::errors::{FanferroError, ShutdownError, to_py_err_with};
use crate::once::{Once, interned};

/// The runtime of this process. One lock for every change: [`handle`] and [`shutdown`] run on any
/// threads, and a runtime started behind the back of `shutdown` would outlive the interpreter.
static RUNTIME: Mutex<State> = Mutex::new(State::Idle);
/// Whether `RUNTIME` is `ShutDown`, readable without its lock.
static SHUT_DOWN: AtomicBool = AtomicBool::new(false);

enum State {
    /// Not started yet.
    Idle,
    /// Started by the process `pid` (a child forked since then has a copy without its threads).
    Running { pid: u32, runtime: Runtime },
    /// After [`shutdown`]: for good.
    ShutDown,
}

/// How long [`shutdown`] waits for running tasks (they stop at their next await point).
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

fn worker_threads() -> usize {
    std::env::var("FANFERRO_WORKER_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|threads| *threads > 0)
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 4)))
}

/// A handle to the current process's runtime (created on first use); `ShutdownError` after
/// [`shutdown`].
///
/// Threads attached to the interpreter wait for the lock while attached: whoever holds it never
/// needs the interpreter.
pub fn handle() -> PyResult<Handle> {
    let pid = std::process::id();
    let mut state = RUNTIME.lock();
    match &*state {
        State::Running { pid: owner, runtime } if *owner == pid => return Ok(runtime.handle().clone()),
        State::ShutDown => {
            drop(state);
            return Err(shut_down_error());
        }
        State::Idle | State::Running { .. } => {}
    }
    let runtime = Builder::new_multi_thread()
        .enable_all()
        .worker_threads(worker_threads())
        .thread_name("fanferro-worker")
        .build()
        .expect("failed to start the fanferro Tokio runtime");
    let handle = runtime.handle().clone();
    // Inherited from the parent across fork(): its worker threads do not exist here.
    std::mem::forget(std::mem::replace(&mut *state, State::Running { pid, runtime }));
    Ok(handle)
}

/// Whether [`shutdown`] has run (the interpreter is exiting).
pub fn is_shut_down() -> bool {
    SHUT_DOWN.load(Ordering::Acquire)
}

fn shut_down_error() -> PyErr {
    ShutdownError::new_err("fanferro is shut down: the Python interpreter is exiting")
}

/// Stops the runtime: running tasks are dropped at their next await point and queued work
/// is discarded. Waits (detached from the interpreter, so that blocking tasks can attach to it and
/// finish) up to [`SHUTDOWN_TIMEOUT`]. Registered with `atexit` on import.
pub fn shutdown(py: Python<'_>) {
    let state = {
        let mut state = RUNTIME.lock();
        SHUT_DOWN.store(true, Ordering::Release);
        std::mem::replace(&mut *state, State::ShutDown)
    };
    match state {
        State::Running { pid, runtime } if pid == std::process::id() => {
            py.detach(|| runtime.shutdown_timeout(SHUTDOWN_TIMEOUT));
        }
        inherited => std::mem::forget(inherited),
    }
}

/// Forgets the runtime and the event loop bridges inherited from a parent process (called after
/// `fork()`).
pub fn reset_after_fork() {
    let pid = std::process::id();
    let mut state = RUNTIME.lock();
    if matches!(&*state, State::Running { pid: owner, .. } if *owner != pid) {
        std::mem::forget(std::mem::replace(&mut *state, State::Idle));
    }
    drop(state);
    // The parent's bridges belong to its event loops and its runtime threads. (`LOOPS` itself is
    // only locked by threads attached to the interpreter, which never detach while they hold it, so
    // no other thread held it at fork(): the forking thread had the GIL, or, without one, CPython
    // had stopped every other attached thread first.)
    let inherited: Vec<Registered> = LOOPS.lock().drain(..).collect();
    for registered in inherited {
        registered.abandon();
    }
}

/// What a Rust future hands to its awaitable: converted into a Python object on the event loop's
/// thread, while it is attached to the interpreter anyway.
pub trait IntoPyResult: Send + 'static {
    /// The awaitable's result (or exception).
    fn into_py_result(self, py: Python<'_>) -> PyResult<Py<PyAny>>;
}

impl<T> IntoPyResult for fanferro_core::Result<T>
where
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    fn into_py_result(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self {
            Ok(value) => value.into_py_any(py),
            Err(error) => Err(to_py_err_with(py, &error)),
        }
    }
}

/// A custom conversion of a future's output (runs on the event loop's thread).
pub struct Convert<F>(pub F);

impl<F> IntoPyResult for Convert<F>
where
    F: FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send + 'static,
{
    fn into_py_result(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        (self.0)(py)
    }
}

/// Converts a successful outcome with `convert`; errors become fanferro exceptions.
pub fn convert<T, F>(result: fanferro_core::Result<T>, convert: F) -> impl IntoPyResult
where
    T: Send + 'static,
    F: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    Convert(move |py: Python<'_>| match result {
        Ok(value) => convert(py, value),
        Err(error) => Err(to_py_err_with(py, &error)),
    })
}

/// Converts a Rust future into an asyncio awaitable of the running event loop.
///
/// Cancelling the awaitable aborts the Rust future at its next await point.
pub fn future_into_py<F>(py: Python<'_>, fut: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future + Send + 'static,
    F::Output: IntoPyResult,
{
    if is_shut_down() {
        return Err(shut_down_error());
    }
    let bridge = LoopBridge::running(py)?;
    let future = rust_future_type(py)?.call0()?;
    let target = future.clone().unbind();
    let task = handle()?.spawn(async move {
        let outcome: Outcome = match AssertUnwindSafe(fut).catch_unwind().await {
            Ok(output) => Box::new(move |py| output.into_py_result(py)),
            Err(panic) => {
                let message = panic_message(panic.as_ref());
                Box::new(move |_| Err(FanferroError::new_err(format!("rust future panicked: {message}"))))
            }
        };
        bridge.complete(Completion { future: target, outcome });
    });
    future.setattr(interned!(py, "_fanferro_abort"), Abort(task.abort_handle()))?;
    Ok(future)
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else {
        "unknown error".to_string()
    }
}

/// An awaitable of the running event loop whose outcome is delivered later through
/// [`PendingFuture::complete`] (used for settlements, whose work runs on its own: cancelling the
/// awaitable does not stop it).
pub fn pending_future(py: Python<'_>) -> PyResult<(Bound<'_, PyAny>, PendingFuture)> {
    if is_shut_down() {
        return Err(shut_down_error());
    }
    let bridge = LoopBridge::running(py)?;
    let future = rust_future_type(py)?.call0()?;
    let pending = PendingFuture { bridge, future: future.clone().unbind() };
    Ok((future, pending))
}

/// A future created by [`pending_future`], waiting for its outcome.
pub struct PendingFuture {
    bridge: Arc<LoopBridge>,
    future: Py<PyAny>,
}

impl PendingFuture {
    /// Resolves the future (soon, together with other outcomes of its event loop).
    pub fn complete(self, result: fanferro_core::Result<()>) {
        let Self { bridge, future } = self;
        bridge.complete(Completion { future, outcome: Box::new(move |py| result.into_py_result(py)) });
    }
}

/// Python source of `RustFuture`: an `asyncio.Future` whose `cancel()` also aborts the Rust work
/// (instead of a done callback per awaitable, which would cost an extra loop callback each).
const RUST_FUTURE: &std::ffi::CStr = c"
import asyncio


class RustFuture(asyncio.Future):
    __slots__ = ('_fanferro_abort',)

    def cancel(self, msg=None):
        if not super().cancel(msg):
            return False
        abort = getattr(self, '_fanferro_abort', None)
        self._fanferro_abort = None
        if abort is not None:
            abort()
        return True
";

fn rust_future_type(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    static TYPE: Once<Py<PyAny>> = Once::new();
    TYPE.get_or_try_init(py, || {
        let globals = PyDict::new(py);
        globals.set_item("__name__", "fanferro._core")?;
        py.run(RUST_FUTURE, Some(&globals), None)?;
        globals
            .get_item("RustFuture")?
            .map(Bound::unbind)
            .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("RustFuture was not defined"))
    })
    .map(|class| class.bind(py))
}

/// Creates what PyO3 would create on first use in cells of its own, which do not survive a `fork()`
/// at that moment (see `once.rs`): the classes the module does not export, the abstract base classes
/// arguments are checked against, the name pythonize looks up, what collecting an iterator asks its
/// size with, the names of types in error messages, what running Python source looks up (for
/// `RustFuture`), what refusing an argument looks up, and what raising an exception waits for. Called
/// on import, which other threads wait for, once `module` has its functions.
pub fn prepare(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    rust_future_type(py)?;
    py.get_type::<Abort>();
    py.get_type::<Drain>();
    let nothing = py.None().into_bound(py);
    let _ = nothing.cast::<PyMapping>();
    let _ = nothing.cast::<PySequence>();
    pythonize::depythonize::<std::collections::BTreeMap<String, String>>(PyDict::new(py).as_any())?;
    let _ = PyList::empty(py).try_iter()?.size_hint();
    let _ = (nothing.get_type().name(), nothing.get_type().qualname());
    // What is not a `bool` may be one of NumPy's: PyO3 looks at the module of its type, and then for
    // `__bool__`.
    let _ = nothing.extract::<bool>();
    let numpy_like = PyDict::new(py);
    numpy_like.set_item("__module__", "numpy")?;
    let _ = py.get_type::<PyType>().call1(("bool", (), numpy_like))?.call0()?.extract::<bool>();
    let _ = module.getattr("is_sqs_safe_text")?.call1((nothing,)); // refused
    Ok(())
}

fn get_running_loop(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    static GET_RUNNING_LOOP: Once<Py<PyAny>> = Once::new();
    GET_RUNNING_LOOP
        .get_or_try_init(py, || py.import("asyncio")?.getattr("get_running_loop").map(Bound::unbind))?
        .bind(py)
        .call0()
}

/// Aborts the Tokio task behind a `RustFuture` (called by its `cancel()`).
#[pyclass(frozen)]
struct Abort(tokio::task::AbortHandle);

#[pymethods]
impl Abort {
    fn __call__(&self) {
        self.0.abort();
    }
}

type Outcome = Box<dyn FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send>;

/// A finished future's outcome, waiting to be handed to its awaitable.
struct Completion {
    future: Py<PyAny>,
    outcome: Outcome,
}

impl Completion {
    /// Resolves the future. Python code runs while it does (the loop's `call_soon`), so a signal
    /// handler may too: what it raises is the caller's to pass on.
    fn resolve(self, py: Python<'_>) -> PyResult<()> {
        let Self { future, outcome } = self;
        let future = future.into_bound(py);
        // Cancelled awaitables take no outcome.
        if future.call_method0(interned!(py, "done"))?.is_truthy()? {
            return Ok(());
        }
        match outcome(py) {
            Ok(value) => future.call_method1(interned!(py, "set_result"), (value,))?,
            Err(error) => future.call_method1(interned!(py, "set_exception"), (error.into_value(py),))?,
        };
        Ok(())
    }
}

/// Whether `error` is an `Exception`, unlike `KeyboardInterrupt` and `SystemExit`.
fn is_exception(py: Python<'_>, error: &PyErr) -> bool {
    error.is_instance_of::<PyException>(py)
}

/// Whether a signal handler raised `error` while `call` ran, rather than `call` itself: trying again
/// tells an `Exception` of a handler from one that `call` always raises.
fn came_from_signal_handler<T>(py: Python<'_>, error: &PyErr, call: impl Fn() -> PyResult<T>) -> bool {
    !is_exception(py, error) || call().is_ok()
}

/// How a [`LoopBridge`] wakes its event loop.
enum Wake {
    /// The loop watches `reader` (`loop.add_reader`); writing a byte to `writer` wakes it.
    #[cfg(unix)]
    Socket { reader: std::os::unix::net::UnixStream, writer: std::os::unix::net::UnixStream },
    /// A blocking task schedules the batch with `loop.call_soon_threadsafe`.
    Threadsafe { event_loop: Py<PyAny> },
}

/// Hands outcomes of Rust futures to one event loop, in batches.
struct LoopBridge {
    pending: Mutex<Vec<Completion>>,
    /// Whether the loop has been woken for the pending outcomes (only the first outcome of a batch
    /// wakes it).
    signaled: AtomicBool,
    /// The loop is closed (or belongs to a parent process): outcomes are dropped.
    closed: AtomicBool,
    wake: Wake,
}

/// An event loop that awaitables were created on, and its bridge.
struct Registered {
    pid: u32,
    event_loop: Py<PyAny>,
    bridge: Arc<LoopBridge>,
}

impl Registered {
    /// Closes a bridge inherited from the parent process, without its lock: a runtime thread of
    /// the parent may have held it at fork() (it queues finished futures there), and that thread
    /// does not exist here to release it. The bridge is leaked: its queue may be in any state.
    fn abandon(self) {
        self.bridge.closed.store(true, Ordering::Release);
        std::mem::forget(self);
    }
}

/// Bridges by event loop. Entries keep their loop alive, so a loop's address identifies its
/// entry; entries of closed loops are dropped when the next loop registers.
static LOOPS: Mutex<Vec<Registered>> = Mutex::new(Vec::new());

impl LoopBridge {
    fn new(wake: Wake) -> Self {
        Self { pending: Mutex::new(Vec::new()), signaled: AtomicBool::new(false), closed: AtomicBool::new(false), wake }
    }

    /// The bridge of the running event loop (registered on the loop's first awaitable).
    fn running(py: Python<'_>) -> PyResult<Arc<Self>> {
        let event_loop = get_running_loop(py)?;
        let pid = std::process::id();
        if let Some(registered) =
            LOOPS.lock().iter().find(|registered| registered.pid == pid && registered.event_loop.is(&event_loop))
        {
            return Ok(registered.bridge.clone());
        }
        Self::register(py, &event_loop, pid)
    }

    fn register(py: Python<'_>, event_loop: &Bound<'_, PyAny>, pid: u32) -> PyResult<Arc<Self>> {
        // Python is called without holding `LOOPS`: this thread could otherwise wait for the GIL, or
        // stop for a garbage collection, while another waits for the lock, attached to the interpreter
        // (which keeps the GIL from this thread, and the collection from starting).
        let known: Vec<Py<PyAny>> = LOOPS.lock().iter().map(|registered| registered.event_loop.clone_ref(py)).collect();
        let mut closed: Vec<Py<PyAny>> = Vec::new();
        for known in known {
            let is_closed = || known.bind(py).call_method0(interned!(py, "is_closed"))?.is_truthy();
            match is_closed() {
                Ok(true) => closed.push(known),
                Ok(false) => {}
                Err(error) if came_from_signal_handler(py, &error, is_closed) => return Err(error),
                // The loop does not say: it counts as open, since dropping the bridge of another
                // thread's loop would leave its awaitables waiting.
                Err(_) => {}
            }
        }
        let bridge = Self::connect(py, event_loop)?;
        let (bridge, removed) = {
            let mut loops = LOOPS.lock();
            let (keep, removed): (Vec<Registered>, Vec<Registered>) =
                loops.drain(..).partition(|registered: &Registered| {
                    registered.pid == pid && !closed.iter().any(|closed| registered.event_loop.is(closed))
                });
            *loops = keep;
            // A signal handler that ran above may have created an awaitable, and with it a bridge.
            let known = loops.iter().find(|registered| registered.event_loop.is(event_loop));
            let bridge = if let Some(registered) = known {
                registered.bridge.clone()
            } else {
                loops.push(Registered { pid, event_loop: event_loop.clone().unbind(), bridge: bridge.clone() });
                bridge
            };
            (bridge, removed)
        };
        for registered in removed {
            if registered.pid == pid {
                registered.bridge.close();
            } else {
                registered.abandon();
            }
        }
        Ok(bridge)
    }

    /// Creates the bridge of `event_loop`: a socket the loop watches where possible, otherwise
    /// `call_soon_threadsafe`.
    fn connect(py: Python<'_>, event_loop: &Bound<'_, PyAny>) -> PyResult<Arc<Self>> {
        #[cfg(unix)]
        if let Some(bridge) = Self::connect_socket(py, event_loop)? {
            return Ok(bridge);
        }
        #[cfg(not(unix))]
        let _ = py;
        Ok(Arc::new(Self::new(Wake::Threadsafe { event_loop: event_loop.clone().unbind() })))
    }

    #[cfg(unix)]
    fn connect_socket(py: Python<'_>, event_loop: &Bound<'_, PyAny>) -> PyResult<Option<Arc<Self>>> {
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;

        let pair = || -> std::io::Result<(UnixStream, UnixStream)> {
            let (reader, writer) = UnixStream::pair()?;
            reader.set_nonblocking(true)?;
            writer.set_nonblocking(true)?;
            Ok((reader, writer))
        };
        let Ok((reader, writer)) = pair() else { return Ok(None) };
        let fd = reader.as_raw_fd();
        let bridge = Arc::new(Self::new(Wake::Socket { reader, writer }));
        let drain = Py::new(py, Drain { bridge: bridge.clone() })?;
        let add_reader = || event_loop.call_method1(interned!(py, "add_reader"), (fd, &drain));
        match add_reader() {
            Ok(_) => Ok(Some(bridge)),
            Err(error) if came_from_signal_handler(py, &error, add_reader) => {
                // The loop may watch the socket already, for a bridge nobody will use.
                let _ = event_loop.call_method1(interned!(py, "remove_reader"), (fd,));
                Err(error)
            }
            // Not every loop supports file descriptors (e.g. the proactor event loop on Windows).
            Err(_) => Ok(None),
        }
    }

    /// Queues the outcome of a finished future and wakes the loop for the first one of a batch.
    fn complete(self: &Arc<Self>, completion: Completion) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        self.pending.lock().push(completion);
        if !self.signaled.swap(true, Ordering::SeqCst) {
            self.wake();
        }
    }

    fn wake(self: &Arc<Self>) {
        match &self.wake {
            #[cfg(unix)]
            Wake::Socket { writer, .. } => {
                // Non-blocking: a full socket holds wake-ups enough; a closed one has no loop left.
                let _ = std::io::Write::write(&mut &*writer, &[1]);
            }
            Wake::Threadsafe { .. } => {
                let bridge = self.clone();
                // Outcomes mostly come from tasks: a runtime thread that held the lock of `RUNTIME`
                // at fork() would leave it locked in the child for good.
                match Handle::try_current().or_else(|_| handle()) {
                    Ok(runtime) => drop(runtime.spawn_blocking(move || bridge.schedule())),
                    Err(_) => self.leak(),
                }
            }
        }
    }

    /// Leaks the pending futures: the interpreter is exiting, and nothing may touch Python any more.
    fn leak(&self) {
        std::mem::forget(std::mem::take(&mut *self.pending.lock()));
    }

    /// Schedules [`LoopBridge::drain`] on the loop (fallback mode, on a blocking thread).
    fn schedule(self: Arc<Self>) {
        if is_shut_down() {
            self.leak();
            return;
        }
        Python::attach(|py| {
            let event_loop = match &self.wake {
                Wake::Threadsafe { event_loop } => event_loop.bind(py),
                #[cfg(unix)]
                Wake::Socket { .. } => return,
            };
            let scheduled = Py::new(py, Drain { bridge: self.clone() })
                .and_then(|drain| event_loop.call_method1(interned!(py, "call_soon_threadsafe"), (drain,)));
            if scheduled.is_err() {
                // The loop is closed: nobody waits for these futures any more.
                self.close();
            }
        });
    }

    /// Resolves every pending future (on the loop's thread), and then raises the first exception a
    /// signal handler raised meanwhile, for the loop to handle as if one of its own callbacks had run:
    /// `KeyboardInterrupt` and `SystemExit` end `run_until_complete()`.
    fn drain(&self, py: Python<'_>) -> PyResult<()> {
        if self.closed.load(Ordering::Acquire) {
            // Nothing to resolve; for a bridge inherited across fork(), the queue and the socket
            // still belong to the parent (and the queue's lock may never be released here).
            return Ok(());
        }
        #[cfg(unix)]
        if let Wake::Socket { reader, .. } = &self.wake {
            // Consume the wake-ups before taking the batch: an outcome queued after this point
            // wakes the loop again (`signaled` is reset first).
            let mut buffer = [0u8; 64];
            while matches!(std::io::Read::read(&mut &*reader, &mut buffer), Ok(read) if read > 0) {}
        }
        self.signaled.store(false, Ordering::SeqCst);
        let batch = std::mem::take(&mut *self.pending.lock());
        let mut raised: Option<PyErr> = None;
        for completion in batch {
            let Err(error) = completion.resolve(py) else { continue };
            // One of them can be raised: rather `SystemExit` or `KeyboardInterrupt` than an ordinary
            // exception, which the loop only logs.
            raised = Some(match raised {
                Some(first) if is_exception(py, &first) && !is_exception(py, &error) => {
                    first.write_unraisable(py, None);
                    error
                }
                Some(first) => {
                    error.write_unraisable(py, None);
                    first
                }
                None => error,
            });
        }
        raised.map_or(Ok(()), Err)
    }

    /// Drops pending and future outcomes (the loop is closed).
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        // Released after the lock: dropping Python objects can run arbitrary code.
        let pending = std::mem::take(&mut *self.pending.lock());
        drop(pending);
    }
}

/// Resolves the pending futures of a [`LoopBridge`] (called by the event loop).
#[pyclass(frozen)]
struct Drain {
    bridge: Arc<LoopBridge>,
}

#[pymethods]
impl Drain {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        self.bridge.drain(py)
    }
}
