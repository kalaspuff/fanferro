//! Values created on first use, in cells that survive `fork()`.
//!
//! PyO3's `PyOnceLock` (and its `intern!`) marks a cell as being initialized and detaches from the
//! interpreter meanwhile. If another thread forks right then, the child inherits a cell that a
//! thread it does not have is initializing, and waits for it forever.

use std::sync::OnceLock;

use pyo3::prelude::*;
use pyo3::types::PyString;

/// A value created on first use. Threads that race to create it may each create one, and all get
/// the first one stored: nothing is locked while the value is created, and storing it neither runs
/// Python nor detaches, so `fork()` (which needs the GIL, or stops every attached thread) cannot
/// happen in the middle.
pub struct Once<T>(OnceLock<T>);

impl<T> Once<T> {
    pub const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// The value, created with `create` unless there is one. The caller is attached to the
    /// interpreter, which `_py` shows.
    pub fn get_or_try_init<E>(&self, _py: Python<'_>, create: impl FnOnce() -> Result<T, E>) -> Result<&T, E> {
        if let Some(value) = self.0.get() {
            return Ok(value);
        }
        let created = create()?;
        // One that lost the race is dropped here, after the cell let go of its lock.
        drop(self.0.set(created));
        Ok(self.0.get().expect("the value was stored"))
    }

    pub fn get_or_init(&self, py: Python<'_>, create: impl FnOnce() -> T) -> &T {
        match self.get_or_try_init(py, || Ok::<_, std::convert::Infallible>(create())) {
            Ok(value) => value,
            Err(never) => match never {},
        }
    }
}

/// An interned Python string, created once per place that uses it (`pyo3::intern!` with [`Once`]).
macro_rules! interned {
    ($py:expr, $text:literal) => {{
        static TEXT: $crate::once::Once<pyo3::Py<pyo3::types::PyString>> = $crate::once::Once::new();
        $crate::once::intern(&TEXT, $py, $text)
    }};
}
pub(crate) use interned;

/// What [`interned!`] expands to.
pub fn intern<'a, 'py>(cell: &'a Once<Py<PyString>>, py: Python<'py>, text: &str) -> &'a Bound<'py, PyString> {
    cell.get_or_init(py, || PyString::intern(py, text).unbind()).bind(py)
}
