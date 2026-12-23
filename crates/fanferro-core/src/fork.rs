//! Keeps `fork()` from copying a lock of aws-lc's random generator while a thread holds it.
//!
//! aws-lc looks for a fork at every draw, under a read lock, and the first draw of a forked child
//! takes the same lock to write. If a thread of the parent was drawing at the moment of the fork, the
//! child waits for a thread it does not have, forever. Generating an RSA key draws thousands of
//! times. So what fanferro itself draws goes through [`drawing`], and the binding wraps `fork()` in
//! [`before`] and [`after`]. Out of reach are the draws of TLS handshakes (rustls), a few per
//! connection, and the lock aws-lc takes for an instant when a thread that has drawn ends.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// How long either side waits for the other before it goes ahead: rather the small risk of a child
/// that hangs than a parent that does.
const PATIENCE: Duration = Duration::from_secs(2);
const PAUSE: Duration = Duration::from_micros(50);

static GATE: Gate = Gate::new();

/// Runs `draw`, which draws random bytes from aws-lc, while no thread forks. Not reentrant, and no
/// place to take a lock that threads take elsewhere: a child would find it taken.
pub(crate) fn drawing<T>(draw: impl FnOnce() -> T) -> T {
    GATE.drawing(draw)
}

/// To call before `fork()`: waits until no thread draws, and keeps others from starting to.
pub fn before() {
    GATE.before();
}

/// To call after `fork()`, in the parent and in the child.
pub fn after(in_child: bool) {
    GATE.after(in_child);
}

struct Gate {
    /// How many threads draw.
    drawing: AtomicUsize,
    /// How many threads are about to fork.
    forking: AtomicUsize,
}

impl Gate {
    const fn new() -> Self {
        Self { drawing: AtomicUsize::new(0), forking: AtomicUsize::new(0) }
    }

    fn drawing<T>(&self, draw: impl FnOnce() -> T) -> T {
        struct Drawing<'a>(&'a AtomicUsize);
        impl Drop for Drawing<'_> {
            fn drop(&mut self) {
                leave(self.0);
            }
        }

        let end = Instant::now() + PATIENCE;
        let _drawing = loop {
            // Announced before looking, as `before` does: one of the two sees the other.
            self.drawing.fetch_add(1, Ordering::SeqCst);
            let drawing = Drawing(&self.drawing);
            if self.forking.load(Ordering::SeqCst) == 0 || Instant::now() >= end {
                break drawing;
            }
            drop(drawing);
            std::thread::sleep(PAUSE);
        };
        draw()
    }

    fn before(&self) {
        self.forking.fetch_add(1, Ordering::SeqCst);
        let end = Instant::now() + PATIENCE;
        while self.drawing.load(Ordering::SeqCst) > 0 && Instant::now() < end {
            std::thread::sleep(PAUSE);
        }
    }

    fn after(&self, in_child: bool) {
        if in_child {
            // Only the thread that forked is here: neither the others that draw nor those that fork.
            self.drawing.store(0, Ordering::SeqCst);
            self.forking.store(0, Ordering::SeqCst);
        } else {
            leave(&self.forking);
        }
    }
}

/// One thread fewer. Never below zero: a child starts to count from zero, even if the thread that
/// forked was counted.
fn leave(threads: &AtomicUsize) {
    let _ = threads.try_update(Ordering::SeqCst, Ordering::SeqCst, |count| count.checked_sub(1));
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::channel;
    use std::thread;

    use super::*;

    fn counts(gate: &Gate) -> (usize, usize) {
        (gate.drawing.load(Ordering::SeqCst), gate.forking.load(Ordering::SeqCst))
    }

    #[test]
    fn a_fork_waits_for_draws_and_draws_wait_for_a_fork() {
        let gate = &Gate::new();
        thread::scope(|scope| {
            let (started, has_started) = channel();
            let (finish, may_finish) = channel::<()>();
            let first = scope.spawn(move || {
                gate.drawing(move || {
                    started.send(()).unwrap();
                    may_finish.recv().unwrap();
                });
            });
            has_started.recv().unwrap();

            let (ready, is_ready) = channel();
            let forking = scope.spawn(move || {
                gate.before();
                ready.send(()).unwrap();
            });
            assert!(is_ready.recv_timeout(Duration::from_millis(50)).is_err(), "forked during a draw");
            finish.send(()).unwrap();
            is_ready.recv().unwrap();
            forking.join().unwrap();
            first.join().unwrap();

            let (drew, has_drawn) = channel();
            let second = scope.spawn(move || gate.drawing(move || drew.send(()).unwrap()));
            assert!(has_drawn.recv_timeout(Duration::from_millis(50)).is_err(), "drew during a fork");
            gate.after(false);
            has_drawn.recv().unwrap();
            second.join().unwrap();
        });
        assert_eq!(counts(gate), (0, 0));
    }

    #[test]
    fn neither_waits_for_good() {
        // One thread does both, so nothing it waits for can happen.
        let gate = Gate::new();
        let start = Instant::now();
        gate.drawing(|| gate.before());
        assert!(start.elapsed() >= PATIENCE);
        gate.drawing(|| gate.after(true));
        assert!(start.elapsed() >= 2 * PATIENCE);
        assert_eq!(counts(&gate), (0, 0));
    }
}
