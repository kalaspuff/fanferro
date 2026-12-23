//! Keeps `fork()` from copying a lock of aws-lc's random generator while a thread holds it.
//!
//! aws-lc looks for a fork at every draw, under a read lock, and the first draw of a forked child
//! takes the same lock to write. If a thread of the parent was drawing at the moment of the fork, the
//! child waits for a thread it does not have, forever. Generating an RSA key draws thousands of
//! times. So what fanferro itself draws goes through [`drawing`], and the binding wraps `fork()` in
//! [`before`] and [`after`]. The draws of TLS handshakes (rustls) are out of reach: a few per
//! connection.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// How many threads draw.
static DRAWING: AtomicUsize = AtomicUsize::new(0);
/// How many threads are about to fork.
static FORKING: AtomicUsize = AtomicUsize::new(0);

/// How long either side waits for the other before it goes ahead: rather the small risk of a child
/// that hangs than a parent that does.
const PATIENCE: Duration = Duration::from_secs(2);
const PAUSE: Duration = Duration::from_micros(50);

/// One thread fewer. Never below zero: a child starts to count from zero, even if the thread that
/// forked was counted.
fn leave(threads: &AtomicUsize) {
    let _ = threads.try_update(Ordering::SeqCst, Ordering::SeqCst, |count| count.checked_sub(1));
}

/// Runs `draw`, which draws random bytes from aws-lc, while no thread forks. Not reentrant.
pub(crate) fn drawing<T>(draw: impl FnOnce() -> T) -> T {
    struct Drawing;
    impl Drop for Drawing {
        fn drop(&mut self) {
            leave(&DRAWING);
        }
    }

    let end = Instant::now() + PATIENCE;
    let _drawing = loop {
        // Announced before looking, as `before` does: one of the two sees the other.
        DRAWING.fetch_add(1, Ordering::SeqCst);
        let drawing = Drawing;
        if FORKING.load(Ordering::SeqCst) == 0 || Instant::now() >= end {
            break drawing;
        }
        drop(drawing);
        std::thread::sleep(PAUSE);
    };
    draw()
}

/// To call before `fork()`: waits until no thread draws, and keeps others from starting to.
pub fn before() {
    FORKING.fetch_add(1, Ordering::SeqCst);
    let end = Instant::now() + PATIENCE;
    while DRAWING.load(Ordering::SeqCst) > 0 && Instant::now() < end {
        std::thread::sleep(PAUSE);
    }
}

/// To call after `fork()`, in the parent and in the child.
pub fn after(in_child: bool) {
    if in_child {
        // Only the thread that forked is here: neither the others that draw nor those that fork.
        DRAWING.store(0, Ordering::SeqCst);
        FORKING.store(0, Ordering::SeqCst);
    } else {
        leave(&FORKING);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::channel;
    use std::thread;

    use super::*;

    #[test]
    fn a_fork_waits_for_draws_and_draws_wait_for_a_fork() {
        let (started, has_started) = channel();
        let (finish, may_finish) = channel::<()>();
        let first = thread::spawn(move || {
            drawing(|| {
                started.send(()).unwrap();
                may_finish.recv().unwrap();
            });
        });
        has_started.recv().unwrap();

        let (ready, is_ready) = channel();
        let forking = thread::spawn(move || {
            before();
            ready.send(()).unwrap();
        });
        assert!(is_ready.recv_timeout(Duration::from_millis(50)).is_err(), "forked during a draw");
        finish.send(()).unwrap();
        is_ready.recv().unwrap();
        forking.join().unwrap();
        first.join().unwrap();

        let (drew, has_drawn) = channel();
        let second = thread::spawn(move || drawing(|| drew.send(()).unwrap()));
        assert!(has_drawn.recv_timeout(Duration::from_millis(50)).is_err(), "drew during a fork");
        after(false);
        has_drawn.recv().unwrap();
        second.join().unwrap();
        assert_eq!((DRAWING.load(Ordering::SeqCst), FORKING.load(Ordering::SeqCst)), (0, 0));

        // Neither waits for good: here one thread does both, so nothing it waits for can happen.
        let start = Instant::now();
        drawing(before);
        assert!(start.elapsed() >= PATIENCE);
        drawing(|| after(true));
        assert!(start.elapsed() >= 2 * PATIENCE);
        assert_eq!((DRAWING.load(Ordering::SeqCst), FORKING.load(Ordering::SeqCst)), (0, 0));
    }
}
