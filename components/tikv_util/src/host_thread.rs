// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Tells apart the panics an embedding process recovers from and the ones
//! that must stop it.
//!
//! [`set_panic_hook`](crate::set_panic_hook) exits the process on any panic,
//! which is right for TiKV: a dead worker thread would leave a store that
//! still holds leases but serves nothing. A panic hook runs before
//! `catch_unwind`, though, so in a process that TiKV shares with a SQL layer
//! the hook also exits on the SQL layer's own panics, which that layer
//! recovers from.
//!
//! A panic is left to the embedder only when both hold:
//!
//! - the embedder says that it catches a panic on this thread, through the
//!   check it registers with [`set_host_panic_check`];
//! - the thread is not running TiKV code, i.e. no [`EngineGuard`] is active on
//!   it.
//!
//! Every other panic exits. That includes one on a thread of the embedder that
//! nobody watches, such as its listener: a node that has lost it must not stay
//! up with its leases either.

use std::{
    cell::Cell,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::OnceLock,
    task::{Context, Poll},
};

static HOST_CATCHES_PANIC: OnceLock<fn() -> bool> = OnceLock::new();

thread_local! {
    static ENGINE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Registers how the embedder tells whether it catches a panic on the calling
/// thread. The panic hook calls `check` on the panicking thread. The first
/// registration stays.
pub fn set_host_panic_check(check: fn() -> bool) {
    let _ = HOST_CATCHES_PANIC.set(check);
}

/// Whether a panic on the calling thread is the embedder's to recover from.
pub fn panic_is_recoverable() -> bool {
    ENGINE_DEPTH.get() == 0 && HOST_CATCHES_PANIC.get().is_some_and(|check| check())
}

/// Marks the calling thread as running TiKV code until dropped. TiKV state
/// may be broken by a panic there, so the process must exit.
pub struct EngineGuard {
    // The depth is the thread's own.
    _not_send: PhantomData<*const ()>,
}

impl EngineGuard {
    #[inline]
    pub fn enter() -> Self {
        ENGINE_DEPTH.set(ENGINE_DEPTH.get() + 1);
        Self {
            _not_send: PhantomData,
        }
    }
}

impl Drop for EngineGuard {
    #[inline]
    fn drop(&mut self) {
        ENGINE_DEPTH.set(ENGINE_DEPTH.get() - 1);
    }
}

/// A TiKV future handed to the embedder: polled and dropped as TiKV code,
/// whichever thread does it.
pub struct EngineFuture<F> {
    inner: Option<F>,
}

impl<F> EngineFuture<F> {
    pub fn new(inner: F) -> Self {
        Self { inner: Some(inner) }
    }
}

impl<F: Future + Unpin> Future for EngineFuture<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let _guard = EngineGuard::enter();
        let inner = self.inner.as_mut().expect("only drop takes the future");
        Pin::new(inner).poll(cx)
    }
}

impl<F> Drop for EngineFuture<F> {
    fn drop(&mut self) {
        let _guard = EngineGuard::enter();
        self.inner = None;
    }
}

#[cfg(test)]
mod tests {
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        thread,
    };

    use super::*;
    use crate::{run_and_wait_child_process, set_panic_hook};

    fn exit_status(f: impl Fn()) -> i32 {
        run_and_wait_child_process(|| {
            set_panic_hook(false, "./");
            f();
        })
        .unwrap()
    }

    thread_local! {
        static CAUGHT: Cell<bool> = const { Cell::new(false) };
    }

    /// Runs `f` as code whose panics the host catches.
    fn caught(f: impl FnOnce()) {
        set_host_panic_check(|| CAUGHT.get());
        CAUGHT.set(true);
        catch_unwind(AssertUnwindSafe(f)).unwrap_err();
        CAUGHT.set(false);
    }

    #[test]
    fn test_caught_host_panic_is_left_to_the_host() {
        let status = exit_status(|| {
            caught(|| panic!("host"));
            thread::spawn(|| caught(|| panic!("host thread")))
                .join()
                .unwrap();
            // The guard of finished TiKV code has no effect.
            drop(EngineGuard::enter());
            caught(|| panic!("host again"));
        });
        assert_eq!(status, 0);
    }

    #[test]
    fn test_other_panic_exits() {
        // No host.
        let recovered = |f: fn()| drop(catch_unwind(f));
        assert_eq!(exit_status(|| recovered(|| panic!("tikv"))), 1);
        // A thread the host does not watch, also one that a watched one
        // started.
        let status = exit_status(|| {
            caught(|| panic!("host"));
            recovered(|| panic!("host daemon"));
        });
        assert_eq!(status, 1);
        let status = exit_status(|| {
            caught(|| {
                let _ = thread::spawn(|| panic!("host daemon")).join();
                panic!("not reached");
            });
        });
        assert_eq!(status, 1);
    }

    #[test]
    fn test_engine_code_panic_on_host_thread_exits() {
        let status = exit_status(|| {
            caught(|| {
                let _guard = EngineGuard::enter();
                panic!("tikv code");
            });
        });
        assert_eq!(status, 1);
    }

    #[test]
    fn test_engine_future_panic_on_host_thread_exits() {
        let status = exit_status(|| {
            caught(|| {
                futures::executor::block_on(EngineFuture::new(Box::pin(async {
                    panic!("tikv future");
                })))
            });
        });
        assert_eq!(status, 1);

        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("tikv drop");
            }
        }
        let status = exit_status(|| {
            let state = PanicOnDrop;
            let fut = EngineFuture::new(Box::pin(async move {
                let _state = state;
            }));
            caught(|| drop(fut));
        });
        assert_eq!(status, 1);
    }
}
