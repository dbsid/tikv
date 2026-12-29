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
//! - the thread is a host thread, i.e. it descends from a thread that called
//!   [`mark_host_thread`];
//! - it is not running TiKV code, i.e. no [`EngineGuard`] is active on it.
//!
//! Every other panic, including one on a thread nobody classified, exits.

use std::{
    cell::Cell,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

thread_local! {
    static IS_HOST: Cell<bool> = const { Cell::new(false) };
    static ENGINE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Marks the calling thread, and every thread it or its descendants spawn
/// from now on, as belonging to the embedder. A thread spawned while its
/// parent runs TiKV code belongs to TiKV.
pub fn mark_host_thread() {
    if IS_HOST.replace(true) {
        return;
    }
    std::thread::add_spawn_hook(|_| {
        let host = panic_is_recoverable();
        move || IS_HOST.set(host)
    });
}

/// Whether a panic on the calling thread is the embedder's to recover from.
pub fn panic_is_recoverable() -> bool {
    IS_HOST.get() && ENGINE_DEPTH.get() == 0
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

    fn recovered(f: impl FnOnce()) {
        catch_unwind(AssertUnwindSafe(f)).unwrap_err();
    }

    #[test]
    fn test_host_panic_is_left_to_the_host() {
        let status = exit_status(|| {
            mark_host_thread();
            recovered(|| panic!("host"));
            thread::spawn(|| {
                recovered(|| panic!("host child"));
                thread::spawn(|| panic!("host grandchild"))
                    .join()
                    .unwrap_err();
            })
            .join()
            .unwrap();
            // The guard of finished TiKV code has no effect.
            drop(EngineGuard::enter());
            recovered(|| panic!("host again"));
        });
        assert_eq!(status, 0);
    }

    #[test]
    fn test_unmarked_thread_panic_exits() {
        assert_eq!(exit_status(|| recovered(|| panic!("tikv"))), 1);
        // A TiKV thread that was running before the host was marked.
        let status = exit_status(|| {
            let tikv = thread::spawn(|| {
                thread::park();
                thread::spawn(|| recovered(|| panic!("tikv child")))
                    .join()
                    .unwrap();
            });
            mark_host_thread();
            tikv.thread().unpark();
            tikv.join().unwrap();
        });
        assert_eq!(status, 1);
    }

    #[test]
    fn test_engine_code_panic_on_host_thread_exits() {
        let status = exit_status(|| {
            mark_host_thread();
            recovered(|| {
                let _guard = EngineGuard::enter();
                panic!("tikv code");
            });
        });
        assert_eq!(status, 1);

        // A thread TiKV code starts from a host thread is TiKV's.
        let status = exit_status(|| {
            mark_host_thread();
            let guard = EngineGuard::enter();
            let tikv = thread::spawn(|| recovered(|| panic!("tikv thread")));
            drop(guard);
            tikv.join().unwrap();
        });
        assert_eq!(status, 1);
    }

    #[test]
    fn test_engine_future_panic_on_host_thread_exits() {
        let status = exit_status(|| {
            mark_host_thread();
            recovered(|| {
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
            mark_host_thread();
            let state = PanicOnDrop;
            let fut = EngineFuture::new(Box::pin(async move {
                let _state = state;
            }));
            recovered(|| drop(fut));
        });
        assert_eq!(status, 1);
    }
}
