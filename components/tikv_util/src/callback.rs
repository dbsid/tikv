// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::marker::PhantomData;

pub type Callback<T> = Box<dyn FnOnce(T) + Send>;

/// Creates a callback that is automatically called on drop if it's not called
/// explicitly.
///
/// Note that leaking the callback can cause it to be never called but it
/// rarely happens.
///
/// Also note that because `callback` and `arg_on_drop` may be called in the
/// `drop` method, do not panic inside them or use `safe_panic` instead.
pub fn must_call<T: Send + 'static>(
    callback: impl FnOnce(T) + Send + 'static,
    arg_on_drop: impl FnOnce() -> T + Send + 'static,
) -> Callback<T> {
    let mut must_call = MustCall {
        callback: Some(callback),
        arg_on_drop: Some(arg_on_drop),
        _phantom: PhantomData,
    };
    Box::new(move |arg: T| {
        let callback = must_call.callback.take().unwrap();
        callback(arg);
    })
}

pub struct MustCall<T, C, A>
where
    C: FnOnce(T),
    A: FnOnce() -> T,
{
    callback: Option<C>,
    arg_on_drop: Option<A>,
    _phantom: PhantomData<T>,
}

impl<T, C, A> Drop for MustCall<T, C, A>
where
    C: FnOnce(T),
    A: FnOnce() -> T,
{
    fn drop(&mut self) {
        if let (Some(callback), Some(arg_on_drop)) = (self.callback.take(), self.arg_on_drop.take())
        {
            // In embedded mode (`allow_unset_properties() == true`), callbacks
            // may drop on external Go CGO M threads without `thread_group` TLS.
            // Consult `EMBEDDED_FALLBACK_PROPERTIES` there so pre-shutdown drops
            // invoke their fallback without panicking and post-shutdown drops
            // observe `mark_shutdown()`, while standalone/test builds preserve
            // the `ensure_set = !cfg!(test)` invariant.
            let ensure_set = !cfg!(test) && !crate::thread_group::allow_unset_properties();
            if !crate::thread_group::is_shutdown(ensure_set) {
                callback(arg_on_drop());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicI32, Ordering::SeqCst},
    };

    use super::*;

    fn create_plus_int_cb() -> (Callback<i32>, Arc<AtomicI32>) {
        let v = Arc::new(AtomicI32::new(0i32));
        let v2 = v.clone();
        let cb = must_call(
            move |plus: i32| {
                v.fetch_add(plus, SeqCst);
            },
            || 1,
        );
        (cb, v2)
    }

    #[test]
    fn test_called() {
        let (cb, v) = create_plus_int_cb();
        cb(2);
        assert_eq!(v.load(SeqCst), 2);
    }

    #[test]
    fn test_not_called() {
        let (cb, v) = create_plus_int_cb();
        drop(cb);
        assert_eq!(v.load(SeqCst), 1);
    }

    #[test]
    fn test_drop_without_thread_group_properties_invokes_fallback_in_embedded_mode() {
        let previous = crate::thread_group::current_properties();
        let prev_allow = crate::thread_group::allow_unset_properties();
        crate::thread_group::set_properties(None);
        crate::thread_group::set_allow_unset_properties(true);
        let fallback_props = crate::thread_group::GroupProperties::default();
        crate::thread_group::set_embedded_fallback_properties(Some(fallback_props.clone()));
        defer! {{
            crate::thread_group::set_allow_unset_properties(prev_allow);
            crate::thread_group::set_properties(previous);
        }}

        let (cb, v) = create_plus_int_cb();
        drop(cb);
        assert_eq!(v.load(SeqCst), 1);

        fallback_props.mark_shutdown();
        let (cb2, v2) = create_plus_int_cb();
        drop(cb2);
        assert_eq!(v2.load(SeqCst), 0);
    }

    #[test]
    fn test_drop_when_shutdown_skips_fallback() {
        let previous = crate::thread_group::current_properties();
        let props = crate::thread_group::GroupProperties::default();
        props.mark_shutdown();
        crate::thread_group::set_properties(Some(props));
        defer! { crate::thread_group::set_properties(previous) }

        let (cb, v) = create_plus_int_cb();
        drop(cb);
        assert_eq!(v.load(SeqCst), 0);
    }
}
