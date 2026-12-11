// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

//! Provides util functions to manage share properties across threads.

use std::{
    cell::RefCell,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Default)]
struct GroupPropertiesInner {
    shutdown: AtomicBool,
}

#[derive(Default, Clone)]
pub struct GroupProperties {
    inner: Arc<GroupPropertiesInner>,
}

impl GroupProperties {
    #[inline]
    pub fn mark_shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
    }

    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.inner.shutdown.load(Ordering::SeqCst)
    }
}

static ALLOW_UNSET_PROPERTIES: AtomicBool = AtomicBool::new(false);
static EMBEDDED_FALLBACK_PROPERTIES: RwLock<Option<GroupProperties>> = RwLock::new(None);

thread_local! {
    static PROPERTIES: RefCell<Option<GroupProperties>> = const { RefCell::new(None) };
}

pub fn set_allow_unset_properties(allow: bool) {
    ALLOW_UNSET_PROPERTIES.store(allow, Ordering::Release);
    if !allow {
        if let Ok(mut guard) = EMBEDDED_FALLBACK_PROPERTIES.write() {
            *guard = None;
        }
    }
}

pub fn allow_unset_properties() -> bool {
    ALLOW_UNSET_PROPERTIES.load(Ordering::Acquire)
}

pub fn set_embedded_fallback_properties(props: Option<GroupProperties>) {
    if let Ok(mut guard) = EMBEDDED_FALLBACK_PROPERTIES.write() {
        *guard = props;
    }
}

pub fn current_properties() -> Option<GroupProperties> {
    PROPERTIES.with(|p| p.borrow().clone())
}

pub fn set_properties(props: Option<GroupProperties>) {
    PROPERTIES.with(move |p| {
        p.replace(props);
    })
}

/// Checks if the system is shutdown.
pub fn is_shutdown(ensure_set: bool) -> bool {
    PROPERTIES.with(|p| {
        if let Some(props) = &*p.borrow() {
            props.is_shutdown()
        } else if !ensure_set || allow_unset_properties() {
            // In embedded mode (`allow_unset_properties() == true`), callers
            // running on host/Go OS threads (such as `MustCall::drop` or
            // `RegionCacheSnapshot::drop`) do not have TLS `PROPERTIES`.
            // Fall back to the process-wide embedded root properties so they
            // observe shutdown without triggering `safe_panic!`, while still
            // returning `false` during normal operation.
            EMBEDDED_FALLBACK_PROPERTIES
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().map(GroupProperties::is_shutdown))
                .unwrap_or(false)
        } else {
            safe_panic!("group properties is not set");
            false
        }
    })
}

pub fn mark_shutdown() {
    PROPERTIES.with(|p| {
        if let Some(props) = &mut *p.borrow_mut() {
            props.mark_shutdown();
        }
    });
    if let Ok(guard) = EMBEDDED_FALLBACK_PROPERTIES.read() {
        if let Some(props) = guard.as_ref() {
            props.mark_shutdown();
        }
    }
}
