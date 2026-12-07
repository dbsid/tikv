// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! In-process access to the KV service.
//!
//! When TiKV is embedded in another process (for example `tidb-one-server`,
//! which links TiDB and TiKV into one binary), the embedding client can send
//! batch commands to the local store without going through gRPC. The request
//! is still a protobuf `BatchCommandsRequest.Request`; only the transport
//! (HTTP/2 framing, the batch-commands stream envelope and the socket) is
//! removed. Request handling, scheduling, metrics and resource control are the
//! same as for the batch-commands gRPC stream.
//!
//! The registry is disabled unless [`enable_embedded`] is called before the
//! server starts, so a normal `tikv-server` is not affected.

use std::{
    cell::RefCell,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures::future::BoxFuture;
use kvproto::{
    kvrpcpb::HealthFeedback,
    tikvpb::{BatchCommandsRequestRequest, BatchCommandsResponseResponse},
};

use super::Error;

/// Flat request context for zero-protobuf synchronous local calls.
#[derive(Clone, Copy, Debug)]
pub struct FastContext<'a> {
    pub region_id: u64,
    pub epoch_conf_ver: u64,
    pub epoch_version: u64,
    pub peer_id: u64,
    pub peer_store_id: u64,
    pub peer_role: i32,
    pub term: u64,
    pub cluster_id: u64,
    pub max_execution_duration_ms: u64,
    pub override_priority: u64,
    pub buckets_version: u64,
    pub task_id: u64,
    pub resolved_locks: [u64; 4],
    pub penalty_total_cpu_time_ms: f64,
    pub penalty_write_bytes: f64,
    pub priority: i32,
    pub isolation_level: i32,
    pub api_version: i32,
    pub request_origin: i32,
    pub busy_threshold_ms: u32,
    pub not_fill_cache: bool,
    pub sync_log: bool,
    pub record_time_stat: bool,
    pub record_scan_stat: bool,
    pub resolved_locks_len: u8,
    pub request_source: &'a [u8],
    pub resource_group_name: &'a [u8],
}

/// Flat point `Get` request for zero-protobuf synchronous execution.
#[derive(Clone, Copy, Debug)]
pub struct FastGetRequest<'a> {
    pub ctx: FastContext<'a>,
    pub key: &'a [u8],
    pub version: u64,
    pub need_commit_ts: bool,
}

/// Flat point `Get` response from zero-protobuf synchronous execution.
#[derive(Debug)]
pub struct FastGetResponse {
    pub value: Option<Vec<u8>>,
    pub commit_ts: u64,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// Flat `BatchGet` request for zero-protobuf synchronous execution.
#[derive(Clone, Copy, Debug)]
pub struct FastBatchGetRequest<'a> {
    pub ctx: FastContext<'a>,
    pub keys: &'a [&'a [u8]],
    pub version: u64,
    pub need_commit_ts: bool,
}

/// One key-value pair returned from a fast synchronous `BatchGet`.
#[derive(Debug)]
pub struct FastKvPair {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub commit_ts: u64,
}

/// Flat `BatchGet` response from zero-protobuf synchronous execution.
#[derive(Debug)]
pub struct FastBatchGetResponse {
    pub pairs: Vec<FastKvPair>,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// Flat single-key `PessimisticLock` request for zero-protobuf synchronous
/// execution.
#[derive(Clone, Copy, Debug)]
pub struct FastPessLockRequest<'a> {
    pub ctx: FastContext<'a>,
    pub key: &'a [u8],
    pub should_not_exist: bool,
    pub primary: &'a [u8],
    pub start_version: u64,
    pub lock_ttl: u64,
    pub for_update_ts: u64,
    pub wait_timeout: i64,
    pub min_commit_ts: u64,
    pub wake_up_mode: i32,
    pub is_first_lock: bool,
    pub return_values: bool,
    pub check_existence: bool,
    pub lock_only_if_exists: bool,
}

/// Key result from a fast single-key `PessimisticLock`.
#[derive(Debug)]
pub enum FastPessLockKeyResult {
    Empty,
    Value(Option<Vec<u8>>),
    Existence(bool),
    LockedWithConflict {
        value: Option<Vec<u8>>,
        conflict_ts: u64,
    },
}

/// Flat single-key `PessimisticLock` response from zero-protobuf synchronous
/// execution.
#[derive(Debug)]
pub struct FastPessLockResponse {
    pub key_result: FastPessLockKeyResult,
    pub total_rpc_wall_time_ns: u64,
    pub process_nanos: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// One key entry for a multi-key exclusive `PessimisticLock`.
#[derive(Clone, Copy, Debug)]
pub struct FastPessLockKey<'a> {
    pub key: &'a [u8],
    pub should_not_exist: bool,
}

/// Flat multi-key exclusive `PessimisticLock` request for zero-protobuf
/// synchronous execution.
#[derive(Clone, Copy, Debug)]
pub struct FastPessLockBatchRequest<'a> {
    pub ctx: FastContext<'a>,
    pub keys: &'a [FastPessLockKey<'a>],
    pub primary: &'a [u8],
    pub start_version: u64,
    pub lock_ttl: u64,
    pub for_update_ts: u64,
    pub wait_timeout: i64,
    pub min_commit_ts: u64,
    pub wake_up_mode: i32,
    pub is_first_lock: bool,
    pub return_values: bool,
    pub check_existence: bool,
    pub lock_only_if_exists: bool,
}

/// Flat multi-key `PessimisticLock` response from zero-protobuf synchronous
/// execution.
#[derive(Debug)]
pub struct FastPessLockBatchResponse {
    pub results: Vec<FastPessLockKeyResult>,
    pub total_rpc_wall_time_ns: u64,
    pub process_nanos: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// One key range for a zero-protobuf synchronous unary DAG coprocessor request.
#[derive(Clone, Copy, Debug)]
pub struct FastCopRange<'a> {
    pub start: &'a [u8],
    pub end: &'a [u8],
}

/// Flat unary DAG `Coprocessor` request for zero-protobuf synchronous
/// execution.
#[derive(Clone, Copy, Debug)]
pub struct FastCopRequest<'a> {
    pub ctx: FastContext<'a>,
    pub tp: i64,
    pub data: &'a [u8],
    pub ranges: &'a [FastCopRange<'a>],
    pub start_ts: u64,
    pub is_cache_enabled: bool,
    pub cache_if_match_version: u64,
    pub paging_size: u64,
    pub max_keys_read: u64,
    pub paging_size_bytes: u64,
}

/// Flat unary DAG `Coprocessor` response from zero-protobuf synchronous
/// execution.
#[derive(Debug)]
pub struct FastCopResponse {
    pub data: Vec<u8>,
    pub is_cache_hit: bool,
    pub can_be_cached: bool,
    pub cache_last_version: u64,
    pub latest_buckets_version: u64,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub kv_read_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// One mutation entry for a zero-protobuf synchronous optimistic 1PC
/// `Prewrite`.
#[derive(Clone, Copy, Debug)]
pub struct FastPrewriteMutation<'a> {
    pub op: i32,
    pub assertion: i32,
    pub key: &'a [u8],
    pub value: &'a [u8],
}

/// Flat optimistic 1PC `Prewrite` request for zero-protobuf synchronous
/// execution.
#[derive(Clone, Copy, Debug)]
pub struct FastPrewriteRequest<'a> {
    pub ctx: FastContext<'a>,
    pub mutations: &'a [FastPrewriteMutation<'a>],
    pub primary: &'a [u8],
    pub start_version: u64,
    pub lock_ttl: u64,
    pub txn_size: u64,
    pub min_commit_ts: u64,
    pub max_commit_ts: u64,
    pub expected_prev_commit_ts: u64,
    pub assertion_level: i32,
    pub skip_constraint_check: bool,
}

/// Outcome of a zero-protobuf synchronous optimistic 1PC `Prewrite`.
#[derive(Debug)]
pub enum FastPrewriteOutcome {
    Committed {
        one_pc_commit_ts: u64,
    },
    WriteConflict {
        start_ts: u64,
        conflict_ts: u64,
        conflict_commit_ts: u64,
        reason: i32,
        key: Vec<u8>,
        primary: Vec<u8>,
    },
}

/// Flat optimistic 1PC `Prewrite` response from zero-protobuf synchronous
/// execution.
#[derive(Debug)]
pub struct FastPrewriteResponse {
    pub outcome: FastPrewriteOutcome,
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
}

/// Immediate return status of [`try_prewrite_submit_fast`].
pub enum FastPrewriteSubmit {
    /// Completed immediately on the calling thread (e.g., write conflict or
    /// validation error). The completion callback is NOT called.
    Immediate(Result<FastPrewriteResponse, Error>),
    /// Submitted to Raft; the caller must drive the returned future (after
    /// releasing any thread-local service borrows). The completion callback
    /// will be invoked exactly once.
    Pending(BoxFuture<'static, ()>),
    /// Ineligible before proposing; the completion callback is NOT called.
    Fallback,
}

/// A KV service that can execute batch commands in process.
///
/// Implementations are `Send` but not necessarily `Sync`; every calling thread
/// works on its own clone obtained through [`LocalKvService::clone_box`].
pub trait LocalKvService: Send {
    /// Executes one batch command request and resolves to its response.
    fn call(
        &self,
        req: BatchCommandsRequestRequest,
    ) -> BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>>;

    /// Tries to execute one batch command request synchronously on the calling
    /// thread without spawning onto TiKV thread pools. Returns `None` if the
    /// request must fall back to the asynchronous [`LocalKvService::call`]
    /// path.
    fn try_call_sync(
        &mut self,
        _req: BatchCommandsRequestRequest,
    ) -> Option<Result<BatchCommandsResponseResponse, Error>> {
        None
    }

    /// Tries to execute a point `Get` synchronously without protobuf encoding.
    fn try_get_sync_fast(
        &mut self,
        _req: FastGetRequest<'_>,
    ) -> Option<Result<FastGetResponse, Error>> {
        None
    }

    /// Tries to execute a `BatchGet` synchronously without protobuf encoding.
    fn try_batch_get_sync_fast(
        &mut self,
        _req: FastBatchGetRequest<'_>,
    ) -> Option<Result<FastBatchGetResponse, Error>> {
        None
    }

    /// Tries to execute a single-key exclusive `PessimisticLock` synchronously
    /// without protobuf encoding.
    fn try_pessimistic_lock_sync_fast(
        &mut self,
        _req: FastPessLockRequest<'_>,
    ) -> Option<Result<FastPessLockResponse, Error>> {
        None
    }

    /// Tries to execute a multi-key exclusive `PessimisticLock` synchronously
    /// without protobuf encoding.
    fn try_pessimistic_lock_batch_sync_fast(
        &mut self,
        _req: FastPessLockBatchRequest<'_>,
    ) -> Option<Result<FastPessLockBatchResponse, Error>> {
        None
    }

    /// Tries to execute a single-region unary DAG `Coprocessor` request
    /// synchronously without outer protobuf encoding.
    fn try_cop_sync_fast(
        &mut self,
        _req: FastCopRequest<'_>,
    ) -> Option<Result<FastCopResponse, Error>> {
        None
    }

    /// Tries to submit an optimistic 1PC `Prewrite` with synchronous
    /// preparation and non-blocking async-apply completion.
    fn try_prewrite_submit_fast(
        &mut self,
        _req: FastPrewriteRequest<'_>,
        _on_done: Box<dyn FnOnce(Option<FastPrewriteResponse>) + Send>,
    ) -> FastPrewriteSubmit {
        FastPrewriteSubmit::Fallback
    }

    /// Clones the service for use on another thread.
    fn clone_box(&self) -> Box<dyn LocalKvService>;

    /// The store's health feedback (as the batch-commands stream attaches it
    /// to responses) and the interval at which the client should ask again,
    /// or `None` if health feedback is disabled.
    fn health_feedback(&self) -> Option<(HealthFeedback, Duration)> {
        None
    }
}

static EMBEDDED: AtomicBool = AtomicBool::new(false);
static READY: AtomicBool = AtomicBool::new(false);
static STORE_ID: AtomicU64 = AtomicU64::new(0);
/// Bumped on every register/unregister so thread-local clones are refreshed.
static GENERATION: AtomicU64 = AtomicU64::new(0);
static SERVICE: Mutex<Option<Box<dyn LocalKvService>>> = Mutex::new(None);

thread_local! {
    static CACHED: RefCell<Option<(u64, Box<dyn LocalKvService>)>> = const { RefCell::new(None) };
}

/// Marks the process as an embedded deployment. Must be called before the
/// server is created. In embedded mode TiKV does not install its own signal
/// handlers; the host process owns shutdown.
pub fn enable_embedded() {
    EMBEDDED.store(true, Ordering::SeqCst);
}

/// Returns whether TiKV runs embedded in another process.
pub fn is_embedded() -> bool {
    EMBEDDED.load(Ordering::Relaxed)
}

/// Registers the KV service of this process. No-op unless embedded.
pub fn register(store_id: u64, service: Box<dyn LocalKvService>) {
    if !is_embedded() {
        return;
    }
    *SERVICE.lock().unwrap() = Some(service);
    STORE_ID.store(store_id, Ordering::SeqCst);
    GENERATION.fetch_add(1, Ordering::SeqCst);
}

/// Marks the local service as able to serve requests. Called once the gRPC
/// server is running, so the store is registered in PD and reachable by peers.
pub fn set_ready(ready: bool) {
    READY.store(ready, Ordering::SeqCst);
}

/// Returns whether a registered service is ready to serve requests.
pub fn is_ready() -> bool {
    READY.load(Ordering::Acquire) && STORE_ID.load(Ordering::Acquire) != 0
}

/// Returns the store ID of the registered service, or 0.
pub fn store_id() -> u64 {
    STORE_ID.load(Ordering::Acquire)
}

/// Starts `req` on the registered service. Returns `None` if no service is
/// ready, in which case the caller should use gRPC.
pub fn call(
    req: BatchCommandsRequestRequest,
) -> Option<BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>>> {
    with_service(|s| s.call(req))
}

/// Tries to execute `req` synchronously on the calling thread. Returns `None`
/// if no service is ready or if the command must use the asynchronous [`call`]
/// path.
pub fn try_call_sync(
    req: BatchCommandsRequestRequest,
) -> Option<Result<BatchCommandsResponseResponse, Error>> {
    with_service_mut(|s| s.try_call_sync(req)).flatten()
}

/// Tries to execute a point `Get` synchronously without protobuf encoding.
pub fn try_get_sync_fast(req: FastGetRequest<'_>) -> Option<Result<FastGetResponse, Error>> {
    with_service_mut(|s| s.try_get_sync_fast(req)).flatten()
}

/// Tries to execute a `BatchGet` synchronously without protobuf encoding.
pub fn try_batch_get_sync_fast(
    req: FastBatchGetRequest<'_>,
) -> Option<Result<FastBatchGetResponse, Error>> {
    with_service_mut(|s| s.try_batch_get_sync_fast(req)).flatten()
}

/// Tries to execute a single-key `PessimisticLock` synchronously without
/// protobuf encoding.
pub fn try_pessimistic_lock_sync_fast(
    req: FastPessLockRequest<'_>,
) -> Option<Result<FastPessLockResponse, Error>> {
    with_service_mut(|s| s.try_pessimistic_lock_sync_fast(req)).flatten()
}

/// Tries to execute a multi-key `PessimisticLock` synchronously without
/// protobuf encoding.
pub fn try_pessimistic_lock_batch_sync_fast(
    req: FastPessLockBatchRequest<'_>,
) -> Option<Result<FastPessLockBatchResponse, Error>> {
    with_service_mut(|s| s.try_pessimistic_lock_batch_sync_fast(req)).flatten()
}

/// Tries to execute a single-region unary DAG `Coprocessor` request
/// synchronously without outer protobuf encoding.
pub fn try_cop_sync_fast(req: FastCopRequest<'_>) -> Option<Result<FastCopResponse, Error>> {
    with_service_mut(|s| s.try_cop_sync_fast(req)).flatten()
}

/// Tries to submit an optimistic 1PC `Prewrite` without protobuf encoding or
/// blocking the calling thread on Raft commit/apply.
pub fn try_prewrite_submit_fast(
    req: FastPrewriteRequest<'_>,
    on_done: Box<dyn FnOnce(Option<FastPrewriteResponse>) + Send>,
) -> FastPrewriteSubmit {
    with_service_mut(|s| s.try_prewrite_submit_fast(req, on_done))
        .unwrap_or(FastPrewriteSubmit::Fallback)
}

/// Returns the local store's health feedback and the interval to ask again,
/// or `None` if no service is ready or health feedback is disabled.
pub fn health_feedback() -> Option<(HealthFeedback, Duration)> {
    with_service(|s| s.health_feedback()).flatten()
}

fn with_service<T>(f: impl FnOnce(&dyn LocalKvService) -> T) -> Option<T> {
    with_service_mut(|s| f(&*s))
}

fn with_service_mut<T>(f: impl FnOnce(&mut dyn LocalKvService) -> T) -> Option<T> {
    if !READY.load(Ordering::Acquire) {
        return None;
    }
    let generation = GENERATION.load(Ordering::Acquire);
    CACHED.with(|cached| {
        let mut cached = cached.borrow_mut();
        let stale = !matches!(&*cached, Some((g, _)) if *g == generation);
        if stale {
            let service = SERVICE.lock().unwrap().as_ref().map(|s| s.clone_box());
            *cached = service.map(|s| (generation, s));
        }
        cached.as_mut().map(|(_, s)| f(s.as_mut()))
    })
}

/// Drops the registered service. Called on shutdown.
pub fn unregister() {
    set_ready(false);
    *SERVICE.lock().unwrap() = None;
    GENERATION.fetch_add(1, Ordering::SeqCst);
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[derive(Clone)]
    struct Echo;

    impl LocalKvService for Echo {
        fn call(
            &self,
            _req: BatchCommandsRequestRequest,
        ) -> BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>> {
            async { Ok(BatchCommandsResponseResponse::default()) }.boxed()
        }

        fn clone_box(&self) -> Box<dyn LocalKvService> {
            Box::new(self.clone())
        }
    }

    #[test]
    fn test_registry_lifecycle() {
        // Not embedded: registration is ignored.
        register(1, Box::new(Echo));
        set_ready(true);
        assert!(call(Default::default()).is_none());

        enable_embedded();
        set_ready(false);
        register(7, Box::new(Echo));
        assert_eq!(store_id(), 7);
        assert!(call(Default::default()).is_none(), "not ready yet");
        set_ready(true);
        let resp = futures::executor::block_on(call(Default::default()).unwrap()).unwrap();
        assert!(resp.cmd.is_none());
        // Another thread gets its own clone.
        std::thread::spawn(|| assert!(call(Default::default()).is_some()))
            .join()
            .unwrap();

        unregister();
        assert!(call(Default::default()).is_none());
        EMBEDDED.store(false, Ordering::SeqCst);
    }
}
