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
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use crossbeam::queue::ArrayQueue;

use futures::{FutureExt, future::BoxFuture};
use kvproto::{
    kvrpcpb::HealthFeedback,
    tikvpb::{BatchCommandsRequestRequest, BatchCommandsResponseResponse},
};
use tikv_util::host_thread::{EngineFuture, EngineGuard};

use super::Error;

/// Flat request context for zero-protobuf synchronous local calls.
#[derive(Clone, Copy, Debug, Default)]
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
    pub keyspace_id: u32,
    pub not_fill_cache: bool,
    pub sync_log: bool,
    pub record_time_stat: bool,
    pub record_scan_stat: bool,
    pub resolved_locks_len: u8,
    pub has_keyspace_id: bool,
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
    pub range: Option<(Vec<u8>, Vec<u8>)>,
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
    /// Post-proposal Raft/engine failure. Must be surfaced as an error (never
    /// pre-proposal `Fallback` / `WOULD_BLOCK`) so 1PC atomicity is preserved.
    WriteError(String),
    /// Guaranteed-uncommitted pre-apply Raft/region rejection (e.g.,
    /// `EpochNotMatch`, `NotLeader`, `ServerIsBusy`). Safe to fall back via
    /// `TIKV_EMBED_WOULD_BLOCK` to standard `client-go` retry/backoff.
    Fallback,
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
/// Only `Send + 'static` (not `Sync`) is required because `LocalService` holds
/// `!Sync` state (e.g. `LocalReader` / `Cell`). Instances are checked out
/// exclusively from a sharded pool per dispatch and cleared immediately on
/// [`unregister`] so long-lived Go M threads never pin TiKV engine references.
pub trait LocalKvService: Send + 'static {
    /// Executes one batch command request and resolves to its response.
    fn call(
        &self,
        req: BatchCommandsRequestRequest,
    ) -> BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>>;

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

const POOL_SHARDS: usize = 64;
const MAX_PER_SHARD: usize = 16;
const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 5_000;

struct Registered {
    proto: Mutex<Option<Box<dyn LocalKvService>>>,
    shards: Vec<ArrayQueue<Box<dyn LocalKvService>>>,
    stopped: AtomicBool,
    active: AtomicUsize,
}

impl Registered {
    fn new(service: Box<dyn LocalKvService>) -> Self {
        let mut shards = Vec::with_capacity(POOL_SHARDS);
        for _ in 0..POOL_SHARDS {
            shards.push(ArrayQueue::new(MAX_PER_SHARD));
        }
        Self {
            proto: Mutex::new(Some(service)),
            shards,
            stopped: AtomicBool::new(false),
            active: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn checkout(&self, shard: usize) -> Option<Box<dyn LocalKvService>> {
        if let Some(svc) = self.shards[shard].pop() {
            return Some(svc);
        }
        self.proto
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|p| p.clone_box())
    }

    #[inline]
    fn checkin(&self, shard: usize, svc: Box<dyn LocalKvService>) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let _ = self.shards[shard].push(svc);
        if self.stopped.load(Ordering::SeqCst) {
            while self.shards[shard].pop().is_some() {}
        }
    }

    fn clear_pool(&self) {
        *self.proto.lock().unwrap_or_else(|e| e.into_inner()) = None;
        for shard in &self.shards {
            while shard.pop().is_some() {}
        }
    }
}

struct ActiveGuard<'a> {
    reg: &'a Registered,
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.reg.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct LeaseGuard<'a> {
    reg: &'a Registered,
    shard: usize,
    svc: Option<Box<dyn LocalKvService>>,
}

impl Drop for LeaseGuard<'_> {
    fn drop(&mut self) {
        if let Some(svc) = self.svc.take() {
            // Do not return a panic-interrupted `LocalKvService` instance back
            // into `reg.shards` (`C-07`); drop it instead.
            if !std::thread::panicking() {
                self.reg.checkin(self.shard, svc);
            }
        }
    }
}

static EMBEDDED: AtomicBool = AtomicBool::new(false);
static READY: AtomicBool = AtomicBool::new(false);
static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);
static STORE_ID: AtomicU64 = AtomicU64::new(0);
static DRAIN_TIMEOUT_MS: AtomicU64 = AtomicU64::new(DEFAULT_DRAIN_TIMEOUT_MS);
static SERVICE: RwLock<Option<Arc<Registered>>> = RwLock::new(None);
static GENERATION: AtomicU64 = AtomicU64::new(0);
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) & (POOL_SHARDS - 1);
    /// Lock-free Worker-TLS cache holding only a `Weak<Registered>` keyed by
    /// `GENERATION`, so hot-path calls avoid `SERVICE.read()` while never
    /// pinning `Registered` or any `LocalKvService` clones past `unregister()`.
    static TLS_REG: RefCell<(u64, Weak<Registered>)> = const { RefCell::new((0, Weak::new())) };
}

/// Marks the process as an embedded deployment. Must be called before the
/// server is created. In embedded mode TiKV does not install its own signal
/// handlers; the host process owns shutdown.
pub fn enable_embedded() {
    DRAIN_TIMEOUT_MS.store(DEFAULT_DRAIN_TIMEOUT_MS, Ordering::Release);
    STOP_REQUESTED.store(false, Ordering::SeqCst);
    EMBEDDED.store(true, Ordering::SeqCst);
    tikv_util::thread_group::set_embedded_fallback_properties(None);
    tikv_util::thread_group::set_allow_unset_properties(true);
}

#[cfg(test)]
pub(crate) fn reset_embedded_for_test() {
    unregister();
    STOP_REQUESTED.store(false, Ordering::SeqCst);
    EMBEDDED.store(false, Ordering::SeqCst);
    tikv_util::thread_group::set_allow_unset_properties(false);
}

/// Configures the maximum duration [`unregister`] waits for active synchronous
/// local KV callers to finish before clearing the service pool and allowing
/// engine teardown to proceed.
pub fn set_drain_timeout(timeout: Duration) {
    let ms = (timeout.as_millis().min(u64::MAX as u128) as u64).max(1);
    DRAIN_TIMEOUT_MS.store(ms, Ordering::Release);
}

/// Returns whether TiKV runs embedded in another process.
pub fn is_embedded() -> bool {
    EMBEDDED.load(Ordering::Acquire)
}

/// Marks shutdown in progress so late startup calls cannot re-enable local
/// serving after `stop()` has been requested.
pub fn request_stop() {
    STOP_REQUESTED.store(true, Ordering::SeqCst);
    READY.store(false, Ordering::SeqCst);
}

pub fn is_stop_requested() -> bool {
    STOP_REQUESTED.load(Ordering::SeqCst)
}

/// Registers the KV service of this process. No-op unless embedded.
pub fn register(store_id: u64, service: Box<dyn LocalKvService>) {
    if !is_embedded() {
        return;
    }
    let reg = Arc::new(Registered::new(service));
    let old = {
        let mut guard = SERVICE.write().unwrap_or_else(|e| e.into_inner());
        STORE_ID.store(store_id, Ordering::SeqCst);
        let prev = guard.replace(reg);
        GENERATION.fetch_add(1, Ordering::SeqCst);
        prev
    };
    if let Some(old) = old {
        drain_and_clear(old);
    }
}

/// Marks the local service as able to serve requests. Called once the gRPC
/// server is running, so the store is registered in PD and reachable by peers.
pub fn set_ready(ready: bool) {
    if ready && STOP_REQUESTED.load(Ordering::SeqCst) {
        return;
    }
    READY.store(ready, Ordering::SeqCst);
}

/// Returns whether a registered service is ready to serve requests.
pub fn is_ready() -> bool {
    READY.load(Ordering::SeqCst)
        && STORE_ID.load(Ordering::SeqCst) != 0
        && !STOP_REQUESTED.load(Ordering::SeqCst)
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
    with_service(|s| s.call(req)).map(|fut| EngineFuture::new(fut).boxed())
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
    match with_service_mut(|s| s.try_prewrite_submit_fast(req, on_done)) {
        Some(FastPrewriteSubmit::Pending(fut)) => {
            FastPrewriteSubmit::Pending(EngineFuture::new(fut).boxed())
        }
        Some(submit) => submit,
        None => FastPrewriteSubmit::Fallback,
    }
}

/// Returns the local store's health feedback and the interval to ask again,
/// or `None` if no service is ready or health feedback is disabled.
pub fn health_feedback() -> Option<(HealthFeedback, Duration)> {
    with_service(|s| s.health_feedback()).flatten()
}

fn with_service<T>(f: impl FnOnce(&dyn LocalKvService) -> T) -> Option<T> {
    with_service_mut(|s| f(&*s))
}

#[inline]
fn get_registered() -> Option<Arc<Registered>> {
    let generation = GENERATION.load(Ordering::Acquire);
    if generation == 0 {
        return None;
    }
    if let Ok(Some(reg)) = TLS_REG.try_with(|cell| {
        let cached = cell.borrow();
        if cached.0 == generation {
            cached.1.upgrade()
        } else {
            None
        }
    }) {
        return Some(reg);
    }
    // Pair the weak reference with the generation observed under the same
    // read lock. Otherwise replacement can label a stale service as current.
    let (reg, cur_gen) = {
        let service = SERVICE.read().unwrap_or_else(|e| e.into_inner());
        (service.as_ref()?.clone(), GENERATION.load(Ordering::Acquire))
    };
    let _ = TLS_REG.try_with(|cell| {
        *cell.borrow_mut() = (cur_gen, Arc::downgrade(&reg));
    });
    Some(reg)
}

fn with_service_mut<T>(f: impl FnOnce(&mut dyn LocalKvService) -> T) -> Option<T> {
    if !is_ready() {
        return None;
    }
    // The caller is a thread of the host process running TiKV code.
    let _engine = EngineGuard::enter();
    let reg = get_registered()?;
    if reg.stopped.load(Ordering::Acquire) {
        return None;
    }
    // SeqCst pairs with `drain_and_clear`'s `stopped.store(SeqCst)` +
    // `active.load(SeqCst)` to form a Dekker barrier on weak architectures
    // (ARM64) so `drain_and_clear` cannot observe `active == 0` while we
    // observe `stopped == false`.
    reg.active.fetch_add(1, Ordering::SeqCst);
    let _active = ActiveGuard { reg: &reg };
    if reg.stopped.load(Ordering::SeqCst) || !is_ready() {
        return None;
    }
    let shard = THREAD_SHARD.try_with(|s| *s).unwrap_or(0);
    let svc = reg.checkout(shard)?;
    let mut lease = LeaseGuard {
        reg: &reg,
        shard,
        svc: Some(svc),
    };
    Some(f(lease.svc.as_deref_mut().unwrap()))
}

fn drain_and_clear(reg: Arc<Registered>) {
    reg.stopped.store(true, Ordering::SeqCst);
    let timeout_ms = DRAIN_TIMEOUT_MS.load(Ordering::Acquire);
    let deadline = Instant::now()
        .checked_add(Duration::from_millis(timeout_ms))
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(3600));
    let mut spins = 0u32;
    while reg.active.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
        if spins < 64 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let remaining = reg.active.load(Ordering::SeqCst);
    if remaining > 0 {
        tikv_util::warn!(
            "local kv service drain timed out with active sync callers";
            "remaining" => remaining
        );
    }
    reg.clear_pool();
}

/// Drops the registered service and all pooled clones immediately, waiting
/// briefly for active synchronous dispatches to leave before the caller tears
/// down storage pools.
pub fn unregister() {
    set_ready(false);
    let old = {
        let mut guard = SERVICE.write().unwrap_or_else(|e| e.into_inner());
        STORE_ID.store(0, Ordering::SeqCst);
        GENERATION.fetch_add(1, Ordering::SeqCst);
        guard.take()
    };
    if let Some(reg) = old {
        drain_and_clear(reg);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Barrier, atomic::AtomicUsize};

    use super::*;

    struct Echo {
        live: Arc<AtomicUsize>,
    }

    impl Echo {
        fn new(live: Arc<AtomicUsize>) -> Self {
            live.fetch_add(1, Ordering::SeqCst);
            Self { live }
        }
    }

    impl Clone for Echo {
        fn clone(&self) -> Self {
            Self::new(self.live.clone())
        }
    }

    impl Drop for Echo {
        fn drop(&mut self) {
            self.live.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl LocalKvService for Echo {
        fn call(
            &self,
            _req: BatchCommandsRequestRequest,
        ) -> BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>> {
            async { Ok(BatchCommandsResponseResponse::default()) }.boxed()
        }

        fn health_feedback(&self) -> Option<(HealthFeedback, Duration)> {
            let mut fb = HealthFeedback::default();
            fb.set_store_id(7);
            Some((fb, Duration::from_secs(1)))
        }

        fn clone_box(&self) -> Box<dyn LocalKvService> {
            Box::new(self.clone())
        }
    }

    /// What a caller runs or polls here is TiKV code: a panic in it is not
    /// the host's to recover from.
    fn assert_engine_code() {
        assert!(!tikv_util::host_thread::panic_is_recoverable());
    }

    struct AssertEngineCode;

    impl LocalKvService for AssertEngineCode {
        fn call(
            &self,
            _req: BatchCommandsRequestRequest,
        ) -> BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>> {
            assert_engine_code();
            async {
                assert_engine_code();
                Ok(BatchCommandsResponseResponse::default())
            }
            .boxed()
        }

        fn try_prewrite_submit_fast(
            &mut self,
            _req: FastPrewriteRequest<'_>,
            on_done: Box<dyn FnOnce(Option<FastPrewriteResponse>) + Send>,
        ) -> FastPrewriteSubmit {
            assert_engine_code();
            FastPrewriteSubmit::Pending(
                async {
                    assert_engine_code();
                    on_done(None);
                }
                .boxed(),
            )
        }

        fn health_feedback(&self) -> Option<(HealthFeedback, Duration)> {
            assert_engine_code();
            None
        }

        fn clone_box(&self) -> Box<dyn LocalKvService> {
            Box::new(AssertEngineCode)
        }
    }

    // A part of `test_registry_lifecycle`: the registry is process-wide.
    fn check_calls_run_as_engine_code() {
        register(7, Box::new(AssertEngineCode));
        set_ready(true);
        std::thread::spawn(|| {
            tikv_util::host_thread::set_host_panic_check(|| true);
            assert!(tikv_util::host_thread::panic_is_recoverable());
            futures::executor::block_on(call(Default::default()).unwrap()).unwrap();
            assert!(health_feedback().is_none());
            let req = FastPrewriteRequest {
                ctx: FastContext::default(),
                mutations: &[],
                primary: b"",
                start_version: 1,
                lock_ttl: 0,
                txn_size: 0,
                min_commit_ts: 0,
                max_commit_ts: 0,
                expected_prev_commit_ts: 0,
                assertion_level: 0,
                skip_constraint_check: false,
            };
            let FastPrewriteSubmit::Pending(fut) = try_prewrite_submit_fast(req, Box::new(|_| {}))
            else {
                panic!("the service accepts every request");
            };
            futures::executor::block_on(fut);
            assert!(tikv_util::host_thread::panic_is_recoverable());
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_registry_lifecycle() {
        let live1 = Arc::new(AtomicUsize::new(0));
        // Not embedded: registration is ignored.
        register(1, Box::new(Echo::new(live1.clone())));
        assert_eq!(live1.load(Ordering::SeqCst), 0);
        set_ready(true);
        assert!(call(Default::default()).is_none());

        enable_embedded();
        let _cleanup = tikv_util::DeferContext::new(reset_embedded_for_test);
        set_ready(false);
        let live2 = Arc::new(AtomicUsize::new(0));
        register(7, Box::new(Echo::new(live2.clone())));
        assert_eq!(store_id(), 7);
        assert!(call(Default::default()).is_none(), "not ready yet");
        set_ready(true);
        let resp = futures::executor::block_on(call(Default::default()).unwrap()).unwrap();
        assert!(resp.cmd.is_none());
        let (fb, interval) = health_feedback().unwrap();
        assert_eq!(fb.get_store_id(), 7);
        assert_eq!(interval, Duration::from_secs(1));

        // C-07: A panicking `with_service_mut` call must drop the leased
        // `LocalKvService` clone rather than returning it to `reg.shards`.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_service_mut(|_svc| {
                panic!("simulated sync service panic");
            });
        }));
        assert_eq!(
            live2.load(Ordering::SeqCst),
            1,
            "panicked LeaseGuard must drop its service clone instead of pooling it"
        );

        // Keep a worker thread alive across unregister() to prove no TLS leaks.
        set_drain_timeout(Duration::from_millis(250));
        let called = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let c = called.clone();
        let r = release.clone();
        let handle = std::thread::spawn(move || {
            assert!(call(Default::default()).is_some());
            c.wait();
            r.wait();
        });
        called.wait();

        unregister();
        assert_eq!(store_id(), 0);
        assert!(call(Default::default()).is_none());
        assert!(health_feedback().is_none());
        assert_eq!(
            live2.load(Ordering::SeqCst),
            0,
            "all LocalKvService clones must drop immediately on unregister even while caller threads remain alive"
        );
        release.wait();
        handle.join().unwrap();

        check_calls_run_as_engine_code();

        // request_stop prevents set_ready(true) from re-enabling serving.
        request_stop();
        set_ready(true);
        assert!(!is_ready());
        drop(_cleanup);
        assert!(!is_embedded());
        assert!(!tikv_util::thread_group::allow_unset_properties());
    }
}
