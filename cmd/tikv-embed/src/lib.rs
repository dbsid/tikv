// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! TiKV as a static library.
//!
//! The host process (for example `tidb-one-server`, a TiDB build that links
//! this library through cgo) starts TiKV on a background thread with
//! [`tikv_embed_start`], waits for it with [`tikv_embed_wait_ready`], installs
//! a completion callback with [`tikv_embed_set_done_v2`], and then sends
//! requests for the local store through the synchronous `tikv_embed_*_sync`
//! fast paths, [`tikv_embed_prewrite_submit`], or asynchronous
//! [`tikv_embed_submit`]. TiKV still serves gRPC for remote clients, PD and
//! Raft peers.
//!
//! The C declarations are in `include/tikv_embed.h`.

use std::{
    ffi::{CStr, CString, OsString, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use clap::{App, Arg, ArgMatches};
use crypto::fips;
use futures::FutureExt;
use kvproto::tikvpb::BatchCommandsRequestRequest;
use protobuf::Message;
use service::service_event::ServiceEvent;
use tikv::{config::TikvConfig, server::local, storage::config::EngineType};
use tikv_util::{future::poll_future_notify, mpsc as tikv_mpsc};

/// Result codes shared with the C header.
pub const TIKV_EMBED_OK: i32 = 0;
pub const TIKV_EMBED_UNAVAILABLE: i32 = 1;
pub const TIKV_EMBED_BAD_REQUEST: i32 = 2;
pub const TIKV_EMBED_ERROR: i32 = 3;
pub const TIKV_EMBED_TIMEOUT: i32 = 4;
pub const TIKV_EMBED_EXITED: i32 = 5;
pub const TIKV_EMBED_ALREADY_STARTED: i32 = 6;

const STATE_IDLE: u8 = 0;
const STATE_RUNNING: u8 = 1;
const STATE_EXITED: u8 = 2;

static STATE: AtomicU8 = AtomicU8::new(STATE_IDLE);
static CALLBACKS_DISABLED: AtomicBool = AtomicBool::new(false);
static IN_FLIGHT_ASYNC: AtomicUsize = AtomicUsize::new(0);

const CALLBACK_GATE_SHARDS: usize = 64;

#[repr(align(128))]
struct AlignedCounter(AtomicUsize);

#[allow(clippy::declare_interior_mutable_const)]
const ZERO_CALLBACK_COUNTER: AlignedCounter = AlignedCounter(AtomicUsize::new(0));

static CALLBACK_ACTIVE: [AlignedCounter; CALLBACK_GATE_SHARDS] =
    [ZERO_CALLBACK_COUNTER; CALLBACK_GATE_SHARDS];
static SYNC_ACTIVE: [AlignedCounter; CALLBACK_GATE_SHARDS] =
    [ZERO_CALLBACK_COUNTER; CALLBACK_GATE_SHARDS];
static NEXT_CALLBACK_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static CALLBACK_SHARD: usize =
        NEXT_CALLBACK_SHARD.fetch_add(1, Ordering::Relaxed) & (CALLBACK_GATE_SHARDS - 1);
}

struct SyncActiveGuard(usize);

impl SyncActiveGuard {
    #[inline]
    fn enter() -> Self {
        let shard = CALLBACK_SHARD.try_with(|s| *s).unwrap_or(0);
        SYNC_ACTIVE[shard].0.fetch_add(1, Ordering::SeqCst);
        Self(shard)
    }
}

impl Drop for SyncActiveGuard {
    #[inline]
    fn drop(&mut self) {
        SYNC_ACTIVE[self.0].0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[inline]
fn has_in_flight_sync() -> bool {
    SYNC_ACTIVE.iter().any(|s| s.0.load(Ordering::SeqCst) > 0)
}

struct CallbackActiveGuard(usize);

impl Drop for CallbackActiveGuard {
    fn drop(&mut self) {
        CALLBACK_ACTIVE[self.0].0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[inline]
fn enter_callback_gate() -> Option<CallbackActiveGuard> {
    let shard = CALLBACK_SHARD.try_with(|s| *s).unwrap_or(0);
    // SeqCst Dekker barrier with `disable_and_drain_callbacks`: increment
    // shard counter before loading `CALLBACKS_DISABLED`.
    CALLBACK_ACTIVE[shard].0.fetch_add(1, Ordering::SeqCst);
    let guard = CallbackActiveGuard(shard);
    if CALLBACKS_DISABLED.load(Ordering::SeqCst) {
        return None;
    }
    Some(guard)
}

fn disable_and_drain_callbacks(deadline: Option<Instant>) -> bool {
    CALLBACKS_DISABLED.store(true, Ordering::SeqCst);
    let mut spins = 0u32;
    while CALLBACK_ACTIVE
        .iter()
        .any(|s| s.0.load(Ordering::SeqCst) > 0)
    {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return false;
        }
        if spins < 64 {
            spins += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    true
}

struct AsyncGuard;

impl Drop for AsyncGuard {
    fn drop(&mut self) {
        IN_FLIGHT_ASYNC.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ExitGuard;

impl Drop for ExitGuard {
    fn drop(&mut self) {
        tikv_util::thread_group::mark_shutdown();
        local::set_ready(false);
        local::unregister();
        STATE.store(STATE_EXITED, Ordering::SeqCst);
    }
}

struct Runtime {
    service_event_tx: tikv_mpsc::Sender<ServiceEvent>,
    thread: Option<JoinHandle<()>>,
}

static RUNTIME: Mutex<Option<Runtime>> = Mutex::new(None);

fn app() -> App<'static, 'static> {
    App::new("TiKV (embedded)")
        .arg(
            Arg::with_name("config")
                .long("config")
                .short("C")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("log-level")
                .long("log-level")
                .short("L")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("log-file")
                .long("log-file")
                .short("f")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("addr")
                .long("addr")
                .short("A")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("advertise-addr")
                .long("advertise-addr")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("status-addr")
                .long("status-addr")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("advertise-status-addr")
                .long("advertise-status-addr")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("data-dir")
                .long("data-dir")
                .short("s")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("capacity")
                .long("capacity")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("pd-endpoints")
                .long("pd-endpoints")
                .aliases(&["pd", "pd-endpoint"])
                .takes_value(true)
                .multiple(true)
                .use_delimiter(true)
                .require_delimiter(true)
                .value_delimiter(","),
        )
        .arg(
            Arg::with_name("labels")
                .long("labels")
                .alias("label")
                .takes_value(true)
                .multiple(true)
                .use_delimiter(true)
                .require_delimiter(true)
                .value_delimiter(","),
        )
        .arg(
            Arg::with_name("metrics-addr")
                .long("metrics-addr")
                .takes_value(true),
        )
}

fn load_config(matches: &ArgMatches<'_>) -> Result<TikvConfig, String> {
    let mut config = match matches.value_of_os("config") {
        Some(path) => TikvConfig::from_file(Path::new(path), None)
            .map_err(|e| format!("invalid TiKV configuration file: {e}"))?,
        None => TikvConfig::default(),
    };
    server::setup::try_overwrite_config_with_cmd_args(&mut config, matches)?;
    config.logger_compatible_adjust();
    // Embedded TiKV serves high-concurrency synchronous in-thread reads across
    // all Go worker threads; 512 shards (32 MiB/shard at 16 GiB) eliminates
    // LRUCacheShard mutex contention with zero extra memory. Always set
    // min_shard_size in embedded mode so restarts from persisted last_tikv.toml
    // (num-shard-bits = 9) or explicit >6 shard configs are not clamped down.
    config.storage.block_cache.min_shard_size = Some(16 * 1024 * 1024);
    if config.storage.block_cache.num_shard_bits == 6 {
        config.storage.block_cache.num_shard_bits = 9;
    }
    config
        .storage
        .validate_engine_type()
        .map_err(|e| format!("invalid storage.engine configuration: {e}"))?;
    Ok(config)
}

/// Starts TiKV on a background thread. `argv` uses the `tikv-server`
/// command-line syntax without the program name.
///
/// # Safety
///
/// `argv` must point to `argc` valid NUL-terminated strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_start(argv: *const *const c_char, argc: i32) -> i32 {
    catch_unwind(AssertUnwindSafe(|| unsafe {
        tikv_embed_start_inner(argv, argc)
    }))
    .unwrap_or(TIKV_EMBED_ERROR)
}

unsafe fn tikv_embed_start_inner(argv: *const *const c_char, argc: i32) -> i32 {
    if argc < 0 || (argc > 0 && argv.is_null()) {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let mut args: Vec<OsString> = vec!["tikv-embed".into()];
    for i in 0..argc as usize {
        // SAFETY: guaranteed by the caller.
        let ptr = unsafe { *argv.add(i) };
        if ptr.is_null() {
            return TIKV_EMBED_BAD_REQUEST;
        }
        let arg = unsafe { CStr::from_ptr(ptr) };
        args.push(arg.to_string_lossy().into_owned().into());
    }
    let matches = match app().get_matches_from_safe(args) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("tikv-embed: {e}");
            return TIKV_EMBED_BAD_REQUEST;
        }
    };
    let config = match load_config(&matches) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("tikv-embed: {e}");
            return TIKV_EMBED_BAD_REQUEST;
        }
    };

    let mut rt_guard = match RUNTIME.lock() {
        Ok(g) => g,
        Err(_) => return TIKV_EMBED_ERROR,
    };
    if STATE
        .compare_exchange(
            STATE_IDLE,
            STATE_RUNNING,
            Ordering::SeqCst,
            Ordering::SeqCst,
        )
        .is_err()
    {
        return TIKV_EMBED_ALREADY_STARTED;
    }

    fips::maybe_enable();
    CALLBACKS_DISABLED.store(false, Ordering::SeqCst);
    local::enable_embedded();
    let (service_event_tx, service_event_rx) = tikv_mpsc::unbounded();
    let tx = service_event_tx.clone();
    let thread = std::thread::Builder::new()
        .name("tikv-embed-main".to_owned())
        .spawn(move || {
            let _exit_guard = ExitGuard;
            server::setup::initial_logger(&config);
            tikv::log_tikv_info(option_env!("TIKV_BUILD_TIME"));
            fips::log_status();
            config.memory.init();
            if !local::is_stop_requested() {
                match config.storage.engine {
                    EngineType::RaftKv => server::server::run_tikv(config, tx, service_event_rx),
                    EngineType::RaftKv2 => server::server2::run_tikv(config, tx, service_event_rx),
                }
            }
        });
    match thread {
        Ok(handle) => {
            *rt_guard = Some(Runtime {
                service_event_tx,
                thread: Some(handle),
            });
            TIKV_EMBED_OK
        }
        Err(e) => {
            eprintln!("tikv-embed: failed to spawn TiKV thread: {e}");
            STATE.store(STATE_EXITED, Ordering::SeqCst);
            TIKV_EMBED_ERROR
        }
    }
}

/// Waits until the local store serves requests. Returns `TIKV_EMBED_OK`,
/// `TIKV_EMBED_TIMEOUT`, or `TIKV_EMBED_EXITED` if TiKV stopped.
#[unsafe(no_mangle)]
pub extern "C" fn tikv_embed_wait_ready(timeout_ms: u64) -> i32 {
    catch_unwind(|| {
        let deadline = Instant::now().checked_add(Duration::from_millis(timeout_ms));
        loop {
            if local::is_ready() {
                return TIKV_EMBED_OK;
            }
            if STATE.load(Ordering::SeqCst) == STATE_EXITED {
                return TIKV_EMBED_EXITED;
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return TIKV_EMBED_TIMEOUT;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    })
    .unwrap_or(TIKV_EMBED_ERROR)
}

/// Returns the ID of the local store, or 0 before it is known.
#[unsafe(no_mangle)]
pub extern "C" fn tikv_embed_store_id() -> u64 {
    local::store_id()
}

fn into_raw(buf: Vec<u8>, out: *mut *mut u8, out_len: *mut usize) {
    if buf.is_empty() {
        // SAFETY: the caller passes valid out pointers.
        unsafe {
            *out = std::ptr::null_mut();
            *out_len = 0;
        }
        return;
    }
    let boxed = buf.into_boxed_slice();
    let len = boxed.len();
    let ptr = Box::into_raw(boxed) as *mut u8;
    // SAFETY: the caller passes valid out pointers.
    unsafe {
        *out = ptr;
        *out_len = len;
    }
}

/// Compiled C ABI version. Checked by embedders via [`tikv_embed_abi_version`]
/// and [`tikv_embed_engine_info`].
pub const TIKV_EMBED_ABI_VERSION: u32 = 5;
pub const TIKV_EMBED_API_VERSION: u32 = 1;

pub const TIKV_EMBED_ENGINE_UNKNOWN: u32 = 0;
pub const TIKV_EMBED_ENGINE_CLASSIC_TIKV: u32 = 1;
pub const TIKV_EMBED_ENGINE_CSE: u32 = 2;

pub const TIKV_EMBED_CAP_FAST_SYNC_READ: u64 = 1 << 0;
pub const TIKV_EMBED_CAP_FAST_COP_SYNC: u64 = 1 << 1;
pub const TIKV_EMBED_CAP_DIRECT_GET: u64 = 1 << 2;
pub const TIKV_EMBED_CAP_DIRECT_1PC_PREWRITE: u64 = 1 << 3;
pub const TIKV_EMBED_CAP_HEALTH_FEEDBACK: u64 = 1 << 4;
pub const TIKV_EMBED_CAP_COP_MAX_KEYS_READ: u64 = 1 << 5;
pub const TIKV_EMBED_CAP_PREWRITE_PHASE_CODES: u64 = 1 << 6;

const ENGINE_NAME_CSTR: &[u8] = b"tikv\0";
const ENGINE_CAPABILITIES: u64 = TIKV_EMBED_CAP_FAST_SYNC_READ
    | TIKV_EMBED_CAP_FAST_COP_SYNC
    | TIKV_EMBED_CAP_DIRECT_GET
    | TIKV_EMBED_CAP_DIRECT_1PC_PREWRITE
    | TIKV_EMBED_CAP_HEALTH_FEEDBACK
    | TIKV_EMBED_CAP_COP_MAX_KEYS_READ
    | TIKV_EMBED_CAP_PREWRITE_PHASE_CODES;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct TikvEmbedEngineInfo {
    pub abi_version: u32,
    pub api_version: u32,
    pub engine_kind: u32,
    pub info_size: u32,
    pub ctx_size: u32,
    pub sync_meta_size: u32,
    pub capabilities: u64,
    pub engine_name: *const c_char,
    pub engine_git_hash: *const c_char,
}

fn engine_git_hash_ptr() -> *const c_char {
    static GIT_HASH: OnceLock<CString> = OnceLock::new();
    GIT_HASH
        .get_or_init(|| {
            let raw = option_env!("TIKV_BUILD_GIT_HASH")
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .unwrap_or("unknown");
            CString::new(raw).unwrap_or_else(|_| CString::new("unknown").unwrap())
        })
        .as_ptr()
}

/// Returns the compiled C ABI version (`TIKV_EMBED_ABI_VERSION`).
#[unsafe(no_mangle)]
pub extern "C" fn tikv_embed_abi_version() -> u32 {
    TIKV_EMBED_ABI_VERSION
}

/// Populates `*out` with static compile-time identity, ABI layout sizes, and
/// supported capability flags of the linked Classic TiKV static library.
///
/// # Safety
///
/// `out` must be null or point to writable `TikvEmbedEngineInfo` memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_engine_info(out: *mut TikvEmbedEngineInfo) -> i32 {
    if out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let info = TikvEmbedEngineInfo {
        abi_version: TIKV_EMBED_ABI_VERSION,
        api_version: TIKV_EMBED_API_VERSION,
        engine_kind: TIKV_EMBED_ENGINE_CLASSIC_TIKV,
        info_size: std::mem::size_of::<TikvEmbedEngineInfo>() as u32,
        ctx_size: std::mem::size_of::<TikvEmbedCtx>() as u32,
        sync_meta_size: std::mem::size_of::<TikvEmbedSyncMeta>() as u32,
        capabilities: ENGINE_CAPABILITIES,
        engine_name: ENGINE_NAME_CSTR.as_ptr().cast::<c_char>(),
        engine_git_hash: engine_git_hash_ptr(),
    };
    unsafe {
        *out = info;
    }
    TIKV_EMBED_OK
}

/// Borrowed-buffer completion callback of [`tikv_embed_submit`] and
/// [`tikv_embed_prewrite_submit`]: `token` identifies the request, `code` is
/// `TIKV_EMBED_OK` (`resp` holds an encoded `BatchCommandsResponse.Response`),
/// `TIKV_EMBED_PREWRITE_OK` (`resp` holds 64 bytes of 1PC commit metadata),
/// `TIKV_EMBED_WOULD_BLOCK` (guaranteed-uncommitted 1PC fallback), or
/// `TIKV_EMBED_ERROR` (`resp` holds a UTF-8 error message). `resp` is borrowed
/// only for the duration of the callback and freed by `tikv-embed` after the
/// callback returns; the callee must copy any bytes it needs and must not pass
/// `resp` to [`tikv_embed_free`].
///
/// It runs on a `tikv-embed` thread, or synchronously on the submitting thread
/// when the request completes on its first poll, so it may fire before
/// [`tikv_embed_submit`] / [`tikv_embed_prewrite_submit`] returns
/// `TIKV_EMBED_PENDING`. The caller must be ready to receive the completion for
/// `token` before it submits, and the callback must not block.
pub type DoneFn = extern "C" fn(token: u64, code: i32, resp: *const u8, resp_len: usize);

/// [`tikv_embed_submit`] or [`tikv_embed_prewrite_submit`] returned before the
/// response; the completion callback follows once.
pub const TIKV_EMBED_PENDING: i32 = 7;

/// Synchronous fast path could not execute on the calling thread; the caller
/// should fall back to [`tikv_embed_submit`].
pub const TIKV_EMBED_WOULD_BLOCK: i32 = 8;

/// [`tikv_embed_prewrite_submit`] encountered a
/// write conflict; `out_buf` / `*heap_out` holds the packed `WriteConflict`
/// details.
pub const TIKV_EMBED_WRITE_CONFLICT: i32 = 9;

/// [`tikv_embed_prewrite_submit`] completed an optimistic 1PC commit via the
/// async completion callback; `resp` holds 64 bytes (`8 × u64 LE` metadata).
pub const TIKV_EMBED_PREWRITE_OK: i32 = 10;
pub const TIKV_EMBED_PRE_SUBMIT_ERROR: i32 = 11;
pub const TIKV_EMBED_UNDETERMINED: i32 = 12;
pub const TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING: i32 = 13;

pub const TIKV_EMBED_PESS_RES_EMPTY: u8 = 0;
pub const TIKV_EMBED_PESS_RES_VALUE: u8 = 1;
pub const TIKV_EMBED_PESS_RES_EXISTENCE: u8 = 2;
pub const TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT: u8 = 3;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct TikvEmbedCtx {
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
    pub not_fill_cache: u8,
    pub sync_log: u8,
    pub record_time_stat: u8,
    pub record_scan_stat: u8,
    pub resolved_locks_len: u8,
    pub has_keyspace_id: u8,
}

#[repr(C)]
#[derive(Default)]
pub struct TikvEmbedSyncMeta {
    pub total_rpc_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub kv_read_wall_time_ns: u64,
    pub get_snapshot_nanos: u64,
    pub total_versions: u64,
    pub processed_versions: u64,
    pub processed_versions_size: u64,
    pub commit_ts: u64,
    pub locked_with_conflict_ts: u64,
    pub cache_last_version: u64,
    pub latest_buckets_version: u64,
    pub cop_range_start_len: u32,
    pub cop_range_end_len: u32,
    pub not_found: u8,
    pub key_result_type: u8,
    pub key_existence: u8,
    pub is_cache_hit: u8,
    pub can_be_cached: u8,
    pub has_cop_range: u8,
}

unsafe fn checked_slice<'a>(ptr: *const u8, len: usize) -> Option<&'a [u8]> {
    if len == 0 {
        Some(&[])
    } else if ptr.is_null() || len > isize::MAX as usize {
        None
    } else {
        Some(unsafe { std::slice::from_raw_parts(ptr, len) })
    }
}

unsafe fn write_value_out(
    val: Vec<u8>,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
) {
    if val.len() <= out_cap && (val.is_empty() || !out_buf.is_null()) {
        if !val.is_empty() {
            unsafe {
                std::ptr::copy_nonoverlapping(val.as_ptr(), out_buf, val.len());
            }
        }
        unsafe {
            *out_len = val.len();
        }
    } else {
        into_raw(val, heap_out, out_len);
    }
}

unsafe fn to_fast_context<'a>(
    c: &'a TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
) -> Result<local::FastContext<'a>, i32> {
    if c.resolved_locks_len > 4 {
        return Err(TIKV_EMBED_WOULD_BLOCK);
    }
    let Some(request_source) = (unsafe { checked_slice(request_source, request_source_len) })
    else {
        return Err(TIKV_EMBED_BAD_REQUEST);
    };
    let Some(resource_group_name) =
        (unsafe { checked_slice(resource_group_name, resource_group_name_len) })
    else {
        return Err(TIKV_EMBED_BAD_REQUEST);
    };
    Ok(local::FastContext {
        region_id: c.region_id,
        epoch_conf_ver: c.epoch_conf_ver,
        epoch_version: c.epoch_version,
        peer_id: c.peer_id,
        peer_store_id: c.peer_store_id,
        peer_role: c.peer_role,
        term: c.term,
        cluster_id: c.cluster_id,
        max_execution_duration_ms: c.max_execution_duration_ms,
        override_priority: c.override_priority,
        buckets_version: c.buckets_version,
        task_id: c.task_id,
        resolved_locks: c.resolved_locks,
        penalty_total_cpu_time_ms: c.penalty_total_cpu_time_ms,
        penalty_write_bytes: c.penalty_write_bytes,
        priority: c.priority,
        isolation_level: c.isolation_level,
        api_version: c.api_version,
        request_origin: c.request_origin,
        busy_threshold_ms: c.busy_threshold_ms,
        keyspace_id: c.keyspace_id,
        not_fill_cache: c.not_fill_cache != 0,
        sync_log: c.sync_log != 0,
        record_time_stat: c.record_time_stat != 0,
        record_scan_stat: c.record_scan_stat != 0,
        resolved_locks_len: c.resolved_locks_len,
        has_keyspace_id: c.has_keyspace_id != 0,
        request_source,
        resource_group_name,
    })
}

static DONE: OnceLock<DoneFn> = OnceLock::new();
/// Installs the v2 borrowed-buffer completion callback for
/// [`tikv_embed_submit`]. A null function pointer is ignored; only the first
/// non-null call has an effect.
#[unsafe(no_mangle)]
pub extern "C" fn tikv_embed_set_done_v2(done: Option<DoneFn>) {
    if let Some(done) = done {
        let _ = DONE.set(done);
    }
}

fn encode_response_checked(
    res: Result<
        Result<kvproto::tikvpb::BatchCommandsResponseResponse, tikv::server::Error>,
        Box<dyn std::any::Any + Send>,
    >,
) -> (i32, Vec<u8>) {
    match res {
        Ok(Ok(response)) => match response.write_to_bytes() {
            Ok(buf) if buf.len() <= i32::MAX as usize => (TIKV_EMBED_OK, buf),
            Ok(buf) => (
                TIKV_EMBED_ERROR,
                format!("response size {} exceeds 2GiB C ABI limit", buf.len()).into_bytes(),
            ),
            Err(e) => (
                TIKV_EMBED_ERROR,
                format!("encode response: {e}").into_bytes(),
            ),
        },
        Ok(Err(e)) => (TIKV_EMBED_ERROR, e.to_string().into_bytes()),
        Err(_) => (TIKV_EMBED_ERROR, b"local request panicked".to_vec()),
    }
}

fn complete(done: DoneFn, token: u64, code: i32, buf: Vec<u8>) {
    let Some(_cb_guard) = enter_callback_gate() else {
        return;
    };
    let ptr = if buf.is_empty() {
        std::ptr::null()
    } else {
        buf.as_ptr()
    };
    done(token, code, ptr, buf.len());
}

/// Zero-protobuf synchronous point `Get` on the calling thread.
///
/// # Safety
///
/// All non-empty input pointers must be readable for their lengths; `ctx`,
/// `out_len`, `heap_out`, and `meta_out` must be valid; if `out_cap > 0`,
/// `out_buf` must be writable for `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_get_sync(
    ctx: *const TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
    key: *const u8,
    key_len: usize,
    version: u64,
    need_commit_ts: u8,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    if out_len.is_null() || heap_out.is_null() || meta_out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    unsafe {
        *out_len = 0;
        *heap_out = std::ptr::null_mut();
        *meta_out = TikvEmbedSyncMeta::default();
    }
    if ctx.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let fast_ctx = match unsafe {
        to_fast_context(
            &*ctx,
            request_source,
            request_source_len,
            resource_group_name,
            resource_group_name_len,
        )
    } {
        Ok(c) => c,
        Err(code) => return code,
    };
    let Some(key_slice) = (unsafe { checked_slice(key, key_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let fast_req = local::FastGetRequest {
        ctx: fast_ctx,
        key: key_slice,
        version,
        need_commit_ts: need_commit_ts != 0,
    };
    match catch_unwind(AssertUnwindSafe(|| {
        match local::try_get_sync_fast(fast_req) {
            None => TIKV_EMBED_WOULD_BLOCK,
            Some(Ok(resp)) => {
                let mut meta = TikvEmbedSyncMeta {
                    total_rpc_wall_time_ns: resp.total_rpc_wall_time_ns,
                    process_wall_time_ns: resp.process_wall_time_ns,
                    wait_wall_time_ns: resp.wait_wall_time_ns,
                    get_snapshot_nanos: resp.get_snapshot_nanos,
                    total_versions: resp.total_versions,
                    processed_versions: resp.processed_versions,
                    processed_versions_size: resp.processed_versions_size,
                    commit_ts: resp.commit_ts,
                    not_found: if resp.value.is_none() { 1 } else { 0 },
                    ..Default::default()
                };
                if let Some(val) = resp.value {
                    meta.not_found = 0;
                    unsafe { write_value_out(val, out_buf, out_cap, out_len, heap_out) };
                }
                unsafe {
                    *meta_out = meta;
                }
                TIKV_EMBED_OK
            }
            Some(Err(e)) => {
                unsafe {
                    write_value_out(
                        e.to_string().into_bytes(),
                        out_buf,
                        out_cap,
                        out_len,
                        heap_out,
                    );
                }
                TIKV_EMBED_ERROR
            }
        }
    })) {
        Ok(code) => code,
        Err(_) => {
            unsafe {
                write_value_out(
                    b"local request panicked".to_vec(),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                );
            }
            TIKV_EMBED_ERROR
        }
    }
}

/// Zero-protobuf synchronous `BatchGet` on the calling thread.
///
/// `keys_buf` encodes `key_count` packed entries of `[u32 LE key_len][key
/// bytes]`. On happy-path completion, writes `[u32 LE pair_count]` followed by
/// `pair_count` entries of `[u32 LE key_len][u32 LE val_len][u64 LE
/// commit_ts][key][val]` directly into `out_buf[..out_cap]` (or `*heap_out` if
/// larger than `out_cap`).
///
/// # Safety
///
/// All non-empty input pointers must be readable for their lengths; `ctx`,
/// `out_len`, `heap_out`, and `meta_out` must be valid; if `out_cap > 0`,
/// `out_buf` must be writable for `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_batch_get_sync(
    ctx: *const TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
    keys_buf: *const u8,
    keys_len: usize,
    key_count: usize,
    version: u64,
    need_commit_ts: u8,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    if out_len.is_null() || heap_out.is_null() || meta_out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    unsafe {
        *out_len = 0;
        *heap_out = std::ptr::null_mut();
        *meta_out = TikvEmbedSyncMeta::default();
    }
    if ctx.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let fast_ctx = match unsafe {
        to_fast_context(
            &*ctx,
            request_source,
            request_source_len,
            resource_group_name,
            resource_group_name_len,
        )
    } {
        Ok(c) => c,
        Err(code) => return code,
    };
    let Some(packed_keys) = (unsafe { checked_slice(keys_buf, keys_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    if key_count > packed_keys.len() / 4 {
        return TIKV_EMBED_BAD_REQUEST;
    }
    match catch_unwind(AssertUnwindSafe(|| {
        let mut keys: Vec<&[u8]> = Vec::with_capacity(key_count);
        let mut pos = 0usize;
        for _ in 0..key_count {
            if packed_keys.len() - pos < 4 {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let klen = u32::from_le_bytes(packed_keys[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if packed_keys.len() - pos < klen {
                return TIKV_EMBED_BAD_REQUEST;
            }
            keys.push(&packed_keys[pos..pos + klen]);
            pos += klen;
        }
        if pos != packed_keys.len() {
            return TIKV_EMBED_BAD_REQUEST;
        }
        let fast_req = local::FastBatchGetRequest {
            ctx: fast_ctx,
            keys: &keys,
            version,
            need_commit_ts: need_commit_ts != 0,
        };
        match local::try_batch_get_sync_fast(fast_req) {
            None => TIKV_EMBED_WOULD_BLOCK,
            Some(Ok(resp)) => {
                let Ok(pair_cnt) = u32::try_from(resp.pairs.len()) else {
                    return TIKV_EMBED_WOULD_BLOCK;
                };
                let mut total_bytes = 4usize;
                for p in &resp.pairs {
                    if u32::try_from(p.key.len()).is_err() || u32::try_from(p.value.len()).is_err()
                    {
                        return TIKV_EMBED_WOULD_BLOCK;
                    }
                    let Some(next) = total_bytes
                        .checked_add(16)
                        .and_then(|n| n.checked_add(p.key.len()))
                        .and_then(|n| n.checked_add(p.value.len()))
                    else {
                        return TIKV_EMBED_WOULD_BLOCK;
                    };
                    total_bytes = next;
                }
                let write_pairs = |dst: &mut [u8]| {
                    let mut off = 0usize;
                    dst[off..off + 4].copy_from_slice(&pair_cnt.to_le_bytes());
                    off += 4;
                    for p in &resp.pairs {
                        dst[off..off + 4]
                            .copy_from_slice(&u32::try_from(p.key.len()).unwrap().to_le_bytes());
                        off += 4;
                        dst[off..off + 4]
                            .copy_from_slice(&u32::try_from(p.value.len()).unwrap().to_le_bytes());
                        off += 4;
                        dst[off..off + 8].copy_from_slice(&p.commit_ts.to_le_bytes());
                        off += 8;
                        if !p.key.is_empty() {
                            dst[off..off + p.key.len()].copy_from_slice(&p.key);
                            off += p.key.len();
                        }
                        if !p.value.is_empty() {
                            dst[off..off + p.value.len()].copy_from_slice(&p.value);
                            off += p.value.len();
                        }
                    }
                };
                if total_bytes <= out_cap && !out_buf.is_null() {
                    let dst = unsafe { std::slice::from_raw_parts_mut(out_buf, total_bytes) };
                    write_pairs(dst);
                    unsafe {
                        *out_len = total_bytes;
                    }
                } else {
                    let mut heap_vec = vec![0u8; total_bytes];
                    write_pairs(&mut heap_vec);
                    into_raw(heap_vec, heap_out, out_len);
                }
                unsafe {
                    *meta_out = TikvEmbedSyncMeta {
                        total_rpc_wall_time_ns: resp.total_rpc_wall_time_ns,
                        process_wall_time_ns: resp.process_wall_time_ns,
                        wait_wall_time_ns: resp.wait_wall_time_ns,
                        get_snapshot_nanos: resp.get_snapshot_nanos,
                        total_versions: resp.total_versions,
                        processed_versions: resp.processed_versions,
                        processed_versions_size: resp.processed_versions_size,
                        ..Default::default()
                    };
                }
                TIKV_EMBED_OK
            }
            Some(Err(e)) => {
                unsafe {
                    write_value_out(
                        e.to_string().into_bytes(),
                        out_buf,
                        out_cap,
                        out_len,
                        heap_out,
                    );
                }
                TIKV_EMBED_ERROR
            }
        }
    })) {
        Ok(code) => code,
        Err(_) => {
            unsafe {
                write_value_out(
                    b"local request panicked".to_vec(),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                );
            }
            TIKV_EMBED_ERROR
        }
    }
}

/// Zero-protobuf synchronous single-key exclusive `PessimisticLock` on the
/// calling thread.
///
/// # Safety
///
/// All non-empty input pointers must be readable for their lengths; `ctx`,
/// `out_len`, `heap_out`, and `meta_out` must be valid; if `out_cap > 0`,
/// `out_buf` must be writable for `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_pessimistic_lock_sync(
    ctx: *const TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
    key: *const u8,
    key_len: usize,
    should_not_exist: u8,
    primary: *const u8,
    primary_len: usize,
    start_version: u64,
    lock_ttl: u64,
    for_update_ts: u64,
    wait_timeout: i64,
    min_commit_ts: u64,
    wake_up_mode: i32,
    is_first_lock: u8,
    return_values: u8,
    check_existence: u8,
    lock_only_if_exists: u8,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    if out_len.is_null() || heap_out.is_null() || meta_out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    unsafe {
        *out_len = 0;
        *heap_out = std::ptr::null_mut();
        *meta_out = TikvEmbedSyncMeta::default();
    }
    if ctx.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let fast_ctx = match unsafe {
        to_fast_context(
            &*ctx,
            request_source,
            request_source_len,
            resource_group_name,
            resource_group_name_len,
        )
    } {
        Ok(c) => c,
        Err(code) => return code,
    };
    let Some(key_slice) = (unsafe { checked_slice(key, key_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let Some(primary_slice) = (unsafe { checked_slice(primary, primary_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let fast_req = local::FastPessLockRequest {
        ctx: fast_ctx,
        key: key_slice,
        should_not_exist: should_not_exist != 0,
        primary: primary_slice,
        start_version,
        lock_ttl,
        for_update_ts,
        wait_timeout,
        min_commit_ts,
        wake_up_mode,
        is_first_lock: is_first_lock != 0,
        return_values: return_values != 0,
        check_existence: check_existence != 0,
        lock_only_if_exists: lock_only_if_exists != 0,
    };
    match catch_unwind(AssertUnwindSafe(
        || match local::try_pessimistic_lock_sync_fast(fast_req) {
            None => TIKV_EMBED_WOULD_BLOCK,
            Some(Ok(resp)) => {
                let mut meta = TikvEmbedSyncMeta {
                    total_rpc_wall_time_ns: resp.total_rpc_wall_time_ns,
                    process_wall_time_ns: resp.process_nanos,
                    get_snapshot_nanos: resp.get_snapshot_nanos,
                    total_versions: resp.total_versions,
                    processed_versions: resp.processed_versions,
                    processed_versions_size: resp.processed_versions_size,
                    ..Default::default()
                };
                match resp.key_result {
                    local::FastPessLockKeyResult::Empty => {
                        meta.key_result_type = TIKV_EMBED_PESS_RES_EMPTY;
                    }
                    local::FastPessLockKeyResult::Value(val) => {
                        meta.key_result_type = TIKV_EMBED_PESS_RES_VALUE;
                        match val {
                            Some(v) => {
                                meta.not_found = 0;
                                meta.key_existence = 1;
                                unsafe { write_value_out(v, out_buf, out_cap, out_len, heap_out) };
                            }
                            None => {
                                meta.not_found = 1;
                                meta.key_existence = 0;
                            }
                        }
                    }
                    local::FastPessLockKeyResult::Existence(exists) => {
                        meta.key_result_type = TIKV_EMBED_PESS_RES_EXISTENCE;
                        meta.key_existence = if exists { 1 } else { 0 };
                        meta.not_found = if exists { 0 } else { 1 };
                    }
                    local::FastPessLockKeyResult::LockedWithConflict { value, conflict_ts } => {
                        meta.key_result_type = TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT;
                        meta.locked_with_conflict_ts = conflict_ts;
                        match value {
                            Some(v) => {
                                meta.not_found = 0;
                                meta.key_existence = 1;
                                unsafe { write_value_out(v, out_buf, out_cap, out_len, heap_out) };
                            }
                            None => {
                                meta.not_found = 1;
                                meta.key_existence = 0;
                            }
                        }
                    }
                }
                unsafe {
                    *meta_out = meta;
                }
                TIKV_EMBED_OK
            }
            Some(Err(e)) => {
                unsafe {
                    write_value_out(
                        e.to_string().into_bytes(),
                        out_buf,
                        out_cap,
                        out_len,
                        heap_out,
                    );
                }
                TIKV_EMBED_ERROR
            }
        },
    )) {
        Ok(code) => code,
        Err(_) => {
            unsafe {
                write_value_out(
                    b"local request panicked".to_vec(),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                );
            }
            TIKV_EMBED_ERROR
        }
    }
}

/// Zero-protobuf synchronous multi-key exclusive `PessimisticLock` on the
/// calling thread.
///
/// `keys_buf` encodes `key_count` packed entries of
/// `[u32 LE key_len][u8 flags (bit0 = should_not_exist)][key bytes]`.
/// On happy-path completion, writes `[u32 LE result_count]` followed by
/// `result_count` entries of
/// `[u8 res_type][u8 flags (bit0 = existence, bit1 = not_found)][u32 LE
/// val_len][u64 LE conflict_ts][val bytes]` into `out_buf[..out_cap]` or
/// `*heap_out`.
///
/// # Safety
///
/// All non-empty input pointers must be readable for their lengths; `ctx`,
/// `out_len`, `heap_out`, and `meta_out` must be valid; if `out_cap > 0`,
/// `out_buf` must be writable for `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_pessimistic_lock_batch_sync(
    ctx: *const TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
    keys_buf: *const u8,
    keys_len: usize,
    key_count: usize,
    primary: *const u8,
    primary_len: usize,
    start_version: u64,
    lock_ttl: u64,
    for_update_ts: u64,
    wait_timeout: i64,
    min_commit_ts: u64,
    wake_up_mode: i32,
    is_first_lock: u8,
    return_values: u8,
    check_existence: u8,
    lock_only_if_exists: u8,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    if out_len.is_null() || heap_out.is_null() || meta_out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    unsafe {
        *out_len = 0;
        *heap_out = std::ptr::null_mut();
        *meta_out = TikvEmbedSyncMeta::default();
    }
    if ctx.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let fast_ctx = match unsafe {
        to_fast_context(
            &*ctx,
            request_source,
            request_source_len,
            resource_group_name,
            resource_group_name_len,
        )
    } {
        Ok(c) => c,
        Err(code) => return code,
    };
    let Some(packed_keys) = (unsafe { checked_slice(keys_buf, keys_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let Some(primary_slice) = (unsafe { checked_slice(primary, primary_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    if key_count > packed_keys.len() / 5 {
        return TIKV_EMBED_BAD_REQUEST;
    }
    match catch_unwind(AssertUnwindSafe(|| {
        let mut keys: Vec<local::FastPessLockKey<'_>> = Vec::with_capacity(key_count);
        let mut pos = 0usize;
        for _ in 0..key_count {
            if packed_keys.len() - pos < 5 {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let klen = u32::from_le_bytes(packed_keys[pos..pos + 4].try_into().unwrap()) as usize;
            let flags = packed_keys[pos + 4];
            pos += 5;
            if packed_keys.len() - pos < klen {
                return TIKV_EMBED_BAD_REQUEST;
            }
            keys.push(local::FastPessLockKey {
                key: &packed_keys[pos..pos + klen],
                should_not_exist: (flags & 1) != 0,
            });
            pos += klen;
        }
        if pos != packed_keys.len() {
            return TIKV_EMBED_BAD_REQUEST;
        }
        let fast_req = local::FastPessLockBatchRequest {
            ctx: fast_ctx,
            keys: &keys,
            primary: primary_slice,
            start_version,
            lock_ttl,
            for_update_ts,
            wait_timeout,
            min_commit_ts,
            wake_up_mode,
            is_first_lock: is_first_lock != 0,
            return_values: return_values != 0,
            check_existence: check_existence != 0,
            lock_only_if_exists: lock_only_if_exists != 0,
        };
        match local::try_pessimistic_lock_batch_sync_fast(fast_req) {
            None => TIKV_EMBED_WOULD_BLOCK,
            Some(Ok(resp)) => {
                let Ok(res_cnt) = u32::try_from(resp.results.len()) else {
                    unsafe {
                        write_value_out(
                            b"pessimistic lock batch result count overflow".to_vec(),
                            out_buf,
                            out_cap,
                            out_len,
                            heap_out,
                        );
                    }
                    return TIKV_EMBED_ERROR;
                };
                let mut total_bytes = 4usize;
                for r in &resp.results {
                    let vlen = match r {
                        local::FastPessLockKeyResult::Value(Some(v))
                        | local::FastPessLockKeyResult::LockedWithConflict {
                            value: Some(v), ..
                        } => v.len(),
                        _ => 0,
                    };
                    if u32::try_from(vlen).is_err() {
                        unsafe {
                            write_value_out(
                                b"pessimistic lock batch value length overflow".to_vec(),
                                out_buf,
                                out_cap,
                                out_len,
                                heap_out,
                            );
                        }
                        return TIKV_EMBED_ERROR;
                    }
                    let Some(next) = total_bytes
                        .checked_add(14)
                        .and_then(|n| n.checked_add(vlen))
                    else {
                        unsafe {
                            write_value_out(
                                b"pessimistic lock batch frame size overflow".to_vec(),
                                out_buf,
                                out_cap,
                                out_len,
                                heap_out,
                            );
                        }
                        return TIKV_EMBED_ERROR;
                    };
                    total_bytes = next;
                }
                let write_results = |dst: &mut [u8]| {
                    let mut off = 0usize;
                    dst[off..off + 4].copy_from_slice(&res_cnt.to_le_bytes());
                    off += 4;
                    for r in &resp.results {
                        let (rtype, flags, val_slice, conflict_ts): (u8, u8, &[u8], u64) = match r {
                            local::FastPessLockKeyResult::Empty => {
                                (TIKV_EMBED_PESS_RES_EMPTY, 0, &[], 0)
                            }
                            local::FastPessLockKeyResult::Value(Some(v)) => {
                                (TIKV_EMBED_PESS_RES_VALUE, 1, v.as_slice(), 0)
                            }
                            local::FastPessLockKeyResult::Value(None) => {
                                (TIKV_EMBED_PESS_RES_VALUE, 2, &[], 0)
                            }
                            local::FastPessLockKeyResult::Existence(exists) => (
                                TIKV_EMBED_PESS_RES_EXISTENCE,
                                if *exists { 1 } else { 2 },
                                &[],
                                0,
                            ),
                            local::FastPessLockKeyResult::LockedWithConflict {
                                value: Some(v),
                                conflict_ts,
                            } => (
                                TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT,
                                1,
                                v.as_slice(),
                                *conflict_ts,
                            ),
                            local::FastPessLockKeyResult::LockedWithConflict {
                                value: None,
                                conflict_ts,
                            } => (
                                TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT,
                                2,
                                &[],
                                *conflict_ts,
                            ),
                        };
                        dst[off] = rtype;
                        dst[off + 1] = flags;
                        dst[off + 2..off + 6].copy_from_slice(
                            &u32::try_from(val_slice.len()).unwrap().to_le_bytes(),
                        );
                        dst[off + 6..off + 14].copy_from_slice(&conflict_ts.to_le_bytes());
                        off += 14;
                        if !val_slice.is_empty() {
                            dst[off..off + val_slice.len()].copy_from_slice(val_slice);
                            off += val_slice.len();
                        }
                    }
                };
                if total_bytes <= out_cap && !out_buf.is_null() {
                    let dst = unsafe { std::slice::from_raw_parts_mut(out_buf, total_bytes) };
                    write_results(dst);
                    unsafe {
                        *out_len = total_bytes;
                    }
                } else {
                    let mut heap_vec = vec![0u8; total_bytes];
                    write_results(&mut heap_vec);
                    into_raw(heap_vec, heap_out, out_len);
                }
                unsafe {
                    *meta_out = TikvEmbedSyncMeta {
                        total_rpc_wall_time_ns: resp.total_rpc_wall_time_ns,
                        process_wall_time_ns: resp.process_nanos,
                        get_snapshot_nanos: resp.get_snapshot_nanos,
                        total_versions: resp.total_versions,
                        processed_versions: resp.processed_versions,
                        processed_versions_size: resp.processed_versions_size,
                        ..Default::default()
                    };
                }
                TIKV_EMBED_OK
            }
            Some(Err(e)) => {
                unsafe {
                    write_value_out(
                        e.to_string().into_bytes(),
                        out_buf,
                        out_cap,
                        out_len,
                        heap_out,
                    );
                }
                TIKV_EMBED_ERROR
            }
        }
    })) {
        Ok(code) => code,
        Err(_) => {
            unsafe {
                write_value_out(
                    b"local request panicked".to_vec(),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                );
            }
            TIKV_EMBED_ERROR
        }
    }
}

/// Zero-outer-protobuf synchronous unary DAG `Coprocessor` on the calling
/// thread.
///
/// `ranges_buf` encodes `range_count` packed entries of
/// `[u32 LE start_len][u32 LE end_len][start bytes][end bytes]`.
///
/// # Safety
///
/// All non-empty input pointers must be readable for their lengths; `ctx`,
/// `out_len`, `heap_out`, and `meta_out` must be valid; if `out_cap > 0`,
/// `out_buf` must be writable for `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_cop_sync(
    ctx: *const TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
    tp: i64,
    data: *const u8,
    data_len: usize,
    ranges_buf: *const u8,
    ranges_len: usize,
    range_count: usize,
    start_ts: u64,
    is_cache_enabled: u8,
    cache_if_match_version: u64,
    paging_size: u64,
    max_keys_read: u64,
    paging_size_bytes: u64,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    if out_len.is_null() || heap_out.is_null() || meta_out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    unsafe {
        *out_len = 0;
        *heap_out = std::ptr::null_mut();
        *meta_out = TikvEmbedSyncMeta::default();
    }
    if ctx.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let fast_ctx = match unsafe {
        to_fast_context(
            &*ctx,
            request_source,
            request_source_len,
            resource_group_name,
            resource_group_name_len,
        )
    } {
        Ok(c) => c,
        Err(code) => return code,
    };
    let Some(data_slice) = (unsafe { checked_slice(data, data_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let Some(packed_ranges) = (unsafe { checked_slice(ranges_buf, ranges_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    if range_count > packed_ranges.len() / 8 {
        return TIKV_EMBED_BAD_REQUEST;
    }
    match catch_unwind(AssertUnwindSafe(|| {
        let mut ranges: Vec<local::FastCopRange<'_>> = Vec::with_capacity(range_count);
        let mut pos = 0usize;
        for _ in 0..range_count {
            if packed_ranges.len() - pos < 8 {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let slen = u32::from_le_bytes(packed_ranges[pos..pos + 4].try_into().unwrap()) as usize;
            let elen =
                u32::from_le_bytes(packed_ranges[pos + 4..pos + 8].try_into().unwrap()) as usize;
            pos += 8;
            let Some(end_pos) = pos.checked_add(slen).and_then(|p| p.checked_add(elen)) else {
                return TIKV_EMBED_BAD_REQUEST;
            };
            if end_pos > packed_ranges.len() {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let start = &packed_ranges[pos..pos + slen];
            pos += slen;
            let end = &packed_ranges[pos..pos + elen];
            pos += elen;
            ranges.push(local::FastCopRange { start, end });
        }
        if pos != packed_ranges.len() {
            return TIKV_EMBED_BAD_REQUEST;
        }
        let fast_req = local::FastCopRequest {
            ctx: fast_ctx,
            tp,
            data: data_slice,
            ranges: &ranges,
            start_ts,
            is_cache_enabled: is_cache_enabled != 0,
            cache_if_match_version,
            paging_size,
            max_keys_read,
            paging_size_bytes,
        };
        match local::try_cop_sync_fast(fast_req) {
            None => TIKV_EMBED_WOULD_BLOCK,
            Some(Ok(mut resp)) => {
                let (has_cop_range, cop_range_start_len, cop_range_end_len) =
                    if let Some((start, end)) = resp.range.take() {
                        let Ok(slen) = u32::try_from(start.len()) else {
                            return TIKV_EMBED_WOULD_BLOCK;
                        };
                        let Ok(elen) = u32::try_from(end.len()) else {
                            return TIKV_EMBED_WOULD_BLOCK;
                        };
                        let Some(total_len) = resp
                            .data
                            .len()
                            .checked_add(start.len())
                            .and_then(|n| n.checked_add(end.len()))
                        else {
                            return TIKV_EMBED_WOULD_BLOCK;
                        };
                        if total_len > i32::MAX as usize {
                            return TIKV_EMBED_WOULD_BLOCK;
                        }
                        if total_len <= out_cap && (total_len == 0 || !out_buf.is_null()) {
                            let mut off = 0usize;
                            if !resp.data.is_empty() {
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        resp.data.as_ptr(),
                                        out_buf,
                                        resp.data.len(),
                                    );
                                }
                                off += resp.data.len();
                            }
                            if !start.is_empty() {
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        start.as_ptr(),
                                        out_buf.add(off),
                                        start.len(),
                                    );
                                }
                                off += start.len();
                            }
                            if !end.is_empty() {
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        end.as_ptr(),
                                        out_buf.add(off),
                                        end.len(),
                                    );
                                }
                            }
                            unsafe {
                                *out_len = total_len;
                            }
                        } else {
                            resp.data.reserve_exact(start.len() + end.len());
                            resp.data.extend_from_slice(&start);
                            resp.data.extend_from_slice(&end);
                            into_raw(resp.data, heap_out, out_len);
                        }
                        (1u8, slen, elen)
                    } else {
                        if resp.data.len() > i32::MAX as usize {
                            return TIKV_EMBED_WOULD_BLOCK;
                        }
                        unsafe {
                            write_value_out(resp.data, out_buf, out_cap, out_len, heap_out);
                        }
                        (0u8, 0u32, 0u32)
                    };
                unsafe {
                    *meta_out = TikvEmbedSyncMeta {
                        total_rpc_wall_time_ns: resp.total_rpc_wall_time_ns,
                        process_wall_time_ns: resp.process_wall_time_ns,
                        wait_wall_time_ns: resp.wait_wall_time_ns,
                        kv_read_wall_time_ns: resp.kv_read_wall_time_ns,
                        get_snapshot_nanos: resp.get_snapshot_nanos,
                        total_versions: resp.total_versions,
                        processed_versions: resp.processed_versions,
                        processed_versions_size: resp.processed_versions_size,
                        cache_last_version: resp.cache_last_version,
                        latest_buckets_version: resp.latest_buckets_version,
                        cop_range_start_len,
                        cop_range_end_len,
                        is_cache_hit: if resp.is_cache_hit { 1 } else { 0 },
                        can_be_cached: if resp.can_be_cached { 1 } else { 0 },
                        has_cop_range,
                        ..Default::default()
                    };
                }
                TIKV_EMBED_OK
            }
            Some(Err(e)) => {
                unsafe {
                    write_value_out(
                        e.to_string().into_bytes(),
                        out_buf,
                        out_cap,
                        out_len,
                        heap_out,
                    );
                }
                TIKV_EMBED_ERROR
            }
        }
    })) {
        Ok(code) => code,
        Err(_) => {
            unsafe {
                write_value_out(
                    b"local request panicked".to_vec(),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                );
            }
            TIKV_EMBED_ERROR
        }
    }
}

fn complete_prewrite_done(done: DoneFn, token: u64, res: Option<local::FastPrewriteResponse>) {
    let Some(_cb_guard) = enter_callback_gate() else {
        return;
    };
    match res {
        Some(resp) => match resp.outcome {
            local::FastPrewriteOutcome::Committed { one_pc_commit_ts } => {
                if one_pc_commit_ts == 0 {
                    let msg = b"embedded 1pc prewrite returned zero commit_ts";
                    done(token, TIKV_EMBED_UNDETERMINED, msg.as_ptr(), msg.len());
                    return;
                }
                let mut buf = [0u8; 64];
                buf[0..8].copy_from_slice(&one_pc_commit_ts.to_le_bytes());
                buf[8..16].copy_from_slice(&resp.total_rpc_wall_time_ns.to_le_bytes());
                buf[16..24].copy_from_slice(&resp.process_wall_time_ns.to_le_bytes());
                buf[24..32].copy_from_slice(&resp.wait_wall_time_ns.to_le_bytes());
                buf[32..40].copy_from_slice(&resp.get_snapshot_nanos.to_le_bytes());
                buf[40..48].copy_from_slice(&resp.total_versions.to_le_bytes());
                buf[48..56].copy_from_slice(&resp.processed_versions.to_le_bytes());
                buf[56..64].copy_from_slice(&resp.processed_versions_size.to_le_bytes());
                done(token, TIKV_EMBED_PREWRITE_OK, buf.as_ptr(), buf.len());
            }
            local::FastPrewriteOutcome::WriteError(msg) => {
                let bytes = msg.as_bytes();
                if bytes.is_empty() {
                    let fallback = b"embedded 1pc prewrite write error";
                    done(token, TIKV_EMBED_ERROR, fallback.as_ptr(), fallback.len());
                } else {
                    done(token, TIKV_EMBED_ERROR, bytes.as_ptr(), bytes.len());
                }
            }
            local::FastPrewriteOutcome::WriteConflict { .. } => {
                let msg = b"unexpected async write conflict after proposal";
                done(token, TIKV_EMBED_ERROR, msg.as_ptr(), msg.len());
            }
            local::FastPrewriteOutcome::Fallback => {
                // Guaranteed-uncommitted pre-apply Raft/region rejection
                // (`EpochNotMatch`, `NotLeader`, `ServerIsBusy`, etc.): safely
                // fall back to standard `client-go` retry/backoff (`C-01`).
                done(token, TIKV_EMBED_WOULD_BLOCK, std::ptr::null(), 0);
            }
        },
        None => {
            // Unexpected `None` after submission MUST still map to
            // `TIKV_EMBED_ERROR` as defense-in-depth (`F-01`).
            let msg = b"embedded 1pc prewrite aborted after proposal";
            done(token, TIKV_EMBED_ERROR, msg.as_ptr(), msg.len());
        }
    }
}

struct PrewriteDoneState {
    completed: AtomicBool,
    armed: AtomicBool,
    handle_dropped: AtomicBool,
    _async_guard: AsyncGuard,
}

struct PrewriteDoneHandle {
    state: Arc<PrewriteDoneState>,
    done: DoneFn,
    token: u64,
    finished: bool,
}

impl PrewriteDoneHandle {
    #[inline]
    fn finish(mut self, res: Option<local::FastPrewriteResponse>) {
        self.finished = true;
        if !self.state.completed.swap(true, Ordering::AcqRel) {
            complete_prewrite_done(self.done, self.token, res);
        }
    }
}

impl Drop for PrewriteDoneHandle {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.state.handle_dropped.store(true, Ordering::SeqCst);
        if self.state.armed.load(Ordering::SeqCst)
            && !self.state.completed.swap(true, Ordering::AcqRel)
        {
            complete_prewrite_done(
                self.done,
                self.token,
                Some(local::FastPrewriteResponse {
                    outcome: local::FastPrewriteOutcome::WriteError(
                        "async 1pc prewrite callback handle dropped without completion".to_owned(),
                    ),
                    total_rpc_wall_time_ns: 0,
                    process_wall_time_ns: 0,
                    wait_wall_time_ns: 0,
                    get_snapshot_nanos: 0,
                    total_versions: 0,
                    processed_versions: 0,
                    processed_versions_size: 0,
                }),
            );
        }
    }
}

#[inline]
fn classify_prewrite_panic_state(done_state: Option<Arc<PrewriteDoneState>>, entered: bool) -> i32 {
    match done_state {
        None => {
            if entered {
                TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
            } else {
                TIKV_EMBED_PRE_SUBMIT_ERROR
            }
        }
        Some(state) => {
            if Arc::strong_count(&state) > 1 {
                state.armed.store(true, Ordering::SeqCst);
                if !state.handle_dropped.load(Ordering::SeqCst) {
                    TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
                } else if state.completed.swap(true, Ordering::AcqRel) {
                    TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
                } else if entered {
                    TIKV_EMBED_UNDETERMINED
                } else {
                    TIKV_EMBED_PRE_SUBMIT_ERROR
                }
            } else if state.completed.swap(true, Ordering::AcqRel) {
                TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
            } else if entered {
                TIKV_EMBED_UNDETERMINED
            } else {
                TIKV_EMBED_PRE_SUBMIT_ERROR
            }
        }
    }
}

struct PrewritePanicFallback {
    state: Arc<PrewriteDoneState>,
    done: DoneFn,
    token: u64,
}

impl Drop for PrewritePanicFallback {
    fn drop(&mut self) {
        if !self.state.completed.swap(true, Ordering::AcqRel) {
            complete_prewrite_done(
                self.done,
                self.token,
                Some(local::FastPrewriteResponse {
                    outcome: local::FastPrewriteOutcome::WriteError(
                        "async 1pc prewrite future panicked or dropped".to_owned(),
                    ),
                    total_rpc_wall_time_ns: 0,
                    process_wall_time_ns: 0,
                    wait_wall_time_ns: 0,
                    get_snapshot_nanos: 0,
                    total_versions: 0,
                    processed_versions: 0,
                    processed_versions_size: 0,
                }),
            );
        }
    }
}

unsafe fn write_prewrite_response_sync(
    resp: local::FastPrewriteResponse,
    entered_async_write: bool,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    let mut meta = TikvEmbedSyncMeta {
        total_rpc_wall_time_ns: resp.total_rpc_wall_time_ns,
        process_wall_time_ns: resp.process_wall_time_ns,
        wait_wall_time_ns: resp.wait_wall_time_ns,
        get_snapshot_nanos: resp.get_snapshot_nanos,
        total_versions: resp.total_versions,
        processed_versions: resp.processed_versions,
        processed_versions_size: resp.processed_versions_size,
        ..Default::default()
    };
    match resp.outcome {
        local::FastPrewriteOutcome::Committed { one_pc_commit_ts } => {
            if one_pc_commit_ts == 0 {
                let msg = b"embedded 1pc prewrite returned zero commit_ts".to_vec();
                unsafe {
                    write_value_out(msg, out_buf, out_cap, out_len, heap_out);
                    *meta_out = meta;
                }
                return TIKV_EMBED_UNDETERMINED;
            }
            meta.commit_ts = one_pc_commit_ts;
            unsafe {
                *meta_out = meta;
            }
            TIKV_EMBED_OK
        }
        local::FastPrewriteOutcome::WriteConflict {
            start_ts,
            conflict_ts,
            conflict_commit_ts,
            reason,
            key,
            primary,
        } => {
            let Ok(klen) = u32::try_from(key.len()) else {
                return TIKV_EMBED_WOULD_BLOCK;
            };
            let Ok(plen) = u32::try_from(primary.len()) else {
                return TIKV_EMBED_WOULD_BLOCK;
            };
            let Some(total_bytes) = 36usize
                .checked_add(key.len())
                .and_then(|n| n.checked_add(primary.len()))
            else {
                return TIKV_EMBED_WOULD_BLOCK;
            };
            let write_conflict = |dst: &mut [u8]| {
                dst[0..8].copy_from_slice(&start_ts.to_le_bytes());
                dst[8..16].copy_from_slice(&conflict_ts.to_le_bytes());
                dst[16..24].copy_from_slice(&conflict_commit_ts.to_le_bytes());
                dst[24..28].copy_from_slice(&reason.to_le_bytes());
                dst[28..32].copy_from_slice(&klen.to_le_bytes());
                dst[32..36].copy_from_slice(&plen.to_le_bytes());
                let mut off = 36usize;
                if !key.is_empty() {
                    dst[off..off + key.len()].copy_from_slice(&key);
                    off += key.len();
                }
                if !primary.is_empty() {
                    dst[off..off + primary.len()].copy_from_slice(&primary);
                }
            };
            if total_bytes <= out_cap && !out_buf.is_null() {
                let dst = unsafe { std::slice::from_raw_parts_mut(out_buf, total_bytes) };
                write_conflict(dst);
                unsafe {
                    *out_len = total_bytes;
                }
            } else {
                let mut heap_vec = vec![0u8; total_bytes];
                write_conflict(&mut heap_vec);
                into_raw(heap_vec, heap_out, out_len);
            }
            unsafe {
                *meta_out = meta;
            }
            TIKV_EMBED_WRITE_CONFLICT
        }
        local::FastPrewriteOutcome::WriteError(msg) => {
            let bytes = if msg.is_empty() {
                b"embedded 1pc prewrite write error".to_vec()
            } else {
                msg.into_bytes()
            };
            unsafe {
                write_value_out(bytes, out_buf, out_cap, out_len, heap_out);
                *meta_out = meta;
            }
            if entered_async_write {
                TIKV_EMBED_UNDETERMINED
            } else {
                TIKV_EMBED_PRE_SUBMIT_ERROR
            }
        }
        local::FastPrewriteOutcome::Fallback => TIKV_EMBED_WOULD_BLOCK,
    }
}

/// Non-blocking zero-protobuf optimistic 1PC `Prewrite`. Runs latch acquire,
/// local snapshot, MVCC processing, and Raft proposal submission synchronously
/// on the calling thread, then delivers Raft commit/apply completion via
/// [`tikv_embed_set_done_v2`].
///
/// # Safety
///
/// All non-empty input pointers must be readable for their lengths; `ctx`,
/// `out_len`, `heap_out`, and `meta_out` must be valid; if `out_cap > 0`,
/// `out_buf` must be writable for `out_cap` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_prewrite_submit(
    token: u64,
    ctx: *const TikvEmbedCtx,
    request_source: *const u8,
    request_source_len: usize,
    resource_group_name: *const u8,
    resource_group_name_len: usize,
    mutations_buf: *const u8,
    mutations_len: usize,
    mutation_count: usize,
    primary: *const u8,
    primary_len: usize,
    start_version: u64,
    lock_ttl: u64,
    txn_size: u64,
    min_commit_ts: u64,
    max_commit_ts: u64,
    expected_prev_commit_ts: u64,
    assertion_level: i32,
    skip_constraint_check: u8,
    out_buf: *mut u8,
    out_cap: usize,
    out_len: *mut usize,
    heap_out: *mut *mut u8,
    meta_out: *mut TikvEmbedSyncMeta,
) -> i32 {
    if out_len.is_null() || heap_out.is_null() || meta_out.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    unsafe {
        *out_len = 0;
        *heap_out = std::ptr::null_mut();
        *meta_out = TikvEmbedSyncMeta::default();
    }
    if ctx.is_null() || mutation_count == 0 || primary_len == 0 {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let Some(&done) = DONE.get() else {
        return TIKV_EMBED_UNAVAILABLE;
    };
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let fast_ctx = match unsafe {
        to_fast_context(
            &*ctx,
            request_source,
            request_source_len,
            resource_group_name,
            resource_group_name_len,
        )
    } {
        Ok(c) => c,
        Err(code) => return code,
    };
    let Some(packed_muts) = (unsafe { checked_slice(mutations_buf, mutations_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let Some(primary_slice) = (unsafe { checked_slice(primary, primary_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    if mutation_count > packed_muts.len() / 16 {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let entered_async_write = AtomicBool::new(false);
    let mut done_state: Option<Arc<PrewriteDoneState>> = None;
    match catch_unwind(AssertUnwindSafe(|| {
        let mut mutations: Vec<local::FastPrewriteMutation<'_>> =
            Vec::with_capacity(mutation_count);
        let mut pos = 0usize;
        for _ in 0..mutation_count {
            if packed_muts.len() - pos < 16 {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let op = i32::from_le_bytes(packed_muts[pos..pos + 4].try_into().unwrap());
            let assertion = i32::from_le_bytes(packed_muts[pos + 4..pos + 8].try_into().unwrap());
            let klen =
                u32::from_le_bytes(packed_muts[pos + 8..pos + 12].try_into().unwrap()) as usize;
            let vlen =
                u32::from_le_bytes(packed_muts[pos + 12..pos + 16].try_into().unwrap()) as usize;
            pos += 16;
            if packed_muts.len() - pos < klen {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let key = &packed_muts[pos..pos + klen];
            pos += klen;
            if packed_muts.len() - pos < vlen {
                return TIKV_EMBED_BAD_REQUEST;
            }
            let value = &packed_muts[pos..pos + vlen];
            pos += vlen;
            mutations.push(local::FastPrewriteMutation {
                op,
                assertion,
                key,
                value,
            });
        }
        if pos != packed_muts.len() {
            return TIKV_EMBED_BAD_REQUEST;
        }
        if mutations.len() > 1 {
            if mutations.len() <= 8 {
                for i in 1..mutations.len() {
                    for j in 0..i {
                        if mutations[i].key == mutations[j].key {
                            return TIKV_EMBED_WOULD_BLOCK;
                        }
                    }
                }
            } else {
                let mut seen = std::collections::HashSet::with_capacity(mutations.len());
                for m in &mutations {
                    if !seen.insert(m.key) {
                        return TIKV_EMBED_WOULD_BLOCK;
                    }
                }
            }
        }
        let fast_req = local::FastPrewriteRequest {
            ctx: fast_ctx,
            mutations: &mutations,
            primary: primary_slice,
            start_version,
            lock_ttl,
            txn_size,
            min_commit_ts,
            max_commit_ts,
            expected_prev_commit_ts,
            assertion_level,
            skip_constraint_check: skip_constraint_check != 0,
            entered_async_write: Some(&entered_async_write),
        };
        IN_FLIGHT_ASYNC.fetch_add(1, Ordering::SeqCst);
        let state = Arc::new(PrewriteDoneState {
            completed: AtomicBool::new(false),
            armed: AtomicBool::new(false),
            handle_dropped: AtomicBool::new(false),
            _async_guard: AsyncGuard,
        });
        done_state = Some(state.clone());
        let handle = PrewriteDoneHandle {
            state: state.clone(),
            done,
            token,
            finished: false,
        };
        let on_done = Box::new(move |res: Option<local::FastPrewriteResponse>| {
            handle.finish(res);
        });
        match local::try_prewrite_submit_fast(fast_req, on_done) {
            local::FastPrewriteSubmit::Pending(fut) => {
                done_state = None;
                state.armed.store(true, Ordering::SeqCst);
                if state.handle_dropped.load(Ordering::SeqCst)
                    && !state.completed.swap(true, Ordering::AcqRel)
                {
                    complete_prewrite_done(
                        done,
                        token,
                        Some(local::FastPrewriteResponse {
                            outcome: local::FastPrewriteOutcome::WriteError(
                                "async 1pc prewrite callback handle dropped without completion"
                                    .to_owned(),
                            ),
                            total_rpc_wall_time_ns: 0,
                            process_wall_time_ns: 0,
                            wait_wall_time_ns: 0,
                            get_snapshot_nanos: 0,
                            total_versions: 0,
                            processed_versions: 0,
                            processed_versions_size: 0,
                        }),
                    );
                }
                poll_future_notify(async move {
                    let _fallback = PrewritePanicFallback { state, done, token };
                    let _ = AssertUnwindSafe(fut).catch_unwind().await;
                });
                TIKV_EMBED_PENDING
            }
            local::FastPrewriteSubmit::Fallback => TIKV_EMBED_WOULD_BLOCK,
            local::FastPrewriteSubmit::Immediate(Ok(resp)) => unsafe {
                write_prewrite_response_sync(
                    resp,
                    entered_async_write.load(Ordering::Acquire),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                    meta_out,
                )
            },
            local::FastPrewriteSubmit::Immediate(Err(e)) => {
                unsafe {
                    write_value_out(
                        e.to_string().into_bytes(),
                        out_buf,
                        out_cap,
                        out_len,
                        heap_out,
                    );
                }
                done_state = None;
                if Arc::strong_count(&state) > 1 {
                    state.armed.store(true, Ordering::SeqCst);
                    if !state.handle_dropped.load(Ordering::SeqCst) {
                        TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
                    } else if state.completed.swap(true, Ordering::AcqRel) {
                        TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
                    } else if entered_async_write.load(Ordering::Acquire) {
                        TIKV_EMBED_UNDETERMINED
                    } else {
                        TIKV_EMBED_PRE_SUBMIT_ERROR
                    }
                } else if state.completed.swap(true, Ordering::AcqRel) {
                    TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
                } else if entered_async_write.load(Ordering::Acquire) {
                    TIKV_EMBED_UNDETERMINED
                } else {
                    TIKV_EMBED_PRE_SUBMIT_ERROR
                }
            }
        }
    })) {
        Ok(code) => code,
        Err(_) => {
            unsafe {
                write_value_out(
                    b"local request panicked".to_vec(),
                    out_buf,
                    out_cap,
                    out_len,
                    heap_out,
                );
            }
            let entered = entered_async_write.load(Ordering::Acquire);
            classify_prewrite_panic_state(done_state, entered)
        }
    }
}

/// Asynchronously dispatches one encoded `BatchCommandsRequest.Request` to the
/// local store.
///
/// * `TIKV_EMBED_PENDING`: the request is accepted and running; the callback
///   installed by [`tikv_embed_set_done_v2`] is called exactly once with
///   `token`.
/// * `TIKV_EMBED_UNAVAILABLE` (use gRPC; also before a callback is installed)
///   or `TIKV_EMBED_BAD_REQUEST` (the request does not decode): not accepted,
///   no callback.
///
/// # Safety
///
/// `req` must point to `req_len` readable bytes during the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_submit(req: *const u8, req_len: usize, token: u64) -> i32 {
    catch_unwind(AssertUnwindSafe(|| unsafe {
        tikv_embed_submit_inner(req, req_len, token)
    }))
    .unwrap_or(TIKV_EMBED_ERROR)
}

unsafe fn tikv_embed_submit_inner(req: *const u8, req_len: usize, token: u64) -> i32 {
    let _sync_guard = SyncActiveGuard::enter();
    let Some(&done) = DONE.get() else {
        return TIKV_EMBED_UNAVAILABLE;
    };
    if !local::is_ready() {
        return TIKV_EMBED_UNAVAILABLE;
    }
    let Some(bytes) = (unsafe { checked_slice(req, req_len) }) else {
        return TIKV_EMBED_BAD_REQUEST;
    };
    let mut request = BatchCommandsRequestRequest::new();
    if request.merge_from_bytes(bytes).is_err() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    // Increment `IN_FLIGHT_ASYNC` before `local::call` so `tikv_embed_stop`
    // cannot observe `IN_FLIGHT_ASYNC == 0` between `local::call`'s
    // `ActiveGuard` drop and future submission.
    IN_FLIGHT_ASYNC.fetch_add(1, Ordering::SeqCst);
    let guard = AsyncGuard;
    let fut = match catch_unwind(AssertUnwindSafe(|| local::call(request))) {
        Ok(Some(fut)) => fut,
        Ok(None) => return TIKV_EMBED_UNAVAILABLE,
        Err(_) => return TIKV_EMBED_ERROR,
    };
    poll_future_notify(async move {
        let _guard = guard;
        let res = AssertUnwindSafe(fut).catch_unwind().await;
        let (code, buf) = catch_unwind(AssertUnwindSafe(|| encode_response_checked(res)))
            .unwrap_or_else(|_| (TIKV_EMBED_ERROR, b"encode response panicked".to_vec()));
        complete(done, token, code, buf);
    });
    TIKV_EMBED_PENDING
}

/// Writes the local store's health feedback, an encoded
/// `kvrpcpb.HealthFeedback`, to `*out` (release it with [`tikv_embed_free`])
/// and the interval in milliseconds after which to ask again to
/// `*interval_ms`. Returns `TIKV_EMBED_UNAVAILABLE` if the store is not ready
/// or health feedback is disabled (`server.health-feedback-interval = 0`).
///
/// # Safety
///
/// `out`, `out_len` and `interval_ms` must be writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_health_feedback(
    out: *mut *mut u8,
    out_len: *mut usize,
    interval_ms: *mut u64,
) -> i32 {
    catch_unwind(AssertUnwindSafe(|| unsafe {
        tikv_embed_health_feedback_inner(out, out_len, interval_ms)
    }))
    .unwrap_or(TIKV_EMBED_ERROR)
}

unsafe fn tikv_embed_health_feedback_inner(
    out: *mut *mut u8,
    out_len: *mut usize,
    interval_ms: *mut u64,
) -> i32 {
    if out.is_null() || out_len.is_null() || interval_ms.is_null() {
        return TIKV_EMBED_BAD_REQUEST;
    }
    let _sync_guard = SyncActiveGuard::enter();
    // SAFETY: checked non-null above; caller guarantees writability.
    unsafe {
        *out = std::ptr::null_mut();
        *out_len = 0;
        *interval_ms = 0;
    }
    let Ok(Some((feedback, interval))) = catch_unwind(local::health_feedback) else {
        return TIKV_EMBED_UNAVAILABLE;
    };
    let buf = match feedback.write_to_bytes() {
        Ok(b) if b.len() <= i32::MAX as usize => b,
        _ => return TIKV_EMBED_ERROR,
    };
    into_raw(buf, out, out_len);
    let ms = if interval.is_zero() {
        0
    } else {
        (interval.as_millis().min(u64::MAX as u128) as u64).max(1)
    };
    // SAFETY: guaranteed by the caller.
    unsafe { *interval_ms = ms };
    TIKV_EMBED_OK
}

/// Releases a heap buffer returned via `*heap_out` from `tikv_embed_*_sync` or
/// `*out` from [`tikv_embed_health_feedback`]. Do NOT pass buffers borrowed in
/// [`DoneFn`].
///
/// # Safety
///
/// `ptr` and `len` must come from one of those heap-allocated buffers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tikv_embed_free(ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    // SAFETY: the buffer was created by `into_raw` with this length.
    unsafe {
        drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)));
    }
}

/// Stops TiKV and waits up to `timeout_ms` for it to exit. With `graceful`
/// set, leaders are transferred away first
/// (`server.graceful-shutdown-timeout`).
#[unsafe(no_mangle)]
pub extern "C" fn tikv_embed_stop(graceful: bool, timeout_ms: u64) -> i32 {
    catch_unwind(|| {
        let deadline = Instant::now().checked_add(Duration::from_millis(timeout_ms));
        {
            let Ok(mut guard) = RUNTIME.lock() else {
                return TIKV_EMBED_ERROR;
            };
            local::set_drain_timeout(Duration::from_millis(timeout_ms));
            let Some(runtime) = guard.as_mut() else {
                local::request_stop();
                tikv_util::thread_group::mark_shutdown();
                let wait_until =
                    deadline.or_else(|| Instant::now().checked_add(Duration::from_secs(1)));
                while has_in_flight_sync() || IN_FLIGHT_ASYNC.load(Ordering::SeqCst) > 0 {
                    if wait_until.is_some_and(|d| Instant::now() >= d) {
                        let _ = disable_and_drain_callbacks(
                            Instant::now().checked_add(Duration::from_millis(200)),
                        );
                        return TIKV_EMBED_TIMEOUT;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                let drained = disable_and_drain_callbacks(wait_until);
                return if drained {
                    TIKV_EMBED_OK
                } else {
                    TIKV_EMBED_TIMEOUT
                };
            };
            let event = if graceful {
                ServiceEvent::GracefulShutdown
            } else {
                ServiceEvent::Exit
            };
            // Send shutdown event BEFORE `local::request_stop()` (`C-04`) while
            // holding `RUNTIME.lock()` so `tikv-embed-main` never misses the
            // shutdown event and `tikv_embed_start_inner` cannot overwrite
            // `STOP_REQUESTED`.
            let _ = runtime.service_event_tx.send(event);
            local::request_stop();
            tikv_util::thread_group::mark_shutdown();
        }

        while STATE.load(Ordering::SeqCst) != STATE_EXITED {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                let grace = Instant::now().checked_add(Duration::from_millis(200));
                let _ = disable_and_drain_callbacks(grace);
                return TIKV_EMBED_TIMEOUT;
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        let handle = RUNTIME
            .lock()
            .ok()
            .and_then(|mut g| g.as_mut().and_then(|r| r.thread.take()));
        if let Some(handle) = handle {
            let _ = handle.join();
        }
        // Drain any remaining in-flight sync FFI calls and async futures within
        // `deadline`, then disable and drain active callbacks so Go runtime
        // teardown cannot be entered while Rust code is still executing (`C-02`).
        let mut timed_out = false;
        while has_in_flight_sync() || IN_FLIGHT_ASYNC.load(Ordering::SeqCst) > 0 {
            if deadline.is_some_and(|d| Instant::now() >= d) {
                timed_out = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let cb_deadline = if timed_out {
            Instant::now().checked_add(Duration::from_millis(200))
        } else {
            deadline
        };
        if !disable_and_drain_callbacks(cb_deadline) {
            timed_out = true;
        }
        if timed_out {
            TIKV_EMBED_TIMEOUT
        } else {
            TIKV_EMBED_OK
        }
    })
    .unwrap_or(TIKV_EMBED_ERROR)
}

#[cfg(test)]
mod tests {
    use std::{
        ffi::CString,
        sync::{Condvar, Mutex},
    };

    use futures::{FutureExt, future::BoxFuture};
    use kvproto::tikvpb::{BatchCommandsRequestRequest, BatchCommandsResponseResponse};
    use tikv::server::{Error, local::LocalKvService};

    use super::*;

    #[derive(Clone)]
    struct Echo;

    impl LocalKvService for Echo {
        fn call(
            &self,
            req: BatchCommandsRequestRequest,
        ) -> BoxFuture<'static, Result<BatchCommandsResponseResponse, Error>> {
            async move {
                // Answer from another thread, as TiKV's pools do.
                let (tx, rx) = futures::channel::oneshot::channel();
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(20));
                    let _ = tx.send(req.has_get());
                });
                let mut resp = BatchCommandsResponseResponse::default();
                if rx.await.unwrap() {
                    resp.mut_get().set_value(b"v".to_vec());
                }
                Ok(resp)
            }
            .boxed()
        }

        fn try_get_sync_fast(
            &mut self,
            req: local::FastGetRequest<'_>,
        ) -> Option<Result<local::FastGetResponse, Error>> {
            if req.key == b"block" {
                return None;
            }
            if req.ctx.has_keyspace_id {
                assert_eq!(req.ctx.api_version, 2);
                assert_eq!(req.ctx.keyspace_id, 42);
            }
            let value = match req.key {
                b"missing" => None,
                b"big" => Some(vec![b'y'; 256]),
                _ => Some(b"fast-v".to_vec()),
            };
            assert_eq!(req.ctx.resolved_locks_len, 1);
            assert_eq!(req.ctx.resolved_locks[0], 42);
            Some(Ok(local::FastGetResponse {
                value,
                commit_ts: if req.need_commit_ts { 42 } else { 0 },
                total_rpc_wall_time_ns: 1200,
                process_wall_time_ns: 700,
                wait_wall_time_ns: 300,
                get_snapshot_nanos: 300,
                total_versions: 2,
                processed_versions: 1,
                processed_versions_size: 6,
            }))
        }

        fn try_batch_get_sync_fast(
            &mut self,
            req: local::FastBatchGetRequest<'_>,
        ) -> Option<Result<local::FastBatchGetResponse, Error>> {
            let mut pairs = Vec::new();
            for &k in req.keys {
                if k == b"block" {
                    return None;
                }
                if k == b"missing" {
                    continue;
                }
                let val = if k == b"big" {
                    vec![b'z'; 256]
                } else {
                    let mut v = b"bg-".to_vec();
                    v.extend_from_slice(k);
                    v
                };
                pairs.push(local::FastKvPair {
                    key: k.to_vec(),
                    value: val,
                    commit_ts: if req.need_commit_ts { 77 } else { 0 },
                });
            }
            Some(Ok(local::FastBatchGetResponse {
                pairs,
                total_rpc_wall_time_ns: 1400,
                process_wall_time_ns: 800,
                wait_wall_time_ns: 200,
                get_snapshot_nanos: 200,
                total_versions: req.keys.len() as u64,
                processed_versions: req.keys.len() as u64,
                processed_versions_size: 16,
            }))
        }

        fn try_pessimistic_lock_sync_fast(
            &mut self,
            req: local::FastPessLockRequest<'_>,
        ) -> Option<Result<local::FastPessLockResponse, Error>> {
            if req.key == b"block" {
                return None;
            }
            let key_result = match req.key {
                b"missing" => local::FastPessLockKeyResult::Value(None),
                b"conflict" => local::FastPessLockKeyResult::LockedWithConflict {
                    value: Some(b"conf-v".to_vec()),
                    conflict_ts: 999,
                },
                b"exists" => local::FastPessLockKeyResult::Existence(true),
                b"empty" => local::FastPessLockKeyResult::Empty,
                _ => local::FastPessLockKeyResult::Value(Some(b"lock-v".to_vec())),
            };
            Some(Ok(local::FastPessLockResponse {
                key_result,
                total_rpc_wall_time_ns: 1500,
                process_nanos: 900,
                get_snapshot_nanos: 200,
                total_versions: 1,
                processed_versions: 1,
                processed_versions_size: 6,
            }))
        }

        fn try_pessimistic_lock_batch_sync_fast(
            &mut self,
            req: local::FastPessLockBatchRequest<'_>,
        ) -> Option<Result<local::FastPessLockBatchResponse, Error>> {
            let mut results = Vec::with_capacity(req.keys.len());
            for k in req.keys {
                if k.key == b"block" {
                    return None;
                }
                let kr = match k.key {
                    b"missing" => local::FastPessLockKeyResult::Value(None),
                    b"conflict" => local::FastPessLockKeyResult::LockedWithConflict {
                        value: Some(b"conf-v".to_vec()),
                        conflict_ts: 999,
                    },
                    b"exists" => local::FastPessLockKeyResult::Existence(true),
                    b"empty" => local::FastPessLockKeyResult::Empty,
                    _ => {
                        let mut v = b"pl-".to_vec();
                        v.extend_from_slice(k.key);
                        local::FastPessLockKeyResult::Value(Some(v))
                    }
                };
                results.push(kr);
            }
            Some(Ok(local::FastPessLockBatchResponse {
                results,
                total_rpc_wall_time_ns: 1600,
                process_nanos: 950,
                get_snapshot_nanos: 210,
                total_versions: req.keys.len() as u64,
                processed_versions: req.keys.len() as u64,
                processed_versions_size: 12,
            }))
        }

        fn try_cop_sync_fast(
            &mut self,
            req: local::FastCopRequest<'_>,
        ) -> Option<Result<local::FastCopResponse, Error>> {
            if req.data == b"block" {
                return None;
            }
            let data = if req.data == b"big" {
                vec![b'c'; 256]
            } else {
                let mut out = b"cop:".to_vec();
                out.extend_from_slice(req.data);
                out.push(b':');
                out.extend_from_slice(&(req.ranges.len() as u8).to_string().into_bytes());
                out
            };
            let range = if req.paging_size > 0 {
                Some((b"next_s".to_vec(), b"next_e".to_vec()))
            } else {
                None
            };
            Some(Ok(local::FastCopResponse {
                data,
                range,
                is_cache_hit: req.is_cache_enabled,
                can_be_cached: true,
                cache_last_version: 55,
                latest_buckets_version: req.ctx.buckets_version + 1,
                total_rpc_wall_time_ns: 2000,
                process_wall_time_ns: 1200,
                wait_wall_time_ns: 300,
                kv_read_wall_time_ns: 900,
                get_snapshot_nanos: 300,
                total_versions: 10,
                processed_versions: 5,
                processed_versions_size: 128,
            }))
        }

        fn try_prewrite_submit_fast(
            &mut self,
            req: local::FastPrewriteRequest<'_>,
            on_done: Box<dyn FnOnce(Option<local::FastPrewriteResponse>) + Send>,
        ) -> local::FastPrewriteSubmit {
            let key = req.mutations[0].key;
            if key == b"block" {
                return local::FastPrewriteSubmit::Fallback;
            }
            if key == b"pre_submit_err" {
                return local::FastPrewriteSubmit::Immediate(Err(
                    tikv::server::Error::ClusterIDMisMatch {
                        request_id: 1,
                        cluster_id: 2,
                    },
                ));
            }
            if key == b"imm_err_after_async_write" {
                if let Some(entered) = req.entered_async_write {
                    entered.store(true, Ordering::SeqCst);
                }
                drop(on_done);
                return local::FastPrewriteSubmit::Immediate(Err(
                    tikv::server::Error::ClusterIDMisMatch {
                        request_id: 1,
                        cluster_id: 2,
                    },
                ));
            }
            if key == b"imm_err_after_async_write_bg_drop_cb" {
                if let Some(entered) = req.entered_async_write {
                    entered.store(true, Ordering::SeqCst);
                }
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(30));
                    drop(on_done);
                });
                return local::FastPrewriteSubmit::Immediate(Err(
                    tikv::server::Error::ClusterIDMisMatch {
                        request_id: 1,
                        cluster_id: 2,
                    },
                ));
            }
            if key == b"panic_pre_async_write" {
                drop(on_done);
                panic!("simulated panic strictly before engine.async_write");
            }
            if key == b"panic_after_async_write_before_pending" {
                if let Some(entered) = req.entered_async_write {
                    entered.store(true, Ordering::SeqCst);
                }
                drop(on_done);
                panic!("simulated panic after engine.async_write before Pending");
            }
            if key == b"panic_after_async_write_with_late_cb" {
                if let Some(entered) = req.entered_async_write {
                    entered.store(true, Ordering::SeqCst);
                }
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(30));
                    on_done(Some(local::FastPrewriteResponse {
                        outcome: local::FastPrewriteOutcome::WriteError(
                            "late callback after outer panic".to_owned(),
                        ),
                        total_rpc_wall_time_ns: 0,
                        process_wall_time_ns: 0,
                        wait_wall_time_ns: 0,
                        get_snapshot_nanos: 0,
                        total_versions: 0,
                        processed_versions: 0,
                        processed_versions_size: 0,
                    }));
                });
                panic!("simulated outer panic while background task retains on_done");
            }
            if key == b"zero_commit_ts_sync" {
                return local::FastPrewriteSubmit::Immediate(Ok(local::FastPrewriteResponse {
                    outcome: local::FastPrewriteOutcome::Committed {
                        one_pc_commit_ts: 0,
                    },
                    total_rpc_wall_time_ns: 0,
                    process_wall_time_ns: 0,
                    wait_wall_time_ns: 0,
                    get_snapshot_nanos: 0,
                    total_versions: 0,
                    processed_versions: 0,
                    processed_versions_size: 0,
                }));
            }
            if key == b"zero_commit_ts_async" {
                if let Some(entered) = req.entered_async_write {
                    entered.store(true, Ordering::SeqCst);
                }
                return local::FastPrewriteSubmit::Pending(
                    async move {
                        on_done(Some(local::FastPrewriteResponse {
                            outcome: local::FastPrewriteOutcome::Committed {
                                one_pc_commit_ts: 0,
                            },
                            total_rpc_wall_time_ns: 0,
                            process_wall_time_ns: 0,
                            wait_wall_time_ns: 0,
                            get_snapshot_nanos: 0,
                            total_versions: 0,
                            processed_versions: 0,
                            processed_versions_size: 0,
                        }));
                    }
                    .boxed(),
                );
            }
            if key == b"epoch_fallback" {
                return local::FastPrewriteSubmit::Pending(
                    async move {
                        on_done(Some(local::FastPrewriteResponse {
                            outcome: local::FastPrewriteOutcome::Fallback,
                            total_rpc_wall_time_ns: 0,
                            process_wall_time_ns: 0,
                            wait_wall_time_ns: 0,
                            get_snapshot_nanos: 0,
                            total_versions: 0,
                            processed_versions: 0,
                            processed_versions_size: 0,
                        }));
                    }
                    .boxed(),
                );
            }
            if key == b"write_err" {
                return local::FastPrewriteSubmit::Pending(
                    async move {
                        on_done(Some(local::FastPrewriteResponse {
                            outcome: local::FastPrewriteOutcome::WriteError(
                                "post-proposal stale command".to_owned(),
                            ),
                            total_rpc_wall_time_ns: 0,
                            process_wall_time_ns: 0,
                            wait_wall_time_ns: 0,
                            get_snapshot_nanos: 0,
                            total_versions: 0,
                            processed_versions: 0,
                            processed_versions_size: 0,
                        }));
                    }
                    .boxed(),
                );
            }
            if key == b"panic_before_done" {
                return local::FastPrewriteSubmit::Pending(
                    async move {
                        let _keep = on_done;
                        panic!("simulated post-proposal panic before on_done");
                    }
                    .boxed(),
                );
            }
            if key == b"panic_after_done" {
                let min_commit_ts = req.min_commit_ts;
                return local::FastPrewriteSubmit::Pending(
                    async move {
                        on_done(Some(local::FastPrewriteResponse {
                            outcome: local::FastPrewriteOutcome::Committed {
                                one_pc_commit_ts: min_commit_ts + 2,
                            },
                            total_rpc_wall_time_ns: 100,
                            process_wall_time_ns: 50,
                            wait_wall_time_ns: 50,
                            get_snapshot_nanos: 10,
                            total_versions: 1,
                            processed_versions: 1,
                            processed_versions_size: 8,
                        }));
                        panic!("simulated panic after on_done");
                    }
                    .boxed(),
                );
            }
            if key == b"conflict" {
                return local::FastPrewriteSubmit::Immediate(Ok(local::FastPrewriteResponse {
                    outcome: local::FastPrewriteOutcome::WriteConflict {
                        start_ts: req.start_version,
                        conflict_ts: 50,
                        conflict_commit_ts: 55,
                        reason: 1,
                        key: key.to_vec(),
                        primary: req.primary.to_vec(),
                    },
                    total_rpc_wall_time_ns: 500,
                    process_wall_time_ns: 300,
                    wait_wall_time_ns: 0,
                    get_snapshot_nanos: 100,
                    total_versions: 1,
                    processed_versions: 1,
                    processed_versions_size: 4,
                }));
            }
            let min_commit_ts = req.min_commit_ts;
            local::FastPrewriteSubmit::Pending(
                async move {
                    on_done(Some(local::FastPrewriteResponse {
                        outcome: local::FastPrewriteOutcome::Committed {
                            one_pc_commit_ts: min_commit_ts + 2,
                        },
                        total_rpc_wall_time_ns: 1000,
                        process_wall_time_ns: 600,
                        wait_wall_time_ns: 400,
                        get_snapshot_nanos: 100,
                        total_versions: 1,
                        processed_versions: 1,
                        processed_versions_size: 8,
                    }));
                }
                .boxed(),
            )
        }

        fn clone_box(&self) -> Box<dyn LocalKvService> {
            Box::new(self.clone())
        }
    }

    static DONE_CALLS: Mutex<Vec<(u64, i32, Vec<u8>)>> = Mutex::new(Vec::new());
    static DONE_CV: Condvar = Condvar::new();

    extern "C" fn record(token: u64, code: i32, resp: *const u8, len: usize) {
        // SAFETY: `resp` is borrowed from `complete` for the duration of this call.
        let data = if resp.is_null() || len == 0 {
            Vec::new()
        } else {
            unsafe { std::slice::from_raw_parts(resp, len) }.to_vec()
        };
        DONE_CALLS.lock().unwrap().push((token, code, data));
        DONE_CV.notify_all();
    }

    #[test]
    fn test_submit_calls_back_once() {
        let req = {
            let mut r = BatchCommandsRequestRequest::default();
            r.mut_get().set_key(b"k".to_vec());
            r.write_to_bytes().unwrap()
        };
        let submit = |bytes: &[u8], token: u64| -> i32 {
            unsafe { tikv_embed_submit(bytes.as_ptr(), bytes.len(), token) }
        };
        assert_eq!(tikv_embed_abi_version(), 5);
        assert_eq!(tikv_embed_abi_version(), TIKV_EMBED_ABI_VERSION);
        assert_eq!(
            unsafe { tikv_embed_engine_info(std::ptr::null_mut()) },
            TIKV_EMBED_BAD_REQUEST
        );
        let mut engine_info = std::mem::MaybeUninit::<TikvEmbedEngineInfo>::zeroed();
        assert_eq!(
            unsafe { tikv_embed_engine_info(engine_info.as_mut_ptr()) },
            TIKV_EMBED_OK
        );
        let engine_info = unsafe { engine_info.assume_init() };
        assert_eq!(engine_info.abi_version, 5);
        assert_eq!(engine_info.api_version, TIKV_EMBED_API_VERSION);
        assert_eq!(engine_info.engine_kind, TIKV_EMBED_ENGINE_CLASSIC_TIKV);
        assert_eq!(
            engine_info.info_size,
            std::mem::size_of::<TikvEmbedEngineInfo>() as u32
        );
        assert_eq!(
            engine_info.ctx_size,
            std::mem::size_of::<TikvEmbedCtx>() as u32
        );
        assert_eq!(
            engine_info.sync_meta_size,
            std::mem::size_of::<TikvEmbedSyncMeta>() as u32
        );
        assert_ne!(
            engine_info.capabilities & TIKV_EMBED_CAP_COP_MAX_KEYS_READ,
            0
        );
        assert_eq!(
            unsafe { CStr::from_ptr(engine_info.engine_name) }
                .to_str()
                .unwrap(),
            "tikv"
        );
        assert!(
            !unsafe { CStr::from_ptr(engine_info.engine_git_hash) }
                .to_str()
                .unwrap()
                .is_empty()
        );
        // Invalid --labels / --capacity must return BAD_REQUEST (never abort across
        // extern "C") and leave STATE_IDLE so subsequent calls do not return
        // ALREADY_STARTED.
        let bad_label = CString::new("--labels=badlabel").unwrap();
        let bad_argv = [bad_label.as_ptr()];
        assert_eq!(
            unsafe { tikv_embed_start(bad_argv.as_ptr(), 1) },
            TIKV_EMBED_BAD_REQUEST
        );
        let bad_cap = CString::new("--capacity=not-a-size").unwrap();
        let bad_cap_argv = [bad_cap.as_ptr()];
        assert_eq!(
            unsafe { tikv_embed_start(bad_cap_argv.as_ptr(), 1) },
            TIKV_EMBED_BAD_REQUEST
        );
        // Null callback pointer is safely ignored.
        tikv_embed_set_done_v2(None);
        // No callback installed yet: not accepted.
        assert_eq!(submit(&req, 1), TIKV_EMBED_UNAVAILABLE);
        tikv_embed_set_done_v2(Some(record));
        // Not ready: not accepted.
        assert_eq!(submit(&req, 2), TIKV_EMBED_UNAVAILABLE);

        local::enable_embedded();
        local::register(9, Box::new(Echo));
        local::set_ready(true);
        let garbage = [0xffu8; 4];
        assert_eq!(submit(&garbage, 3), TIKV_EMBED_BAD_REQUEST);

        // Asynchronous submission returns PENDING immediately and invokes the callback
        // once.
        DONE_CALLS.lock().unwrap().clear();
        let start = Instant::now();
        for token in 10..20 {
            assert_eq!(submit(&req, token), TIKV_EMBED_PENDING);
        }
        assert!(
            start.elapsed() < Duration::from_millis(20),
            "submit waited for the response"
        );
        let mut done = DONE_CALLS.lock().unwrap();
        while done.len() < 10 {
            let (d, timeout) = DONE_CV.wait_timeout(done, Duration::from_secs(5)).unwrap();
            assert!(!timeout.timed_out(), "callbacks missing: {}", d.len());
            done = d;
        }
        let mut tokens: Vec<_> = done.iter().map(|(t, ..)| *t).collect();
        tokens.sort_unstable();
        assert_eq!(tokens, (10..20).collect::<Vec<_>>());
        for (_, code, data) in done.iter() {
            assert_eq!(*code, TIKV_EMBED_OK);
            let resp = protobuf::parse_from_bytes::<BatchCommandsResponseResponse>(data).unwrap();
            assert_eq!(resp.get_get().get_value(), b"v");
        }
        drop(done);

        // Zero-protobuf fast Get ABI (V1 & V2): hit (inline), missing, heap overflow,
        // and WOULD_BLOCK.
        {
            let c_ctx = TikvEmbedCtx {
                region_id: 1,
                epoch_conf_ver: 1,
                epoch_version: 1,
                peer_id: 2,
                peer_store_id: 9,
                peer_role: 0,
                term: 3,
                cluster_id: 0,
                max_execution_duration_ms: 1000,
                override_priority: 0,
                buckets_version: 7,
                task_id: 11,
                resolved_locks: [42, 0, 0, 0],
                penalty_total_cpu_time_ms: 0.0,
                penalty_write_bytes: 0.0,
                priority: 0,
                isolation_level: 0,
                api_version: 0,
                request_origin: 1,
                busy_threshold_ms: 0,
                keyspace_id: 0,
                not_fill_cache: 0,
                sync_log: 0,
                record_time_stat: 1,
                record_scan_stat: 1,
                resolved_locks_len: 1,
                has_keyspace_id: 0,
            };
            let src = b"external_test";
            let rg = b"default";
            let mut buf = [0u8; 32];
            let mut out_len = 0usize;
            let mut heap_out = std::ptr::null_mut();
            let mut meta = TikvEmbedSyncMeta::default();
            let rc = unsafe {
                tikv_embed_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"k".as_ptr(),
                    1,
                    100,
                    1,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(heap_out.is_null());
            assert_eq!(meta.not_found, 0);
            assert_eq!(meta.commit_ts, 42);
            assert_eq!(meta.processed_versions, 1);
            assert_eq!(&buf[..out_len], b"fast-v");

            let mut v2_ctx = c_ctx;
            v2_ctx.api_version = 2;
            v2_ctx.has_keyspace_id = 1;
            v2_ctx.keyspace_id = 42;
            let rc = unsafe {
                tikv_embed_get_sync(
                    &v2_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"k".as_ptr(),
                    1,
                    100,
                    1,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert_eq!(&buf[..out_len], b"fast-v");

            let rc = unsafe {
                tikv_embed_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"missing".as_ptr(),
                    7,
                    100,
                    0,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert_eq!(meta.not_found, 1);
            assert_eq!(out_len, 0);

            let rc = unsafe {
                tikv_embed_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"big".as_ptr(),
                    3,
                    100,
                    0,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(!heap_out.is_null());
            let data = unsafe { std::slice::from_raw_parts(heap_out, out_len) }.to_vec();
            unsafe { tikv_embed_free(heap_out, out_len) };
            assert_eq!(data, vec![b'y'; 256]);

            let rc = unsafe {
                tikv_embed_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"block".as_ptr(),
                    5,
                    100,
                    0,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_WOULD_BLOCK);

            // Zero-protobuf fast PessimisticLock ABI: value, conflict, and WOULD_BLOCK.
            let rc = unsafe {
                tikv_embed_pessimistic_lock_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"k".as_ptr(),
                    1,
                    0,
                    b"p".as_ptr(),
                    1,
                    100,
                    3000,
                    101,
                    0,
                    102,
                    0,
                    1,
                    1,
                    0,
                    0,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(heap_out.is_null());
            assert_eq!(meta.key_result_type, TIKV_EMBED_PESS_RES_VALUE);
            assert_eq!(meta.not_found, 0);
            assert_eq!(meta.key_existence, 1);
            assert_eq!(&buf[..out_len], b"lock-v");

            let rc = unsafe {
                tikv_embed_pessimistic_lock_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"conflict".as_ptr(),
                    8,
                    0,
                    b"p".as_ptr(),
                    1,
                    100,
                    3000,
                    101,
                    0,
                    102,
                    1,
                    1,
                    1,
                    0,
                    0,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert_eq!(
                meta.key_result_type,
                TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT
            );
            assert_eq!(meta.locked_with_conflict_ts, 999);
            assert_eq!(&buf[..out_len], b"conf-v");

            let rc = unsafe {
                tikv_embed_pessimistic_lock_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    b"block".as_ptr(),
                    5,
                    0,
                    b"p".as_ptr(),
                    1,
                    100,
                    3000,
                    101,
                    0,
                    102,
                    0,
                    1,
                    1,
                    0,
                    0,
                    buf.as_mut_ptr(),
                    buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_WOULD_BLOCK);

            // Zero-protobuf fast BatchGet ABI: inline hit with partial miss, heap overflow,
            // bad input, and WOULD_BLOCK.
            let pack_keys = |ks: &[&[u8]]| -> Vec<u8> {
                let mut out = Vec::new();
                for k in ks {
                    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    out.extend_from_slice(k);
                }
                out
            };
            let packed = pack_keys(&[b"k1", b"missing", b"k2"]);
            let mut bg_buf = [0u8; 256];
            let rc = unsafe {
                tikv_embed_batch_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    packed.as_ptr(),
                    packed.len(),
                    3,
                    100,
                    1,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(heap_out.is_null());
            assert_eq!(meta.total_rpc_wall_time_ns, 1400);
            let mut off = 0usize;
            let pair_cnt = u32::from_le_bytes(bg_buf[off..off + 4].try_into().unwrap());
            off += 4;
            assert_eq!(pair_cnt, 2);
            for (exp_k, exp_v) in [(b"k1".as_slice(), b"bg-k1".as_slice()), (b"k2", b"bg-k2")] {
                let kl = u32::from_le_bytes(bg_buf[off..off + 4].try_into().unwrap()) as usize;
                let vl = u32::from_le_bytes(bg_buf[off + 4..off + 8].try_into().unwrap()) as usize;
                let cts = u64::from_le_bytes(bg_buf[off + 8..off + 16].try_into().unwrap());
                off += 16;
                assert_eq!(&bg_buf[off..off + kl], exp_k);
                off += kl;
                assert_eq!(&bg_buf[off..off + vl], exp_v);
                off += vl;
                assert_eq!(cts, 77);
            }
            assert_eq!(off, out_len);

            let big_packed = pack_keys(&[b"big"]);
            let mut tiny = [0u8; 8];
            let rc = unsafe {
                tikv_embed_batch_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    big_packed.as_ptr(),
                    big_packed.len(),
                    1,
                    100,
                    0,
                    tiny.as_mut_ptr(),
                    tiny.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(!heap_out.is_null());
            let heap_data = unsafe { std::slice::from_raw_parts(heap_out, out_len) }.to_vec();
            unsafe { tikv_embed_free(heap_out, out_len) };
            assert_eq!(u32::from_le_bytes(heap_data[0..4].try_into().unwrap()), 1);
            assert_eq!(
                u32::from_le_bytes(heap_data[8..12].try_into().unwrap()),
                256
            );

            let blk_packed = pack_keys(&[b"k1", b"block"]);
            let rc = unsafe {
                tikv_embed_batch_get_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    blk_packed.as_ptr(),
                    blk_packed.len(),
                    2,
                    100,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_WOULD_BLOCK);

            // Multi-key zero-protobuf PessimisticLock ABI: happy path & WOULD_BLOCK.
            let pack_pess_keys = |ks: &[(&[u8], bool)]| -> Vec<u8> {
                let mut out = Vec::new();
                for (k, sne) in ks {
                    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    out.push(if *sne { 1 } else { 0 });
                    out.extend_from_slice(k);
                }
                out
            };
            let pk = pack_pess_keys(&[(b"k1", false), (b"missing", true), (b"conflict", false)]);
            let rc = unsafe {
                tikv_embed_pessimistic_lock_batch_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    pk.as_ptr(),
                    pk.len(),
                    3,
                    b"k1".as_ptr(),
                    2,
                    100,
                    3000,
                    101,
                    0,
                    102,
                    1,
                    1,
                    1,
                    0,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(heap_out.is_null());
            assert_eq!(meta.total_rpc_wall_time_ns, 1600);
            assert_eq!(u32::from_le_bytes(bg_buf[0..4].try_into().unwrap()), 3);

            let blk_pk = pack_pess_keys(&[(b"k1", false), (b"block", false)]);
            let rc = unsafe {
                tikv_embed_pessimistic_lock_batch_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    blk_pk.as_ptr(),
                    blk_pk.len(),
                    2,
                    b"k1".as_ptr(),
                    2,
                    100,
                    3000,
                    101,
                    0,
                    102,
                    0,
                    1,
                    1,
                    0,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_WOULD_BLOCK);

            // Zero-outer-protobuf Coprocessor ABI: inline, heap overflow, and WOULD_BLOCK.
            let mut ranges = Vec::new();
            for (s, e) in [(b"a".as_slice(), b"b".as_slice()), (b"c", b"d")] {
                ranges.extend_from_slice(&(s.len() as u32).to_le_bytes());
                ranges.extend_from_slice(&(e.len() as u32).to_le_bytes());
                ranges.extend_from_slice(s);
                ranges.extend_from_slice(e);
            }
            let rc = unsafe {
                tikv_embed_cop_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    103,
                    b"dag".as_ptr(),
                    3,
                    ranges.as_ptr(),
                    ranges.len(),
                    2,
                    100,
                    1,
                    0,
                    0,
                    0,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(heap_out.is_null());
            assert_eq!(&bg_buf[..out_len], b"cop:dag:2");
            assert_eq!(meta.has_cop_range, 0);
            assert_eq!(meta.is_cache_hit, 1);
            assert_eq!(meta.can_be_cached, 1);
            assert_eq!(meta.cache_last_version, 55);
            assert_eq!(meta.latest_buckets_version, 8);
            assert_eq!(meta.kv_read_wall_time_ns, 900);

            // Paged Coprocessor inline and heap overflow.
            let rc = unsafe {
                tikv_embed_cop_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    103,
                    b"dag".as_ptr(),
                    3,
                    ranges.as_ptr(),
                    ranges.len(),
                    2,
                    100,
                    1,
                    0,
                    128,
                    0,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(heap_out.is_null());
            assert_eq!(meta.has_cop_range, 1);
            assert_eq!(meta.cop_range_start_len, 6);
            assert_eq!(meta.cop_range_end_len, 6);
            assert_eq!(&bg_buf[..out_len], b"cop:dag:2next_snext_e");

            let rc = unsafe {
                tikv_embed_cop_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    103,
                    b"big".as_ptr(),
                    3,
                    ranges.as_ptr(),
                    ranges.len(),
                    2,
                    100,
                    1,
                    0,
                    128,
                    0,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(!heap_out.is_null());
            assert_eq!(meta.has_cop_range, 1);
            assert_eq!(out_len, 256 + 12);
            let heap_slice = unsafe { std::slice::from_raw_parts(heap_out, out_len) };
            assert_eq!(&heap_slice[256..], b"next_snext_e");
            unsafe { tikv_embed_free(heap_out, out_len) };
            heap_out = std::ptr::null_mut();

            // FFI safety validation checks: null outputs, (NULL, >0) inputs,
            // excessive key_count/range_count, trailing garbage, resolved_locks_len > 4.
            assert_eq!(
                unsafe {
                    tikv_embed_get_sync(
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        std::ptr::null(),
                        4,
                        100,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_BAD_REQUEST
            );
            assert_eq!(
                unsafe {
                    tikv_embed_get_sync(
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        b"k".as_ptr(),
                        1,
                        100,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        std::ptr::null_mut(),
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_BAD_REQUEST
            );
            assert_eq!(
                unsafe {
                    tikv_embed_batch_get_sync(
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        b"abcd".as_ptr(),
                        4,
                        usize::MAX,
                        100,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_BAD_REQUEST
            );
            let mut bad_locks_ctx = c_ctx;
            bad_locks_ctx.resolved_locks_len = 5;
            assert_eq!(
                unsafe {
                    tikv_embed_get_sync(
                        &bad_locks_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        b"k".as_ptr(),
                        1,
                        100,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_WOULD_BLOCK
            );
            let mut empty_out: *mut u8 = std::ptr::NonNull::dangling().as_ptr();
            let mut empty_len: usize = 99;
            into_raw(Vec::new(), &mut empty_out, &mut empty_len);
            assert!(empty_out.is_null());
            assert_eq!(empty_len, 0);

            let rc = unsafe {
                tikv_embed_cop_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    103,
                    b"block".as_ptr(),
                    5,
                    ranges.as_ptr(),
                    ranges.len(),
                    2,
                    100,
                    0,
                    0,
                    0,
                    0,
                    0,
                    bg_buf.as_mut_ptr(),
                    bg_buf.len(),
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_WOULD_BLOCK);

            // Coprocessor heap overflow ("big") and null out_buf with out_cap > 0.
            let rc = unsafe {
                tikv_embed_cop_sync(
                    &c_ctx,
                    src.as_ptr(),
                    src.len(),
                    rg.as_ptr(),
                    rg.len(),
                    103,
                    b"big".as_ptr(),
                    3,
                    ranges.as_ptr(),
                    ranges.len(),
                    2,
                    100,
                    0,
                    0,
                    0,
                    0,
                    0,
                    std::ptr::null_mut(),
                    64,
                    &mut out_len,
                    &mut heap_out,
                    &mut meta,
                )
            };
            assert_eq!(rc, TIKV_EMBED_OK);
            assert!(!heap_out.is_null());
            assert_eq!(out_len, 256);
            unsafe { tikv_embed_free(heap_out, out_len) };
            heap_out = std::ptr::null_mut();

            // Trailing garbage in packed ranges_buf must return TIKV_EMBED_BAD_REQUEST.
            let mut bad_ranges = ranges.clone();
            bad_ranges.push(0x99);
            assert_eq!(
                unsafe {
                    tikv_embed_cop_sync(
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        103,
                        b"dag".as_ptr(),
                        3,
                        bad_ranges.as_ptr(),
                        bad_ranges.len(),
                        2,
                        100,
                        0,
                        0,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_BAD_REQUEST
            );

            // Oversized req_len (> isize::MAX) returns BAD_REQUEST safely.
            assert_eq!(
                unsafe { tikv_embed_submit(req.as_ptr(), (isize::MAX as usize) + 1, 9000) },
                TIKV_EMBED_BAD_REQUEST
            );

            let pack_mut = |k: &[u8], v: &[u8]| -> Vec<u8> {
                let mut m = Vec::with_capacity(16 + k.len() + v.len());
                m.extend_from_slice(&0i32.to_le_bytes()); // Op::Put
                m.extend_from_slice(&0i32.to_le_bytes()); // Assertion::None
                m.extend_from_slice(&(k.len() as u32).to_le_bytes());
                m.extend_from_slice(&(v.len() as u32).to_le_bytes());
                m.extend_from_slice(k);
                m.extend_from_slice(v);
                m
            };
            let wait_done_token = |want_tok: u64| -> (i32, Vec<u8>) {
                let mut done = DONE_CALLS.lock().unwrap();
                loop {
                    if let Some(pos) = done.iter().position(|(t, ..)| *t == want_tok) {
                        let (_, code, data) = done.remove(pos);
                        return (code, data);
                    }
                    let (d, timeout) = DONE_CV.wait_timeout(done, Duration::from_secs(5)).unwrap();
                    assert!(!timeout.timed_out(), "missing prewrite callback {want_tok}");
                    done = d;
                }
            };

            // Prewrite validation: empty primary returns BAD_REQUEST, while duplicate
            // mutation keys fall back cleanly with WOULD_BLOCK (F-22).
            let packed_one = pack_mut(b"k1", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9001,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        packed_one.as_ptr(),
                        packed_one.len(),
                        1,
                        std::ptr::null(),
                        0,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_BAD_REQUEST
            );
            let mut packed_dup = packed_one.clone();
            packed_dup.extend_from_slice(&packed_one);
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9002,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        packed_dup.as_ptr(),
                        packed_dup.len(),
                        2,
                        b"k1".as_ptr(),
                        2,
                        10,
                        3000,
                        2,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_WOULD_BLOCK
            );

            // Post-proposal WriteError must map to TIKV_EMBED_ERROR (never WOULD_BLOCK).
            let m_err = pack_mut(b"write_err", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9003,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_err.as_ptr(),
                        m_err.len(),
                        1,
                        b"write_err".as_ptr(),
                        9,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PENDING
            );
            let (code, data) = wait_done_token(9003);
            assert_eq!(code, TIKV_EMBED_ERROR);
            assert!(
                std::str::from_utf8(&data)
                    .unwrap()
                    .contains("stale command")
            );

            // Panicking future before on_done must deliver TIKV_EMBED_ERROR without
            // hanging.
            let m_panic = pack_mut(b"panic_before_done", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9004,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_panic.as_ptr(),
                        m_panic.len(),
                        1,
                        b"panic_before_done".as_ptr(),
                        17,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PENDING
            );
            let (code, _) = wait_done_token(9004);
            assert_eq!(code, TIKV_EMBED_ERROR);

            // Panic after on_done on first poll must still return PENDING (no double
            // completion).
            let m_panic_after = pack_mut(b"panic_after_done", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9005,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_panic_after.as_ptr(),
                        m_panic_after.len(),
                        1,
                        b"panic_after_done".as_ptr(),
                        16,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PENDING
            );
            let (code, data) = wait_done_token(9005);
            assert_eq!(code, TIKV_EMBED_PREWRITE_OK);
            assert_eq!(u64::from_le_bytes(data[0..8].try_into().unwrap()), 13);

            // R-07: `disable_and_drain_callbacks` honors its deadline instead of
            // tight-spinning forever when an active callback guard is held, then
            // drains cleanly once released.
            let held = enter_callback_gate().expect("callback gate should be enabled");
            let t0 = Instant::now();
            assert!(!disable_and_drain_callbacks(Some(
                Instant::now() + Duration::from_millis(25)
            )));
            assert!(t0.elapsed() < Duration::from_millis(250));
            assert!(enter_callback_gate().is_none());
            drop(held);
            assert!(disable_and_drain_callbacks(Some(
                Instant::now() + Duration::from_millis(200)
            )));
            CALLBACKS_DISABLED.store(false, Ordering::SeqCst);

            // C-01: Guaranteed-uncommitted `FastPrewriteOutcome::Fallback` must
            // map to `TIKV_EMBED_WOULD_BLOCK` via async callback.
            let m_epoch = pack_mut(b"epoch_fallback", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9007,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_epoch.as_ptr(),
                        m_epoch.len(),
                        1,
                        b"epoch_fallback".as_ptr(),
                        14,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PENDING
            );
            let (code, data) = wait_done_token(9007);
            assert_eq!(code, TIKV_EMBED_WOULD_BLOCK);
            assert!(data.is_empty());

            // P1-I: Verify phase-coded synchronous returns and callback ownership!
            assert_ne!(
                engine_info.capabilities & TIKV_EMBED_CAP_PREWRITE_PHASE_CODES,
                0
            );

            // 1. Pre-submit rejection -> TIKV_EMBED_PRE_SUBMIT_ERROR, zero callback,
            //    IN_FLIGHT_ASYNC == 0.
            let m_pre_err = pack_mut(b"pre_submit_err", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9101,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_pre_err.as_ptr(),
                        m_pre_err.len(),
                        1,
                        b"pre_submit_err".as_ptr(),
                        14,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PRE_SUBMIT_ERROR
            );
            assert_eq!(IN_FLIGHT_ASYNC.load(Ordering::SeqCst), 0);

            // 2. Panic strictly before `entered_async_write` ->
            //    TIKV_EMBED_PRE_SUBMIT_ERROR.
            let m_panic_pre = pack_mut(b"panic_pre_async_write", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9102,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_panic_pre.as_ptr(),
                        m_panic_pre.len(),
                        1,
                        b"panic_pre_async_write".as_ptr(),
                        21,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PRE_SUBMIT_ERROR
            );
            assert_eq!(IN_FLIGHT_ASYNC.load(Ordering::SeqCst), 0);

            // 3. Panic AFTER `entered_async_write` before `Pending` (on_done dropped during
            //    unwind)
            // -> TIKV_EMBED_UNDETERMINED (no callback can ever fire, IN_FLIGHT_ASYNC == 0).
            let m_panic_entered = pack_mut(b"panic_after_async_write_before_pending", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9103,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_panic_entered.as_ptr(),
                        m_panic_entered.len(),
                        1,
                        b"panic_after_async_write_before_pending".as_ptr(),
                        38,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_UNDETERMINED
            );
            assert_eq!(IN_FLIGHT_ASYNC.load(Ordering::SeqCst), 0);

            // 4. Outer panic while background task still retains `on_done`:
            // -> TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING, keeps IN_FLIGHT_ASYNC >= 1
            // until the late callback fires once and drops to 0!
            let m_panic_late = pack_mut(b"panic_after_async_write_with_late_cb", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9104,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_panic_late.as_ptr(),
                        m_panic_late.len(),
                        1,
                        b"panic_after_async_write_with_late_cb".as_ptr(),
                        36,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
            );
            let (late_code, late_data) = wait_done_token(9104);
            assert_eq!(late_code, TIKV_EMBED_ERROR);
            assert!(
                std::str::from_utf8(&late_data)
                    .unwrap()
                    .contains("late callback")
            );
            let drain_wait = Instant::now() + Duration::from_secs(1);
            while IN_FLIGHT_ASYNC.load(Ordering::SeqCst) > 0 && Instant::now() < drain_wait {
                std::thread::sleep(Duration::from_millis(2));
            }
            assert_eq!(IN_FLIGHT_ASYNC.load(Ordering::SeqCst), 0);

            // 5. Zero commit_ts on both sync and async paths -> TIKV_EMBED_UNDETERMINED.
            let m_zero_sync = pack_mut(b"zero_commit_ts_sync", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9105,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_zero_sync.as_ptr(),
                        m_zero_sync.len(),
                        1,
                        b"zero_commit_ts_sync".as_ptr(),
                        19,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_UNDETERMINED
            );
            let m_zero_async = pack_mut(b"zero_commit_ts_async", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9106,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_zero_async.as_ptr(),
                        m_zero_async.len(),
                        1,
                        b"zero_commit_ts_async".as_ptr(),
                        20,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_PENDING
            );
            let (zero_async_code, _) = wait_done_token(9106);
            assert_eq!(zero_async_code, TIKV_EMBED_UNDETERMINED);

            // 6. R2-P2-01: Immediate(Err) after entered_async_write == true with dropped
            //    on_done must return TIKV_EMBED_UNDETERMINED (12), NOT 13, with
            //    IN_FLIGHT_ASYNC == 0 (while entered_async_write == false returns
            //    TIKV_EMBED_PRE_SUBMIT_ERROR == 11 in 9101 above).
            assert_eq!(TIKV_EMBED_PRE_SUBMIT_ERROR, 11);
            assert_eq!(TIKV_EMBED_UNDETERMINED, 12);
            assert_eq!(TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING, 13);
            let m_imm_entered = pack_mut(b"imm_err_after_async_write", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9107,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_imm_entered.as_ptr(),
                        m_imm_entered.len(),
                        1,
                        b"imm_err_after_async_write".as_ptr(),
                        25,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_UNDETERMINED
            );
            assert_eq!(IN_FLIGHT_ASYNC.load(Ordering::SeqCst), 0);

            // 7. R2-P3-02: Background-dropped PrewriteDoneHandle after returning
            //    TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING (13) must emit a TIKV_EMBED_ERROR
            //    callback instead of orphaning Go AbandonedCount.
            let m_imm_bg_drop = pack_mut(b"imm_err_after_async_write_bg_drop_cb", b"v1");
            assert_eq!(
                unsafe {
                    tikv_embed_prewrite_submit(
                        9108,
                        &c_ctx,
                        src.as_ptr(),
                        src.len(),
                        rg.as_ptr(),
                        rg.len(),
                        m_imm_bg_drop.as_ptr(),
                        m_imm_bg_drop.len(),
                        1,
                        b"imm_err_after_async_write_bg_drop_cb".as_ptr(),
                        36,
                        10,
                        3000,
                        1,
                        11,
                        20,
                        0,
                        0,
                        0,
                        bg_buf.as_mut_ptr(),
                        bg_buf.len(),
                        &mut out_len,
                        &mut heap_out,
                        &mut meta,
                    )
                },
                TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
            );
            let (bg_drop_code, bg_drop_data) = wait_done_token(9108);
            assert_eq!(bg_drop_code, TIKV_EMBED_ERROR);
            assert!(
                std::str::from_utf8(&bg_drop_data)
                    .unwrap()
                    .contains("dropped without completion")
            );
            let drain_wait2 = Instant::now() + Duration::from_secs(1);
            while IN_FLIGHT_ASYNC.load(Ordering::SeqCst) > 0 && Instant::now() < drain_wait2 {
                std::thread::sleep(Duration::from_millis(2));
            }
            assert_eq!(IN_FLIGHT_ASYNC.load(Ordering::SeqCst), 0);

            assert!(
                DONE_CALLS
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|(t, ..)| !(9101..=9103).contains(t) && *t != 9105 && *t != 9107),
                "synchronous returns 9101..=9103, 9105, and 9107 must never invoke completion callback"
            );

            // C-02: `tikv_embed_stop` must return `TIKV_EMBED_TIMEOUT` if an
            // in-flight sync FFI guard has not exited within `timeout_ms`.
            let sync_held = SyncActiveGuard::enter();
            assert!(has_in_flight_sync());
            assert_eq!(tikv_embed_stop(true, 20), TIKV_EMBED_TIMEOUT);
            drop(sync_held);
            assert!(!has_in_flight_sync());
            assert_eq!(tikv_embed_stop(true, 200), TIKV_EMBED_OK);
            CALLBACKS_DISABLED.store(false, Ordering::SeqCst);
            // Re-enable local readiness for remaining test assertions below.
            local::enable_embedded();
            local::set_ready(true);
        }

        // Echo reports no health feedback.
        let (mut out, mut len, mut interval) = (std::ptr::null_mut(), 0, 0);
        assert_eq!(
            unsafe { tikv_embed_health_feedback(&mut out, &mut len, &mut interval) },
            TIKV_EMBED_UNAVAILABLE
        );
        // Huge wait timeouts must not overflow Instant::now() + Duration.
        assert_eq!(tikv_embed_wait_ready(u64::MAX), TIKV_EMBED_OK);
        DONE_CALLS.lock().unwrap().clear();
        assert_eq!(submit(&req, 42), TIKV_EMBED_PENDING);
        let mut done = DONE_CALLS.lock().unwrap();
        while done.is_empty() {
            let (d, timeout) = DONE_CV.wait_timeout(done, Duration::from_secs(5)).unwrap();
            assert!(!timeout.timed_out(), "callback 42 missing");
            done = d;
        }
        assert_eq!(done[0].0, 42);
        assert_eq!(done[0].1, TIKV_EMBED_OK);
        let resp = protobuf::parse_from_bytes::<BatchCommandsResponseResponse>(&done[0].2).unwrap();
        assert_eq!(resp.get_get().get_value(), b"v");
        drop(done);
        local::unregister();
    }

    #[test]
    fn test_classify_prewrite_panic_state_none_fail_closed() {
        assert_eq!(
            classify_prewrite_panic_state(None, false),
            TIKV_EMBED_PRE_SUBMIT_ERROR
        );
        assert_eq!(
            classify_prewrite_panic_state(None, true),
            TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING
        );
    }
}
