// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Low-latency raw-TCP binary framing transport for `BatchRaftMessage` streams.
//!
//! Negotiated via HTTP/1.1 `Upgrade: tikv-raft-v1` on TiKV's status port.
//! With cluster TLS, the upgrade and all frames use the same mTLS session.
//! A peer's certificate must cover the host recorded for its store in PD.
//! Eliminates gRPC C-core HTTP/2 framing, `CompletionQueue` hops, and
//! single-in-flight `ClientCStreamSender::poll_ready` head-of-line blocking
//! while preserving identical Raft message delivery, cluster-ID and store-ID
//! validation, `RaftGrpcMessageFilter` enforcement, metrics, and automatic
//! fallback to standard gRPC `batch_raft` on older peers or any handshake
//! failure.
//!
//! Wire format after `101 Switching Protocols`:
//!   Repeated frames of `[4B little-endian u32 len][len bytes protobuf
//! BatchRaftMessage]`.   A zero-length frame (`len == 0`) is a bidirectional
//! keepalive ping/pong:   RX echoes `[0u8; 4]` back to TX so TX detects
//! half-close and network   blackholes within seconds.

mod transport;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    convert::TryFrom,
    io::{self, BufReader, Read, Write},
    net::{IpAddr, Shutdown, TcpStream, ToSocketAddrs},
    sync::{
        Arc, Mutex, OnceLock, RwLock, TryLockError,
        atomic::{AtomicBool, AtomicIsize, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use fail::fail_point;
use futures::channel::oneshot;
use hyper::{Body, Request, Response, StatusCode, Version, header, server::conn::AddrStream};
use kvproto::{
    raft_serverpb::{RaftMessage, RaftSnapshotData},
    tikvpb::BatchRaftMessage,
};
use openssl::x509::X509;
use pd_client::PdClient;
use protobuf::{Clear, Message};
use raft::{SnapshotStatus, eraftpb::MessageType};
use raftstore::store::metrics::MESSAGE_RECV_BY_STORE;
use security::SecurityConfig;
use tikv_kv::RaftExtension;
use tikv_util::{
    config::{Tracker, VersionTrack},
    sys::thread::StdThreadBuildWrapper,
    time::{InstantExt, nanos_to_secs},
    worker::Scheduler,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use self::transport::Transport;
use crate::server::{
    Config,
    metrics::*,
    raft_client::{FastTxFlusher, Queue, RaftCallRes, SnapshotReporter},
    service::RaftGrpcMessageFilter,
    snap::Task as SnapTask,
};

pub const FAST_RAFT_STREAM_PATH: &str = "/tikv/raft/v1/stream";
pub const FAST_RAFT_UPGRADE_NAME: &str = "tikv-raft-v1";
pub const HEADER_CLUSTER_ID: &str = "x-tikv-cluster-id";
pub const HEADER_SOURCE_STORE_ID: &str = "x-tikv-source-store-id";
pub const HEADER_TARGET_STORE_ID: &str = "x-tikv-target-store-id";
pub const HEADER_MAX_FRAME_LEN: &str = "x-tikv-max-frame-len";

const MIN_MAX_FRAME_LEN: usize = 10 * 1024 * 1024;
const MAX_FRAME_LEN_CAP: usize = 256 * 1024 * 1024;
const IDLE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
const ACTIVE_PING_INTERVAL: Duration = Duration::from_secs(5);
const TX_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);
const TX_RX_PROBE_INTERVAL: Duration = Duration::from_millis(50);
const RECV_READ_TIMEOUT: Duration = Duration::from_millis(500);
const RX_UPGRADE_TIMEOUT: Duration = Duration::from_secs(2);
const RX_IDLE_TIMEOUT: Duration = Duration::from_secs(15);
const RX_FRAME_TIMEOUT: Duration = Duration::from_secs(10);
const RX_PONG_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const SEND_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_MAX_HEADER_BYTES: usize = 4096;
const MAX_FAST_RAFT_RX_CONNS: usize = 256;
const MAX_FAST_RAFT_RX_INFLIGHT_BYTES: usize = 512 * 1024 * 1024;
const RX_CHUNK_STEP: usize = 64 * 1024;
const BUF_SHRINK_THRESHOLD: usize = 256 * 1024;
const BUF_BASELINE_CAP: usize = 64 * 1024;
const FALLBACK_CACHE_TTL: Duration = Duration::from_secs(60);
const FALLBACK_CACHE_MAX_ENTRIES: usize = 1024;
const MAX_METRIC_STORES: usize = 1024;
#[cfg(target_os = "linux")]
const TCP_USER_TIMEOUT_MS: libc::c_uint = 10_000;

static ACTIVE_FAST_RAFT_RX_CONNS: AtomicUsize = AtomicUsize::new(0);
static ACTIVE_FAST_RAFT_RX_BYTES: AtomicUsize = AtomicUsize::new(0);
static METRIC_KNOWN_STORES: OnceLock<Mutex<HashSet<u64>>> = OnceLock::new();
static FALLBACK_CACHE: OnceLock<Mutex<HashMap<(u64, String), Instant>>> = OnceLock::new();

fn configure_tcp_keepalive(stream: &TcpStream, enable_user_timeout: bool) {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let fd = stream.as_raw_fd();
        let on: libc::c_int = 1;
        unsafe {
            let _ = libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_KEEPALIVE,
                &on as *const _ as *const libc::c_void,
                std::mem::size_of_val(&on) as libc::socklen_t,
            );
        }
        #[cfg(target_os = "linux")]
        if enable_user_timeout {
            let ms = TCP_USER_TIMEOUT_MS;
            unsafe {
                let _ = libc::setsockopt(
                    fd,
                    libc::IPPROTO_TCP,
                    libc::TCP_USER_TIMEOUT,
                    &ms as *const _ as *const libc::c_void,
                    std::mem::size_of_val(&ms) as libc::socklen_t,
                );
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = enable_user_timeout;
    }
    #[cfg(not(unix))]
    let _ = (stream, enable_user_timeout);
}

fn split_host_port(addr: &str) -> Option<(&str, u16)> {
    let (host, port_str) = if let Some(rest) = addr.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        let port = after.strip_prefix(':')?;
        if host.is_empty() || port.is_empty() {
            return None;
        }
        (host, port)
    } else {
        let (host, port) = addr.rsplit_once(':')?;
        if host.is_empty() || port.is_empty() || host.contains(':') {
            return None;
        }
        (host, port)
    };
    let port: u16 = port_str.parse().ok()?;
    if port == 0 {
        return None;
    }
    Some((host, port))
}

/// Validates that `status_addr` is routable and shares the same host/interface
/// as `peer_addr` on a distinct non-zero port, rejecting unspecified addresses
/// (`0.0.0.0`, `::`, `::0`, etc.), mismatched management NICs, and loopback
/// `status_addr` when `peer_addr` is non-loopback.
pub fn is_valid_status_addr_for_peer(status_addr: &str, peer_addr: &str) -> bool {
    let (Some((status_host, status_port)), Some((peer_host, peer_port))) =
        (split_host_port(status_addr), split_host_port(peer_addr))
    else {
        return false;
    };
    if status_port == peer_port {
        return false;
    }
    match (status_host.parse::<IpAddr>(), peer_host.parse::<IpAddr>()) {
        (Ok(status_ip), Ok(peer_ip)) => {
            if status_ip.is_unspecified() {
                return false;
            }
            if status_ip.is_loopback() && peer_ip.is_loopback() {
                return true;
            }
            status_ip == peer_ip
        }
        (Ok(status_ip), Err(_)) => {
            !status_ip.is_unspecified()
                && status_ip.is_loopback()
                && peer_host.eq_ignore_ascii_case("localhost")
        }
        (Err(_), Ok(peer_ip)) => {
            status_host.eq_ignore_ascii_case("localhost") && peer_ip.is_loopback()
        }
        (Err(_), Err(_)) => status_host.eq_ignore_ascii_case(peer_host),
    }
}

pub fn clear_fallback_cache() {
    if let Some(cache) = FALLBACK_CACHE.get() {
        cache.lock().unwrap().clear();
    }
}

pub fn is_fallback_cached(store_id: u64, status_addr: &str) -> bool {
    let cache = FALLBACK_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = cache.lock().unwrap();
    let now = Instant::now();
    if let Some(&expire_at) = guard.get(&(store_id, status_addr.to_owned())) {
        if now < expire_at {
            return true;
        }
        guard.remove(&(store_id, status_addr.to_owned()));
    }
    false
}

pub fn record_fallback_cache(store_id: u64, status_addr: &str) {
    let cache = FALLBACK_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = cache.lock().unwrap();
    let now = Instant::now();
    if guard.len() >= FALLBACK_CACHE_MAX_ENTRIES {
        guard.retain(|_, exp| *exp > now);
        if guard.len() >= FALLBACK_CACHE_MAX_ENTRIES {
            guard.clear();
        }
    }
    guard.insert((store_id, status_addr.to_owned()), now + FALLBACK_CACHE_TTL);
}

fn bounded_store_metric(source_store_id: Option<u64>) -> Option<prometheus::IntCounter> {
    let sid = source_store_id?;
    let stores = METRIC_KNOWN_STORES.get_or_init(|| Mutex::new(HashSet::new()));
    let mut guard = stores.lock().unwrap();
    let known = if guard.contains(&sid) {
        true
    } else if guard.len() < MAX_METRIC_STORES {
        guard.insert(sid);
        true
    } else {
        false
    };
    drop(guard);
    if known {
        Some(MESSAGE_RECV_BY_STORE.with_label_values(&[&format!("{sid}")]))
    } else {
        Some(MESSAGE_RECV_BY_STORE.with_label_values(&["other"]))
    }
}

fn header_contains_token(
    req_headers: &hyper::HeaderMap,
    name: header::HeaderName,
    token: &str,
) -> bool {
    req_headers.get_all(name).iter().any(|val| {
        val.to_str().is_ok_and(|s| {
            s.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    })
}

/// Coordinates shutdown, pause/resume, active socket kick, and RX thread
/// joining between `StatusServer` and `TikvServer::stop()` / `pause()` /
/// `resume()`.
pub struct FastRaftGate {
    shutdown: AtomicBool,
    paused: AtomicBool,
    in_flight_upgrades: AtomicUsize,
    active_async_streams: AtomicUsize,
    next_stream_id: AtomicU64,
    active_streams: Mutex<HashMap<u64, TcpStream>>,
    rx_threads: Mutex<Vec<thread::JoinHandle<()>>>,
    notify: tokio::sync::Notify,
}

struct UpgradeGuard<'a> {
    gate: &'a FastRaftGate,
}

impl Drop for UpgradeGuard<'_> {
    fn drop(&mut self) {
        self.gate.in_flight_upgrades.fetch_sub(1, Ordering::SeqCst);
    }
}

struct AsyncStreamGuard<'a> {
    gate: &'a FastRaftGate,
}

impl Drop for AsyncStreamGuard<'_> {
    fn drop(&mut self) {
        self.gate
            .active_async_streams
            .fetch_sub(1, Ordering::SeqCst);
    }
}

impl Default for FastRaftGate {
    fn default() -> Self {
        Self::new()
    }
}

impl FastRaftGate {
    pub fn new() -> Self {
        Self {
            shutdown: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            in_flight_upgrades: AtomicUsize::new(0),
            active_async_streams: AtomicUsize::new(0),
            next_stream_id: AtomicU64::new(1),
            active_streams: Mutex::new(HashMap::new()),
            rx_threads: Mutex::new(Vec::new()),
            notify: tokio::sync::Notify::new(),
        }
    }

    #[inline]
    pub fn is_stopped_or_paused(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst) || self.paused.load(Ordering::SeqCst)
    }

    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    fn try_enter_upgrade(&self) -> Option<UpgradeGuard<'_>> {
        self.in_flight_upgrades.fetch_add(1, Ordering::SeqCst);
        let guard = UpgradeGuard { gate: self };
        if self.is_stopped_or_paused() {
            return None;
        }
        Some(guard)
    }

    fn try_enter_async_stream(&self) -> Option<AsyncStreamGuard<'_>> {
        self.active_async_streams.fetch_add(1, Ordering::SeqCst);
        let guard = AsyncStreamGuard { gate: self };
        if self.is_stopped_or_paused() {
            return None;
        }
        Some(guard)
    }

    fn kick_active_streams(&self) {
        let streams: Vec<TcpStream> = {
            let guard = self.active_streams.lock().unwrap();
            guard.values().filter_map(|s| s.try_clone().ok()).collect()
        };
        for s in streams {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
        if paused {
            self.notify.notify_waiters();
            self.kick_active_streams();
        }
    }

    pub fn stop(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
        self.kick_active_streams();
        // Wait briefly for any concurrent upgrade handler to finish spawning
        // and tracking its RX thread (or registering an async fallback stream)
        // before draining `rx_threads` and `active_async_streams` (`C-08`).
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut spins = 0u32;
        while self.in_flight_upgrades.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
            if spins < 64 {
                spins += 1;
                thread::yield_now();
            } else {
                thread::sleep(Duration::from_millis(1));
            }
        }
        self.notify.notify_waiters();
        self.kick_active_streams();
        let handles: Vec<thread::JoinHandle<()>> = {
            let mut guard = self.rx_threads.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.join();
        }
        let mut async_spins = 0u32;
        while self.active_async_streams.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
            if async_spins < 64 {
                async_spins += 1;
                thread::yield_now();
            } else {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }

    fn register_stream(&self, stream: &TcpStream) -> Option<u64> {
        let cloned = stream.try_clone().ok()?;
        let id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.active_streams.lock().unwrap();
        if self.is_stopped_or_paused() {
            let _ = cloned.shutdown(Shutdown::Both);
            return None;
        }
        guard.insert(id, cloned);
        Some(id)
    }

    fn unregister_stream(&self, id: u64) {
        self.active_streams.lock().unwrap().remove(&id);
    }

    fn track_thread(&self, handle: thread::JoinHandle<()>) {
        let mut guard = self.rx_threads.lock().unwrap();
        guard.retain(|h| !h.is_finished());
        guard.push(handle);
    }
}

struct RxConnGuard;

impl RxConnGuard {
    fn try_acquire() -> Option<Self> {
        let mut cur = ACTIVE_FAST_RAFT_RX_CONNS.load(Ordering::Relaxed);
        loop {
            if cur >= MAX_FAST_RAFT_RX_CONNS {
                return None;
            }
            match ACTIVE_FAST_RAFT_RX_CONNS.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(Self),
                Err(next) => cur = next,
            }
        }
    }
}

impl Drop for RxConnGuard {
    fn drop(&mut self) {
        ACTIVE_FAST_RAFT_RX_CONNS.fetch_sub(1, Ordering::Release);
    }
}

struct RxBytesReservation {
    reserved: usize,
}

impl RxBytesReservation {
    fn new() -> Self {
        Self { reserved: 0 }
    }

    fn try_reserve_additional(&mut self, add: usize) -> bool {
        if add == 0 {
            return true;
        }
        let mut cur = ACTIVE_FAST_RAFT_RX_BYTES.load(Ordering::Relaxed);
        loop {
            let Some(next) = cur.checked_add(add) else {
                return false;
            };
            if next > MAX_FAST_RAFT_RX_INFLIGHT_BYTES {
                return false;
            }
            match ACTIVE_FAST_RAFT_RX_BYTES.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.reserved += add;
                    return true;
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn release_all(&mut self) {
        if self.reserved > 0 {
            ACTIVE_FAST_RAFT_RX_BYTES.fetch_sub(self.reserved, Ordering::Release);
            self.reserved = 0;
        }
    }
}

impl Drop for RxBytesReservation {
    fn drop(&mut self) {
        self.release_all();
    }
}

#[derive(Clone)]
pub struct FastRaftServerConfig {
    pub cluster_id: u64,
    pub store_id: u64,
    pub raft_message_filter: Arc<dyn RaftGrpcMessageFilter>,
    pub max_frame_len: usize,
    pd_client: Option<Arc<dyn PdClient>>,
}

impl FastRaftServerConfig {
    pub fn new(
        cluster_id: u64,
        store_id: u64,
        raft_message_filter: Arc<dyn RaftGrpcMessageFilter>,
        max_frame_len_bytes: i32,
    ) -> Self {
        let configured = if max_frame_len_bytes > 0 {
            max_frame_len_bytes as usize
        } else {
            MIN_MAX_FRAME_LEN
        };
        Self {
            cluster_id,
            store_id,
            raft_message_filter,
            max_frame_len: configured.clamp(MIN_MAX_FRAME_LEN, MAX_FRAME_LEN_CAP),
            pd_client: None,
        }
    }

    pub fn with_pd_client(mut self, client: Arc<dyn PdClient>) -> Self {
        self.pd_client = Some(client);
        self
    }

    async fn verify_source(&self, cert: &X509, source: Option<u64>) -> bool {
        let (Some(id), Some(pd)) = (source, self.pd_client.as_ref()) else {
            return false;
        };
        if id == 0 || id == self.store_id {
            return false;
        }
        // One asynchronous lookup per authenticated upgrade, never per batch.
        let Ok(Ok(mut store)) =
            tokio::time::timeout(Duration::from_secs(1), pd.get_store_async(id)).await
        else {
            return false;
        };
        // Bind the certificate to the address the Raft resolver dials for this
        // store (`peer_address`, falling back to `address`), so both agree on
        // which host the source store is.
        store.get_id() == id
            && store.get_state() != kvproto::metapb::StoreState::Tombstone
            && transport::matches_store(cert, &pd_client::take_peer_address(&mut store))
    }
}

#[derive(Debug)]
pub enum FastRaftConnectError {
    Fallback(String),
    Io(io::Error),
}

/// Validates and upgrades an HTTP/1.1 request to a `tikv-raft-v1` binary
/// stream.
pub(crate) async fn handle_upgrade_request<R>(
    req: Request<Body>,
    router: R,
    cfg: FastRaftServerConfig,
    gate: Arc<FastRaftGate>,
    peer_cert: Option<X509>,
) -> hyper::Result<Response<Body>>
where
    R: RaftExtension + Send + 'static,
{
    if gate.is_stopped_or_paused() {
        return Ok(Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Body::from("fast_raft unavailable"))
            .unwrap());
    }

    if req.version() != Version::HTTP_11 {
        return Ok(Response::builder()
            .status(StatusCode::HTTP_VERSION_NOT_SUPPORTED)
            .body(Body::from("http/1.1 required"))
            .unwrap());
    }

    let upgrade_ok = req
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case(FAST_RAFT_UPGRADE_NAME))
        && header_contains_token(req.headers(), header::CONNECTION, "upgrade");
    if !upgrade_ok {
        return Ok(Response::builder()
            .status(StatusCode::UPGRADE_REQUIRED)
            .body(Body::from("upgrade required"))
            .unwrap());
    }

    let req_cluster_id = req
        .headers()
        .get(HEADER_CLUSTER_ID)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if req_cluster_id != Some(cfg.cluster_id) {
        return Ok(Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(Body::from("cluster id mismatch"))
            .unwrap());
    }

    let target_store_id = req
        .headers()
        .get(HEADER_TARGET_STORE_ID)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if target_store_id != Some(cfg.store_id) {
        return Ok(Response::builder()
            .status(StatusCode::CONFLICT)
            .body(Body::from("store id mismatch"))
            .unwrap());
    }

    let source_store_id = req
        .headers()
        .get(HEADER_SOURCE_STORE_ID)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());

    let Some(rx_guard) = RxConnGuard::try_acquire() else {
        warn!(
            "fast_raft rx connection limit reached";
            "source_store_id" => ?source_store_id,
            "limit" => MAX_FAST_RAFT_RX_CONNS,
        );
        return Ok(Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Body::from("too many fast_raft streams"))
            .unwrap());
    };

    let mtls = peer_cert.is_some();
    if let Some(cert) = peer_cert {
        if !cfg.verify_source(&cert, source_store_id).await {
            return Ok(Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Body::from("source store identity not verified"))
                .unwrap());
        }
    }
    let max_frame_len_hdr = cfg.max_frame_len.to_string();
    tokio::spawn(async move {
        let upgraded = match tokio::time::timeout(RX_UPGRADE_TIMEOUT, hyper::upgrade::on(req)).await
        {
            Ok(Ok(u)) => u,
            Ok(Err(e)) => {
                warn!("fast_raft upgrade failed"; "source_store_id" => ?source_store_id, "err" => ?e);
                drop(rx_guard);
                return;
            }
            Err(_) => {
                warn!("fast_raft upgrade timed out"; "source_store_id" => ?source_store_id);
                drop(rx_guard);
                return;
            }
        };

        let Some(_upgrade_guard) = gate.try_enter_upgrade() else {
            drop(rx_guard);
            return;
        };

        info!(
            "fast_raft stream established";
            "mtls" => mtls,
            "source_store_id" => ?source_store_id,
            "store_id" => cfg.store_id,
        );

        match upgraded.downcast::<AddrStream>() {
            Ok(parts) => {
                let prefix = parts.read_buf;
                let std_stream = match parts.io.into_inner().into_std() {
                    Ok(s) => s,
                    Err(e) => {
                        warn!("fast_raft into_std failed"; "source_store_id" => ?source_store_id, "err" => ?e);
                        drop(rx_guard);
                        return;
                    }
                };
                let name = format!("fast-raft-rx-{}", source_store_id.unwrap_or(0));
                let gate_for_thread = Arc::clone(&gate);
                // Use plain `std::thread::Builder::spawn` (not `spawn_wrapper`) so ephemeral
                // per-connection threads never mint irreversible jemalloc exclusive arenas.
                match thread::Builder::new().name(name).spawn(move || {
                    let _rx_guard = rx_guard;
                    serve_blocking_stream(
                        std_stream,
                        &prefix,
                        source_store_id,
                        router,
                        cfg,
                        gate_for_thread,
                    );
                }) {
                    Ok(handle) => gate.track_thread(handle),
                    Err(e) => {
                        warn!("fast_raft spawn rx thread failed"; "source_store_id" => ?source_store_id, "err" => ?e);
                    }
                }
            }
            Err(upgraded) => {
                // Enter `active_async_streams` BEFORE dropping `_upgrade_guard`
                // so `FastRaftGate::stop()` tracks async fallback streams
                // seamlessly without a gap (`C-08`).
                let Some(_async_guard) = gate.try_enter_async_stream() else {
                    drop(rx_guard);
                    return;
                };
                drop(_upgrade_guard);
                let _rx_guard = rx_guard;
                serve_async_stream(
                    upgraded,
                    source_store_id,
                    router,
                    cfg,
                    Arc::clone(&gate),
                    mtls,
                )
                .await;
            }
        }
    });

    Ok(Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, FAST_RAFT_UPGRADE_NAME)
        .header(HEADER_MAX_FRAME_LEN, max_frame_len_hdr)
        .body(Body::empty())
        .unwrap())
}

fn dispatch_batch<R: RaftExtension>(
    store_id: u64,
    router: &R,
    filter: &Arc<dyn RaftGrpcMessageFilter>,
    message_received: Option<&prometheus::IntCounter>,
    batch_msg: &mut BatchRaftMessage,
) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let elapsed = nanos_to_secs(now.saturating_sub(batch_msg.last_observed_time));
    RAFT_MESSAGE_DURATION.receive_delay.observe(elapsed);

    let len = batch_msg.get_msgs().len();
    RAFT_MESSAGE_RECV_COUNTER.inc_by(len as u64);
    RAFT_MESSAGE_BATCH_SIZE.observe(len as f64);

    for msg in batch_msg.take_msgs().into_iter() {
        let to_store_id = msg.get_to_peer().get_store_id();
        if to_store_id != store_id {
            warn!(
                "fast_raft store id mismatch, closing stream";
                "to_store_id" => to_store_id,
                "my_store_id" => store_id,
            );
            return false;
        }
        if filter.should_reject_raft_message(&msg) {
            if msg.get_message().get_msg_type() == MessageType::MsgAppend {
                RAFT_APPEND_REJECTS.inc();
            }
            let id = msg.get_region_id();
            let peer_id = msg.get_message().get_from();
            router.report_reject_message(id, peer_id);
            continue;
        }
        fail_point!("receive_raft_message_from_outside");
        router.feed(msg, false);
    }
    if let Some(counter) = message_received {
        counter.inc_by(len as u64);
    }
    true
}

fn read_exact_retry<R: Read>(
    reader: &mut R,
    mut buf: &mut [u8],
    gate: &FastRaftGate,
    deadline: Instant,
) -> io::Result<()> {
    while !buf.is_empty() {
        if gate.is_stopped_or_paused() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "shutdown"));
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "fast_raft rx deadline exceeded",
            ));
        }
        match reader.read(buf) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof")),
            Ok(n) => buf = &mut buf[n..],
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(ref e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                if gate.is_stopped_or_paused() {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "shutdown"));
                }
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "fast_raft rx deadline exceeded",
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Reads `frame_len` bytes incrementally in bounded chunks while reserving from
/// `ACTIVE_FAST_RAFT_RX_BYTES`, so a malicious header claiming 64–256 MiB with
/// zero payload bytes cannot pre-allocate or fault gigabytes into RSS.
fn read_frame_incremental<R: Read>(
    reader: &mut R,
    frame_len: usize,
    payload_buf: &mut Vec<u8>,
    reservation: &mut RxBytesReservation,
    gate: &FastRaftGate,
    deadline: Instant,
) -> io::Result<()> {
    payload_buf.clear();
    let mut remaining = frame_len;
    while remaining > 0 {
        let step = remaining.min(RX_CHUNK_STEP);
        if !reservation.try_reserve_additional(step) {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "fast_raft global rx payload memory limit reached",
            ));
        }
        let start = payload_buf.len();
        payload_buf.resize(start + step, 0);
        read_exact_retry(
            reader,
            &mut payload_buf[start..start + step],
            gate,
            deadline,
        )?;
        remaining -= step;
    }
    Ok(())
}

fn serve_blocking_stream<R: RaftExtension>(
    stream: TcpStream,
    prefix: &[u8],
    source_store_id: Option<u64>,
    router: R,
    cfg: FastRaftServerConfig,
    gate: Arc<FastRaftGate>,
) {
    if let Err(e) = stream.set_nonblocking(false) {
        warn!("fast_raft rx set_nonblocking(false) failed"; "source_store_id" => ?source_store_id, "err" => ?e);
        return;
    }
    if let Err(e) = stream.set_read_timeout(Some(RECV_READ_TIMEOUT)) {
        warn!("fast_raft rx set_read_timeout failed"; "source_store_id" => ?source_store_id, "err" => ?e);
        return;
    }
    let _ = stream.set_nodelay(true);
    configure_tcp_keepalive(&stream, false);

    let mut writer = match stream.try_clone() {
        Ok(w) => w,
        Err(e) => {
            warn!("fast_raft rx try_clone failed"; "source_store_id" => ?source_store_id, "err" => ?e);
            return;
        }
    };
    if let Err(e) = writer.set_write_timeout(Some(RX_PONG_WRITE_TIMEOUT)) {
        warn!("fast_raft rx set_write_timeout failed"; "source_store_id" => ?source_store_id, "err" => ?e);
        return;
    }

    let Some(stream_id) = gate.register_stream(&stream) else {
        return;
    };
    tikv_util::defer!(gate.unregister_stream(stream_id));

    let message_received = bounded_store_metric(source_store_id);

    let mut reader = std::io::Read::chain(
        io::Cursor::new(prefix),
        BufReader::with_capacity(64 * 1024, stream),
    );
    let mut hdr = [0u8; 4];
    let mut payload_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut batch_msg = BatchRaftMessage::default();

    loop {
        if gate.is_stopped_or_paused() {
            break;
        }
        let idle_deadline = Instant::now() + RX_IDLE_TIMEOUT;
        if let Err(e) = read_exact_retry(&mut reader, &mut hdr, &gate, idle_deadline) {
            if !gate.is_stopped_or_paused() && e.kind() != io::ErrorKind::UnexpectedEof {
                warn!("fast_raft rx read error"; "source_store_id" => ?source_store_id, "err" => ?e);
            }
            break;
        }
        let frame_len = u32::from_le_bytes(hdr) as usize;
        if frame_len == 0 {
            // Bidirectional keepalive pong so TX observes dead/half-closed peers promptly.
            if let Err(e) = writer.write_all(&[0u8; 4]) {
                if !gate.is_stopped_or_paused() {
                    warn!("fast_raft rx keepalive pong failed"; "source_store_id" => ?source_store_id, "err" => ?e);
                }
                break;
            }
            continue;
        }
        if frame_len > cfg.max_frame_len {
            warn!(
                "fast_raft frame exceeds limit";
                "source_store_id" => ?source_store_id,
                "frame_len" => frame_len,
                "max_frame_len" => cfg.max_frame_len,
            );
            break;
        }
        let mut reservation = RxBytesReservation::new();
        let frame_deadline = Instant::now() + RX_FRAME_TIMEOUT;
        if let Err(e) = read_frame_incremental(
            &mut reader,
            frame_len,
            &mut payload_buf,
            &mut reservation,
            &gate,
            frame_deadline,
        ) {
            if !gate.is_stopped_or_paused() {
                warn!("fast_raft rx payload error"; "source_store_id" => ?source_store_id, "err" => ?e);
            }
            break;
        }
        batch_msg.clear();
        let decode_res = batch_msg.merge_from_bytes(&payload_buf[..frame_len]);
        reservation.release_all();
        if payload_buf.capacity() > BUF_SHRINK_THRESHOLD {
            payload_buf = Vec::with_capacity(BUF_BASELINE_CAP);
        }
        if let Err(e) = decode_res {
            warn!("fast_raft rx decode error"; "source_store_id" => ?source_store_id, "err" => ?e);
            break;
        }
        if gate.is_stopped_or_paused() {
            break;
        }
        if !dispatch_batch(
            cfg.store_id,
            &router,
            &cfg.raft_message_filter,
            message_received.as_ref(),
            &mut batch_msg,
        ) {
            break;
        }
    }
    info!("fast_raft rx stream closed"; "source_store_id" => ?source_store_id);
}

async fn read_exact_async_retry<S: AsyncRead + Unpin>(
    reader: &mut S,
    buf: &mut [u8],
    gate: &FastRaftGate,
    deadline: Instant,
) -> io::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        let notified = gate.notify.notified();
        tokio::pin!(notified);
        // Register waiter BEFORE reading `is_stopped_or_paused()` so a
        // concurrent `notify_waiters()` cannot be missed.
        notified.as_mut().enable();
        if gate.is_stopped_or_paused() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "shutdown"));
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "fast_raft async rx deadline exceeded",
            ));
        }
        let step_timeout = RECV_READ_TIMEOUT.min(rem);
        tokio::select! {
            biased;
            _ = &mut notified => {
                if gate.is_stopped_or_paused() {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "shutdown"));
                }
            }
            res = tokio::time::timeout(step_timeout, reader.read(&mut buf[filled..])) => {
                match res {
                    Err(_) => {
                        if Instant::now() >= deadline {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "fast_raft async rx deadline exceeded",
                            ));
                        }
                        continue;
                    }
                    Ok(Ok(0)) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof")),
                    Ok(Ok(n)) => filled += n,
                    Ok(Err(ref e)) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Ok(Err(e)) => return Err(e),
                }
            }
        }
    }
    Ok(())
}

async fn read_frame_async_incremental<S: AsyncRead + Unpin>(
    reader: &mut S,
    frame_len: usize,
    payload_buf: &mut Vec<u8>,
    reservation: &mut RxBytesReservation,
    gate: &FastRaftGate,
    deadline: Instant,
) -> io::Result<()> {
    payload_buf.clear();
    let mut remaining = frame_len;
    while remaining > 0 {
        let step = remaining.min(RX_CHUNK_STEP);
        if !reservation.try_reserve_additional(step) {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "fast_raft global rx payload memory limit reached",
            ));
        }
        let start = payload_buf.len();
        payload_buf.resize(start + step, 0);
        read_exact_async_retry(
            reader,
            &mut payload_buf[start..start + step],
            gate,
            deadline,
        )
        .await?;
        remaining -= step;
    }
    Ok(())
}

async fn serve_async_stream<S, R>(
    stream: S,
    source_store_id: Option<u64>,
    router: R,
    cfg: FastRaftServerConfig,
    gate: Arc<FastRaftGate>,
    mtls: bool,
) where
    S: AsyncRead + AsyncWrite + Unpin,
    R: RaftExtension,
{
    let message_received = bounded_store_metric(source_store_id);
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::with_capacity(64 * 1024, read_half);
    let mut hdr = [0u8; 4];
    let mut payload_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut batch_msg = BatchRaftMessage::default();

    loop {
        if gate.is_stopped_or_paused() {
            break;
        }
        let idle_deadline = Instant::now() + RX_IDLE_TIMEOUT;
        if let Err(e) = read_exact_async_retry(&mut reader, &mut hdr, &gate, idle_deadline).await {
            if !gate.is_stopped_or_paused() && e.kind() != io::ErrorKind::UnexpectedEof {
                warn!("fast_raft async rx read error"; "source_store_id" => ?source_store_id, "err" => ?e);
            }
            break;
        }
        let frame_len = u32::from_le_bytes(hdr) as usize;
        if frame_len == 0 {
            let notified = gate.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if gate.is_stopped_or_paused() {
                break;
            }
            tokio::select! {
                biased;
                _ = &mut notified => break,
                res = tokio::time::timeout(RX_PONG_WRITE_TIMEOUT, async {
                    write_half.write_all(&[0u8; 4]).await?;
                    write_half.flush().await
                }) => {
                    match res {
                        Ok(Ok(())) => continue,
                        Ok(Err(e)) => {
                            if !gate.is_stopped_or_paused() {
                                warn!("fast_raft async rx keepalive pong failed"; "source_store_id" => ?source_store_id, "err" => ?e);
                            }
                            break;
                        }
                        Err(e) => {
                            if !gate.is_stopped_or_paused() {
                                warn!("fast_raft async rx keepalive pong timed out"; "source_store_id" => ?source_store_id, "err" => ?e);
                            }
                            break;
                        }
                    }
                }
            }
        }
        if frame_len > cfg.max_frame_len {
            warn!(
                "fast_raft async frame exceeds limit";
                "source_store_id" => ?source_store_id,
                "frame_len" => frame_len,
                "max_frame_len" => cfg.max_frame_len,
            );
            break;
        }
        let mut reservation = RxBytesReservation::new();
        let frame_deadline = Instant::now() + RX_FRAME_TIMEOUT;
        if let Err(e) = read_frame_async_incremental(
            &mut reader,
            frame_len,
            &mut payload_buf,
            &mut reservation,
            &gate,
            frame_deadline,
        )
        .await
        {
            if !gate.is_stopped_or_paused() {
                warn!("fast_raft async rx payload error"; "source_store_id" => ?source_store_id, "err" => ?e);
            }
            break;
        }
        batch_msg.clear();
        let decode_res = batch_msg.merge_from_bytes(&payload_buf[..frame_len]);
        reservation.release_all();
        if payload_buf.capacity() > BUF_SHRINK_THRESHOLD {
            payload_buf = Vec::with_capacity(BUF_BASELINE_CAP);
        }
        if let Err(e) = decode_res {
            warn!("fast_raft async rx decode error"; "source_store_id" => ?source_store_id, "err" => ?e);
            break;
        }
        if gate.is_stopped_or_paused() {
            break;
        }
        let len = batch_msg.get_msgs().len();
        if mtls
            && batch_msg
                .get_msgs()
                .iter()
                .any(|msg| Some(msg.get_from_peer().get_store_id()) != source_store_id)
        {
            warn!("fast_raft source store mismatch"; "source_store_id" => ?source_store_id);
            break;
        }
        if !dispatch_batch(
            cfg.store_id,
            &router,
            &cfg.raft_message_filter,
            message_received.as_ref(),
            &mut batch_msg,
        ) {
            break;
        }
        if mtls {
            FAST_RAFT_MTLS_RX.inc_by(len as u64);
        }
    }
    info!("fast_raft async rx stream closed"; "source_store_id" => ?source_store_id);
}

/// Opens a `tikv-raft-v1` upgraded TCP connection to a peer store's status
/// address, returning the established stream and the peer's advertised max
/// frame length.
fn connect_fast_raft_stream(
    status_addr: &str,
    cluster_id: u64,
    self_store_id: u64,
    target_store_id: u64,
    timeout: Duration,
    security: &SecurityConfig,
) -> Result<(Transport, usize), FastRaftConnectError> {
    let deadline = Instant::now() + timeout;
    let sock_addrs: Vec<_> = status_addr
        .to_socket_addrs()
        .map_err(|e| FastRaftConnectError::Fallback(format!("resolve {status_addr}: {e}")))?
        .collect();
    if sock_addrs.is_empty() {
        return Err(FastRaftConnectError::Fallback(format!(
            "no socket addr for {status_addr}"
        )));
    }

    let mut last_err = None;
    let mut stream = None;
    // Brief retry on ConnectionRefused handles simultaneous node startup before
    // the peer's status port finishes binding, bounded by the single cumulative
    // deadline.
    'outer: for attempt in 0..3 {
        for (idx, sa) in sock_addrs.iter().enumerate() {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'outer;
            }
            let remaining_addrs = (sock_addrs.len() - idx) as u32;
            let per_addr = (rem / remaining_addrs)
                .max(Duration::from_millis(100))
                .min(rem);
            match TcpStream::connect_timeout(sa, per_addr) {
                Ok(s) => {
                    stream = Some(s);
                    break 'outer;
                }
                Err(e) => {
                    last_err = Some(e);
                }
            }
        }
        if last_err
            .as_ref()
            .is_some_and(|e| e.kind() == io::ErrorKind::ConnectionRefused)
            && attempt < 2
        {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            thread::sleep(Duration::from_millis(50).min(rem));
        } else {
            break;
        }
    }
    let stream = match stream {
        Some(s) => s,
        None => {
            return Err(FastRaftConnectError::Fallback(format!(
                "connect {status_addr}: {:?}",
                last_err
            )));
        }
    };

    let _ = stream.set_nodelay(true);
    configure_tcp_keepalive(&stream, true);
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(FastRaftConnectError::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            "handshake deadline exceeded before write",
        )));
    }
    stream
        .set_write_timeout(Some(rem))
        .map_err(FastRaftConnectError::Io)?;

    let mut stream = Transport::new(stream, status_addr, security, deadline)
        .map_err(|e| FastRaftConnectError::Fallback(e.to_string()))?;
    let req = format!(
        "GET {FAST_RAFT_STREAM_PATH} HTTP/1.1\r\n\
         Host: {status_addr}\r\n\
         Connection: Upgrade\r\n\
         Upgrade: {FAST_RAFT_UPGRADE_NAME}\r\n\
         {HEADER_CLUSTER_ID}: {cluster_id}\r\n\
         {HEADER_SOURCE_STORE_ID}: {self_store_id}\r\n\
         {HEADER_TARGET_STORE_ID}: {target_store_id}\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .and_then(|_| stream.flush())
        .map_err(FastRaftConnectError::Io)?;

    let mut resp = Vec::with_capacity(256);
    let mut tmp = [0u8; 1024];
    let mut found_end = false;
    while resp.len() < HANDSHAKE_MAX_HEADER_BYTES {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(FastRaftConnectError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "handshake read timed out",
            )));
        }
        stream
            .socket()
            .set_read_timeout(Some(rem))
            .map_err(FastRaftConnectError::Io)?;
        let max_peek = tmp.len().min(HANDSHAKE_MAX_HEADER_BYTES - resp.len());
        let n = match stream.peek(&mut tmp[..max_peek]) {
            Ok(0) => {
                return Err(FastRaftConnectError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "eof during handshake",
                )));
            }
            Ok(n) => n,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(FastRaftConnectError::Io(e)),
        };
        let prev_len = resp.len();
        resp.extend_from_slice(&tmp[..n]);
        let search_start = prev_len.saturating_sub(3);
        if let Some(rel) = resp[search_start..]
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
        {
            let total_hdr = search_start + rel + 4;
            let to_consume = total_hdr - prev_len;
            resp.truncate(total_hdr);
            stream
                .read_exact(&mut tmp[..to_consume])
                .map_err(FastRaftConnectError::Io)?;
            found_end = true;
            break;
        }
        stream
            .read_exact(&mut tmp[..n])
            .map_err(FastRaftConnectError::Io)?;
    }
    if !found_end {
        return Err(FastRaftConnectError::Fallback(format!(
            "handshake header exceeded {HANDSHAKE_MAX_HEADER_BYTES} bytes from {status_addr}"
        )));
    }

    let text = String::from_utf8_lossy(&resp);
    let mut lines = text.lines();
    let status_line = lines.next().unwrap_or("");
    if !status_line.starts_with("HTTP/1.1 101 ") {
        return Err(FastRaftConnectError::Fallback(format!(
            "non-101 response from {status_addr}: {status_line}"
        )));
    }
    let mut upgrade_hdr_ok = false;
    let mut conn_hdr_ok = false;
    let mut peer_max_frame_len = MIN_MAX_FRAME_LEN;
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            let k = k.trim();
            let v = v.trim();
            if k.eq_ignore_ascii_case("upgrade") && v.eq_ignore_ascii_case(FAST_RAFT_UPGRADE_NAME) {
                upgrade_hdr_ok = true;
            } else if k.eq_ignore_ascii_case("connection")
                && v.split(',')
                    .any(|tok| tok.trim().eq_ignore_ascii_case("upgrade"))
            {
                conn_hdr_ok = true;
            } else if k.eq_ignore_ascii_case(HEADER_MAX_FRAME_LEN) {
                if let Ok(parsed) = v.parse::<usize>() {
                    peer_max_frame_len = parsed.clamp(MIN_MAX_FRAME_LEN, MAX_FRAME_LEN_CAP);
                }
            }
        }
    }
    if !upgrade_hdr_ok || !conn_hdr_ok {
        return Err(FastRaftConnectError::Fallback(format!(
            "missing Upgrade/Connection header from {status_addr}"
        )));
    }

    stream.finish_handshake();
    stream
        .socket()
        .set_read_timeout(None)
        .map_err(FastRaftConnectError::Io)?;
    stream
        .socket()
        .set_write_timeout(Some(SEND_WRITE_TIMEOUT))
        .map_err(FastRaftConnectError::Io)?;
    Ok((stream, peer_max_frame_len))
}

#[inline]
fn estimate_message_size(msg: &RaftMessage) -> usize {
    let inner = msg.get_message();
    let mut msg_size = 64
        + msg.start_key.len()
        + msg.end_key.len()
        + inner.context.len()
        + msg.extra_ctx.len()
        + 16 * inner.get_entries().len();
    for entry in inner.get_entries() {
        msg_size += entry.data.len() + entry.context.len();
    }
    if inner.has_snapshot() {
        msg_size += inner.get_snapshot().data.len() + 128;
    }
    msg_size
}

fn send_snapshot_sock<R: RaftExtension + 'static>(
    router: &R,
    snap_scheduler: &Scheduler<SnapTask>,
    addr: &str,
    msg: RaftMessage,
) {
    let rep = SnapshotReporter::new(
        router.clone(),
        msg.get_region_id(),
        msg.get_to_peer().get_id(),
        msg.get_to_peer().get_store_id(),
    );
    let cb = Box::new(move |res: Result<_, _>| {
        if res.is_err() {
            rep.report(SnapshotStatus::Failure);
        } else {
            rep.report(SnapshotStatus::Finish);
        }
    });
    if let Err(e) = snap_scheduler.schedule(SnapTask::Send {
        addr: addr.to_owned(),
        msg,
        cb,
    }) {
        if let SnapTask::Send { cb, .. } = e.into_inner() {
            error!(
                "channel is unavailable, failed to schedule snapshot";
                "to_addr" => addr
            );
            cb(Err(box_err!("failed to schedule snapshot")));
        }
    }
}

/// Handles snapshot messages out-of-band (identical to
/// `AsyncRaftSender::fill_msg`). Returns `None` if the snapshot was scheduled
/// via `snap_scheduler`, or `Some(msg)` if the message should still be sent
/// over the Raft message stream.
fn filter_snapshot_msg<R: RaftExtension + 'static>(
    msg_with_time: (RaftMessage, Instant),
    router: &R,
    snap_scheduler: &Scheduler<SnapTask>,
    peer_addr: &str,
) -> Option<(RaftMessage, Instant)> {
    if msg_with_time.0.get_message().has_snapshot() {
        let mut snapshot = RaftSnapshotData::default();
        if let Err(e) =
            snapshot.merge_from_bytes(msg_with_time.0.get_message().get_snapshot().get_data())
        {
            warn!(
                "fast_raft failed to decode snapshot metadata, sending via snapshot channel";
                "region_id" => msg_with_time.0.get_region_id(),
                "err" => ?e,
            );
            send_snapshot_sock(router, snap_scheduler, peer_addr, msg_with_time.0);
            return None;
        }
        if !snapshot.get_meta().get_for_witness() {
            send_snapshot_sock(router, snap_scheduler, peer_addr, msg_with_time.0);
            return None;
        } else {
            let rep = SnapshotReporter::new(
                router.clone(),
                msg_with_time.0.get_region_id(),
                msg_with_time.0.get_to_peer().get_id(),
                msg_with_time.0.get_to_peer().get_store_id(),
            );
            rep.report(SnapshotStatus::Finish);
        }
    }
    Some(msg_with_time)
}

const MAX_INLINE_FLUSH_BATCHES: usize = 4;
const MAX_DISPATCH_FLUSH_BATCHES: usize = 16;
const MAX_DISPATCH_SLOTS: usize = 64;
const NUM_DISPATCHERS: usize = 2;
const DISPATCH_IDLE_PARK: Duration = Duration::from_secs(1);

#[derive(Debug)]
enum FlushOutcome {
    Empty,
    Sent { has_more: bool },
    WouldBlock,
    Failed,
}

enum FlushAction {
    Done,
    MoreBatches,
    WakeBlockingThread,
}

trait FastTxDispatchTarget: Send + Sync {
    /// Flushes queued batches non-blockingly on the shared dispatcher thread.
    /// Returns `true` if more batches remain and the slot should be re-armed.
    fn dispatch_flush(&self) -> bool;
}

struct FastTxDispatcherState {
    ready_mask: AtomicU64,
    parked: AtomicBool,
    stop: AtomicBool,
    slots_ver: AtomicU64,
    slots: RwLock<Vec<Option<Arc<dyn FastTxDispatchTarget>>>>,
}

struct FastTxDispatcher {
    state: Arc<FastTxDispatcherState>,
    thread: thread::Thread,
    #[cfg(test)]
    join: Option<thread::JoinHandle<()>>,
}

struct FastTxRouting {
    store_to_shard: HashMap<u64, usize>,
    store_counts: HashMap<u64, usize>,
    shard_counts: [usize; NUM_DISPATCHERS],
}

struct FastTxDispatcherPool {
    shards: Vec<FastTxDispatcher>,
    routing: Mutex<FastTxRouting>,
}

static FAST_TX_DISPATCHER_POOL: OnceLock<Option<FastTxDispatcherPool>> = OnceLock::new();

fn global_fast_tx_dispatcher_pool() -> Option<&'static FastTxDispatcherPool> {
    FAST_TX_DISPATCHER_POOL
        .get_or_init(|| {
            let mut shards = Vec::with_capacity(NUM_DISPATCHERS);
            for shard_idx in 0..NUM_DISPATCHERS {
                let state = Arc::new(FastTxDispatcherState {
                    ready_mask: AtomicU64::new(0),
                    parked: AtomicBool::new(false),
                    stop: AtomicBool::new(false),
                    slots_ver: AtomicU64::new(0),
                    slots: RwLock::new(vec![None; MAX_DISPATCH_SLOTS]),
                });
                let bg_state = Arc::clone(&state);
                let name = format!("fast-raft-tx-d{shard_idx}");
                match thread::Builder::new()
                    .name(name)
                    .spawn_wrapper(move || run_fast_tx_dispatcher(bg_state))
                {
                    Ok(join_handle) => shards.push(FastTxDispatcher {
                        state,
                        thread: join_handle.thread().clone(),
                        #[cfg(test)]
                        join: None,
                    }),
                    Err(e) => {
                        warn!("fast_raft spawn tx dispatcher failed"; "shard" => shard_idx, "err" => ?e);
                    }
                }
            }
            if shards.is_empty() {
                None
            } else {
                Some(FastTxDispatcherPool {
                    shards,
                    routing: Mutex::new(FastTxRouting {
                        store_to_shard: HashMap::new(),
                        store_counts: HashMap::new(),
                        shard_counts: [0; NUM_DISPATCHERS],
                    }),
                })
            }
        })
        .as_ref()
}

fn run_fast_tx_dispatcher(state: Arc<FastTxDispatcherState>) {
    let mut cached_ver = u64::MAX;
    let mut cached_slots: Vec<Option<Arc<dyn FastTxDispatchTarget>>> =
        vec![None; MAX_DISPATCH_SLOTS];
    loop {
        if state.stop.load(Ordering::Acquire) {
            break;
        }
        let mask = state.ready_mask.swap(0, Ordering::AcqRel);
        if mask != 0 {
            let ver = state.slots_ver.load(Ordering::Acquire);
            if ver != cached_ver {
                let guard = state.slots.read().unwrap();
                cached_slots.clone_from(&*guard);
                cached_ver = ver;
            }
            let mut rearm_mask = 0u64;
            let mut m = mask;
            while m != 0 {
                let slot = m.trailing_zeros() as usize;
                m &= m - 1;
                if let Some(target) = cached_slots.get(slot).and_then(|s| s.as_ref()) {
                    if target.dispatch_flush() {
                        rearm_mask |= 1u64 << slot;
                    }
                }
            }
            if rearm_mask != 0 {
                state.ready_mask.fetch_or(rearm_mask, Ordering::Release);
            }
            continue;
        }
        // Brief pause (~100ns) for back-to-back store-writer notifications
        // before parking immediately with zero busy-spin CPU burn.
        let mut ready = false;
        for _ in 0..8 {
            if state.ready_mask.load(Ordering::Acquire) != 0 || state.stop.load(Ordering::Acquire) {
                ready = true;
                break;
            }
            std::hint::spin_loop();
        }
        if ready {
            continue;
        }
        // Refresh slot cache if unregistered while idle so dropped targets are
        // not pinned across idle periods.
        let ver = state.slots_ver.load(Ordering::Acquire);
        if ver != cached_ver {
            let guard = state.slots.read().unwrap();
            cached_slots.clone_from(&*guard);
            cached_ver = ver;
        }
        state.parked.store(true, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        if state.ready_mask.load(Ordering::Acquire) != 0
            || state.stop.load(Ordering::Acquire)
            || state.slots_ver.load(Ordering::Acquire) != cached_ver
        {
            state.parked.store(false, Ordering::Relaxed);
            continue;
        }
        thread::park_timeout(DISPATCH_IDLE_PARK);
        state.parked.store(false, Ordering::Relaxed);
    }
}

impl FastTxDispatcher {
    fn register(&self, target: Arc<dyn FastTxDispatchTarget>) -> Option<usize> {
        let mut guard = self.state.slots.write().unwrap();
        for (idx, slot) in guard.iter_mut().enumerate() {
            if slot.is_none() {
                *slot = Some(target);
                self.state.slots_ver.fetch_add(1, Ordering::Release);
                return Some(idx);
            }
        }
        None
    }

    fn unregister(&self, slot: usize) {
        {
            let mut guard = self.state.slots.write().unwrap();
            if let Some(entry) = guard.get_mut(slot) {
                *entry = None;
            }
            // Clear `ready_mask` and bump `slots_ver` while still holding
            // `slots.write()` so a concurrent `register()` reusing `slot`
            // cannot have its ready bit clobbered.
            self.state.slots_ver.fetch_add(1, Ordering::Release);
            self.state
                .ready_mask
                .fetch_and(!(1u64 << slot), Ordering::AcqRel);
        }
        // Unpark the dispatcher thread immediately so `cached_slots` drops the
        // unregistered `Arc<FastTxHandle>` and closes its socket without
        // waiting for `DISPATCH_IDLE_PARK`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.state.parked.swap(false, Ordering::AcqRel) {
            self.thread.unpark();
        }
    }

    #[inline]
    fn notify_slot(&self, slot: usize) {
        self.state
            .ready_mask
            .fetch_or(1u64 << slot, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.state.parked.load(Ordering::Relaxed)
            && self.state.parked.swap(false, Ordering::AcqRel)
        {
            self.thread.unpark();
        }
    }
}

impl FastTxDispatcherPool {
    #[cfg(test)]
    fn new_for_test() -> Self {
        let mut shards = Vec::with_capacity(NUM_DISPATCHERS);
        for shard_idx in 0..NUM_DISPATCHERS {
            let state = Arc::new(FastTxDispatcherState {
                ready_mask: AtomicU64::new(0),
                parked: AtomicBool::new(false),
                stop: AtomicBool::new(false),
                slots_ver: AtomicU64::new(0),
                slots: RwLock::new(vec![None; MAX_DISPATCH_SLOTS]),
            });
            let bg_state = Arc::clone(&state);
            let join_handle = thread::Builder::new()
                .name(format!("fast-raft-test-d{shard_idx}"))
                .spawn(move || run_fast_tx_dispatcher(bg_state))
                .expect("spawn test dispatcher");
            let thread = join_handle.thread().clone();
            shards.push(FastTxDispatcher {
                state,
                thread,
                join: Some(join_handle),
            });
        }
        Self {
            shards,
            routing: Mutex::new(FastTxRouting {
                store_to_shard: HashMap::new(),
                store_counts: HashMap::new(),
                shard_counts: [0; NUM_DISPATCHERS],
            }),
        }
    }

    fn register(&self, store_id: u64, target: Arc<dyn FastTxDispatchTarget>) -> Option<usize> {
        let n = self.shards.len();
        let mut routing = self.routing.lock().unwrap();
        let preferred = if let Some(&shard_idx) = routing.store_to_shard.get(&store_id) {
            shard_idx % n
        } else {
            let mut best = 0usize;
            for i in 1..n {
                if routing.shard_counts[i] < routing.shard_counts[best] {
                    best = i;
                }
            }
            best
        };
        for offset in 0..n {
            let shard_idx = (preferred + offset) % n;
            if let Some(slot) = self.shards[shard_idx].register(Arc::clone(&target)) {
                routing.shard_counts[shard_idx] += 1;
                *routing.store_counts.entry(store_id).or_insert(0) += 1;
                routing.store_to_shard.entry(store_id).or_insert(shard_idx);
                return Some(shard_idx * MAX_DISPATCH_SLOTS + slot);
            }
        }
        None
    }

    fn unregister(&self, store_id: u64, packed: usize) {
        let shard_idx = packed / MAX_DISPATCH_SLOTS;
        let slot = packed % MAX_DISPATCH_SLOTS;
        if let Some(shard) = self.shards.get(shard_idx) {
            shard.unregister(slot);
            let mut routing = self.routing.lock().unwrap();
            routing.shard_counts[shard_idx] = routing.shard_counts[shard_idx].saturating_sub(1);
            if let Some(cnt) = routing.store_counts.get_mut(&store_id) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    routing.store_counts.remove(&store_id);
                    routing.store_to_shard.remove(&store_id);
                }
            }
        }
    }

    #[inline]
    fn notify_packed(&self, packed: usize) {
        let shard_idx = packed / MAX_DISPATCH_SLOTS;
        let slot = packed % MAX_DISPATCH_SLOTS;
        if let Some(shard) = self.shards.get(shard_idx) {
            shard.notify_slot(slot);
        }
    }
}

#[cfg(test)]
impl Drop for FastTxDispatcherPool {
    fn drop(&mut self) {
        for shard in &mut self.shards {
            shard.state.stop.store(true, Ordering::SeqCst);
            shard.thread.unpark();
            if let Some(join) = shard.join.take() {
                let _ = join.join();
            }
        }
    }
}

struct FastTxInner<R> {
    stream: Transport,
    pending: Vec<u8>,
    pending_off: usize,
    pending_flush: bool,
    wire_buf: Vec<u8>,
    batch_msgs: BatchRaftMessage,
    batch: Vec<(RaftMessage, Instant)>,
    split_pending: VecDeque<(RaftMessage, Instant)>,
    overflowing: Option<(RaftMessage, Instant)>,
    cfg: Config,
    cfg_tracker: Tracker<Config>,
    peer_max_frame_len: usize,
    router: R,
    snap_scheduler: Scheduler<SnapTask>,
    peer_addr: String,
    store_id: u64,
    status_addr: String,
    last_activity: Instant,
    last_ping_sent: Instant,
    ping_inflight_since: Option<Instant>,
    last_rx_probe: Instant,
    fallback_to_grpc: bool,
    failed: bool,
}

impl<R: RaftExtension + 'static> FastTxInner<R> {
    #[inline]
    fn has_pending_bytes(&self) -> bool {
        self.pending_off < self.pending.len() || self.pending_flush
    }

    #[inline]
    fn has_overflow(&self) -> bool {
        self.overflowing.is_some() || !self.split_pending.is_empty()
    }

    #[inline]
    fn maybe_shrink_tx_bufs(&mut self) {
        if self.pending.is_empty() && self.pending.capacity() > BUF_SHRINK_THRESHOLD {
            self.pending = Vec::new();
        }
        if self.wire_buf.capacity() > BUF_SHRINK_THRESHOLD {
            self.wire_buf = Vec::with_capacity(BUF_BASELINE_CAP);
        }
    }

    /// Drains keepalive pongs and checks for peer FIN/RST non-blockingly.
    /// Returns `false` if the connection is closed, errored, or timed out on
    /// keepalive.
    fn poll_peer_rx_nonblocking(&mut self) -> bool {
        let mut buf = [0u8; 64];
        loop {
            match self.stream.read(&mut buf) {
                Ok(0) => {
                    warn!(
                        "fast_raft tx observed peer close (EOF)";
                        "store_id" => self.store_id,
                        "status_addr" => %self.status_addr,
                    );
                    self.failed = true;
                    return false;
                }
                Ok(_) => {
                    self.ping_inflight_since = None;
                }
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    warn!(
                        "fast_raft tx peer health read failed";
                        "store_id" => self.store_id,
                        "status_addr" => %self.status_addr,
                        "err" => ?e,
                    );
                    self.failed = true;
                    return false;
                }
            }
        }
        self.last_rx_probe = Instant::now();
        if let Some(sent_at) = self.ping_inflight_since {
            if sent_at.saturating_elapsed() >= TX_KEEPALIVE_TIMEOUT {
                warn!(
                    "fast_raft tx keepalive pong timed out";
                    "store_id" => self.store_id,
                    "status_addr" => %self.status_addr,
                );
                self.failed = true;
                return false;
            }
        }
        true
    }

    fn record_sent(&self) {
        // batch_msgs stays intact until any nonblocking remainder is written.
        if matches!(self.stream, Transport::Mtls(_)) {
            FAST_RAFT_MTLS_TX.inc_by(self.batch_msgs.get_msgs().len() as u64);
        }
    }

    fn drain_pending_nonblocking(&mut self) -> FlushOutcome {
        while self.pending_off < self.pending.len() {
            match self.stream.write(&self.pending[self.pending_off..]) {
                Ok(0) => {
                    warn!(
                        "fast_raft tx write returned 0";
                        "store_id" => self.store_id,
                        "status_addr" => %self.status_addr,
                    );
                    self.failed = true;
                    return FlushOutcome::Failed;
                }
                Ok(n) => {
                    self.pending_off += n;
                    self.last_activity = Instant::now();
                }
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return FlushOutcome::WouldBlock;
                }
                Err(e) => {
                    warn!(
                        "fast_raft tx pending write failed";
                        "store_id" => self.store_id,
                        "status_addr" => %self.status_addr,
                        "err" => ?e,
                    );
                    self.failed = true;
                    return FlushOutcome::Failed;
                }
            }
        }
        if let Err(e) = self.stream.flush() {
            if e.kind() == io::ErrorKind::WouldBlock {
                self.pending_flush = true;
                return FlushOutcome::WouldBlock;
            }
            warn!(
                "fast_raft tx pending flush failed";
                "store_id" => self.store_id,
                "status_addr" => %self.status_addr,
                "err" => ?e,
            );
            self.failed = true;
            return FlushOutcome::Failed;
        }
        self.pending_flush = false;
        self.record_sent();
        self.pending.clear();
        self.pending_off = 0;
        self.maybe_shrink_tx_bufs();
        FlushOutcome::Empty
    }

    fn drain_pending_blocking(&mut self) -> bool {
        if !self.has_pending_bytes() {
            return true;
        }
        if let Err(e) = self.stream.socket().set_nonblocking(false) {
            warn!(
                "fast_raft tx set_nonblocking(false) failed";
                "store_id" => self.store_id,
                "err" => ?e,
            );
            self.failed = true;
            return false;
        }
        let res = self
            .stream
            .write_all(&self.pending[self.pending_off..])
            .and_then(|_| self.stream.flush());
        if let Err(e) = self.stream.socket().set_nonblocking(true) {
            warn!(
                "fast_raft tx set_nonblocking(true) failed";
                "store_id" => self.store_id,
                "err" => ?e,
            );
            self.failed = true;
            return false;
        }
        match res {
            Ok(()) => {
                self.pending_flush = false;
                self.record_sent();
                self.pending.clear();
                self.pending_off = 0;
                self.maybe_shrink_tx_bufs();
                self.last_activity = Instant::now();
                true
            }
            Err(e) => {
                warn!(
                    "fast_raft tx blocking write failed";
                    "store_id" => self.store_id,
                    "status_addr" => %self.status_addr,
                    "err" => ?e,
                );
                self.failed = true;
                false
            }
        }
    }

    fn flush_one_batch_nonblocking(&mut self, queue: &Queue) -> FlushOutcome {
        if self.failed {
            return FlushOutcome::Failed;
        }
        if self.last_rx_probe.saturating_elapsed() >= TX_RX_PROBE_INTERVAL
            && !self.poll_peer_rx_nonblocking()
        {
            return FlushOutcome::Failed;
        }
        if self.has_pending_bytes() {
            match self.drain_pending_nonblocking() {
                FlushOutcome::Empty => {}
                other => return other,
            }
        }

        let effective_max_send =
            (self.cfg.max_grpc_send_msg_len.max(1) as usize).min(self.peer_max_frame_len);
        let max_batch = self.cfg.raft_msg_max_batch_size.max(1);
        let mut batch_size = 0usize;
        let mut full = false;

        // Drain split_pending first (in exact FIFO order), then overflowing, then
        // queue.
        while self.batch.len() < max_batch {
            let next_msg = if let Some(m) = self.split_pending.pop_front() {
                (m, true)
            } else if let Some(m) = self.overflowing.take() {
                (m, false)
            } else if let Some(raw) = queue.try_pop() {
                let Some(m) =
                    filter_snapshot_msg(raw, &self.router, &self.snap_scheduler, &self.peer_addr)
                else {
                    continue;
                };
                (m, false)
            } else {
                break;
            };
            let (msg_with_time, from_split) = next_msg;
            let msg_size = estimate_message_size(&msg_with_time.0);
            if batch_size > 0
                && (batch_size + msg_size + self.cfg.raft_client_grpc_send_msg_buffer
                    >= effective_max_send)
            {
                if from_split {
                    self.split_pending.push_front(msg_with_time);
                } else {
                    self.overflowing = Some(msg_with_time);
                }
                full = true;
                break;
            }
            batch_size += msg_size;
            self.batch.push(msg_with_time);
        }
        if self.batch.len() >= max_batch {
            full = true;
        }

        if self.batch.is_empty() {
            return FlushOutcome::Empty;
        }

        if full {
            RAFT_MESSAGE_FLUSH_COUNTER.full.inc_by(1);
        } else {
            RAFT_MESSAGE_FLUSH_COUNTER.eof.inc_by(1);
        }

        self.batch_msgs.clear();
        for (msg, enqueue_time) in self.batch.drain(..) {
            RAFT_MESSAGE_DURATION
                .send_wait
                .observe(enqueue_time.saturating_elapsed().as_secs_f64());
            self.batch_msgs.msgs.push(msg);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        self.batch_msgs.last_observed_time = now;

        loop {
            self.wire_buf.clear();
            self.wire_buf.extend_from_slice(&[0u8; 4]);
            if let Err(e) = self.batch_msgs.write_to_vec(&mut self.wire_buf) {
                warn!("fast_raft tx encode failed"; "store_id" => self.store_id, "err" => ?e);
                self.failed = true;
                return FlushOutcome::Failed;
            }
            let payload_len = self.wire_buf.len() - 4;
            if payload_len <= self.peer_max_frame_len && u32::try_from(payload_len).is_ok() {
                break;
            }
            // If multiple messages were batched and exceeded the peer frame
            // limit (e.g. due to unestimated context/snapshot fields), split
            // the batch in half while preserving exact FIFO order.
            if self.batch_msgs.msgs.len() > 1 {
                let mut all_msgs = self.batch_msgs.take_msgs().into_vec();
                let split_at = all_msgs.len() / 2;
                let tail = all_msgs.split_off(split_at);
                let split_ts = Instant::now();
                for msg in tail.into_iter().rev() {
                    self.split_pending.push_front((msg, split_ts));
                }
                self.batch_msgs.set_msgs(all_msgs.into());
                continue;
            }
            // Single message exceeds peer_max_frame_len. Never re-push into
            // the multi-producer lock-free `Queue` (which would reorder against
            // concurrent producers). Instead, shut down this stream, drop local
            // buffered messages, record gRPC fallback for this peer so `start()`
            // does not reconnect Fast-Raft in a livelock, and return `Failed`
            // so `raft_client` reports unreachable and switches to gRPC.
            warn!(
                "fast_raft tx single-message frame exceeds peer limit; caching gRPC fallback";
                "store_id" => self.store_id,
                "len" => payload_len,
                "peer_max_frame_len" => self.peer_max_frame_len,
            );
            let _ = self.stream.socket().shutdown(Shutdown::Both);
            record_fallback_cache(self.store_id, &self.status_addr);
            self.router.report_store_unreachable(self.store_id);
            self.batch_msgs.clear();
            self.split_pending.clear();
            self.overflowing = None;
            self.wire_buf.clear();
            self.maybe_shrink_tx_bufs();
            self.failed = true;
            self.fallback_to_grpc = true;
            return FlushOutcome::Failed;
        }
        let payload_len = self.wire_buf.len() - 4;
        let frame_len = payload_len as u32;
        self.wire_buf[..4].copy_from_slice(&frame_len.to_le_bytes());

        let mut written = 0usize;
        while written < self.wire_buf.len() {
            match self.stream.write(&self.wire_buf[written..]) {
                Ok(0) => {
                    warn!(
                        "fast_raft tx write returned 0";
                        "store_id" => self.store_id,
                        "status_addr" => %self.status_addr,
                    );
                    self.failed = true;
                    return FlushOutcome::Failed;
                }
                Ok(n) => {
                    written += n;
                    self.last_activity = Instant::now();
                }
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.pending.clear();
                    self.pending.extend_from_slice(&self.wire_buf[written..]);
                    self.pending_off = 0;
                    return FlushOutcome::WouldBlock;
                }
                Err(e) => {
                    warn!(
                        "fast_raft tx write failed";
                        "store_id" => self.store_id,
                        "status_addr" => %self.status_addr,
                        "err" => ?e,
                    );
                    self.failed = true;
                    return FlushOutcome::Failed;
                }
            }
        }
        if let Err(e) = self.stream.flush() {
            if e.kind() == io::ErrorKind::WouldBlock {
                self.pending.clear();
                self.pending_off = 0;
                self.pending_flush = true;
                return FlushOutcome::WouldBlock;
            }
            warn!(
                "fast_raft tx flush failed";
                "store_id" => self.store_id,
                "status_addr" => %self.status_addr,
                "err" => ?e,
            );
            self.failed = true;
            return FlushOutcome::Failed;
        }
        self.record_sent();
        self.maybe_shrink_tx_bufs();

        if let Some(new_cfg) = self.cfg_tracker.any_new() {
            self.cfg = new_cfg.clone();
        }
        FlushOutcome::Sent {
            has_more: self.has_overflow() || !queue.is_empty(),
        }
    }

    fn send_keepalive_blocking(&mut self) -> bool {
        if !self.poll_peer_rx_nonblocking() {
            return false;
        }
        if !self.drain_pending_blocking() {
            return false;
        }
        if let Err(e) = self.stream.socket().set_nonblocking(false) {
            warn!(
                "fast_raft tx set_nonblocking(false) failed";
                "store_id" => self.store_id,
                "err" => ?e,
            );
            self.failed = true;
            return false;
        }
        let res = self
            .stream
            .write_all(&[0u8; 4])
            .and_then(|_| self.stream.flush());
        if let Err(e) = self.stream.socket().set_nonblocking(true) {
            warn!(
                "fast_raft tx set_nonblocking(true) failed";
                "store_id" => self.store_id,
                "err" => ?e,
            );
            self.failed = true;
            return false;
        }
        match res {
            Ok(()) => {
                let now = Instant::now();
                self.last_activity = now;
                self.last_ping_sent = now;
                self.ping_inflight_since.get_or_insert(now);
                true
            }
            Err(e) => {
                warn!(
                    "fast_raft tx heartbeat failed";
                    "store_id" => self.store_id,
                    "status_addr" => %self.status_addr,
                    "err" => ?e,
                );
                self.failed = true;
                false
            }
        }
    }
}

struct FastTxHandle<R> {
    inner: Mutex<FastTxInner<R>>,
    shutdown_sock: Option<TcpStream>,
    dirty: AtomicBool,
    failed: AtomicBool,
    queue: Arc<Queue>,
    dispatch_slot: AtomicIsize,
}

impl<R: RaftExtension + 'static> FastTxHandle<R> {
    fn flush_nonblocking(&self, queue: &Queue, max_batches: usize) -> FlushAction {
        if self.failed.load(Ordering::Acquire) {
            return FlushAction::WakeBlockingThread;
        }
        self.dirty.store(true, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);

        let mut batches_sent = 0usize;
        loop {
            let mut inner = match self.inner.try_lock() {
                Ok(guard) => guard,
                Err(TryLockError::WouldBlock) => {
                    // Another thread holds `inner` and will observe `dirty` before
                    // parking/returning.
                    return if self.failed.load(Ordering::Acquire) {
                        FlushAction::WakeBlockingThread
                    } else {
                        FlushAction::Done
                    };
                }
                Err(TryLockError::Poisoned(_)) => {
                    self.failed.store(true, Ordering::Release);
                    return FlushAction::WakeBlockingThread;
                }
            };
            self.dirty.store(false, Ordering::Release);

            let mut need_blocking_wake = false;
            let mut hit_limit = false;
            loop {
                if inner.failed {
                    self.failed.store(true, Ordering::Release);
                    need_blocking_wake = true;
                    break;
                }
                match inner.flush_one_batch_nonblocking(queue) {
                    FlushOutcome::Empty => break,
                    FlushOutcome::Sent { has_more } => {
                        batches_sent += 1;
                        if !has_more {
                            break;
                        }
                        if batches_sent >= max_batches {
                            hit_limit = true;
                            break;
                        }
                    }
                    FlushOutcome::WouldBlock => {
                        need_blocking_wake = true;
                        break;
                    }
                    FlushOutcome::Failed => {
                        self.failed.store(true, Ordering::Release);
                        need_blocking_wake = true;
                        break;
                    }
                }
            }

            let has_pending_bytes = inner.has_pending_bytes();
            let has_overflow = inner.has_overflow();
            if need_blocking_wake || has_pending_bytes {
                // Must set `dirty` BEFORE releasing `inner` so `fast-raft-tx`
                // cannot miss the wakeup when transitioning into `park_fast_thread`.
                self.dirty.store(true, Ordering::Release);
            }
            drop(inner);

            if need_blocking_wake || has_pending_bytes {
                return FlushAction::WakeBlockingThread;
            }
            if hit_limit || has_overflow {
                return FlushAction::MoreBatches;
            }
            std::sync::atomic::fence(Ordering::SeqCst);
            if !self.dirty.load(Ordering::Acquire) && queue.is_empty() {
                return FlushAction::Done;
            }
            if batches_sent >= max_batches {
                return FlushAction::MoreBatches;
            }
        }
    }
}

impl<R: RaftExtension + 'static> FastTxFlusher for FastTxHandle<R> {
    fn try_flush_inline(&self, queue: &Queue) -> bool {
        match self.flush_nonblocking(queue, MAX_INLINE_FLUSH_BATCHES) {
            FlushAction::Done => false,
            FlushAction::MoreBatches => self.schedule_dispatch(),
            FlushAction::WakeBlockingThread => true,
        }
    }

    fn schedule_dispatch(&self) -> bool {
        if self.failed.load(Ordering::Acquire) {
            return true;
        }
        self.dirty.store(true, Ordering::Release);
        std::sync::atomic::fence(Ordering::SeqCst);
        let packed = self.dispatch_slot.load(Ordering::Acquire);
        if packed >= 0 {
            if let Some(pool) = global_fast_tx_dispatcher_pool() {
                pool.notify_packed(packed as usize);
                return false;
            }
        }
        true
    }

    fn shutdown_stream(&self) {
        self.failed.store(true, Ordering::Release);
        if let Some(sock) = self.shutdown_sock.as_ref() {
            let _ = sock.shutdown(Shutdown::Both);
        }
        self.queue.wake_fast_thread();
    }
}

impl<R: RaftExtension + 'static> FastTxDispatchTarget for FastTxHandle<R> {
    fn dispatch_flush(&self) -> bool {
        if self.queue.is_disconnected() {
            self.queue.wake_fast_thread();
            return false;
        }
        match self.flush_nonblocking(&self.queue, MAX_DISPATCH_FLUSH_BATCHES) {
            FlushAction::Done => false,
            FlushAction::MoreBatches => true,
            FlushAction::WakeBlockingThread => {
                self.queue.wake_fast_thread();
                false
            }
        }
    }
}

/// Spawns a dedicated low-latency TCP sender thread for `queue`, while
/// attaching an inline non-blocking flusher so `Queue::notify()` writes
/// directly to the socket without waiting for an OS thread wakeup.
static FAST_TX_THREADS: std::sync::OnceLock<Mutex<Vec<thread::JoinHandle<()>>>> =
    std::sync::OnceLock::new();

fn track_fast_tx_thread(handle: thread::JoinHandle<()>) {
    let lock = FAST_TX_THREADS.get_or_init(|| Mutex::new(Vec::new()));
    let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    guard.retain(|h| !h.is_finished());
    guard.push(handle);
}

/// Joins any spawned `fast-raft-tx-*` threads during server teardown with a
/// bounded wait so detached TX threads do not outlive `Server::stop()`.
pub(crate) fn stop_tx_threads() {
    let Some(lock) = FAST_TX_THREADS.get() else {
        return;
    };
    let mut handles = {
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *guard)
    };
    if handles.is_empty() {
        return;
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let mut remaining = Vec::new();
        for h in handles {
            if h.is_finished() {
                let _ = h.join();
            } else {
                remaining.push(h);
            }
        }
        if remaining.is_empty() || Instant::now() >= deadline {
            if !remaining.is_empty() {
                warn!(
                    "fast_raft stop_tx_threads timed out waiting for tx threads";
                    "remaining" => remaining.len()
                );
            }
            break;
        }
        handles = remaining;
        thread::sleep(Duration::from_millis(5));
    }
}

/// Returns a receiver that resolves to `RaftCallRes::Fallback` if the peer does
/// not support `tikv-raft-v1` (or an oversized frame requires gRPC), or
/// `RaftCallRes::Disconnected` when the stream closes or errors.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_fast_raft_sender<R>(
    cluster_id: u64,
    self_store_id: u64,
    store_id: u64,
    conn_id: usize,
    peer_addr: String,
    status_addr: String,
    security: SecurityConfig,
    queue: Arc<Queue>,
    cfg_track: Arc<VersionTrack<Config>>,
    router: R,
    snap_scheduler: Scheduler<SnapTask>,
) -> oneshot::Receiver<RaftCallRes>
where
    R: RaftExtension + Unpin + Send + 'static,
{
    let (tx, rx) = oneshot::channel();
    let name = format!("fast-raft-tx-{store_id}-{conn_id}");
    // Use plain `std::thread::Builder::spawn` (not `spawn_wrapper`) so reconnects
    // and fallback probes never mint irreversible jemalloc exclusive arenas.
    let spawn_res = thread::Builder::new().name(name).spawn(move || {
        if tx.is_canceled() || queue.is_disconnected() {
            return;
        }
        let (stream, peer_max_frame_len) = match connect_fast_raft_stream(
            &status_addr,
            cluster_id,
            self_store_id,
            store_id,
            Duration::from_secs(2),
            &security,
        ) {
            Ok(res) => res,
            Err(FastRaftConnectError::Fallback(reason)) => {
                info!(
                    "fast_raft falling back to gRPC batch_raft";
                    "store_id" => store_id,
                    "status_addr" => %status_addr,
                    "reason" => %reason,
                );
                let _ = tx.send(RaftCallRes::Fallback);
                return;
            }
            Err(FastRaftConnectError::Io(e)) => {
                warn!(
                    "fast_raft handshake io error, falling back to gRPC";
                    "store_id" => store_id,
                    "status_addr" => %status_addr,
                    "err" => ?e,
                );
                let _ = tx.send(RaftCallRes::Fallback);
                return;
            }
        };

        if tx.is_canceled() || queue.is_disconnected() {
            let _ = stream.socket().shutdown(Shutdown::Both);
            return;
        }

        if let Err(e) = stream.socket().set_nonblocking(true) {
            warn!(
                "fast_raft set_nonblocking failed, falling back to gRPC";
                "store_id" => store_id,
                "status_addr" => %status_addr,
                "err" => ?e,
            );
            let _ = tx.send(RaftCallRes::Fallback);
            return;
        }

        info!(
            "fast_raft tx stream established";
            "mtls" => matches!(stream, Transport::Mtls(_)),
            "store_id" => store_id,
            "conn_id" => conn_id,
            "status_addr" => %status_addr,
            "peer_max_frame_len" => peer_max_frame_len,
        );

        let cfg_tracker: Tracker<Config> =
            Arc::clone(&cfg_track).tracker("fast-raft-sender".into());
        let cfg = cfg_track.value().clone();
        let max_batch = cfg.raft_msg_max_batch_size.max(1);
        let now = Instant::now();
        let shutdown_sock = stream.socket().try_clone().ok();

        let handle = Arc::new(FastTxHandle {
            inner: Mutex::new(FastTxInner {
                stream,
                pending: Vec::new(),
                pending_off: 0,
                pending_flush: false,
                wire_buf: Vec::with_capacity(BUF_BASELINE_CAP),
                batch_msgs: BatchRaftMessage::default(),
                batch: Vec::with_capacity(max_batch),
                split_pending: VecDeque::new(),
                overflowing: None,
                cfg,
                cfg_tracker,
                peer_max_frame_len,
                router,
                snap_scheduler,
                peer_addr,
                store_id,
                status_addr,
                last_activity: now,
                last_ping_sent: now,
                ping_inflight_since: None,
                last_rx_probe: now,
                fallback_to_grpc: false,
                failed: false,
            }),
            shutdown_sock,
            dirty: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            queue: Arc::clone(&queue),
            dispatch_slot: AtomicIsize::new(-1),
        });

        let registered_slot = global_fast_tx_dispatcher_pool().and_then(|pool| {
            let packed = pool.register(store_id, handle.clone())?;
            handle
                .dispatch_slot
                .store(packed as isize, Ordering::Release);
            Some(packed)
        });

        let mut fallback_to_grpc = false;
        // Scope attachment & dispatcher registration strictly BEFORE `tx.send(...)`
        // so a reconnecting TX thread or gRPC fallback consumer can never have
        // its attachment clobbered or lose a wakeup.
        {
            let fast_gen = queue.attach_fast_tx(thread::current(), handle.clone());
            tikv_util::defer!({
                handle.shutdown_stream();
                queue.detach_fast_tx(fast_gen);
                if let Some(packed) = registered_slot {
                    handle.dispatch_slot.store(-1, Ordering::Release);
                    if let Some(pool) = global_fast_tx_dispatcher_pool() {
                        pool.unregister(store_id, packed);
                    }
                }
            });

            loop {
                if queue.is_disconnected()
                    || handle.failed.load(Ordering::Acquire)
                    || tx.is_canceled()
                {
                    break;
                }

                let wait_for = {
                    let mut inner = match handle.inner.lock() {
                        Ok(g) => g,
                        Err(_) => {
                            handle.failed.store(true, Ordering::Release);
                            break;
                        }
                    };
                    handle.dirty.store(false, Ordering::Release);
                    if inner.failed {
                        fallback_to_grpc = inner.fallback_to_grpc;
                        handle.failed.store(true, Ordering::Release);
                        break;
                    }
                    if !inner.poll_peer_rx_nonblocking() {
                        handle.failed.store(true, Ordering::Release);
                        break;
                    }
                    if !inner.drain_pending_blocking() {
                        handle.failed.store(true, Ordering::Release);
                        break;
                    }
                    let mut broken = false;
                    loop {
                        if queue.is_disconnected() || tx.is_canceled() {
                            broken = true;
                            break;
                        }
                        match inner.flush_one_batch_nonblocking(&queue) {
                            FlushOutcome::Empty => break,
                            FlushOutcome::Sent { has_more } => {
                                if inner.last_ping_sent.saturating_elapsed() >= ACTIVE_PING_INTERVAL
                                    && !inner.send_keepalive_blocking()
                                {
                                    handle.failed.store(true, Ordering::Release);
                                    broken = true;
                                    break;
                                }
                                if !has_more {
                                    break;
                                }
                            }
                            FlushOutcome::WouldBlock => {
                                if !inner.drain_pending_blocking() {
                                    handle.failed.store(true, Ordering::Release);
                                    broken = true;
                                    break;
                                }
                            }
                            FlushOutcome::Failed => {
                                handle.failed.store(true, Ordering::Release);
                                broken = true;
                                break;
                            }
                        }
                    }
                    if broken || queue.is_disconnected() || tx.is_canceled() {
                        break;
                    }
                    let elapsed = inner.last_activity.saturating_elapsed();
                    let ping_elapsed = inner.last_ping_sent.saturating_elapsed();
                    if elapsed >= IDLE_HEARTBEAT_INTERVAL || ping_elapsed >= ACTIVE_PING_INTERVAL {
                        if !inner.send_keepalive_blocking() {
                            handle.failed.store(true, Ordering::Release);
                            break;
                        }
                        IDLE_HEARTBEAT_INTERVAL
                    } else {
                        (IDLE_HEARTBEAT_INTERVAL - elapsed).min(ACTIVE_PING_INTERVAL - ping_elapsed)
                    }
                };

                queue.park_fast_thread(wait_for, || {
                    handle.dirty.load(Ordering::Acquire)
                        || handle.failed.load(Ordering::Acquire)
                        || tx.is_canceled()
                });
            }

            if let Ok(inner) = handle.inner.lock() {
                if inner.fallback_to_grpc {
                    fallback_to_grpc = true;
                }
            }
        }
        let _ = tx.send(if fallback_to_grpc {
            RaftCallRes::Fallback
        } else {
            RaftCallRes::Disconnected
        });
    });

    match spawn_res {
        Ok(join_handle) => track_fast_tx_thread(join_handle),
        Err(e) => {
            warn!("fast_raft spawn tx thread failed"; "store_id" => store_id, "err" => ?e);
            let (fallback_tx, fallback_rx) = oneshot::channel();
            let _ = fallback_tx.send(RaftCallRes::Fallback);
            return fallback_rx;
        }
    }
    rx
}

#[cfg(test)]
mod tests {
    use hyper::service::{make_service_fn, service_fn};
    use kvproto::metapb::Peer;

    use super::*;
    use crate::server::service::DefaultGrpcMessageFilter;

    #[derive(Clone, Default)]
    struct CollectRouter {
        msgs: Arc<Mutex<Vec<RaftMessage>>>,
    }

    impl RaftExtension for CollectRouter {
        fn feed(&self, msg: RaftMessage, _key_message: bool) {
            self.msgs.lock().unwrap().push(msg);
        }
    }

    #[test]
    fn test_is_valid_status_addr_for_peer() {
        assert!(is_valid_status_addr_for_peer(
            "10.0.0.1:20180",
            "10.0.0.1:20160"
        ));
        assert!(is_valid_status_addr_for_peer(
            "127.0.0.1:20180",
            "127.0.0.1:20160"
        ));
        assert!(is_valid_status_addr_for_peer("[::1]:20180", "[::1]:20160"));
        assert!(is_valid_status_addr_for_peer(
            "tikv-0.tikv-peer.default.svc:20180",
            "tikv-0.tikv-peer.default.svc:20160"
        ));
        // Unspecified IPv4 / IPv6 rejected.
        assert!(!is_valid_status_addr_for_peer(
            "0.0.0.0:20180",
            "0.0.0.0:20160"
        ));
        assert!(!is_valid_status_addr_for_peer("[::]:20180", "[::]:20160"));
        assert!(!is_valid_status_addr_for_peer("[::0]:20180", "[::0]:20160"));
        // Loopback status_addr with LAN peer_addr rejected.
        assert!(!is_valid_status_addr_for_peer(
            "127.0.0.1:20180",
            "10.0.0.1:20160"
        ));
        // Mismatched NIC/host rejected.
        assert!(!is_valid_status_addr_for_peer(
            "192.168.1.5:20180",
            "10.0.0.5:20160"
        ));
        assert!(!is_valid_status_addr_for_peer("", "10.0.0.5:20160"));
        // Port 0 and identical status/peer ports must be rejected.
        assert!(!is_valid_status_addr_for_peer(
            "10.0.0.1:0",
            "10.0.0.1:20160"
        ));
        assert!(!is_valid_status_addr_for_peer(
            "10.0.0.1:20160",
            "10.0.0.1:20160"
        ));
        assert!(!is_valid_status_addr_for_peer(
            "10.0.0.1:notaport",
            "10.0.0.1:20160"
        ));
    }

    struct TestPd;

    impl PdClient for TestPd {
        fn get_store_async(&self, id: u64) -> pd_client::PdFuture<kvproto::metapb::Store> {
            use kvproto::metapb::{Store, StoreState};
            Box::pin(async move {
                let mut store = Store::default();
                store.set_id(id);
                store.set_address("127.0.0.1:20160".to_owned());
                match id {
                    1 => {}
                    3 => store.set_address("wrong-store.invalid:20160".to_owned()),
                    4 => store.set_state(StoreState::Tombstone),
                    5 => store.set_address("LOCALHOST:20160".to_owned()),
                    6 => futures::future::pending().await,
                    // `peer_address` differs from `address`: only the former
                    // identifies the source, as in the Raft resolver.
                    7 => {
                        store.set_address("wrong-store.invalid:20160".to_owned());
                        store.set_peer_address("127.0.0.1:20160".to_owned());
                    }
                    8 => store.set_peer_address("wrong-store.invalid:20160".to_owned()),
                    _ => store.clear_id(),
                }
                Ok(store)
            })
        }
    }

    fn start_tls_status(
        security: &SecurityConfig,
        router: CollectRouter,
    ) -> crate::server::status_server::StatusServer<CollectRouter> {
        use crate::{config::ConfigController, server::status_server::StatusServer};
        let mut server = StatusServer::new(
            1,
            ConfigController::default(),
            Arc::new(security.clone()),
            router,
            None,
            service::service_manager::GrpcServiceManager::dummy(),
            None,
            Default::default(),
        )
        .unwrap();
        server.set_fast_raft(
            FastRaftServerConfig::new(42, 2, Arc::new(DefaultGrpcMessageFilter::new(0.0)), 0)
                .with_pd_client(Arc::new(TestPd)),
        );
        server.start("127.0.0.1:0".to_owned()).unwrap();
        server
    }

    #[test]
    fn test_mtls_upgrade_authentication() {
        use openssl::ssl::{SslConnector, SslMethod};
        let security = test_util::new_security_cfg(None, None);
        let router = CollectRouter::default();
        let server = start_tls_status(&security, router.clone());
        let addr = server.listening_addr().to_string();
        let timeout = Duration::from_secs(3);
        let connect = |id| connect_fast_raft_stream(&addr, 42, id, 2, timeout, &security);

        // No plaintext Fast Raft transport is available on a TLS status port.
        assert!(
            connect_fast_raft_stream(&addr, 42, 1, 2, timeout, &SecurityConfig::default()).is_err()
        );
        // Certificate configuration errors fail closed before HTTP upgrade.
        let mut missing_key = security.clone();
        missing_key.key_path.clear();
        assert!(matches!(
            connect_fast_raft_stream(&addr, 42, 1, 2, timeout, &missing_key),
            Err(FastRaftConnectError::Fallback(_))
        ));

        // This certificate has no SAN for the name used by this client.
        let socket = TcpStream::connect(&addr).unwrap();
        assert!(
            Transport::new(
                socket,
                "wrong-store.invalid:20180",
                &security,
                Instant::now() + timeout,
            )
            .is_err()
        );

        // The status server may serve probes without client credentials,
        // but must still require an authenticated client for a Raft upgrade.
        let mut connector = SslConnector::builder(SslMethod::tls_client()).unwrap();
        connector.set_ca_file(&security.ca_path).unwrap();
        let connector = connector.build();
        let request = |path: &str| {
            let tcp = TcpStream::connect(&addr).unwrap();
            tcp.set_read_timeout(Some(timeout)).unwrap();
            let mut stream = connector.connect("127.0.0.1", tcp).unwrap();
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: Upgrade\r\n\
                 Upgrade: {FAST_RAFT_UPGRADE_NAME}\r\n{HEADER_CLUSTER_ID}: 42\r\n\
                 {HEADER_SOURCE_STORE_ID}: 1\r\n{HEADER_TARGET_STORE_ID}: 2\r\n\r\n"
            )
            .unwrap();
            let mut response = [0; 12];
            stream.read_exact(&mut response).unwrap();
            response
        };
        assert_eq!(&request("/status"), b"HTTP/1.1 200");
        assert_eq!(&request(FAST_RAFT_STREAM_PATH), b"HTTP/1.1 403");

        // Reject missing, local, mismatched, tombstoned, unknown and timed-out
        // source identities even for a CA-signed client. Store 8 has a
        // matching `address` but a mismatched `peer_address`.
        for id in [0, 2, 3, 8, 4, 99, 6] {
            assert!(
                matches!(
                    connect(id),
                    Err(FastRaftConnectError::Fallback(s)) if s.contains("403")
                ),
                "source store {id}"
            );
        }

        // Store 7 has a mismatched `address` but a matching `peer_address`,
        // the address the Raft resolver dials, so it is accepted.
        let (stream, _) = connect(7).unwrap();
        assert!(matches!(stream, Transport::Mtls(_)));
        drop(stream);

        // The advertised DNS SAN is matched case-insensitively. The stream
        // must remain encrypted after HTTP upgrade, including keepalives.
        let (mut stream, _) = connect(5).unwrap();
        assert!(matches!(stream, Transport::Mtls(_)));
        stream.socket().set_read_timeout(Some(timeout)).unwrap();
        stream.write_all(&[0; 4]).unwrap();
        let mut pong = [1u8; 4];
        stream.read_exact(&mut pong).unwrap();
        assert_eq!(pong, [0; 4]);

        // If the source changes, close the stream before feeding any message
        // from this batch, including those preceding the mismatched message.
        let mut batch = BatchRaftMessage::default();
        for id in [5, 1] {
            let mut msg = RaftMessage::default();
            msg.mut_from_peer().set_store_id(id);
            msg.mut_to_peer().set_store_id(2);
            batch.msgs.push(msg);
        }
        let payload = batch.write_to_bytes().unwrap();
        stream
            .write_all(&(payload.len() as u32).to_le_bytes())
            .unwrap();
        stream.write_all(&payload).unwrap();
        match stream.read(&mut pong) {
            Ok(n) => assert_eq!(n, 0),
            Err(e) => assert!(!matches!(
                e.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            )),
        }
        assert!(router.msgs.lock().unwrap().is_empty());
        server.stop();
    }

    #[test]
    fn test_mtls_sender_roundtrip() {
        let mut security = test_util::new_security_cfg(None, None);
        security.cert_allowed_cn.insert("tikv-server".to_owned());
        security.cert_allowed_san.insert("127.0.0.1".to_owned());
        let router = CollectRouter::default();
        let server = start_tls_status(&security, router.clone());
        let addr = server.listening_addr().to_string();
        let queue = Arc::new(Queue::with_capacity(64));
        let (snap_sched, _snap_rx) = tikv_util::worker::dummy_scheduler();
        let tx_before = FAST_RAFT_MTLS_TX.get();
        let rx_before = FAST_RAFT_MTLS_RX.get();
        let rx = spawn_fast_raft_sender(
            42,
            1,
            2,
            0,
            "127.0.0.1:20160".to_owned(),
            addr,
            security,
            queue.clone(),
            Arc::new(VersionTrack::new(Config::default())),
            router.clone(),
            snap_sched,
        );
        for id in 1..=12 {
            let mut msg = RaftMessage::default();
            msg.set_region_id(id);
            msg.mut_from_peer().set_store_id(1);
            msg.mut_to_peer().set_store_id(2);
            // Exercise payloads spanning multiple TLS records.
            msg.set_start_key(vec![id as u8; 32 * 1024]);
            queue.push((msg, Instant::now())).unwrap();
            queue.notify();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while FAST_RAFT_MTLS_RX.get() < rx_before + 12 || FAST_RAFT_MTLS_TX.get() < tx_before + 12 {
            assert!(
                Instant::now() < deadline,
                "mTLS Raft messages not delivered"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(FAST_RAFT_MTLS_RX.get(), rx_before + 12);
        assert_eq!(FAST_RAFT_MTLS_TX.get(), tx_before + 12);
        assert_eq!(router.msgs.lock().unwrap().len(), 12);
        for (n, msg) in router.msgs.lock().unwrap().iter().enumerate() {
            assert_eq!(msg.get_region_id(), n as u64 + 1);
            assert_eq!(msg.get_start_key(), vec![n as u8 + 1; 32 * 1024].as_slice());
        }
        queue.disconnect_for_test();
        assert!(futures::executor::block_on(rx).unwrap() == RaftCallRes::Disconnected);
        server.stop();
    }

    #[test]
    fn test_mtls_nonblocking_backpressure_moving_write_buffer() {
        use std::net::TcpListener;

        use openssl::ssl::{SslAcceptor, SslFiletype, SslMethod, SslVerifyMode};

        let security = test_util::new_security_cfg(None, None);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let mut acceptor = SslAcceptor::mozilla_modern(SslMethod::tls()).unwrap();
        acceptor.set_ca_file(&security.ca_path).unwrap();
        acceptor
            .set_certificate_chain_file(&security.cert_path)
            .unwrap();
        acceptor
            .set_private_key_file(&security.key_path, SslFiletype::PEM)
            .unwrap();
        acceptor.set_verify(SslVerifyMode::PEER | SslVerifyMode::FAIL_IF_NO_PEER_CERT);
        let acceptor = acceptor.build();

        let (upgraded_tx, upgraded_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let server_thread = thread::spawn(move || {
            let (tcp, _) = listener.accept().unwrap();
            let mut tls = acceptor.accept(tcp).unwrap();
            let mut req = Vec::new();
            let mut buf = [0u8; 512];
            while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = tls.read(&mut buf).unwrap();
                assert!(n > 0);
                req.extend_from_slice(&buf[..n]);
            }
            write!(
                tls,
                "HTTP/1.1 101 Switching Protocols\r\n\
                 Connection: Upgrade\r\n\
                 Upgrade: {FAST_RAFT_UPGRADE_NAME}\r\n\
                 {HEADER_MAX_FRAME_LEN}: {}\r\n\r\n",
                64 * 1024 * 1024
            )
            .unwrap();
            tls.flush().unwrap();
            upgraded_tx.send(()).unwrap();
            // Hold off reading so the nonblocking sender fills the socket buffer
            // and exercises `wire_buf` -> `pending` retry on OpenSSL `SslStream`.
            resume_rx.recv().unwrap();
            let mut hdr = [0u8; 4];
            tls.read_exact(&mut hdr).unwrap();
            let len = u32::from_le_bytes(hdr) as usize;
            let mut body = vec![0u8; len];
            tls.read_exact(&mut body).unwrap();
            let mut batch = BatchRaftMessage::default();
            batch.merge_from_bytes(&body).unwrap();
            batch
        });

        let (stream, peer_max_frame_len) =
            connect_fast_raft_stream(&addr, 42, 1, 2, Duration::from_secs(3), &security).unwrap();
        upgraded_rx.recv().unwrap();
        stream.socket().set_nonblocking(true).unwrap();
        #[cfg(unix)]
        unsafe {
            use std::os::unix::io::AsRawFd;
            let sndbuf: libc::c_int = 4096;
            let _ = libc::setsockopt(
                stream.socket().as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &sndbuf as *const _ as *const libc::c_void,
                std::mem::size_of_val(&sndbuf) as libc::socklen_t,
            );
        }

        let router = CollectRouter::default();
        let (snap_sched, _snap_rx) = tikv_util::worker::dummy_scheduler();
        let cfg_track = Arc::new(VersionTrack::new(Config::default()));
        let cfg_tracker = cfg_track
            .clone()
            .tracker("test-mtls-backpressure".to_owned());
        let now = Instant::now();
        let mut inner = FastTxInner {
            stream,
            pending: Vec::new(),
            pending_off: 0,
            pending_flush: false,
            wire_buf: Vec::with_capacity(1024),
            batch_msgs: BatchRaftMessage::default(),
            batch: Vec::new(),
            overflowing: None,
            split_pending: VecDeque::new(),
            cfg: cfg_track.value().clone(),
            cfg_tracker,
            peer_max_frame_len,
            router,
            snap_scheduler: snap_sched,
            peer_addr: "127.0.0.1:20160".to_owned(),
            store_id: 2,
            status_addr: addr,
            last_activity: now,
            last_ping_sent: now,
            ping_inflight_since: None,
            last_rx_probe: now,
            fallback_to_grpc: false,
            failed: false,
        };

        let queue = Queue::with_capacity(64);
        let payload = vec![0x5au8; 2 * 1024 * 1024];
        let mut msg = RaftMessage::default();
        msg.set_region_id(77);
        msg.mut_from_peer().set_store_id(1);
        msg.mut_to_peer().set_store_id(2);
        msg.set_start_key(payload.clone());
        queue.push((msg, now)).unwrap();

        let tx_before = FAST_RAFT_MTLS_TX.get();
        let first = inner.flush_one_batch_nonblocking(&queue);
        assert!(
            matches!(first, FlushOutcome::WouldBlock),
            "expected nonblocking backpressure on 2 MiB mTLS frame, got {first:?}"
        );
        resume_tx.send(()).unwrap();
        assert!(
            inner.drain_pending_blocking(),
            "retry from pending buffer failed"
        );
        assert!(!inner.failed);
        assert_eq!(FAST_RAFT_MTLS_TX.get(), tx_before + 1);

        let received = server_thread.join().unwrap();
        assert_eq!(received.get_msgs().len(), 1);
        assert_eq!(received.get_msgs()[0].get_region_id(), 77);
        assert_eq!(received.get_msgs()[0].get_start_key(), payload.as_slice());
    }

    #[test]
    fn test_fast_raft_roundtrip_and_fallback() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        let cluster_id = 42u64;
        let router = CollectRouter::default();
        let gate = Arc::new(FastRaftGate::new());
        let cfg = FastRaftServerConfig::new(
            cluster_id,
            2,
            Arc::new(DefaultGrpcMessageFilter::new(0.0)),
            10 * 1024 * 1024,
        );

        let (addr, server_handle) = rt.block_on(async {
            let mut incoming =
                hyper::server::conn::AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
            incoming.set_nodelay(true);
            let addr = incoming.local_addr();
            let r = router.clone();
            let c = cfg.clone();
            let g = gate.clone();
            let server = hyper::Server::builder(incoming).serve(make_service_fn(move |_| {
                let r = r.clone();
                let c = c.clone();
                let g = g.clone();
                async move {
                    Ok::<_, hyper::Error>(service_fn(move |req: Request<Body>| {
                        let r = r.clone();
                        let c = c.clone();
                        let g = g.clone();
                        async move {
                            if req.uri().path() == FAST_RAFT_STREAM_PATH {
                                handle_upgrade_request(req, r, c, g, None).await
                            } else {
                                Ok(Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Body::from("not found"))
                                    .unwrap())
                            }
                        }
                    }))
                }
            }));
            let handle = tokio::spawn(async move {
                let _ = server.await;
            });
            (addr, handle)
        });

        let addr_str = addr.to_string();
        let connect = |cluster, target| {
            connect_fast_raft_stream(
                &addr_str,
                cluster,
                1,
                target,
                Duration::from_secs(2),
                &SecurityConfig::default(),
            )
        };

        // 1. Cluster ID mismatch must return Fallback (403 Forbidden).
        let bad_cluster = connect(cluster_id + 1, 2);
        assert!(matches!(
            bad_cluster,
            Err(FastRaftConnectError::Fallback(_))
        ));

        // 2. Target store ID mismatch must return Fallback (409 Conflict).
        let mismatch = connect(cluster_id, 999);
        assert!(matches!(mismatch, Err(FastRaftConnectError::Fallback(_))));

        // 3. Valid upgrade + negotiated max_frame_len + bidirectional keepalive pong +
        //    batch delivery.
        let (mut stream, peer_max_frame_len) = connect(cluster_id, 2).unwrap();
        assert_eq!(peer_max_frame_len, cfg.max_frame_len);

        // Send a 0-length keepalive and verify RX echoes [0; 4] pong.
        stream.write_all(&[0u8; 4]).unwrap();
        stream
            .socket()
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut pong = [1u8; 4];
        stream.read_exact(&mut pong).unwrap();
        assert_eq!(pong, [0u8; 4]);

        let mut batch = BatchRaftMessage::default();
        for i in 1..=20u64 {
            let mut m = RaftMessage::default();
            m.set_region_id(i);
            let mut peer = Peer::default();
            peer.set_id(i * 10);
            peer.set_store_id(2);
            m.set_to_peer(peer);
            batch.msgs.push(m);
        }
        let mut wire = vec![0u8; 4];
        batch.write_to_vec(&mut wire).unwrap();
        let len = (wire.len() - 4) as u32;
        wire[..4].copy_from_slice(&len.to_le_bytes());
        stream.write_all(&wire).unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        while router.msgs.lock().unwrap().len() < 20 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        {
            let got = router.msgs.lock().unwrap();
            assert_eq!(got.len(), 20);
            for (idx, m) in got.iter().enumerate() {
                assert_eq!(m.get_region_id(), (idx + 1) as u64);
                assert_eq!(m.get_to_peer().get_store_id(), 2);
            }
        }

        // 4. Pause rejects new upgrades with 503 (Fallback).
        gate.set_paused(true);
        let paused_res = connect(cluster_id, 2);
        assert!(matches!(paused_res, Err(FastRaftConnectError::Fallback(_))));
        gate.set_paused(false);

        // 5. Message with wrong to_store_id must close the stream and NOT be fed.
        let (mut stream2, _) = connect(cluster_id, 2).unwrap();
        let mut bad_batch = BatchRaftMessage::default();
        let mut bad = RaftMessage::default();
        bad.set_region_id(999);
        let mut bad_peer = Peer::default();
        bad_peer.set_id(1);
        bad_peer.set_store_id(3);
        bad.set_to_peer(bad_peer);
        bad_batch.msgs.push(bad);
        let mut wire = vec![0u8; 4];
        bad_batch.write_to_vec(&mut wire).unwrap();
        let len = (wire.len() - 4) as u32;
        wire[..4].copy_from_slice(&len.to_le_bytes());
        stream2.write_all(&wire).unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(router.msgs.lock().unwrap().len(), 20);

        drop(stream);
        drop(stream2);
        gate.stop();
        server_handle.abort();
    }

    #[test]
    fn test_fast_tx_dispatcher_pool_zero_spin_and_unregister() {
        use std::sync::atomic::AtomicUsize;

        struct CountingTarget {
            calls: AtomicUsize,
            rearm_once: AtomicBool,
        }

        impl FastTxDispatchTarget for CountingTarget {
            fn dispatch_flush(&self) -> bool {
                self.calls.fetch_add(1, Ordering::AcqRel);
                self.rearm_once.swap(false, Ordering::AcqRel)
            }
        }

        let pool = FastTxDispatcherPool::new_for_test();
        let t1 = Arc::new(CountingTarget {
            calls: AtomicUsize::new(0),
            rearm_once: AtomicBool::new(true),
        });
        let t2 = Arc::new(CountingTarget {
            calls: AtomicUsize::new(0),
            rearm_once: AtomicBool::new(false),
        });

        // Distinct peer store IDs should route to distinct dispatcher shards.
        let p1 = pool.register(9001, t1.clone()).expect("register p1");
        let p2 = pool.register(9002, t2.clone()).expect("register p2");
        assert_ne!(p1 / MAX_DISPATCH_SLOTS, p2 / MAX_DISPATCH_SLOTS);

        pool.notify_packed(p1);
        pool.notify_packed(p2);

        let deadline = Instant::now() + Duration::from_secs(2);
        while (t1.calls.load(Ordering::Acquire) < 2 || t2.calls.load(Ordering::Acquire) < 1)
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(t1.calls.load(Ordering::Acquire) >= 2);
        assert!(t2.calls.load(Ordering::Acquire) >= 1);

        pool.unregister(9001, p1);
        pool.unregister(9002, p2);
        assert!(pool.routing.lock().unwrap().store_to_shard.is_empty());
        assert!(pool.routing.lock().unwrap().store_counts.is_empty());
    }

    #[test]
    fn test_fast_raft_gen_checked_detach_and_waker_wakeup() {
        use std::sync::atomic::AtomicUsize;

        struct NoopFlusher;
        impl FastTxFlusher for NoopFlusher {
            fn try_flush_inline(&self, _queue: &Queue) -> bool {
                false
            }
            fn schedule_dispatch(&self) -> bool {
                false
            }
            fn shutdown_stream(&self) {}
        }

        struct CountWaker(AtomicUsize);
        impl futures::task::ArcWake for CountWaker {
            fn wake_by_ref(arc_self: &Arc<Self>) {
                arc_self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let queue = Queue::with_capacity(16);
        let f1: Arc<dyn FastTxFlusher> = Arc::new(NoopFlusher);
        let f2: Arc<dyn FastTxFlusher> = Arc::new(NoopFlusher);
        let gen1 = queue.attach_fast_tx(thread::current(), f1);
        let gen2 = queue.attach_fast_tx(thread::current(), f2);
        assert_ne!(gen1, gen2);
        // Stale gen1 detach must NOT clobber gen2's attachment (F-03).
        queue.detach_fast_tx(gen1);
        assert!(queue.is_fast_active_for_test());

        // Detaching active gen2 with a pending message must wake parked gRPC waker.
        let wakes = Arc::new(CountWaker(AtomicUsize::new(0)));
        queue.set_waker_for_test(futures::task::waker_ref(&wakes).clone());
        let msg = RaftMessage::default();
        queue.push((msg, Instant::now())).unwrap();
        queue.detach_fast_tx(gen2);
        assert!(!queue.is_fast_active_for_test());
        assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_fast_raft_slow_trickle_enforces_deadline() {
        struct SlowTrickleReader {
            step: Duration,
        }
        impl Read for SlowTrickleReader {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                thread::sleep(self.step);
                if buf.is_empty() {
                    return Ok(0);
                }
                buf[0] = b'x';
                Ok(1)
            }
        }

        let gate = FastRaftGate::new();
        let mut reader = SlowTrickleReader {
            step: Duration::from_millis(25),
        };
        let mut out = [0u8; 64];
        let deadline = Instant::now() + Duration::from_millis(80);
        let err = read_exact_retry(&mut reader, &mut out, &gate, deadline).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn test_fast_raft_zero_batch_size_and_disconnect_shutdown() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        let cluster_id = 99u64;
        let router = CollectRouter::default();
        let gate = Arc::new(FastRaftGate::new());
        let cfg = FastRaftServerConfig::new(
            cluster_id,
            2,
            Arc::new(DefaultGrpcMessageFilter::new(0.0)),
            10 * 1024 * 1024,
        );

        let (addr, server_handle) = rt.block_on(async {
            let mut incoming =
                hyper::server::conn::AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
            incoming.set_nodelay(true);
            let addr = incoming.local_addr();
            let r = router.clone();
            let c = cfg.clone();
            let g = gate.clone();
            let server = hyper::Server::builder(incoming).serve(make_service_fn(move |_| {
                let r = r.clone();
                let c = c.clone();
                let g = g.clone();
                async move {
                    Ok::<_, hyper::Error>(service_fn(move |req: Request<Body>| {
                        let r = r.clone();
                        let c = c.clone();
                        let g = g.clone();
                        async move {
                            if req.uri().path() == FAST_RAFT_STREAM_PATH {
                                handle_upgrade_request(req, r, c, g, None).await
                            } else {
                                Ok(Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Body::empty())
                                    .unwrap())
                            }
                        }
                    }))
                }
            }));
            let handle = tokio::spawn(async move {
                let _ = server.await;
            });
            (addr, handle)
        });

        let queue = Arc::new(Queue::with_capacity(64));
        let mut srv_cfg = Config::default();
        // F-13: raft_msg_max_batch_size == 0 must not livelock.
        srv_cfg.raft_msg_max_batch_size = 0;
        let cfg_track = Arc::new(VersionTrack::new(srv_cfg));
        let (snap_sched, _snap_rx) = tikv_util::worker::dummy_scheduler();
        let rx = spawn_fast_raft_sender(
            cluster_id,
            1,
            2,
            0,
            "127.0.0.1:20160".to_owned(),
            addr.to_string(),
            SecurityConfig::default(),
            queue.clone(),
            cfg_track,
            router.clone(),
            snap_sched,
        );

        let mut msg = RaftMessage::default();
        msg.set_region_id(123);
        let mut to_peer = Peer::default();
        to_peer.set_id(20);
        to_peer.set_store_id(2);
        msg.set_to_peer(to_peer);
        queue.push((msg, Instant::now())).unwrap();
        queue.notify();

        let deadline = Instant::now() + Duration::from_secs(3);
        while router.msgs.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "zero-batch message not delivered"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(router.msgs.lock().unwrap()[0].get_region_id(), 123);

        // F-03 + F-04: disconnecting the queue while idle must immediately stop
        // the sender thread, detach fast_tx BEFORE sending on `rx`, and resolve `rx`.
        let t0 = Instant::now();
        queue.disconnect_for_test();
        let res = rt.block_on(rx).unwrap();
        assert!(res == RaftCallRes::Disconnected);
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "disconnect took too long: {:?}",
            t0.elapsed()
        );
        assert!(!queue.is_fast_active_for_test());

        gate.stop();
        server_handle.abort();

        // C-08: Verify `FastRaftGate::stop()` waits for `active_async_streams`
        // and rejects subsequent `try_enter_async_stream` entries.
        let gate2 = Arc::new(FastRaftGate::new());
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(0);
        let gate2_bg = Arc::clone(&gate2);
        let rel = thread::spawn(move || {
            let async_guard = gate2_bg
                .try_enter_async_stream()
                .expect("active gate must allow async stream entry");
            entered_tx.send(()).unwrap();
            thread::sleep(Duration::from_millis(30));
            drop(async_guard);
        });
        entered_rx.recv().unwrap();
        let t0 = Instant::now();
        gate2.stop();
        assert!(t0.elapsed() >= Duration::from_millis(25));
        assert_eq!(gate2.active_async_streams.load(Ordering::SeqCst), 0);
        assert!(gate2.try_enter_async_stream().is_none());
        rel.join().unwrap();
    }

    #[test]
    fn test_fast_raft_multi_msg_frame_split_preserves_order() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let recv_handle = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut region_ids = Vec::new();
            let mut hdr = [0u8; 4];
            while sock.read_exact(&mut hdr).is_ok() {
                let len = u32::from_le_bytes(hdr) as usize;
                let mut payload = vec![0u8; len];
                sock.read_exact(&mut payload).unwrap();
                let mut bm = BatchRaftMessage::default();
                bm.merge_from_bytes(&payload).unwrap();
                for m in bm.take_msgs().into_iter() {
                    region_ids.push(m.get_region_id());
                }
            }
            region_ids
        });

        let client = TcpStream::connect(addr).unwrap();
        client.set_nonblocking(true).unwrap();
        let queue = Queue::with_capacity(64);
        let mut cfg = Config::default();
        cfg.raft_msg_max_batch_size = 16;
        cfg.max_grpc_send_msg_len = 10 * 1024 * 1024;
        cfg.raft_client_grpc_send_msg_buffer = 0;
        let cfg_track = Arc::new(VersionTrack::new(cfg.clone()));
        let now = Instant::now();

        let make_msg = |rid: u64, unestimated_len: usize| {
            let mut m = RaftMessage::default();
            m.set_region_id(rid);
            m.mut_merge_target()
                .set_start_key(vec![b'x'; unestimated_len]);
            m
        };
        for rid in 1..=6u64 {
            queue.push((make_msg(rid, 160), now)).unwrap();
        }
        let (snap_sched, _snap_rx) = tikv_util::worker::dummy_scheduler();
        let mut inner = FastTxInner {
            stream: Transport::Plain(client),
            pending: Vec::new(),
            pending_off: 0,
            pending_flush: false,
            wire_buf: Vec::with_capacity(1024),
            batch_msgs: BatchRaftMessage::default(),
            batch: Vec::with_capacity(16),
            split_pending: VecDeque::new(),
            overflowing: None,
            cfg,
            cfg_tracker: cfg_track.tracker("test".into()),
            peer_max_frame_len: 320,
            router: CollectRouter::default(),
            snap_scheduler: snap_sched,
            peer_addr: "127.0.0.1:20160".to_owned(),
            store_id: 2,
            status_addr: addr.to_string(),
            last_activity: now,
            last_ping_sent: now,
            ping_inflight_since: None,
            last_rx_probe: now,
            fallback_to_grpc: false,
            failed: false,
        };
        let mut saw_split_pending = false;
        for _ in 0..16 {
            match inner.flush_one_batch_nonblocking(&queue) {
                FlushOutcome::Empty => break,
                FlushOutcome::Sent { has_more } => {
                    if !inner.split_pending.is_empty() {
                        saw_split_pending = true;
                    }
                    if !has_more {
                        break;
                    }
                }
                FlushOutcome::WouldBlock => {
                    assert!(inner.drain_pending_blocking());
                }
                FlushOutcome::Failed => {
                    panic!("multi-msg batch should split instead of failing");
                }
            }
        }
        assert!(
            saw_split_pending,
            "multi-msg batch must actually split via split_pending"
        );
        assert!(!inner.failed);
        assert!(!inner.fallback_to_grpc);

        // Single oversized message must cache gRPC fallback and return Failed.
        let huge_store = 98765u64;
        let huge_addr = "127.0.0.1:29999".to_string();
        inner.store_id = huge_store;
        inner.status_addr = huge_addr.clone();
        clear_fallback_cache();
        queue.push((make_msg(99, 512), now)).unwrap();
        queue.push((make_msg(100, 10), now)).unwrap();
        assert!(matches!(
            inner.flush_one_batch_nonblocking(&queue),
            FlushOutcome::Failed
        ));
        assert!(inner.failed);
        assert!(
            inner.fallback_to_grpc,
            "oversized single message must request immediate gRPC fallback"
        );
        assert!(
            is_fallback_cached(huge_store, &huge_addr),
            "oversized single message must cache gRPC fallback"
        );
        clear_fallback_cache();

        drop(inner);
        let got = recv_handle.join().unwrap();
        assert_eq!(got, vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn test_is_valid_status_addr_for_peer_ipv6_and_loopback() {
        assert!(is_valid_status_addr_for_peer("[::1]:20180", "[::1]:20160"));
        assert!(is_valid_status_addr_for_peer(
            "[0:0:0:0:0:0:0:1]:20180",
            "[::1]:20160"
        ));
        assert!(is_valid_status_addr_for_peer(
            "[2001:db8:0::1]:20180",
            "[2001:db8::1]:20160"
        ));
        assert!(is_valid_status_addr_for_peer(
            "127.0.0.1:20180",
            "localhost:20160"
        ));
        assert!(is_valid_status_addr_for_peer(
            "localhost:20180",
            "127.0.0.1:20160"
        ));
        assert!(!is_valid_status_addr_for_peer(
            "127.0.0.1:20180",
            "10.0.0.1:20160"
        ));
        assert!(!is_valid_status_addr_for_peer(
            "0.0.0.0:20180",
            "0.0.0.0:20160"
        ));
        assert!(!is_valid_status_addr_for_peer("[::]:20180", "[::]:20160"));
        assert!(!is_valid_status_addr_for_peer(
            "127.0.0.1:20160",
            "127.0.0.1:20160"
        ));
        assert!(!is_valid_status_addr_for_peer(
            "127.0.0.1:0",
            "127.0.0.1:20160"
        ));
    }
}
