// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

mod raft_extension;

// #[PerformanceCriticalPath]
use std::{
    borrow::Cow,
    cell::UnsafeCell,
    fmt::{self, Debug, Display, Formatter},
    io::Error as IoError,
    mem,
    num::NonZeroU64,
    pin::Pin,
    result,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
    time::Duration,
};

use collections::{HashMap, HashSet};
use concurrency_manager::ConcurrencyManager;
use crossbeam::channel::TrySendError;
use engine_traits::{CF_LOCK, CfName, KvEngine, MvccProperties, Snapshot};
use futures::{Future, Stream, StreamExt, TryFutureExt, future::BoxFuture, task::AtomicWaker};
use hybrid_engine::HybridEngineSnapshot;
use in_memory_engine::RegionCacheMemoryEngine;
use kvproto::{
    errorpb,
    kvrpcpb::{Context, IsolationLevel},
    raft_cmdpb::{
        AdminCmdType, CmdType, RaftCmdRequest, RaftCmdResponse, RaftRequestHeader, Request,
        Response,
    },
};
use raft::{
    StateRole,
    eraftpb::{self, MessageType},
};
pub use raft_extension::RaftRouterWrap;
use raftstore::{
    DiscardReason, RegionInfoAccessor, SeekRegionCallback,
    coprocessor::{
        Coprocessor, CoprocessorHost, ReadIndexObserver, RegionInfoProvider,
        dispatcher::BoxReadIndexObserver,
    },
    errors::Error as RaftServerError,
    router::{LocalReadRouter, LocalSnapRequest, RaftStoreRouter, ReadContext},
    store::{
        self, Callback as StoreCallback, RaftCmdExtraOpts, RaftCommand, ReadIndexContext,
        ReadResponse, RegionSnapshot, StoreMsg, WriteResponse, transport::ProposalRouter,
        util::encode_start_ts_into_flag_data,
    },
};
use thiserror::Error;
use tikv_kv::{ExtraRegionOverride, OnAppliedCb, WriteEvent, write_modifies};
use tikv_util::{
    callback::must_call,
    future::{paired_future_callback, paired_must_called_future_callback},
    time::Instant,
};
use tracker::{GLOBAL_TRACKERS, get_tls_tracker_token};
use txn_types::{Key, TimeStamp, TxnExtra, TxnExtraScheduler, WriteBatchFlags};

use super::metrics::*;
use crate::storage::{
    self, kv,
    kv::{Engine, Error as KvError, ErrorInner as KvErrorInner, Modify, SnapContext, WriteData},
};

pub const ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG: &str = "async write on_applied callback is dropped";

#[derive(Debug, Error)]
pub enum Error {
    #[error("{}", .0.get_message())]
    RequestFailed(errorpb::Error),

    #[error("{0}")]
    Io(#[from] IoError),

    #[error("{0}")]
    Server(#[from] RaftServerError),

    #[error("{0}")]
    InvalidResponse(String),

    #[error("{0}")]
    InvalidRequest(String),

    #[error("{0}")]
    Undetermined(String),

    #[error("timeout after {0:?}")]
    Timeout(Duration),
}

pub fn get_status_kind_from_engine_error(e: &kv::Error) -> RequestStatusKind {
    match *e {
        KvError(box KvErrorInner::Request(ref header)) => {
            RequestStatusKind::from(storage::get_error_kind_from_header(header))
        }
        KvError(box KvErrorInner::KeyIsLocked(_)) => {
            RequestStatusKind::err_leader_memory_lock_check
        }
        KvError(box KvErrorInner::Timeout(_)) => RequestStatusKind::err_timeout,
        KvError(box KvErrorInner::EmptyRequest) => RequestStatusKind::err_empty_request,
        KvError(box KvErrorInner::Undetermined(_)) => RequestStatusKind::err_undetermind,
        KvError(box KvErrorInner::Other(_)) => RequestStatusKind::err_other,
    }
}

pub type Result<T> = result::Result<T, Error>;

impl From<Error> for kv::Error {
    fn from(e: Error) -> kv::Error {
        match e {
            Error::RequestFailed(e) => KvError::from(KvErrorInner::Request(e)),
            Error::Undetermined(e) => KvError::from(KvErrorInner::Undetermined(e)),
            Error::Server(e) => e.into(),
            e => box_err!(e),
        }
    }
}

pub enum CmdRes<S>
where
    S: Snapshot,
{
    Resp(Vec<Response>),
    Snap(RegionSnapshot<S>),
}

pub fn check_raft_cmd_response(resp: &mut RaftCmdResponse) -> Result<()> {
    if resp.get_header().has_error() {
        let mut err = resp.take_header().take_error();
        if err.get_message() == ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG {
            return Err(Error::Undetermined(err.take_message()));
        }
        return Err(Error::RequestFailed(err));
    }

    Ok(())
}

fn on_write_result<S>(mut write_resp: WriteResponse) -> Result<CmdRes<S>>
where
    S: Snapshot,
{
    check_raft_cmd_response(&mut write_resp.response)?;
    let resps = write_resp.response.take_responses();
    Ok(CmdRes::Resp(resps.into()))
}

fn on_read_result<S>(mut read_resp: ReadResponse<S>) -> Result<CmdRes<S>>
where
    S: Snapshot,
{
    check_raft_cmd_response(&mut read_resp.response)?;
    let resps = read_resp.response.take_responses();
    if let Some(mut snapshot) = read_resp.snapshot {
        snapshot.term = NonZeroU64::new(read_resp.response.get_header().get_current_term());
        snapshot.txn_extra_op = read_resp.txn_extra_op;
        Ok(CmdRes::Snap(snapshot))
    } else {
        Ok(CmdRes::Resp(resps.into()))
    }
}

#[inline]
pub fn new_request_header(
    ctx: &Context,
    extra_snap_override: Option<&ExtraRegionOverride>,
) -> RaftRequestHeader {
    let mut header = RaftRequestHeader::default();
    match extra_snap_override {
        Some(&ExtraRegionOverride {
            region_id,
            ref region_epoch,
            ref peer,
            check_term,
        }) => {
            header.set_region_id(region_id);
            header.set_peer(peer.clone());
            header.set_region_epoch(region_epoch.clone());
            if let Some(term) = check_term {
                header.set_term(term);
            }
        }
        _ => {
            header.set_region_id(ctx.get_region_id());
            header.set_peer(ctx.get_peer().clone());
            header.set_region_epoch(ctx.get_region_epoch().clone());
            if ctx.get_term() != 0 {
                header.set_term(ctx.get_term());
            }
        }
    }
    header.set_sync_log(ctx.get_sync_log());
    header.set_replica_read(ctx.get_replica_read());
    header.set_resource_group_name(
        ctx.get_resource_control_context()
            .get_resource_group_name()
            .to_owned(),
    );
    header
}

#[inline]
pub fn new_flashback_req(ctx: &Context, ty: AdminCmdType) -> RaftCmdRequest {
    let header = new_request_header(ctx, None);
    let mut req = RaftCmdRequest::default();
    req.set_header(header);
    req.mut_header()
        .set_flags(WriteBatchFlags::FLASHBACK.bits());
    req.mut_admin_request().set_cmd_type(ty);
    req
}

fn exec_admin<E: KvEngine, S: RaftStoreRouter<E>>(
    router: &S,
    req: RaftCmdRequest,
) -> BoxFuture<'static, kv::Result<()>> {
    let region_id = req.get_header().get_region_id();
    let peer_id = req.get_header().get_peer().get_id();
    let term = req.get_header().get_term();
    let epoch = req.get_header().get_region_epoch().clone();
    let admin_type = req.get_admin_request().get_cmd_type();
    let (cb, f) = paired_future_callback();
    let res = router.send_command(
        req,
        raftstore::store::Callback::write(cb),
        RaftCmdExtraOpts::default(),
    );
    Box::pin(
        async move {
            res?;
            let mut resp = box_try!(f.await);
            check_raft_cmd_response(&mut resp.response)?;
            Ok(())
        }
        .map_err(move |e| {
            warn!("failed to execute admin command";
                "err" => ?e,
                "admin_type" => ?admin_type,
                "term" => term,
                "region_epoch" => ?epoch,
                "peer_id" => peer_id,
                "region_id" => region_id,
            );
            e
        }),
    )
}

pub fn drop_snapshot_callback<T>() -> kv::Result<T> {
    let bt = backtrace::Backtrace::new();
    warn!("async snapshot callback is dropped"; "backtrace" => ?bt);
    let mut err = errorpb::Error::default();
    err.set_message("async snapshot callback is dropped".to_string());
    Err(kv::Error::from(kv::ErrorInner::Request(err)))
}

pub fn async_write_callback_dropped_err() -> errorpb::Error {
    let mut err = errorpb::Error::default();
    err.set_message(ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG.to_string());
    err
}

pub fn drop_on_applied_callback() -> WriteResponse {
    let bt = backtrace::Backtrace::new();
    error!("async write on_applied callback is dropped"; "backtrace" => ?bt);
    let mut write_resp = WriteResponse {
        response: Default::default(),
        rejected_before_append: false,
    };
    write_resp
        .response
        .mut_header()
        .set_error(async_write_callback_dropped_err());
    write_resp
}

const WRITE_EVENT_CLOSED: u8 = u8::MAX - 2;
const WRITE_EVENT_REJECTED_BEFORE_APPEND: u8 = u8::MAX - 1;
const WRITE_EVENT_FINISHED: u8 = u8::MAX;

struct WriteResCore {
    ev: AtomicU8,
    result: UnsafeCell<Option<kv::Result<()>>>,
    wake: AtomicWaker,
}

struct WriteResSub {
    notified_ev: u8,
    core: Arc<WriteResCore>,
}

unsafe impl Send for WriteResSub {}

impl Stream for WriteResSub {
    type Item = WriteEvent;

    #[inline]
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let mut s = self.as_mut();
        if s.notified_ev >= WRITE_EVENT_CLOSED {
            return Poll::Ready(None);
        }
        let mut cur_ev = s.core.ev.load(Ordering::Acquire);
        if cur_ev == s.notified_ev {
            s.core.wake.register(cx.waker());
            cur_ev = s.core.ev.load(Ordering::Acquire);
            if cur_ev == s.notified_ev {
                return Poll::Pending;
            }
        }
        s.notified_ev = cur_ev;
        match cur_ev {
            WriteEvent::EVENT_PROPOSED => Poll::Ready(Some(WriteEvent::Proposed)),
            WriteEvent::EVENT_COMMITTED => Poll::Ready(Some(WriteEvent::Committed)),
            WRITE_EVENT_CLOSED => Poll::Ready(None),
            WRITE_EVENT_REJECTED_BEFORE_APPEND => {
                let err = unsafe { (*s.core.result.get()).take().unwrap().unwrap_err() };
                Poll::Ready(Some(WriteEvent::RejectedBeforeAppend(err)))
            }
            WRITE_EVENT_FINISHED => {
                let result = unsafe { (*s.core.result.get()).take().unwrap() };
                Poll::Ready(Some(WriteEvent::Finished(result)))
            }
            e => panic!("unexpected event {}", e),
        }
    }
}

#[derive(Clone)]
struct WriteResFeed {
    core: Arc<WriteResCore>,
}

unsafe impl Send for WriteResFeed {}

impl WriteResFeed {
    fn pair() -> (Self, WriteResSub) {
        let core = Arc::new(WriteResCore {
            ev: AtomicU8::new(0),
            result: UnsafeCell::new(None),
            wake: AtomicWaker::new(),
        });
        (
            Self { core: core.clone() },
            WriteResSub {
                notified_ev: 0,
                core,
            },
        )
    }

    fn is_finished(&self) -> bool {
        self.core.ev.load(Ordering::Acquire) >= WRITE_EVENT_REJECTED_BEFORE_APPEND
    }

    fn notify_proposed(&self) {
        self.core
            .ev
            .fetch_max(WriteEvent::EVENT_PROPOSED, Ordering::AcqRel);
        self.core.wake.wake();
    }

    fn notify_committed(&self) {
        self.core
            .ev
            .fetch_max(WriteEvent::EVENT_COMMITTED, Ordering::AcqRel);
        self.core.wake.wake();
    }

    fn notify_closed(&self) {
        if self
            .core
            .ev
            .fetch_max(WRITE_EVENT_CLOSED, Ordering::AcqRel)
            < WRITE_EVENT_CLOSED
        {
            self.core.wake.wake();
        }
    }

    fn notify(&self, result: kv::Result<()>) {
        unsafe {
            (*self.core.result.get()) = Some(result);
        }
        self.core.ev.store(WRITE_EVENT_FINISHED, Ordering::Release);
        self.core.wake.wake();
    }

    fn notify_rejected_before_append(&self, err: kv::Error) {
        unsafe {
            (*self.core.result.get()) = Some(Err(err));
        }
        self.core
            .ev
            .store(WRITE_EVENT_REJECTED_BEFORE_APPEND, Ordering::Release);
        self.core.wake.wake();
    }
}

/// Terminal handle owned by `applied_cb` so dropping `applied_cb` without
/// invoking it (for example when `MustCall::drop` observes `mark_shutdown()`)
/// still closes `WriteResSub` with `Poll::Ready(None)` instead of leaking
/// `PollAtWake <-> WriteResCore` and hanging `tikv_embed_stop`.
struct WriteResTerminal(Option<WriteResFeed>);

impl WriteResTerminal {
    fn new(feed: WriteResFeed) -> Self {
        Self(Some(feed))
    }

    fn is_finished(&self) -> bool {
        self.0.as_ref().is_some_and(WriteResFeed::is_finished)
    }

    fn disarm(&mut self) {
        self.0.take();
    }

    fn notify(&mut self, result: kv::Result<()>) {
        if let Some(feed) = self.0.take() {
            feed.notify(result);
        }
    }

    fn notify_rejected_before_append(&mut self, err: kv::Error) {
        if let Some(feed) = self.0.take() {
            feed.notify_rejected_before_append(err);
        }
    }
}

impl Drop for WriteResTerminal {
    fn drop(&mut self) {
        if let Some(feed) = self.0.take() {
            feed.notify_closed();
        }
    }
}

fn dispatch_write_command<S, PR>(
    router: &PR,
    cmd: RaftCmdRequest,
    extra_opts: RaftCmdExtraOpts,
    tx: &WriteResFeed,
    subscribed: u8,
    begin_instant: Instant,
    on_applied: Option<OnAppliedCb>,
) where
    S: Snapshot + 'static,
    PR: ProposalRouter<S>,
{
    let proposed_cb = if !WriteEvent::subscribed_proposed(subscribed) {
        None
    } else {
        let tx = tx.clone();
        Some(Box::new(move || tx.notify_proposed()) as store::ExtCallback)
    };
    let committed_cb = if !WriteEvent::subscribed_committed(subscribed) {
        None
    } else {
        let tx = tx.clone();
        Some(Box::new(move || tx.notify_committed()) as store::ExtCallback)
    };
    let mut applied_tx = WriteResTerminal::new(tx.clone());
    let drop_check_tx = tx.clone();
    let applied_cb = must_call(
        Box::new(move |resp: WriteResponse| {
            if applied_tx.is_finished() {
                applied_tx.disarm();
                return;
            }
            fail_point!("applied_cb_return_undetermined_err", |_| {
                applied_tx.notify(Err(kv::Error::from(Error::Undetermined(
                    ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG.to_string(),
                ))));
            });
            let rejected_before_append = resp.rejected_before_append;
            let mut res = match on_write_result::<S>(resp) {
                Ok(CmdRes::Resp(_)) => {
                    ASYNC_REQUESTS_COUNTER_VEC.write.success.inc();
                    ASYNC_REQUESTS_DURATIONS_VEC
                        .write
                        .observe(begin_instant.saturating_elapsed_secs());
                    fail_point!("raftkv_async_write_finish");
                    Ok(())
                }
                Ok(CmdRes::Snap(_)) => {
                    Err(box_err!("unexpect snapshot, should mutate instead."))
                }
                Err(e) => Err(kv::Error::from(e)),
            };
            if let Some(cb) = on_applied {
                cb(&mut res);
            }
            if rejected_before_append && WriteEvent::subscribed_rejected_before_append(subscribed) {
                if let Err(e) = res {
                    if !matches!(&*e.0, KvErrorInner::Undetermined(_)) {
                        applied_tx.notify_rejected_before_append(e);
                        return;
                    }
                    res = Err(e);
                }
            }
            applied_tx.notify(res);
        }),
        move || {
            if drop_check_tx.is_finished() {
                WriteResponse {
                    response: Default::default(),
                    rejected_before_append: false,
                }
            } else {
                drop_on_applied_callback()
            }
        },
    );

    let cb = StoreCallback::write_ext(applied_cb, proposed_cb, committed_cb);
    let region_id = cmd.get_header().get_region_id();
    let mut raft_cmd = RaftCommand::new(cmd, cb);
    raft_cmd.extra_opts = extra_opts;
    if let Err(e) = ProposalRouter::send(router, raft_cmd) {
        let (raft_cmd, send_err) = match e {
            TrySendError::Full(cmd) => (cmd, RaftServerError::Transport(DiscardReason::Full)),
            TrySendError::Disconnected(cmd) => (cmd, RaftServerError::RegionNotFound(region_id)),
        };
        // Notify the caller BEFORE dropping `raft_cmd` so `MustCall::drop`
        // observes `is_finished() == true`, skips `drop_on_applied_callback()`
        // and `on_applied`, and never writes `WriteResCore.result` twice.
        if WriteEvent::subscribed_rejected_before_append(subscribed) {
            tx.notify_rejected_before_append(kv::Error::from(send_err));
        } else {
            tx.notify(Err(kv::Error::from(send_err)));
        }
        drop(raft_cmd);
    }
}

/// `RaftKv` is a storage engine base on `RaftStore`.
#[derive(Clone)]
pub struct RaftKv<E, S>
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    router: RaftRouterWrap<S, E>,
    engine: E,
    txn_extra_scheduler: Option<Arc<dyn TxnExtraScheduler>>,
    region_info_accessor: Option<RegionInfoAccessor>,
    region_leaders: Arc<RwLock<HashSet<u64>>>,
}

impl<E, S> RaftKv<E, S>
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    /// Create a RaftKv using specified configuration.
    pub fn new(
        router: S,
        engine: E,
        region_info_accessor: Option<RegionInfoAccessor>,
        region_leaders: Arc<RwLock<HashSet<u64>>>,
    ) -> RaftKv<E, S> {
        RaftKv {
            router: RaftRouterWrap::new(router),
            engine,
            txn_extra_scheduler: None,
            region_info_accessor,
            region_leaders,
        }
    }

    pub fn set_txn_extra_scheduler(&mut self, txn_extra_scheduler: Arc<dyn TxnExtraScheduler>) {
        self.txn_extra_scheduler = Some(txn_extra_scheduler);
    }
}

fn invalid_resp_type(exp: CmdType, act: CmdType) -> Error {
    Error::InvalidResponse(format!(
        "cmd type not match, want {:?}, got {:?}!",
        exp, act
    ))
}

impl<E, S> Display for RaftKv<E, S>
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "RaftKv")
    }
}

impl<E, S> Debug for RaftKv<E, S>
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "RaftKv")
    }
}

impl<E, S> Engine for RaftKv<E, S>
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    type Snap = RegionSnapshot<E::Snapshot>;
    type Local = E;

    fn kv_engine(&self) -> Option<E> {
        Some(self.engine.clone())
    }

    type RaftExtension = RaftRouterWrap<S, E>;
    #[inline]
    fn raft_extension(&self) -> Self::RaftExtension {
        self.router.clone()
    }

    fn modify_on_kv_engine(
        &self,
        mut region_modifies: HashMap<u64, Vec<Modify>>,
    ) -> kv::Result<()> {
        for modifies in region_modifies.values_mut() {
            for modify in modifies.iter_mut() {
                match modify {
                    Modify::Delete(_, ref mut key) => {
                        let bytes = keys::data_key(key.as_encoded());
                        *key = Key::from_encoded(bytes);
                    }
                    Modify::Put(_, ref mut key, _) => {
                        let bytes = keys::data_key(key.as_encoded());
                        *key = Key::from_encoded(bytes);
                    }
                    Modify::PessimisticLock(ref mut key, _) => {
                        let bytes = keys::data_key(key.as_encoded());
                        *key = Key::from_encoded(bytes);
                    }
                    Modify::DeleteRange(_, ref mut key1, ref mut key2, _) => {
                        let bytes = keys::data_key(key1.as_encoded());
                        *key1 = Key::from_encoded(bytes);
                        let bytes = keys::data_end_key(key2.as_encoded());
                        *key2 = Key::from_encoded(bytes);
                    }
                    Modify::Ingest(_) => {
                        return Err(box_err!("ingest sst is not supported in local engine"));
                    }
                }
            }
        }

        write_modifies(
            &self.engine,
            region_modifies.into_values().flatten().collect(),
        )
    }

    fn precheck_write_with_ctx(&self, ctx: &Context) -> kv::Result<()> {
        let region_id = ctx.get_region_id();
        match self.region_leaders.read().unwrap().get(&region_id) {
            Some(_) => Ok(()),
            None => Err(RaftServerError::NotLeader(region_id, None).into()),
        }
    }

    type WriteRes = impl Stream<Item = WriteEvent> + Send + Unpin;
    fn async_write(
        &self,
        ctx: &Context,
        batch: WriteData,
        subscribed: u8,
        on_applied: Option<OnAppliedCb>,
    ) -> Self::WriteRes {
        let mut res = (|| {
            fail_point!("raftkv_async_write");
            if batch.modifies.is_empty() {
                return Err(KvError::from(KvErrorInner::EmptyRequest));
            }
            Ok(())
        })();

        ASYNC_REQUESTS_COUNTER_VEC.write.all.inc();
        let begin_instant = Instant::now_coarse();

        if res.is_ok() {
            // If rid is some, only the specified region reports error.
            // If rid is None, all regions report error.
            res = (|| {
                fail_point!("raftkv_early_error_report", |rid| {
                    let region_id = ctx.get_region_id();
                    rid.and_then(|rid| {
                        let rid: u64 = rid.parse().unwrap();
                        if rid == region_id { None } else { Some(()) }
                    })
                    .ok_or_else(|| RaftServerError::RegionNotFound(region_id).into())
                });
                Ok(())
            })();
        }

        let reqs: Vec<Request> = batch.modifies.into_iter().map(Into::into).collect();

        if txn_types::ENABLE_DUP_KEY_DEBUG.load(Ordering::Relaxed) {
            // Ref: https://github.com/tikv/tikv/issues/18498.
            // Check for duplicate key entries before proposing commands.
            // TODO: remove this check when the cause of issue 18498 is located.
            let mut keys_set = std::collections::HashSet::new();
            for req in &reqs {
                if req.has_put() && req.get_put().get_cf() == CF_LOCK {
                    let key = req.get_put().get_key();
                    if !keys_set.insert(key.to_vec()) {
                        let wrapped_key = log_wrappers::Value::key(key);
                        error!(
                            "[for debug] found duplicate key in Lock CF PUT request, key: {:?}, \
                        extra: {:?}, ctx: {:?}, reqs: {:?}, avoid_batch:{:?}",
                            wrapped_key, batch.extra, ctx, reqs, batch.avoid_batch
                        );
                        // TODO: remove this in production or new release.
                        panic!(
                            "[for debug] found duplicate key in Lock CF PUT request, key: {:?}, \
                        extra: {:?}, ctx: {:?}, reqs: {:?}, avoid_batch:{:?}",
                            wrapped_key, batch.extra, ctx, reqs, batch.avoid_batch
                        );
                    }
                }
            }
        }
        let txn_extra = batch.extra;
        let mut header = new_request_header(ctx, None);
        if batch.avoid_batch {
            header.set_uuid(uuid::Uuid::new_v4().as_bytes().to_vec());
        }
        let mut flags = 0;
        if txn_extra.one_pc {
            flags |= WriteBatchFlags::ONE_PC.bits();
        }
        if txn_extra.allowed_in_flashback {
            flags |= WriteBatchFlags::FLASHBACK.bits();
        }
        header.set_flags(flags);

        let mut cmd = RaftCmdRequest::default();
        cmd.set_header(header);
        cmd.set_requests(reqs.into());

        self.schedule_txn_extra(txn_extra);

        let (tx, rx) = WriteResFeed::pair();
        if res.is_ok() {
            let extra_opts = RaftCmdExtraOpts {
                deadline: batch.deadline,
                disk_full_opt: batch.disk_full_opt,
            };
            dispatch_write_command::<E::Snapshot, _>(
                &*self.router,
                cmd,
                extra_opts,
                &tx,
                subscribed,
                begin_instant,
                on_applied,
            );
        } else {
            // Note that `on_applied` is not called in this case. We send message to the
            // channel here to notify the caller that the writing ended, like
            // how the `applied_cb` does.
            if WriteEvent::subscribed_rejected_before_append(subscribed) {
                if let Err(e) = res {
                    tx.notify_rejected_before_append(e);
                } else {
                    tx.notify(res);
                }
            } else {
                tx.notify(res);
            }
        }
        rx.inspect(move |ev| {
            if let WriteEvent::Finished(Err(e)) | WriteEvent::RejectedBeforeAppend(e) = ev {
                let status_kind = get_status_kind_from_engine_error(e);
                ASYNC_REQUESTS_COUNTER_VEC.write.get(status_kind).inc();
            }
        })
    }

    type SnapshotRes = impl Future<Output = kv::Result<Self::Snap>> + Send;
    fn async_snapshot(&mut self, ctx: SnapContext<'_>) -> Self::SnapshotRes {
        async_snapshot(&mut self.router, ctx)
    }

    fn try_snapshot_sync(&mut self, ctx: &SnapContext<'_>) -> Option<kv::Result<Self::Snap>> {
        try_snapshot_sync(&mut self.router, ctx)
    }

    fn release_snapshot(&mut self) {
        self.router.release_snapshot_cache();
    }

    type IMSnap = RegionSnapshot<HybridEngineSnapshot<E, RegionCacheMemoryEngine>>;
    type IMSnapshotRes = impl Future<Output = kv::Result<Self::IMSnap>> + Send;
    fn async_in_memory_snapshot(&mut self, ctx: SnapContext<'_>) -> Self::IMSnapshotRes {
        async_snapshot(&mut self.router, ctx).map_ok(|region_snap| {
            // TODO: Remove replace_snapshot. Taking a snapshot and replacing it
            // with a new one is a bit confusing.
            // A better way to build an in-memory snapshot is to return
            // `HybridEngineSnapshot<RegionSnapshot<E>, RegionCacheMemoryEngine>>;`
            // so the `replace_snapshot` can be removed.
            region_snap.replace_snapshot(move |disk_snap, pinned| {
                HybridEngineSnapshot::from_observed_snapshot(disk_snap, pinned)
            })
        })
    }

    fn try_in_memory_snapshot_sync(
        &mut self,
        ctx: &SnapContext<'_>,
    ) -> Option<kv::Result<Self::IMSnap>> {
        // `replace_snapshot` unwraps `Arc::into_inner`, which requires the
        // snapshot not to be shared with `LocalReader::snap_cache`.
        if ctx.read_id.is_some() {
            return None;
        }
        try_snapshot_sync(&mut self.router, ctx).map(|res| {
            res.map(|region_snap| {
                region_snap.replace_snapshot(move |disk_snap, pinned| {
                    HybridEngineSnapshot::from_observed_snapshot(disk_snap, pinned)
                })
            })
        })
    }

    fn get_mvcc_properties_cf(
        &self,
        cf: CfName,
        safe_point: TimeStamp,
        start: &[u8],
        end: &[u8],
    ) -> Option<MvccProperties> {
        let start = keys::data_key(start);
        let end = keys::data_end_key(end);
        self.engine
            .get_mvcc_properties_cf(cf, safe_point, &start, &end)
    }

    fn schedule_txn_extra(&self, txn_extra: TxnExtra) {
        if let Some(tx) = self.txn_extra_scheduler.as_ref() {
            if !txn_extra.is_empty() {
                tx.schedule(txn_extra);
            }
        }
    }

    fn start_flashback(&self, ctx: &Context, start_ts: u64) -> BoxFuture<'static, kv::Result<()>> {
        // Send an `AdminCmdType::PrepareFlashback` to prepare the raftstore for the
        // later flashback. Once invoked, we will update the persistent region meta and
        // the memory state of the flashback in Peer FSM to reject all read, write
        // and scheduling operations for this region when propose/apply before we
        // start the actual data flashback transaction command in the next phase.
        let mut req = new_flashback_req(ctx, AdminCmdType::PrepareFlashback);
        req.mut_admin_request()
            .mut_prepare_flashback()
            .set_start_ts(start_ts);
        exec_admin(&*self.router, req)
    }

    fn end_flashback(&self, ctx: &Context) -> BoxFuture<'static, kv::Result<()>> {
        // Send an `AdminCmdType::FinishFlashback` to unset the persistence state
        // in `RegionLocalState` and region's meta, and when that admin cmd is applied,
        // will update the memory state of the flashback
        let req = new_flashback_req(ctx, AdminCmdType::FinishFlashback);
        exec_admin(&*self.router, req)
    }

    fn hint_change_in_range(&self, start_key: Vec<u8>, end_key: Vec<u8>) {
        self.router
            .send_store_msg(StoreMsg::ClearRegionSizeInRange { start_key, end_key })
            .unwrap_or_else(|e| {
                // Warn and ignore it.
                warn!("unsafe destroy range: failed sending ClearRegionSizeInRange"; "err" => ?e);
            });
    }

    fn seek_region(&self, from: &[u8], callback: SeekRegionCallback) -> kv::Result<()> {
        match self.region_info_accessor {
            Some(ref accessor) => accessor
                .seek_region(from, callback)
                .map_err(|e| box_err!(e)),
            None => Err(box_err!("region_info_accessor is not available")),
        }
    }
}

fn try_snapshot_sync<E, S>(
    router: &mut RaftRouterWrap<S, E>,
    ctx: &SnapContext<'_>,
) -> Option<kv::Result<RegionSnapshot<E::Snapshot>>>
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    fail_point!("raftkv_async_snapshot_err", |_| None);
    if ctx.pb_ctx.get_stale_read()
        || ctx.pb_ctx.get_replica_read()
        || ctx.extra_region_override.is_some()
        || ctx.allowed_in_flashback
    {
        return None;
    }
    let req = LocalSnapRequest {
        region_id: ctx.pb_ctx.get_region_id(),
        peer_id: ctx.pb_ctx.get_peer().get_id(),
        store_id: ctx.pb_ctx.get_peer().get_store_id(),
        term: ctx.pb_ctx.get_term(),
        epoch_version: ctx.pb_ctx.get_region_epoch().get_version(),
        has_epoch: ctx.pb_ctx.has_region_epoch(),
        start_ts: ctx.start_ts.map(|ts| ts.into_inner()),
        reject_if_transferring_leader: ctx.reject_if_transferring_leader,
    };

    let begin_instant = Instant::now();
    let s = router.try_read_local_snap_fast(ctx.read_id.clone(), &req)?;
    let elapse = begin_instant.saturating_elapsed_secs();
    ASYNC_REQUESTS_COUNTER_VEC.snapshot.all.inc();
    ASYNC_REQUESTS_COUNTER_VEC.snapshot.success.inc();
    ASYNC_REQUESTS_DURATIONS_VEC
        .snapshot_local_read
        .observe(elapse);
    ASYNC_REQUESTS_DURATIONS_VEC.snapshot.observe(elapse);
    Some(Ok(s))
}

fn async_snapshot<E, S>(
    router: &mut RaftRouterWrap<S, E>,
    mut ctx: SnapContext<'_>,
) -> impl Future<Output = kv::Result<RegionSnapshot<E::Snapshot>>> + Send
where
    E: KvEngine,
    S: RaftStoreRouter<E> + LocalReadRouter<E> + 'static,
{
    let mut res: kv::Result<()> = (|| {
        fail_point!("raftkv_async_snapshot_err", |_| {
            Err(box_err!("injected error for async_snapshot"))
        });
        Ok(())
    })();

    let mut req = Request::default();
    req.set_cmd_type(CmdType::Snap);
    if !ctx.key_ranges.is_empty() && ctx.start_ts.is_some_and(|ts| !ts.is_zero()) {
        req.mut_read_index()
            .set_start_ts(ctx.start_ts.as_ref().unwrap().into_inner());
        req.mut_read_index()
            .set_key_ranges(mem::take(&mut ctx.key_ranges).into());
    }
    ASYNC_REQUESTS_COUNTER_VEC.snapshot.all.inc();
    let begin_instant = Instant::now();
    let (cb, f) = paired_must_called_future_callback(drop_snapshot_callback);

    let mut header = new_request_header(ctx.pb_ctx, ctx.extra_region_override.as_ref());
    let mut flags = 0;
    let need_encoded_start_ts = ctx.start_ts.is_none_or(|ts| !ts.is_zero());
    if ctx.pb_ctx.get_stale_read() && need_encoded_start_ts {
        flags |= WriteBatchFlags::STALE_READ.bits();
    }
    if ctx.allowed_in_flashback {
        flags |= WriteBatchFlags::FLASHBACK.bits();
    }
    header.set_flags(flags);
    // Encode `start_ts` in `flag_data` for the check of stale read and flashback.
    if need_encoded_start_ts {
        encode_start_ts_into_flag_data(&mut header, ctx.start_ts.unwrap_or_default().into_inner());
    }

    let mut cmd = RaftCmdRequest::default();
    cmd.set_header(header);
    cmd.set_requests(vec![req].into());
    let tracker = get_tls_tracker_token();
    let store_cb = StoreCallback::read(Box::new(move |resp| {
        let res = on_read_result(resp).map_err(Error::into);
        if res.is_ok() {
            let elapse = begin_instant.saturating_elapsed_secs();
            GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                if tracker.metrics.read_index_propose_wait_nanos > 0 {
                    ASYNC_REQUESTS_DURATIONS_VEC
                        .snapshot_read_index_propose_wait
                        .observe(
                            tracker.metrics.read_index_propose_wait_nanos as f64 / 1_000_000_000.0,
                        );
                    // snapshot may be handled by lease read in raftstore
                    if tracker.metrics.read_index_confirm_wait_nanos > 0 {
                        ASYNC_REQUESTS_DURATIONS_VEC
                            .snapshot_read_index_confirm
                            .observe(
                                tracker.metrics.read_index_confirm_wait_nanos as f64
                                    / 1_000_000_000.0,
                            );
                    }
                } else if tracker.metrics.local_read {
                    ASYNC_REQUESTS_DURATIONS_VEC
                        .snapshot_local_read
                        .observe(elapse);
                }
            });
            ASYNC_REQUESTS_DURATIONS_VEC.snapshot.observe(elapse);
            ASYNC_REQUESTS_COUNTER_VEC.snapshot.success.inc();
        }
        cb(res);
    }));

    let read_ctx = ReadContext::new(ctx.read_id, ctx.start_ts.map(|ts| ts.into_inner()));
    if res.is_ok() {
        res = router
            .read(read_ctx, cmd, store_cb)
            .map_err(kv::Error::from);
    }
    async move {
        let res = match res {
            Ok(()) => match f.await {
                Ok(r) => r,
                // Canceled may be returned during shutdown.
                Err(e) => Err(kv::Error::from(kv::ErrorInner::Other(box_err!(e)))),
            },
            Err(e) => Err(e),
        };
        match res {
            Ok(CmdRes::Resp(mut r)) => {
                let e = if r
                    .first()
                    .map(|resp| resp.get_read_index().has_locked())
                    .unwrap_or(false)
                {
                    let locked = r[0].take_read_index().take_locked();
                    KvError::from(KvErrorInner::KeyIsLocked(locked))
                } else {
                    invalid_resp_type(CmdType::Snap, r[0].get_cmd_type()).into()
                };
                Err(e)
            }
            Ok(CmdRes::Snap(s)) => Ok(s),
            Err(e) => {
                let status_kind = get_status_kind_from_engine_error(&e);
                ASYNC_REQUESTS_COUNTER_VEC.snapshot.get(status_kind).inc();
                Err(e)
            }
        }
    }
}

#[derive(Clone)]
pub struct ReplicaReadLockChecker {
    concurrency_manager: ConcurrencyManager,
}

impl ReplicaReadLockChecker {
    pub fn new(concurrency_manager: ConcurrencyManager) -> Self {
        ReplicaReadLockChecker {
            concurrency_manager,
        }
    }

    pub fn register<E: KvEngine + 'static>(self, host: &mut CoprocessorHost<E>) {
        host.registry
            .register_read_index_observer(1, BoxReadIndexObserver::new(self));
    }
}

impl Coprocessor for ReplicaReadLockChecker {}

impl ReadIndexObserver for ReplicaReadLockChecker {
    fn on_step(
        &self,
        msg: &mut eraftpb::Message,
        role: StateRole,
        region_start_key: Option<&[u8]>,
        region_end_key: Option<&[u8]>,
    ) {
        // Only check and return result if the current peer is a leader.
        // If it's not a leader, the read index request will be redirected to the leader
        // later.
        if msg.get_msg_type() != MessageType::MsgReadIndex || role != StateRole::Leader {
            return;
        }
        assert_eq!(msg.get_entries().len(), 1);
        let mut rctx = ReadIndexContext::parse(msg.get_entries()[0].get_data()).unwrap();
        if let Some(mut request) = rctx.request.take() {
            let begin_instant = Instant::now();

            let start_ts = request.get_start_ts().into();
            if let Err(e) = self
                .concurrency_manager
                .update_max_ts(start_ts, || format!("read_index-{}", start_ts))
            {
                error!("failed to update max_ts in concurrency manager"; "err" => ?e);
            }
            let key_bound = |key: Vec<u8>| {
                if key.is_empty() {
                    None
                } else {
                    Some(txn_types::Key::from_encoded(key))
                }
            };
            for range in request.mut_key_ranges().iter_mut() {
                let start_key = key_bound(range.take_start_key());
                let end_key = key_bound(range.take_end_key());
                // The replica read is not compatible with `RcCheckTs` isolation level yet.
                // It's ensured in the tidb side when `RcCheckTs` is enabled for read requests,
                // the replica read would not be enabled at the same time.
                let res = self.concurrency_manager.read_range_check(
                    start_key.as_ref(),
                    end_key.as_ref(),
                    |key, lock| {
                        txn_types::check_ts_conflict_for_replica_read(
                            Cow::Owned(tikv_util::Either::Left(lock.clone())),
                            key,
                            start_ts,
                            &Default::default(),
                            IsolationLevel::Si,
                        )
                    },
                );
                if let Err(txn_types::Error(box txn_types::ErrorInner::KeyIsLocked(lock))) = res {
                    rctx.locked = Some(lock);
                    REPLICA_READ_LOCK_CHECK_HISTOGRAM_VEC_STATIC
                        .locked
                        .observe(begin_instant.saturating_elapsed().as_secs_f64());
                } else {
                    REPLICA_READ_LOCK_CHECK_HISTOGRAM_VEC_STATIC
                        .unlocked
                        .observe(begin_instant.saturating_elapsed().as_secs_f64());
                }
            }
            if rctx.locked.is_none() && !start_ts.is_max() {
                if let (Some(region_start_key), Some(region_end_key)) =
                    (region_start_key, region_end_key)
                {
                    // check if there is a memory lock on a region
                    let start_key = key_bound(region_start_key.to_vec());
                    let end_key = key_bound(region_end_key.to_vec());

                    let res = self.concurrency_manager.read_range_check(
                        start_key.as_ref(),
                        end_key.as_ref(),
                        |key, lock| {
                            // It returns immediately upon encountering a lock in a region,
                            // regardless of the timestamp.This optimization is for the read index
                            // cache on the follower side. Considering
                            // timestamps might require scanning the
                            // entire region.
                            let raw_key = key.to_raw()?;
                            Err(txn_types::Error::from(txn_types::ErrorInner::KeyIsLocked(
                                lock.clone().into_lock_info(raw_key),
                            )))
                        },
                    );
                    if res.is_ok() {
                        rctx.read_index_safe_ts = Some(start_ts.into_inner());
                    }
                }
            }
            msg.mut_entries()[0].set_data(rctx.to_bytes().into());
        }
    }
}

#[cfg(test)]
mod tests {
    use kvproto::raft_cmdpb;
    use uuid::Uuid;

    use super::*;

    // This test ensures `ReplicaReadLockChecker` won't change UUID context of read
    // index.
    #[test]
    fn test_replica_read_lock_checker_for_single_uuid() {
        let cm = ConcurrencyManager::new_for_test(1.into());
        let checker = ReplicaReadLockChecker::new(cm);
        let mut m = eraftpb::Message::default();
        m.set_msg_type(MessageType::MsgReadIndex);
        let uuid = Uuid::new_v4();
        let mut e = eraftpb::Entry::default();
        e.set_data(uuid.as_bytes().to_vec().into());
        m.mut_entries().push(e);

        checker.on_step(&mut m, StateRole::Leader, None, None);
        assert_eq!(m.get_entries()[0].get_data(), uuid.as_bytes());
    }

    #[test]
    fn test_replica_read_lock_check_when_not_leader() {
        let cm = ConcurrencyManager::new_for_test(1.into());
        let checker = ReplicaReadLockChecker::new(cm);
        let mut m = eraftpb::Message::default();
        m.set_msg_type(MessageType::MsgReadIndex);
        let mut request = raft_cmdpb::ReadIndexRequest::default();
        request.set_start_ts(100);
        let rctx = ReadIndexContext {
            id: Uuid::new_v4(),
            request: Some(request),
            locked: None,
            read_index_safe_ts: None,
        };
        let mut e = eraftpb::Entry::default();
        e.set_data(rctx.to_bytes().into());
        m.mut_entries().push(e);

        checker.on_step(&mut m, StateRole::Follower, None, None);
        assert_eq!(m.get_entries()[0].get_data(), rctx.to_bytes());
    }

    #[test]
    fn test_write_res_sub_closes_when_applied_cb_dropped_during_shutdown() {
        let prev_props = tikv_util::thread_group::current_properties();
        let props = tikv_util::thread_group::GroupProperties::default();
        props.mark_shutdown();
        tikv_util::thread_group::set_properties(Some(props));
        let _restore = tikv_util::DeferContext::new(move || {
            tikv_util::thread_group::set_properties(prev_props);
        });

        let (tx, mut rx) = WriteResFeed::pair();
        let mut applied_tx = WriteResTerminal::new(tx.clone());
        let applied_cb = must_call(
            Box::new(move |_resp: WriteResponse| {
                applied_tx.notify(Ok(()));
            }),
            drop_on_applied_callback,
        );

        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(matches!(Pin::new(&mut rx).poll_next(&mut cx), Poll::Pending));

        tx.notify_proposed();
        assert!(matches!(
            Pin::new(&mut rx).poll_next(&mut cx),
            Poll::Ready(Some(WriteEvent::Proposed))
        ));

        // Dropping `MustCall` under `mark_shutdown()` skips invoking the closure,
        // so `WriteResTerminal::drop` must close the stream instead of hanging.
        drop(applied_cb);
        assert!(matches!(
            Pin::new(&mut rx).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(
            Pin::new(&mut rx).poll_next(&mut cx),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn test_async_write_send_error_does_not_invoke_drop_callback_or_on_applied() {
        use std::sync::atomic::AtomicBool;

        struct FailingRouter {
            disconnected: bool,
        }

        impl ProposalRouter<engine_rocks::RocksSnapshot> for FailingRouter {
            fn send(
                &self,
                cmd: RaftCommand<engine_rocks::RocksSnapshot>,
            ) -> std::result::Result<(), TrySendError<RaftCommand<engine_rocks::RocksSnapshot>>>
            {
                if self.disconnected {
                    Err(TrySendError::Disconnected(cmd))
                } else {
                    Err(TrySendError::Full(cmd))
                }
            }
        }

        let prev_props = tikv_util::thread_group::current_properties();
        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let _restore = tikv_util::DeferContext::new(move || {
            tikv_util::thread_group::set_properties(prev_props);
        });

        for disconnected in [false, true] {
            let on_applied_called = Arc::new(AtomicBool::new(false));
            let on_applied_called_clone = Arc::clone(&on_applied_called);
            let on_applied: OnAppliedCb = Box::new(move |_res| {
                on_applied_called_clone.store(true, Ordering::SeqCst);
            });

            let mut cmd = RaftCmdRequest::default();
            cmd.mut_header().set_region_id(42);
            let (tx, mut rx) = WriteResFeed::pair();
            let router = FailingRouter { disconnected };
            dispatch_write_command::<engine_rocks::RocksSnapshot, _>(
                &router,
                cmd,
                RaftCmdExtraOpts::default(),
                &tx,
                WriteEvent::BASIC_EVENT,
                Instant::now_coarse(),
                Some(on_applied),
            );

            assert!(
                !on_applied_called.load(Ordering::SeqCst),
                "on_applied must not run on pre-proposal router send error"
            );

            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            match Pin::new(&mut rx).poll_next(&mut cx) {
                Poll::Ready(Some(WriteEvent::Finished(Err(KvError(box KvErrorInner::Request(
                    err,
                )))))) => {
                    if disconnected {
                        assert!(err.has_region_not_found(), "expected region_not_found: {err:?}");
                        assert_eq!(err.get_region_not_found().get_region_id(), 42);
                    } else {
                        assert!(err.has_server_is_busy(), "expected server_is_busy: {err:?}");
                    }
                }
                other => panic!("unexpected WriteResSub outcome: {other:?}"),
            }
            assert!(matches!(
                Pin::new(&mut rx).poll_next(&mut cx),
                Poll::Ready(None)
            ));
        }

        // When subscribed with EVENT_REJECTED_BEFORE_APPEND, pre-proposal
        // router send failures emit WriteEvent::RejectedBeforeAppend and still
        // disarm MustCall cleanly without running on_applied.
        for disconnected in [false, true] {
            let on_applied_called = Arc::new(AtomicBool::new(false));
            let on_applied_called_clone = Arc::clone(&on_applied_called);
            let on_applied: OnAppliedCb = Box::new(move |_res| {
                on_applied_called_clone.store(true, Ordering::SeqCst);
            });

            let mut cmd = RaftCmdRequest::default();
            cmd.mut_header().set_region_id(42);
            let (tx, mut rx) = WriteResFeed::pair();
            let router = FailingRouter { disconnected };
            dispatch_write_command::<engine_rocks::RocksSnapshot, _>(
                &router,
                cmd,
                RaftCmdExtraOpts::default(),
                &tx,
                WriteEvent::BASIC_EVENT | WriteEvent::EVENT_REJECTED_BEFORE_APPEND,
                Instant::now_coarse(),
                Some(on_applied),
            );

            assert!(!on_applied_called.load(Ordering::SeqCst));
            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            match Pin::new(&mut rx).poll_next(&mut cx) {
                Poll::Ready(Some(WriteEvent::RejectedBeforeAppend(KvError(
                    box KvErrorInner::Request(err),
                )))) => {
                    if disconnected {
                        assert!(err.has_region_not_found(), "{err:?}");
                        assert_eq!(err.get_region_not_found().get_region_id(), 42);
                    } else {
                        assert!(err.has_server_is_busy(), "{err:?}");
                    }
                }
                other => panic!("expected RejectedBeforeAppend, got {other:?}"),
            }
            assert!(matches!(
                Pin::new(&mut rx).poll_next(&mut cx),
                Poll::Ready(None)
            ));
        }
    }
}
