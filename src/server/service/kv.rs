// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]: TiKV gRPC APIs implementation
use std::{
    mem,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use api_version::KvFormat;
use fail::fail_point;
use futures::{
    compat::Future01CompatExt,
    future::{self, Future, FutureExt, TryFutureExt},
    sink::SinkExt,
    stream::{StreamExt, TryStreamExt},
};
use grpcio::{
    ClientStreamingSink, DuplexSink, Error as GrpcError, RequestStream, Result as GrpcResult,
    RpcContext, RpcStatus, RpcStatusCode, ServerStreamingSink, UnarySink, WriteFlags,
};
use health_controller::HealthController;
use kvproto::{coprocessor::*, kvrpcpb::*, mpp::*, raft_serverpb::*, tikvpb::*};
use protobuf::{Message, RepeatedField};
use raft::eraftpb::MessageType;
use raftstore::{
    Error as RaftStoreError, Result as RaftStoreResult,
    store::{
        CheckLeaderTask, get_memory_usage_entry_cache,
        memory::{MEMTRACE_APPLYS, MEMTRACE_RAFT_ENTRIES, MEMTRACE_RAFT_MESSAGES},
        metrics::MESSAGE_RECV_BY_STORE,
    },
};
use resource_control::ResourceGroupManager;
use tikv_alloc::trace::MemoryTraceGuard;
use tikv_kv::{RaftExtension, StageLatencyStats};
use tikv_util::{
    future::{paired_future_callback, poll_future_notify},
    mpsc::future::{BatchReceiver, Sender, WakePolicy, unbounded},
    resource_control::{DEFAULT_RESOURCE_GROUP_NAME, group_label},
    sys::memory_usage_reaches_high_water,
    time::{Instant, nanos_to_secs},
    worker::Scheduler,
};
use tracker::{
    GLOBAL_TRACKERS, RequestInfo, RequestType, Tracker, set_tls_tracker_token, with_tls_tracker,
};
use txn_types::{self, Key};

use super::batch::{BatchKey, BatcherBuilder, ReqBatcher};
use crate::{
    coprocessor::Endpoint,
    coprocessor_v2, forward_duplex, forward_unary, log_net_error,
    server::{
        Error, MetadataSourceStoreId, Proxy, Result as ServerResult, gc_worker::GcWorker,
        load_statistics::ThreadLoadPool, metrics::*, snap::Task as SnapTask,
    },
    storage::{
        self, SecondaryLocksStatus, Storage, TxnStatus,
        errors::{
            extract_committed, extract_key_error, extract_key_errors, extract_kv_pairs,
            extract_region_error, extract_region_error_from_error, map_kv_pair_entries,
            map_kv_pairs,
        },
        kv::Engine,
        lock_manager::LockManager,
    },
};

const GRPC_MSG_MAX_BATCH_SIZE: usize = 128;
const GRPC_MSG_NOTIFY_SIZE: usize = 8;

pub trait RaftGrpcMessageFilter: Send + Sync {
    fn should_reject_raft_message(&self, _: &RaftMessage) -> bool;
    fn should_reject_snapshot(&self) -> bool;
}

// The default filter is exported for other engines as reference.
#[derive(Clone)]
pub struct DefaultGrpcMessageFilter {
    reject_messages_on_memory_ratio: f64,
}

impl DefaultGrpcMessageFilter {
    pub fn new(reject_messages_on_memory_ratio: f64) -> Self {
        Self {
            reject_messages_on_memory_ratio,
        }
    }
}

impl RaftGrpcMessageFilter for DefaultGrpcMessageFilter {
    fn should_reject_raft_message(&self, msg: &RaftMessage) -> bool {
        fail::fail_point!("force_reject_raft_append_message", |_| true);
        if msg.get_message().get_msg_type() == MessageType::MsgAppend {
            needs_reject_raft_append(self.reject_messages_on_memory_ratio)
        } else {
            false
        }
    }

    fn should_reject_snapshot(&self) -> bool {
        fail::fail_point!("force_reject_raft_snapshot_message", |_| true);
        false
    }
}

/// Service handles the RPC messages for the `Tikv` service.
pub struct Service<E: Engine, L: LockManager, F: KvFormat> {
    cluster_id: u64,
    store_id: u64,
    /// Used to handle requests related to GC.
    // TODO: make it Some after GC is supported for v2.
    gc_worker: GcWorker<E>,
    // For handling KV requests.
    storage: Storage<E, L, F>,
    // For handling coprocessor requests.
    copr: Endpoint<E>,
    // For handling coprocessor v2 requests.
    copr_v2: coprocessor_v2::Endpoint,
    // For handling snapshot.
    snap_scheduler: Scheduler<SnapTask>,
    // For handling `CheckLeader` request.
    check_leader_scheduler: Scheduler<CheckLeaderTask>,

    enable_req_batch: bool,

    grpc_thread_load: Arc<ThreadLoadPool>,

    proxy: Proxy,

    // Go `server::Config` to get more details.
    reject_messages_on_memory_ratio: f64,

    resource_manager: Option<Arc<ResourceGroupManager>>,

    health_controller: HealthController,
    health_feedback_interval: Option<Duration>,
    health_feedback_seq: Arc<AtomicU64>,

    raft_message_filter: Arc<dyn RaftGrpcMessageFilter>,
}

impl<E: Engine, L: LockManager, F: KvFormat> Drop for Service<E, L, F> {
    fn drop(&mut self) {
        self.check_leader_scheduler.stop();
    }
}

impl<E: Engine + Clone, L: LockManager + Clone, F: KvFormat> Clone for Service<E, L, F> {
    fn clone(&self) -> Self {
        Service {
            cluster_id: self.cluster_id,
            store_id: self.store_id,
            gc_worker: self.gc_worker.clone(),
            storage: self.storage.clone(),
            copr: self.copr.clone(),
            copr_v2: self.copr_v2.clone(),
            snap_scheduler: self.snap_scheduler.clone(),
            check_leader_scheduler: self.check_leader_scheduler.clone(),
            enable_req_batch: self.enable_req_batch,
            grpc_thread_load: self.grpc_thread_load.clone(),
            proxy: self.proxy.clone(),
            reject_messages_on_memory_ratio: self.reject_messages_on_memory_ratio,
            resource_manager: self.resource_manager.clone(),
            health_controller: self.health_controller.clone(),
            health_feedback_seq: self.health_feedback_seq.clone(),
            health_feedback_interval: self.health_feedback_interval,
            raft_message_filter: self.raft_message_filter.clone(),
        }
    }
}

impl<E: Engine, L: LockManager, F: KvFormat> Service<E, L, F> {
    /// Constructs a new `Service` which provides the `Tikv` service.
    pub fn new(
        cluster_id: u64,
        store_id: u64,
        storage: Storage<E, L, F>,
        gc_worker: GcWorker<E>,
        copr: Endpoint<E>,
        copr_v2: coprocessor_v2::Endpoint,
        snap_scheduler: Scheduler<SnapTask>,
        check_leader_scheduler: Scheduler<CheckLeaderTask>,
        grpc_thread_load: Arc<ThreadLoadPool>,
        enable_req_batch: bool,
        proxy: Proxy,
        reject_messages_on_memory_ratio: f64,
        resource_manager: Option<Arc<ResourceGroupManager>>,
        health_controller: HealthController,
        health_feedback_interval: Option<Duration>,
        raft_message_filter: Arc<dyn RaftGrpcMessageFilter>,
    ) -> Self {
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        Service {
            cluster_id,
            store_id,
            gc_worker,
            storage,
            copr,
            copr_v2,
            snap_scheduler,
            check_leader_scheduler,
            enable_req_batch,
            grpc_thread_load,
            proxy,
            reject_messages_on_memory_ratio,
            resource_manager,
            health_controller,
            health_feedback_interval,
            health_feedback_seq: Arc::new(AtomicU64::new(now_unix)),
            raft_message_filter,
        }
    }

    fn handle_raft_message(
        store_id: u64,
        ch: &E::RaftExtension,
        msg: RaftMessage,
        raft_msg_filter: &Arc<dyn RaftGrpcMessageFilter>,
    ) -> RaftStoreResult<()> {
        let to_store_id = msg.get_to_peer().get_store_id();
        if to_store_id != store_id {
            return Err(RaftStoreError::StoreNotMatch {
                to_store_id,
                my_store_id: store_id,
            });
        }

        if raft_msg_filter.should_reject_raft_message(&msg) {
            if msg.get_message().get_msg_type() == MessageType::MsgAppend {
                RAFT_APPEND_REJECTS.inc();
            }
            let id = msg.get_region_id();
            let peer_id = msg.get_message().get_from();
            ch.report_reject_message(id, peer_id);
            return Ok(());
        }

        fail_point!("receive_raft_message_from_outside");
        ch.feed(msg, false);
        Ok(())
    }

    fn get_store_id_from_metadata(ctx: &RpcContext<'_>) -> Option<u64> {
        let metadata = ctx.request_headers();
        for i in 0..metadata.len() {
            let (key, value) = metadata.get(i).unwrap();
            if key == MetadataSourceStoreId::KEY {
                let store_id = MetadataSourceStoreId::parse(value);
                return Some(store_id);
            }
        }
        None
    }
}

macro_rules! reject_if_cluster_id_mismatch {
    ($req:expr, $self:ident, $ctx:expr, $sink:expr) => {
        let req_cluster_id = $req.get_context().get_cluster_id();
        if req_cluster_id > 0 && req_cluster_id != $self.cluster_id {
            // Reject the request if the cluster IDs do not match.
            warn!("unexpected request with different cluster id is received"; "req" => ?&$req);
            let e = RpcStatus::with_message(RpcStatusCode::INVALID_ARGUMENT,
            "the cluster id of the request does not match the TiKV cluster".to_string());
            $ctx.spawn($sink.fail(e).unwrap_or_else(|_| {}),);
            return;
        }
    };
}

macro_rules! handle_request {
    ($fn_name: ident, $future_name: ident, $req_ty: ident, $resp_ty: ident) => {
        handle_request!($fn_name, $future_name, $req_ty, $resp_ty, no_time_detail);
    };
    ($fn_name: ident, $future_name: ident, $req_ty: ident, $resp_ty: ident, $time_detail: tt) => {
        fn $fn_name(&mut self, ctx: RpcContext<'_>, req: $req_ty, sink: UnarySink<$resp_ty>) {
            reject_if_cluster_id_mismatch!(req, self, ctx, sink);
            forward_unary!(self.proxy, $fn_name, ctx, req, sink);
            let begin_instant = Instant::now();

            let source = req.get_context().get_request_source().to_owned();
            let resource_control_ctx = req.get_context().get_resource_control_context();
            let mut resource_group_priority = ResourcePriority::unknown;
            if let Some(resource_manager) = &self.resource_manager {
                resource_manager.consume_penalty(resource_control_ctx, req.get_context().get_request_source());
                resource_group_priority= ResourcePriority::from(resource_control_ctx.override_priority);
            }
            GRPC_RESOURCE_GROUP_COUNTER_VEC
                    .with_label_values(&[resource_control_ctx.get_resource_group_name(), resource_control_ctx.get_resource_group_name()])
                    .inc();
            let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
            let resp = $future_name(&self.storage, req);
            let task = async move {
                let resp = resp.await?;
                let elapsed = begin_instant.saturating_elapsed();
                set_total_time!(resp, elapsed, $time_detail);
                sink.success(resp).await?;
                GRPC_MSG_HISTOGRAM_STATIC
                    .$fn_name
                    .get(resource_group_priority)
                    .observe(elapsed.as_secs_f64());
                GRPC_MSG_DURATION_BY_GROUP
                    .with_label_values(&[&resource_group])
                    .observe(elapsed.as_secs_f64());
                record_request_source_metrics(source, elapsed);
                ServerResult::Ok(())
            }
            .map_err(|e| {
                log_net_error!(e, "kv rpc failed";
                    "request" => stringify!($fn_name)
                );
                GRPC_MSG_FAIL_COUNTER.$fn_name.inc();
            })
            .map(|_|());

            ctx.spawn(task);
        }
    }
}

macro_rules! set_total_time {
    ($resp:ident, $duration:expr,no_time_detail) => {};
    ($resp:ident, $duration:expr,has_time_detail) => {
        let mut $resp = $resp;
        $resp
            .mut_exec_details_v2()
            .mut_time_detail()
            .set_total_rpc_wall_time_ns($duration.as_nanos() as u64);
        $resp
            .mut_exec_details_v2()
            .mut_time_detail_v2()
            .set_total_rpc_wall_time_ns($duration.as_nanos() as u64);
    };
}

impl<E: Engine, L: LockManager, F: KvFormat> Tikv for Service<E, L, F> {
    handle_request!(kv_get, future_get, GetRequest, GetResponse, has_time_detail);
    handle_request!(kv_scan, future_scan, ScanRequest, ScanResponse);
    handle_request!(
        kv_prewrite,
        future_prewrite,
        PrewriteRequest,
        PrewriteResponse,
        has_time_detail
    );
    handle_request!(
        kv_pessimistic_lock,
        future_acquire_pessimistic_lock,
        PessimisticLockRequest,
        PessimisticLockResponse,
        has_time_detail
    );
    handle_request!(
        kv_pessimistic_rollback,
        future_pessimistic_rollback,
        PessimisticRollbackRequest,
        PessimisticRollbackResponse,
        has_time_detail
    );
    handle_request!(
        kv_commit,
        future_commit,
        CommitRequest,
        CommitResponse,
        has_time_detail
    );
    handle_request!(kv_cleanup, future_cleanup, CleanupRequest, CleanupResponse);
    handle_request!(
        kv_batch_get,
        future_batch_get,
        BatchGetRequest,
        BatchGetResponse
    );
    handle_request!(
        kv_batch_rollback,
        future_batch_rollback,
        BatchRollbackRequest,
        BatchRollbackResponse,
        has_time_detail
    );
    handle_request!(
        kv_txn_heart_beat,
        future_txn_heart_beat,
        TxnHeartBeatRequest,
        TxnHeartBeatResponse,
        has_time_detail
    );
    handle_request!(
        kv_check_txn_status,
        future_check_txn_status,
        CheckTxnStatusRequest,
        CheckTxnStatusResponse,
        has_time_detail
    );
    handle_request!(
        kv_check_secondary_locks,
        future_check_secondary_locks,
        CheckSecondaryLocksRequest,
        CheckSecondaryLocksResponse,
        has_time_detail
    );
    handle_request!(
        kv_scan_lock,
        future_scan_lock,
        ScanLockRequest,
        ScanLockResponse,
        has_time_detail
    );
    handle_request!(
        kv_resolve_lock,
        future_resolve_lock,
        ResolveLockRequest,
        ResolveLockResponse,
        has_time_detail
    );
    handle_request!(
        kv_delete_range,
        future_delete_range,
        DeleteRangeRequest,
        DeleteRangeResponse
    );
    handle_request!(
        mvcc_get_by_key,
        future_mvcc_get_by_key,
        MvccGetByKeyRequest,
        MvccGetByKeyResponse
    );
    handle_request!(
        mvcc_get_by_start_ts,
        future_mvcc_get_by_start_ts,
        MvccGetByStartTsRequest,
        MvccGetByStartTsResponse
    );
    handle_request!(raw_get, future_raw_get, RawGetRequest, RawGetResponse);
    handle_request!(
        raw_batch_get,
        future_raw_batch_get,
        RawBatchGetRequest,
        RawBatchGetResponse
    );
    handle_request!(raw_scan, future_raw_scan, RawScanRequest, RawScanResponse);
    handle_request!(
        raw_batch_scan,
        future_raw_batch_scan,
        RawBatchScanRequest,
        RawBatchScanResponse
    );
    handle_request!(raw_put, future_raw_put, RawPutRequest, RawPutResponse);
    handle_request!(
        raw_batch_put,
        future_raw_batch_put,
        RawBatchPutRequest,
        RawBatchPutResponse
    );
    handle_request!(
        raw_delete,
        future_raw_delete,
        RawDeleteRequest,
        RawDeleteResponse
    );
    handle_request!(
        raw_batch_delete,
        future_raw_batch_delete,
        RawBatchDeleteRequest,
        RawBatchDeleteResponse
    );
    handle_request!(
        raw_delete_range,
        future_raw_delete_range,
        RawDeleteRangeRequest,
        RawDeleteRangeResponse
    );
    handle_request!(
        raw_get_key_ttl,
        future_raw_get_key_ttl,
        RawGetKeyTtlRequest,
        RawGetKeyTtlResponse
    );

    handle_request!(
        raw_compare_and_swap,
        future_raw_compare_and_swap,
        RawCasRequest,
        RawCasResponse
    );

    handle_request!(
        raw_checksum,
        future_raw_checksum,
        RawChecksumRequest,
        RawChecksumResponse
    );

    handle_request!(kv_flush, future_flush, FlushRequest, FlushResponse);

    handle_request!(
        kv_buffer_batch_get,
        future_buffer_batch_get,
        BufferBatchGetRequest,
        BufferBatchGetResponse
    );

    handle_request!(
        broadcast_txn_status,
        future_broadcast_txn_status,
        BroadcastTxnStatusRequest,
        BroadcastTxnStatusResponse
    );

    fn kv_import(&mut self, _: RpcContext<'_>, _: ImportRequest, _: UnarySink<ImportResponse>) {
        unimplemented!();
    }

    fn kv_gc(&mut self, ctx: RpcContext<'_>, _: GcRequest, sink: UnarySink<GcResponse>) {
        let e = RpcStatus::new(RpcStatusCode::UNIMPLEMENTED);
        ctx.spawn(
            sink.fail(e)
                .unwrap_or_else(|e| error!("kv rpc failed"; "err" => ?e)),
        );
    }

    fn kv_prepare_flashback_to_version(
        &mut self,
        ctx: RpcContext<'_>,
        req: PrepareFlashbackToVersionRequest,
        sink: UnarySink<PrepareFlashbackToVersionResponse>,
    ) {
        reject_if_cluster_id_mismatch!(req, self, ctx, sink);
        let begin_instant = Instant::now();

        let source = req.get_context().get_request_source().to_owned();
        let resp = future_prepare_flashback_to_version(self.storage.clone(), req);
        let task = async move {
            let resp = resp.await?;
            let elapsed = begin_instant.saturating_elapsed();
            sink.success(resp).await?;
            GRPC_MSG_HISTOGRAM_STATIC
                .kv_prepare_flashback_to_version
                .unknown
                .observe(elapsed.as_secs_f64());
            record_request_source_metrics(source, elapsed);
            ServerResult::Ok(())
        }
        .map_err(|e| {
            log_net_error!(e, "kv rpc failed";
                "request" => stringify!($fn_name)
            );
            GRPC_MSG_FAIL_COUNTER.kv_prepare_flashback_to_version.inc();
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn kv_flashback_to_version(
        &mut self,
        ctx: RpcContext<'_>,
        req: FlashbackToVersionRequest,
        sink: UnarySink<FlashbackToVersionResponse>,
    ) {
        reject_if_cluster_id_mismatch!(req, self, ctx, sink);
        let begin_instant = Instant::now();

        let source = req.get_context().get_request_source().to_owned();
        let resp = future_flashback_to_version(self.storage.clone(), req);
        let task = async move {
            let resp = resp.await?;
            let elapsed = begin_instant.saturating_elapsed();
            sink.success(resp).await?;
            GRPC_MSG_HISTOGRAM_STATIC
                .kv_flashback_to_version
                .unknown
                .observe(elapsed.as_secs_f64());
            record_request_source_metrics(source, elapsed);
            ServerResult::Ok(())
        }
        .map_err(|e| {
            log_net_error!(e, "kv rpc failed";
                "request" => stringify!($fn_name)
            );
            GRPC_MSG_FAIL_COUNTER.kv_flashback_to_version.inc();
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn coprocessor(&mut self, ctx: RpcContext<'_>, req: Request, sink: UnarySink<Response>) {
        reject_if_cluster_id_mismatch!(req, self, ctx, sink);
        forward_unary!(self.proxy, coprocessor, ctx, req, sink);
        let source = req.get_context().get_request_source().to_owned();
        let resource_control_ctx = req.get_context().get_resource_control_context();
        let mut resource_group_priority = ResourcePriority::unknown;
        if let Some(resource_manager) = &self.resource_manager {
            resource_manager
                .consume_penalty(resource_control_ctx, req.get_context().get_request_source());
            resource_group_priority =
                ResourcePriority::from(resource_control_ctx.override_priority);
        }

        GRPC_RESOURCE_GROUP_COUNTER_VEC
            .with_label_values(&[
                resource_control_ctx.get_resource_group_name(),
                resource_control_ctx.get_resource_group_name(),
            ])
            .inc();

        let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
        let begin_instant = Instant::now();
        let future = future_copr(&self.copr, Some(ctx.peer()), req);
        let task = async move {
            let resp = future.await?.consume();
            let elapsed = begin_instant.saturating_elapsed();
            sink.success(resp).await?;
            GRPC_MSG_HISTOGRAM_STATIC
                .coprocessor
                .get(resource_group_priority)
                .observe(elapsed.as_secs_f64());
            GRPC_MSG_DURATION_BY_GROUP
                .with_label_values(&[&resource_group])
                .observe(elapsed.as_secs_f64());
            record_request_source_metrics(source, elapsed);
            ServerResult::Ok(())
        }
        .map_err(|e| {
            log_net_error!(e, "kv rpc failed";
                "request" => "coprocessor"
            );
            GRPC_MSG_FAIL_COUNTER.coprocessor.inc();
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn raw_coprocessor(
        &mut self,
        ctx: RpcContext<'_>,
        req: RawCoprocessorRequest,
        sink: UnarySink<RawCoprocessorResponse>,
    ) {
        reject_if_cluster_id_mismatch!(req, self, ctx, sink);
        let source = req.get_context().get_request_source().to_owned();
        let resource_control_ctx = req.get_context().get_resource_control_context();
        let mut resource_group_priority = ResourcePriority::unknown;
        if let Some(resource_manager) = &self.resource_manager {
            resource_manager
                .consume_penalty(resource_control_ctx, req.get_context().get_request_source());
            resource_group_priority =
                ResourcePriority::from(resource_control_ctx.override_priority);
        }
        GRPC_RESOURCE_GROUP_COUNTER_VEC
            .with_label_values(&[
                resource_control_ctx.get_resource_group_name(),
                resource_control_ctx.get_resource_group_name(),
            ])
            .inc();

        let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
        let begin_instant = Instant::now();
        let future = future_raw_coprocessor(&self.copr_v2, &self.storage, req);
        let task = async move {
            let resp = future.await?;
            let elapsed = begin_instant.saturating_elapsed();
            sink.success(resp).await?;
            GRPC_MSG_HISTOGRAM_STATIC
                .raw_coprocessor
                .get(resource_group_priority)
                .observe(elapsed.as_secs_f64());
            GRPC_MSG_DURATION_BY_GROUP
                .with_label_values(&[&resource_group])
                .observe(elapsed.as_secs_f64());
            record_request_source_metrics(source, elapsed);
            ServerResult::Ok(())
        }
        .map_err(|e| {
            log_net_error!(e, "kv rpc failed";
                "request" => "coprocessor_v2"
            );
            GRPC_MSG_FAIL_COUNTER.raw_coprocessor.inc();
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn unsafe_destroy_range(
        &mut self,
        ctx: RpcContext<'_>,
        mut req: UnsafeDestroyRangeRequest,
        sink: UnarySink<UnsafeDestroyRangeResponse>,
    ) {
        let begin_instant = Instant::now();

        // DestroyRange is a very dangerous operation. We don't allow passing MIN_KEY as
        // start, or MAX_KEY as end here.
        assert!(!req.get_start_key().is_empty());
        assert!(!req.get_end_key().is_empty());

        let source = req.get_context().get_request_source().to_owned();
        let (cb, f) = paired_future_callback();
        let res = self.gc_worker.unsafe_destroy_range(
            req.take_context(),
            Key::from_raw(&req.take_start_key()),
            Key::from_raw(&req.take_end_key()),
            cb,
        );

        let task = async move {
            let res = match res {
                Err(e) => Err(e),
                Ok(_) => f.await?,
            };
            let mut resp = UnsafeDestroyRangeResponse::default();
            // Region error is impossible here.
            if let Err(e) = res {
                resp.set_error(format!("{}", e));
            }
            let elapsed = begin_instant.saturating_elapsed();
            sink.success(resp).await?;
            GRPC_MSG_HISTOGRAM_STATIC
                .unsafe_destroy_range
                .unknown
                .observe(elapsed.as_secs_f64());
            record_request_source_metrics(source, elapsed);
            ServerResult::Ok(())
        }
        .map_err(|e| {
            log_net_error!(e, "kv rpc failed";
                "request" => "unsafe_destroy_range"
            );
            GRPC_MSG_FAIL_COUNTER.unsafe_destroy_range.inc();
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn coprocessor_stream(
        &mut self,
        ctx: RpcContext<'_>,
        req: Request,
        mut sink: ServerStreamingSink<Response>,
    ) {
        reject_if_cluster_id_mismatch!(req, self, ctx, sink);
        let begin_instant = Instant::now();
        let resource_control_ctx = req.get_context().get_resource_control_context();
        let mut resource_group_priority = ResourcePriority::unknown;
        if let Some(resource_manager) = &self.resource_manager {
            resource_manager
                .consume_penalty(resource_control_ctx, req.get_context().get_request_source());
            resource_group_priority =
                ResourcePriority::from(resource_control_ctx.override_priority);
        }
        GRPC_RESOURCE_GROUP_COUNTER_VEC
            .with_label_values(&[
                resource_control_ctx.get_resource_group_name(),
                resource_control_ctx.get_resource_group_name(),
            ])
            .inc();

        let mut stream = self
            .copr
            .parse_and_handle_stream_request(req, Some(ctx.peer()))
            .map(|resp| {
                GrpcResult::<(Response, WriteFlags)>::Ok((
                    resp,
                    WriteFlags::default().buffer_hint(true),
                ))
            });
        let future = async move {
            match sink.send_all(&mut stream).await.map_err(Error::from) {
                Ok(_) => {
                    GRPC_MSG_HISTOGRAM_STATIC
                        .coprocessor_stream
                        .get(resource_group_priority)
                        .observe(begin_instant.saturating_elapsed().as_secs_f64());
                    let _ = sink.close().await;
                }
                Err(e) => {
                    info!("kv rpc failed";
                        "request" => "coprocessor_stream",
                        "err" => ?e
                    );
                    GRPC_MSG_FAIL_COUNTER.coprocessor_stream.inc();
                }
            }
        };

        ctx.spawn(future);
    }

    fn raft(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<RaftMessage>,
        sink: ClientStreamingSink<Done>,
    ) {
        let source_store_id = Self::get_store_id_from_metadata(&ctx);
        let message_received =
            source_store_id.map(|x| MESSAGE_RECV_BY_STORE.with_label_values(&[&format!("{}", x)]));
        info!(
            "raft RPC is called, new gRPC stream established";
            "source_store_id" => ?source_store_id,
        );

        let store_id = self.store_id;
        let ch = self.storage.get_engine().raft_extension();
        let ob = self.raft_message_filter.clone();

        let res = async move {
            let mut stream = stream.map_err(Error::from);
            while let Some(msg) = stream.try_next().await? {
                RAFT_MESSAGE_RECV_COUNTER.inc();

                if let Err(err @ RaftStoreError::StoreNotMatch { .. }) =
                    Self::handle_raft_message(store_id, &ch, msg, &ob)
                {
                    // Return an error here will break the connection, only do that for
                    // `StoreNotMatch` to let tikv to resolve a correct address from PD
                    return Err(Error::from(err));
                }
                if let Some(ref counter) = message_received {
                    counter.inc();
                }
            }
            Ok::<(), Error>(())
        };

        ctx.spawn(async move {
            let status = match res.await {
                Err(e) => {
                    let msg = format!("{:?}", e);
                    warn!("dispatch raft msg from gRPC to raftstore fail"; "err" => %msg);
                    RpcStatus::with_message(RpcStatusCode::UNKNOWN, msg)
                }
                Ok(_) => RpcStatus::new(RpcStatusCode::UNKNOWN),
            };
            let _ = sink
                .fail(status)
                .map_err(|e| error!("KvService::raft send response fail"; "err" => ?e))
                .await;
        });
    }

    fn batch_raft(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<BatchRaftMessage>,
        sink: ClientStreamingSink<Done>,
    ) {
        let source_store_id = Self::get_store_id_from_metadata(&ctx);
        let message_received =
            source_store_id.map(|x| MESSAGE_RECV_BY_STORE.with_label_values(&[&format!("{}", x)]));
        info!(
            "batch_raft RPC is called, new gRPC stream established";
            "source_store_id" => ?source_store_id,
        );

        let store_id = self.store_id;
        let ch = self.storage.get_engine().raft_extension();
        let ob = self.raft_message_filter.clone();

        let res = async move {
            let mut stream = stream.map_err(Error::from);
            while let Some(mut batch_msg) = stream.try_next().await? {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64;
                let elapsed = nanos_to_secs(now.saturating_sub(batch_msg.last_observed_time));
                RAFT_MESSAGE_DURATION.receive_delay.observe(elapsed);

                let len = batch_msg.get_msgs().len();
                RAFT_MESSAGE_RECV_COUNTER.inc_by(len as u64);
                RAFT_MESSAGE_BATCH_SIZE.observe(len as f64);

                for msg in batch_msg.take_msgs().into_iter() {
                    if let Err(err @ RaftStoreError::StoreNotMatch { .. }) =
                        Self::handle_raft_message(store_id, &ch, msg, &ob)
                    {
                        // Return an error here will break the connection, only do that for
                        // `StoreNotMatch` to let tikv to resolve a correct address from PD
                        return Err(Error::from(err));
                    }
                }
                if let Some(ref counter) = message_received {
                    counter.inc_by(len as u64);
                }
            }
            Ok::<(), Error>(())
        };

        ctx.spawn(async move {
            let status = match res.await {
                Err(e) => {
                    fail_point!("on_batch_raft_stream_drop_by_err");
                    let msg = format!("{:?}", e);
                    warn!("dispatch raft msg from gRPC to raftstore fail"; "err" => %msg);
                    RpcStatus::with_message(RpcStatusCode::UNKNOWN, msg)
                }
                Ok(_) => RpcStatus::new(RpcStatusCode::UNKNOWN),
            };
            let _ = sink
                .fail(status)
                .map_err(|e| warn!("KvService::batch_raft send response fail"; "err" => ?e))
                .await;
        });
    }

    fn snapshot(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<SnapshotChunk>,
        sink: ClientStreamingSink<Done>,
    ) {
        if self.raft_message_filter.should_reject_snapshot() {
            RAFT_SNAPSHOT_REJECTS.inc();
            let status =
                RpcStatus::with_message(RpcStatusCode::UNAVAILABLE, "rejected by peer".to_string());
            ctx.spawn(sink.fail(status).map(|_| ()));
            return;
        };
        let task = SnapTask::Recv { stream, sink };
        if let Err(e) = self.snap_scheduler.schedule(task) {
            let err_msg = format!("{}", e);
            let sink = match e.into_inner() {
                SnapTask::Recv { sink, .. } => sink,
                _ => unreachable!(),
            };
            let status = RpcStatus::with_message(RpcStatusCode::RESOURCE_EXHAUSTED, err_msg);
            ctx.spawn(sink.fail(status).map(|_| ()));
        }
    }

    fn tablet_snapshot(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<TabletSnapshotRequest>,
        sink: DuplexSink<TabletSnapshotResponse>,
    ) {
        let task = SnapTask::RecvTablet { stream, sink };
        if let Err(e) = self.snap_scheduler.schedule(task) {
            let err_msg = format!("{}", e);
            let sink = match e.into_inner() {
                SnapTask::RecvTablet { sink, .. } => sink,
                _ => unreachable!(),
            };
            let status = RpcStatus::with_message(RpcStatusCode::RESOURCE_EXHAUSTED, err_msg);
            ctx.spawn(sink.fail(status).map(|_| ()));
        }
    }

    #[allow(clippy::collapsible_else_if)]
    fn split_region(
        &mut self,
        ctx: RpcContext<'_>,
        mut req: SplitRegionRequest,
        sink: UnarySink<SplitRegionResponse>,
    ) {
        forward_unary!(self.proxy, split_region, ctx, req, sink);
        let begin_instant = Instant::now();

        let region_id = req.get_context().get_region_id();
        let mut split_keys = if req.is_raw_kv {
            if !req.get_split_key().is_empty() {
                vec![F::encode_raw_key_owned(req.take_split_key(), None).into_encoded()]
            } else {
                req.take_split_keys()
                    .into_iter()
                    .map(|x| F::encode_raw_key_owned(x, None).into_encoded())
                    .collect()
            }
        } else {
            if !req.get_split_key().is_empty() {
                vec![Key::from_raw(req.get_split_key()).into_encoded()]
            } else {
                req.take_split_keys()
                    .into_iter()
                    .map(|x| Key::from_raw(&x).into_encoded())
                    .collect()
            }
        };
        split_keys.sort();
        let engine = self.storage.get_engine();
        let f = engine.raft_extension().split(
            region_id,
            req.take_context().take_region_epoch(),
            split_keys,
            ctx.peer(),
        );

        let task = async move {
            let res = f.await;
            let mut resp = SplitRegionResponse::default();
            match res {
                Ok(regions) => {
                    if regions.len() < 2 {
                        error!(
                            "invalid split response";
                            "region_id" => region_id,
                            "resp" => ?regions
                        );
                        resp.mut_region_error().set_message(format!(
                            "Internal Error: invalid response: {:?}",
                            regions
                        ));
                    } else {
                        if regions.len() == 2 {
                            resp.set_left(regions[0].clone());
                            resp.set_right(regions[1].clone());
                        }
                        resp.set_regions(regions.into());
                    }
                }
                Err(e) => {
                    let err: crate::storage::Result<()> = Err(e.into());
                    if let Some(err) = extract_region_error(&err) {
                        resp.set_region_error(err)
                    } else {
                        resp.mut_region_error()
                            .set_message(format!("failed to split: {:?}", err));
                    }
                }
            }
            GRPC_MSG_HISTOGRAM_STATIC
                .split_region
                .unknown
                .observe(begin_instant.saturating_elapsed().as_secs_f64());
            sink.success(resp).await?;
            ServerResult::Ok(())
        }
        .map_err(|e| {
            log_net_error!(e, "kv rpc failed";
                "request" => "split_region"
            );
            GRPC_MSG_FAIL_COUNTER.split_region.inc();
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn batch_commands(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<BatchCommandsRequest>,
        mut sink: DuplexSink<BatchCommandsResponse>,
    ) {
        forward_duplex!(self.proxy, batch_commands, ctx, stream, sink);

        let (tx, rx) = unbounded(WakePolicy::TillReach(GRPC_MSG_NOTIFY_SIZE));
        let ctx = Arc::new(ctx);
        let peer = ctx.peer();
        let storage = self.storage.clone();
        let copr = self.copr.clone();
        let copr_v2 = self.copr_v2.clone();
        let pool_size = storage.get_normal_pool_size();
        let batch_builder = BatcherBuilder::new(self.enable_req_batch, pool_size);
        let resource_manager = self.resource_manager.clone();
        let cluster_id = self.cluster_id;
        let mut health_feedback_attacher = HealthFeedbackAttacher::new(
            self.store_id,
            self.health_controller.clone(),
            self.health_feedback_seq.clone(),
            self.health_feedback_interval,
            self.resource_manager.clone(),
        );
        let request_handler = stream.try_for_each(move |mut req| {
            let request_ids = req.take_request_ids();
            let requests: Vec<_> = req.take_requests().into();
            let queue = storage.get_readpool_queue_per_worker();
            let mut batcher = batch_builder.build(queue, request_ids.len());
            GRPC_REQ_BATCH_COMMANDS_SIZE.observe(requests.len() as f64);
            for (id, req) in request_ids.into_iter().zip(requests) {
                if let Err(server_err @ Error::ClusterIDMisMatch { .. }) =
                    handle_batch_commands_request(
                        cluster_id,
                        &mut batcher,
                        &storage,
                        &copr,
                        &copr_v2,
                        &peer,
                        id,
                        req,
                        &tx,
                        &resource_manager,
                    )
                {
                    let e = RpcStatus::with_message(
                        RpcStatusCode::INVALID_ARGUMENT,
                        server_err.to_string(),
                    );
                    return future::err(GrpcError::RpcFailure(e));
                }
                if let Some(batch) = batcher.as_mut() {
                    batch.maybe_commit(&storage, &tx, &resource_manager);
                }
            }
            if let Some(batch) = batcher {
                batch.commit(&storage, &tx, &resource_manager);
            }
            future::ok(())
        });
        ctx.spawn(request_handler.unwrap_or_else(|e| warn!("batch_commands error"; "err" => %e)));

        let grpc_thread_load = Arc::clone(&self.grpc_thread_load);
        let response_retriever = BatchReceiver::new(
            rx,
            GRPC_MSG_MAX_BATCH_SIZE,
            MeasuredBatchResponse::default,
            collect_batch_resp,
        );

        let mut response_retriever = response_retriever.map(move |mut item| {
            handle_measures_for_batch_commands(&mut item);
            let mut r = item.batch_resp;
            GRPC_RESP_BATCH_COMMANDS_SIZE.observe(r.request_ids.len() as f64);
            // TODO: per thread load is more reasonable for batching.
            r.set_transport_layer_load(grpc_thread_load.total_load() as u64);
            health_feedback_attacher.attach_if_needed(&mut r);
            if let Some(err @ Error::ClusterIDMisMatch { .. }) = item.server_err {
                let e = RpcStatus::with_message(RpcStatusCode::INVALID_ARGUMENT, err.to_string());
                GrpcResult::<(BatchCommandsResponse, WriteFlags)>::Err(GrpcError::RpcFailure(e))
            } else {
                GrpcResult::<(BatchCommandsResponse, WriteFlags)>::Ok((
                    r,
                    WriteFlags::default().buffer_hint(false),
                ))
            }
        });

        let send_task = async move {
            if let Err(e) = sink.send_all(&mut response_retriever).await {
                let e = RpcStatus::with_message(RpcStatusCode::INVALID_ARGUMENT, e.to_string());
                sink.fail(e).await?;
            } else {
                sink.close().await?;
            }
            Ok(())
        }
        .map_err(|e: grpcio::Error| {
            info!("kv rpc failed";
                "request" => "batch_commands",
                "err" => ?e
            );
        })
        .map(|_| ());

        ctx.spawn(send_task);
    }

    fn batch_coprocessor(
        &mut self,
        _ctx: RpcContext<'_>,
        _req: BatchRequest,
        _sink: ServerStreamingSink<BatchResponse>,
    ) {
        unimplemented!()
    }

    fn dispatch_mpp_task(
        &mut self,
        _ctx: RpcContext<'_>,
        _req: DispatchTaskRequest,
        _sink: UnarySink<DispatchTaskResponse>,
    ) {
        unimplemented!()
    }

    fn cancel_mpp_task(
        &mut self,
        _ctx: RpcContext<'_>,
        _req: CancelTaskRequest,
        _sink: UnarySink<CancelTaskResponse>,
    ) {
        unimplemented!()
    }

    fn establish_mpp_connection(
        &mut self,
        _ctx: RpcContext<'_>,
        _req: EstablishMppConnectionRequest,
        _sink: ServerStreamingSink<MppDataPacket>,
    ) {
        unimplemented!()
    }

    fn check_leader(
        &mut self,
        ctx: RpcContext<'_>,
        mut request: CheckLeaderRequest,
        sink: UnarySink<CheckLeaderResponse>,
    ) {
        let begin_instant = Instant::now();
        let addr = ctx.peer();
        let ts = request.get_ts();
        let leaders = request.take_regions().into();
        let (cb, resp) = paired_future_callback();
        let check_leader_scheduler = self.check_leader_scheduler.clone();
        let task = async move {
            check_leader_scheduler
                .schedule(CheckLeaderTask::CheckLeader { leaders, cb })
                .map_err(|e| Error::Other(format!("{}", e).into()))?;
            let regions = resp.await?;
            GRPC_MSG_HISTOGRAM_STATIC
                .check_leader
                .unknown
                .observe(begin_instant.saturating_elapsed().as_secs_f64());
            let mut resp = CheckLeaderResponse::default();
            resp.set_ts(ts);
            resp.set_regions(regions);
            if let Err(e) = sink.success(resp).await {
                // CheckLeader has a built-in fast-success mechanism, so `RemoteStopped`
                // can be treated as a general situation.
                if let GrpcError::RemoteStopped = e {
                    return ServerResult::Ok(());
                }
                return Err(Error::from(e));
            }
            let elapsed = begin_instant.saturating_elapsed();
            GRPC_MSG_HISTOGRAM_STATIC
                .check_leader
                .unknown
                .observe(elapsed.as_secs_f64());
            ServerResult::Ok(())
        }
        .map_err(move |e| {
            // CheckLeader only needs quorum responses, remote may drops
            // requests early.
            info!("call CheckLeader failed"; "err" => ?e, "address" => addr);
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn get_store_safe_ts(
        &mut self,
        ctx: RpcContext<'_>,
        mut request: StoreSafeTsRequest,
        sink: UnarySink<StoreSafeTsResponse>,
    ) {
        let key_range = request.take_key_range();
        let (cb, resp) = paired_future_callback();
        let check_leader_scheduler = self.check_leader_scheduler.clone();
        let task = async move {
            check_leader_scheduler
                .schedule(CheckLeaderTask::GetStoreTs { key_range, cb })
                .map_err(|e| Error::Other(format!("{}", e).into()))?;
            let store_safe_ts = resp.await?;
            let mut resp = StoreSafeTsResponse::default();
            resp.set_safe_ts(store_safe_ts);
            sink.success(resp).await?;
            ServerResult::Ok(())
        }
        .map_err(|e| {
            warn!("call GetStoreSafeTS failed"; "err" => ?e);
        })
        .map(|_| ());

        ctx.spawn(task);
    }

    fn get_lock_wait_info(
        &mut self,
        ctx: RpcContext<'_>,
        _request: GetLockWaitInfoRequest,
        sink: UnarySink<GetLockWaitInfoResponse>,
    ) {
        let (cb, f) = paired_future_callback();
        self.storage.dump_wait_for_entries(cb);
        let task = async move {
            let res = f.await?;
            let mut response = GetLockWaitInfoResponse::default();
            response.set_entries(RepeatedField::from_vec(res));
            sink.success(response).await?;
            ServerResult::Ok(())
        }
        .map_err(|e| {
            warn!("call dump_wait_for_entries failed"; "err" => ?e);
        })
        .map(|_| ());
        ctx.spawn(task);
    }

    fn get_health_feedback(
        &mut self,
        ctx: RpcContext<'_>,
        request: GetHealthFeedbackRequest,
        sink: UnarySink<GetHealthFeedbackResponse>,
    ) {
        reject_if_cluster_id_mismatch!(request, self, ctx, sink);
        let attacher = HealthFeedbackAttacher::new(
            self.store_id,
            self.health_controller.clone(),
            self.health_feedback_seq.clone(),
            self.health_feedback_interval,
            self.resource_manager.clone(),
        );

        let mut resp = GetHealthFeedbackResponse::default();
        resp.set_health_feedback(attacher.gen_health_feedback_pb());
        let task = sink
            .success(resp)
            .map_err(|e| {
                warn!("get_health_feedback failed"; "err" => ?e);
            })
            .map(|_| ());
        ctx.spawn(task);
    }
}

/// Serves batch commands for an in-process client without gRPC.
///
/// It runs the same `handle_batch_commands_request` path as the
/// `batch_commands` stream, so request validation, resource control, metrics
/// and execution are unchanged; only the transport is removed. Requests are not
/// merged by `ReqBatcher`: it only merges requests that arrive in one
/// `BatchCommandsRequest`, and a local call carries one request.
///
/// Health feedback, which the stream attaches to its responses, is available
/// through [`LocalKvService::health_feedback`]; it shares the sequence number
/// with the gRPC service so the client orders both sources.
pub struct LocalService<E: Engine, L: LockManager, F: KvFormat> {
    cluster_id: u64,
    store_id: u64,
    storage: Storage<E, L, F>,
    copr: Endpoint<E>,
    copr_v2: coprocessor_v2::Endpoint,
    resource_manager: Option<Arc<ResourceGroupManager>>,
    health_controller: HealthController,
    health_feedback_seq: Arc<AtomicU64>,
    health_feedback_interval: Option<Duration>,
}

impl<E: Engine, L: LockManager, F: KvFormat> Clone for LocalService<E, L, F> {
    fn clone(&self) -> Self {
        LocalService {
            cluster_id: self.cluster_id,
            store_id: self.store_id,
            storage: self.storage.clone(),
            copr: self.copr.clone(),
            copr_v2: self.copr_v2.clone(),
            resource_manager: self.resource_manager.clone(),
            health_controller: self.health_controller.clone(),
            health_feedback_seq: self.health_feedback_seq.clone(),
            health_feedback_interval: self.health_feedback_interval,
        }
    }
}

const LOCAL_PEER: &str = "local";

impl<E: Engine, L: LockManager, F: KvFormat> Service<E, L, F> {
    /// Builds the in-process entry point that shares this service's storage
    /// and coprocessor.
    pub fn local_service(&self) -> LocalService<E, L, F> {
        LocalService {
            cluster_id: self.cluster_id,
            store_id: self.store_id,
            storage: self.storage.clone(),
            copr: self.copr.clone(),
            copr_v2: self.copr_v2.clone(),
            resource_manager: self.resource_manager.clone(),
            health_controller: self.health_controller.clone(),
            health_feedback_seq: self.health_feedback_seq.clone(),
            health_feedback_interval: self.health_feedback_interval,
        }
    }
}

impl<E: Engine, L: LockManager, F: KvFormat> crate::server::local::LocalKvService
    for LocalService<E, L, F>
{
    fn call(
        &self,
        req: batch_commands_request::Request,
    ) -> futures::future::BoxFuture<'static, Result<batch_commands_response::Response, Error>> {
        let (tx, mut rx) = unbounded(WakePolicy::Immediately);
        let mut batcher = None;
        let res = {
            // `handle_batch_commands_request` may leave the newly spawned async
            // task's TrackerToken in thread-local storage on the calling Go
            // thread; clear it on both normal return and unwind.
            tikv_util::defer!(tracker::clear_tls_tracker_token());
            handle_batch_commands_request(
                self.cluster_id,
                &mut batcher,
                &self.storage,
                &self.copr,
                &self.copr_v2,
                LOCAL_PEER,
                0,
                req,
                &tx,
                &self.resource_manager,
            )
        };
        // Only the spawned request task holds a sender now, so the receiver
        // ends if the task finishes without a response.
        drop(tx);
        async move {
            res?;
            let single = rx.next().await.ok_or_else(|| {
                Error::Other(box_err!("local batch command finished without a response"))
            })?;
            let mut measured = MeasuredBatchResponse::default();
            collect_batch_resp(&mut measured, single);
            if let Some(err) = measured.server_err.take() {
                return Err(err);
            }
            handle_measures_for_local(&mut measured);
            Ok(measured
                .batch_resp
                .take_responses()
                .into_iter()
                .next()
                .unwrap_or_default())
        }
        .boxed()
    }

    fn clone_box(&self) -> Box<dyn crate::server::local::LocalKvService> {
        Box::new(self.clone())
    }

    fn try_call_sync(
        &mut self,
        req: batch_commands_request::Request,
    ) -> Option<Result<batch_commands_response::Response, Error>> {
        use batch_commands_request::request::Cmd as ReqCmd;
        use batch_commands_response::response::Cmd as RespCmd;

        let check_cluster_id = |ctx: &Context| -> Result<(), Error> {
            let req_cluster_id = ctx.get_cluster_id();
            if req_cluster_id > 0 && req_cluster_id != self.cluster_id {
                return Err(Error::ClusterIDMisMatch {
                    request_id: req_cluster_id,
                    cluster_id: self.cluster_id,
                });
            }
            Ok(())
        };
        // Distributed tracing (`trace_id`) and active resource-metering reporting
        // (TopSQL / PubSub sinks, including region-level network-IO collection on
        // untagged requests) require the async path's tracker/metering wrappers.
        // TiDB attaches `resource_group_tag` and `source_stmt` to every SQL RPC
        // even when TopSQL is disabled; fast synchronous reads/locks do not
        // consume them, and blocking lock waits or slow/deadline Coprocessor
        // calls fall back to the async path with the full Context intact.
        let can_sync_pb_ctx = |ctx: &Context| -> bool {
            ctx.get_trace_id().is_empty() && !resource_metering::has_active_data_sinks()
        };

        match req.cmd {
            Some(ReqCmd::Get(mut req)) => {
                if let Err(e) = check_cluster_id(req.get_context()) {
                    return Some(Err(e));
                }
                if !can_sync_pb_ctx(req.get_context()) {
                    return None;
                }
                let penalty_info = self.resource_manager.as_ref().map(|_| {
                    (
                        req.get_context().get_resource_control_context().clone(),
                        req.get_context().get_request_source().to_owned(),
                    )
                });
                let begin = Instant::now();
                let v = self.storage.try_get_sync(
                    req.take_context(),
                    Key::from_raw(req.get_key()),
                    req.get_version().into(),
                    req.get_need_commit_ts(),
                    false,
                )?;
                if let (Some(rm), Some((rc_ctx, req_src))) = (&self.resource_manager, &penalty_info)
                {
                    rm.consume_penalty(rc_ctx, req_src);
                }
                let elapsed = begin.saturating_elapsed();
                let mut resp = GetResponse::default();
                if let Some(err) = extract_region_error(&v) {
                    resp.set_region_error(err);
                } else {
                    match v {
                        Ok((val, stats)) => {
                            let exec_detail_v2 = resp.mut_exec_details_v2();
                            stats
                                .stats
                                .write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                            exec_detail_v2
                                .mut_scan_detail_v2()
                                .set_get_snapshot_nanos(stats.latency_stats.snapshot_wait_time_ns);
                            exec_detail_v2.mut_ru_v2().set_storage_processed_keys_get(1);
                            set_time_detail(exec_detail_v2, elapsed, &stats.latency_stats);
                            let nanos = elapsed.as_nanos() as u64;
                            exec_detail_v2
                                .mut_time_detail()
                                .set_total_rpc_wall_time_ns(nanos);
                            exec_detail_v2
                                .mut_time_detail_v2()
                                .set_total_rpc_wall_time_ns(nanos);
                            observe_local_request_stages(GrpcTypeKind::kv_get, exec_detail_v2);
                            match val {
                                Some(val) => {
                                    resp.set_value(val.value);
                                    if let Some(commit_ts) = val.commit_ts {
                                        resp.set_commit_ts(commit_ts.into_inner());
                                    }
                                }
                                None => resp.set_not_found(true),
                            }
                        }
                        Err(e) => resp.set_error(extract_key_error(&e)),
                    }
                }
                LOCAL_MSG_HISTOGRAM_STATIC
                    .kv_get
                    .observe(elapsed.as_secs_f64());
                Some(Ok(batch_commands_response::Response {
                    cmd: Some(RespCmd::Get(resp)),
                    ..Default::default()
                }))
            }
            Some(ReqCmd::BatchGet(mut req)) => {
                if let Err(e) = check_cluster_id(req.get_context()) {
                    return Some(Err(e));
                }
                if !can_sync_pb_ctx(req.get_context()) {
                    return None;
                }
                let penalty_info = self.resource_manager.as_ref().map(|_| {
                    (
                        req.get_context().get_resource_control_context().clone(),
                        req.get_context().get_request_source().to_owned(),
                    )
                });
                let begin = Instant::now();
                let keys: Vec<Key> = req.get_keys().iter().map(|x| Key::from_raw(x)).collect();
                let requested_keys = keys.len() as u64;
                let v = self.storage.try_batch_get_sync(
                    req.take_context(),
                    keys,
                    req.get_version().into(),
                    req.get_need_commit_ts(),
                    false,
                )?;
                if let (Some(rm), Some((rc_ctx, req_src))) = (&self.resource_manager, &penalty_info)
                {
                    rm.consume_penalty(rc_ctx, req_src);
                }
                let elapsed = begin.saturating_elapsed();
                let mut resp = BatchGetResponse::default();
                if let Some(err) = extract_region_error(&v) {
                    resp.set_region_error(err);
                } else {
                    match v {
                        Ok((kv_res, stats)) => {
                            let pairs = map_kv_pair_entries(kv_res);
                            let exec_detail_v2 = resp.mut_exec_details_v2();
                            stats
                                .stats
                                .write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                            exec_detail_v2
                                .mut_scan_detail_v2()
                                .set_get_snapshot_nanos(stats.latency_stats.snapshot_wait_time_ns);
                            exec_detail_v2
                                .mut_ru_v2()
                                .set_storage_processed_keys_batch_get(requested_keys);
                            set_time_detail(exec_detail_v2, elapsed, &stats.latency_stats);
                            let nanos = elapsed.as_nanos() as u64;
                            exec_detail_v2
                                .mut_time_detail()
                                .set_total_rpc_wall_time_ns(nanos);
                            exec_detail_v2
                                .mut_time_detail_v2()
                                .set_total_rpc_wall_time_ns(nanos);
                            observe_local_request_stages(
                                GrpcTypeKind::kv_batch_get,
                                exec_detail_v2,
                            );
                            resp.set_pairs(pairs.into());
                        }
                        Err(e) => {
                            let key_error = extract_key_error(&e);
                            resp.set_error(key_error.clone());
                            let mut pair = KvPair::default();
                            pair.set_error(key_error);
                            resp.mut_pairs().push(pair);
                        }
                    }
                }
                LOCAL_MSG_HISTOGRAM_STATIC
                    .kv_batch_get
                    .observe(elapsed.as_secs_f64());
                Some(Ok(batch_commands_response::Response {
                    cmd: Some(RespCmd::BatchGet(resp)),
                    ..Default::default()
                }))
            }
            Some(ReqCmd::PessimisticLock(req)) => {
                if let Err(e) = check_cluster_id(req.get_context()) {
                    return Some(Err(e));
                }
                if !can_sync_pb_ctx(req.get_context()) {
                    return None;
                }
                let penalty_info = self.resource_manager.as_ref().map(|_| {
                    (
                        req.get_context().get_resource_control_context().clone(),
                        req.get_context().get_request_source().to_owned(),
                    )
                });
                let mode = req.get_wake_up_mode();
                let begin = Instant::now();
                let typed: crate::storage::txn::commands::TypedCommand<
                    crate::storage::Result<crate::storage::PessimisticLockResults>,
                > = req.into();
                let crate::storage::txn::commands::Command::AcquirePessimisticLock(cmd) = typed.cmd
                else {
                    unreachable!()
                };
                let (v, stats, snapshot_nanos, process_nanos) =
                    self.storage.try_acquire_pessimistic_lock_sync(cmd, false)?;
                if let (Some(rm), Some((rc_ctx, req_src))) = (&self.resource_manager, &penalty_info)
                {
                    rm.consume_penalty(rc_ctx, req_src);
                }
                let elapsed = begin.saturating_elapsed();
                let mut resp = PessimisticLockResponse::default();
                if let Some(err) = extract_region_error(&v) {
                    resp.set_region_error(err);
                } else {
                    match v {
                        Ok(res) => match mode {
                            PessimisticLockWakeUpMode::WakeUpModeForceLock => {
                                let (res, error) = res.into_pb();
                                resp.set_results(res.into());
                                if let Some(e) = error {
                                    if let Some(region_error) =
                                        extract_region_error_from_error(&e.0)
                                    {
                                        resp.set_region_error(region_error);
                                    } else {
                                        resp.set_errors(vec![extract_key_error(&e.0)].into());
                                    }
                                }
                            }
                            PessimisticLockWakeUpMode::WakeUpModeNormal => {
                                let (values, not_founds) = res.into_legacy_values_and_not_founds();
                                resp.set_values(values.into());
                                resp.set_not_founds(not_founds);
                            }
                        },
                        Err(e) => {
                            resp.set_errors(vec![extract_key_error(&e)].into());
                        }
                    }
                    let exec_detail_v2 = resp.mut_exec_details_v2();
                    stats.write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                    exec_detail_v2
                        .mut_scan_detail_v2()
                        .set_get_snapshot_nanos(snapshot_nanos);
                    exec_detail_v2
                        .mut_write_detail()
                        .set_process_nanos(process_nanos);
                    let nanos = elapsed.as_nanos() as u64;
                    exec_detail_v2
                        .mut_time_detail()
                        .set_total_rpc_wall_time_ns(nanos);
                    exec_detail_v2
                        .mut_time_detail_v2()
                        .set_total_rpc_wall_time_ns(nanos);
                    observe_local_request_stages(GrpcTypeKind::kv_pessimistic_lock, exec_detail_v2);
                }
                LOCAL_MSG_HISTOGRAM_STATIC
                    .kv_pessimistic_lock
                    .observe(elapsed.as_secs_f64());
                Some(Ok(batch_commands_response::Response {
                    cmd: Some(RespCmd::PessimisticLock(resp)),
                    ..Default::default()
                }))
            }
            Some(ReqCmd::Coprocessor(req)) => {
                if let Err(e) = check_cluster_id(req.get_context()) {
                    return Some(Err(e));
                }
                if !can_sync_pb_ctx(req.get_context()) {
                    return None;
                }
                let penalty_info = self.resource_manager.as_ref().map(|_| {
                    (
                        req.get_context().get_resource_control_context().clone(),
                        req.get_context().get_request_source().to_owned(),
                    )
                });
                let begin = Instant::now();
                let mut resp = self
                    .copr
                    .try_handle_unary_request_sync(self.storage.get_engine_mut(), req)?;
                if let (Some(rm), Some((rc_ctx, req_src))) = (&self.resource_manager, &penalty_info)
                {
                    rm.consume_penalty(rc_ctx, req_src);
                }
                let elapsed = begin.saturating_elapsed();
                let exec_detail_v2 = resp.mut_exec_details_v2();
                let nanos = elapsed.as_nanos() as u64;
                exec_detail_v2
                    .mut_time_detail()
                    .set_total_rpc_wall_time_ns(nanos);
                exec_detail_v2
                    .mut_time_detail_v2()
                    .set_total_rpc_wall_time_ns(nanos);
                observe_local_request_stages(GrpcTypeKind::coprocessor, exec_detail_v2);
                LOCAL_MSG_HISTOGRAM_STATIC
                    .coprocessor
                    .observe(elapsed.as_secs_f64());
                Some(Ok(batch_commands_response::Response {
                    cmd: Some(RespCmd::Coprocessor(resp)),
                    ..Default::default()
                }))
            }
            _ => None,
        }
    }

    fn try_get_sync_fast(
        &mut self,
        req: crate::server::local::FastGetRequest<'_>,
    ) -> Option<Result<crate::server::local::FastGetResponse, Error>> {
        if req.ctx.cluster_id > 0 && req.ctx.cluster_id != self.cluster_id {
            return Some(Err(Error::ClusterIDMisMatch {
                request_id: req.ctx.cluster_id,
                cluster_id: self.cluster_id,
            }));
        }
        let pb_ctx = build_fast_pb_context(&req.ctx)?;
        let begin = Instant::now();
        let v = self.storage.try_get_sync(
            pb_ctx,
            Key::from_raw(req.key),
            req.version.into(),
            req.need_commit_ts,
            true,
        )?;
        let Ok((val, stats)) = v else {
            // Read-only fallback: let the standard protobuf path serialize
            // region errors or key errors.
            return None;
        };
        consume_fast_penalty(&self.resource_manager, &req.ctx);
        let elapsed = begin.saturating_elapsed();
        let total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
        let get_snapshot_nanos = stats.latency_stats.snapshot_wait_time_ns;
        let process_wall_time_ns = stats.latency_stats.process_wall_time_ns;
        let wait_wall_time_ns = stats.latency_stats.wait_wall_time_ns;
        if get_snapshot_nanos > 0 {
            LOCAL_READ_STAGES
                .kv_get
                .snapshot
                .observe(nanos_to_secs(get_snapshot_nanos));
        }
        if process_wall_time_ns > 0 {
            LOCAL_READ_STAGES
                .kv_get
                .read_process
                .observe(nanos_to_secs(process_wall_time_ns));
        }
        LOCAL_MSG_HISTOGRAM_STATIC
            .kv_get
            .observe(elapsed.as_secs_f64());
        let (value, commit_ts) = match val {
            Some(entry) => (
                Some(entry.value),
                entry.commit_ts.map_or(0, |ts| ts.into_inner()),
            ),
            None => (None, 0),
        };
        Some(Ok(crate::server::local::FastGetResponse {
            value,
            commit_ts,
            total_rpc_wall_time_ns,
            process_wall_time_ns,
            wait_wall_time_ns,
            get_snapshot_nanos,
            total_versions: stats.stats.write.total_op_count() as u64,
            processed_versions: stats.stats.write.processed_keys as u64,
            processed_versions_size: stats.stats.processed_size as u64,
        }))
    }

    fn try_batch_get_sync_fast(
        &mut self,
        req: crate::server::local::FastBatchGetRequest<'_>,
    ) -> Option<Result<crate::server::local::FastBatchGetResponse, Error>> {
        if req.ctx.cluster_id > 0 && req.ctx.cluster_id != self.cluster_id {
            return Some(Err(Error::ClusterIDMisMatch {
                request_id: req.ctx.cluster_id,
                cluster_id: self.cluster_id,
            }));
        }
        let pb_ctx = build_fast_pb_context(&req.ctx)?;
        let begin = Instant::now();
        let keys: Vec<Key> = req.keys.iter().map(|k| Key::from_raw(k)).collect();
        let v = self.storage.try_batch_get_sync(
            pb_ctx,
            keys,
            req.version.into(),
            req.need_commit_ts,
            true,
        )?;
        let Ok((kv_res, stats)) = v else {
            // Read-only fallback: let the protobuf path serialize region or key errors.
            return None;
        };
        let mut pairs = Vec::with_capacity(kv_res.len());
        for item in kv_res {
            let Ok((key, val_entry)) = item else {
                // Per-key lock/error: let the protobuf path serialize the exact KeyError.
                return None;
            };
            pairs.push(crate::server::local::FastKvPair {
                key,
                value: val_entry.value,
                commit_ts: val_entry.commit_ts.map_or(0, |ts| ts.into_inner()),
            });
        }
        consume_fast_penalty(&self.resource_manager, &req.ctx);
        let elapsed = begin.saturating_elapsed();
        let total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
        let get_snapshot_nanos = stats.latency_stats.snapshot_wait_time_ns;
        let process_wall_time_ns = stats.latency_stats.process_wall_time_ns;
        let wait_wall_time_ns = stats.latency_stats.wait_wall_time_ns;
        if get_snapshot_nanos > 0 {
            LOCAL_READ_STAGES
                .kv_batch_get
                .snapshot
                .observe(nanos_to_secs(get_snapshot_nanos));
        }
        if process_wall_time_ns > 0 {
            LOCAL_READ_STAGES
                .kv_batch_get
                .read_process
                .observe(nanos_to_secs(process_wall_time_ns));
        }
        LOCAL_MSG_HISTOGRAM_STATIC
            .kv_batch_get
            .observe(elapsed.as_secs_f64());
        Some(Ok(crate::server::local::FastBatchGetResponse {
            pairs,
            total_rpc_wall_time_ns,
            process_wall_time_ns,
            wait_wall_time_ns,
            get_snapshot_nanos,
            total_versions: stats.stats.write.total_op_count() as u64,
            processed_versions: stats.stats.write.processed_keys as u64,
            processed_versions_size: stats.stats.processed_size as u64,
        }))
    }

    fn try_pessimistic_lock_sync_fast(
        &mut self,
        req: crate::server::local::FastPessLockRequest<'_>,
    ) -> Option<Result<crate::server::local::FastPessLockResponse, Error>> {
        use protobuf::ProtobufEnum;

        if req.ctx.cluster_id > 0 && req.ctx.cluster_id != self.cluster_id {
            return Some(Err(Error::ClusterIDMisMatch {
                request_id: req.ctx.cluster_id,
                cluster_id: self.cluster_id,
            }));
        }
        let wake_up_mode = PessimisticLockWakeUpMode::from_i32(req.wake_up_mode)?;
        let allow_lock_with_conflict = match wake_up_mode {
            PessimisticLockWakeUpMode::WakeUpModeNormal => false,
            PessimisticLockWakeUpMode::WakeUpModeForceLock => true,
        };
        let pb_ctx = build_fast_pb_context(&req.ctx)?;
        let begin = Instant::now();
        let typed = crate::storage::txn::commands::AcquirePessimisticLock::new(
            vec![(Key::from_raw(req.key), req.should_not_exist, false)],
            req.primary.to_vec(),
            req.start_version.into(),
            req.lock_ttl,
            req.is_first_lock,
            req.for_update_ts.into(),
            crate::storage::lock_manager::WaitTimeout::from_encoded(req.wait_timeout),
            req.return_values,
            req.min_commit_ts.into(),
            req.check_existence,
            req.lock_only_if_exists,
            allow_lock_with_conflict,
            pb_ctx,
        );
        let crate::storage::txn::commands::Command::AcquirePessimisticLock(cmd) = typed.cmd else {
            unreachable!()
        };
        let (v, stats, snapshot_nanos, process_nanos) =
            self.storage.try_acquire_pessimistic_lock_sync(cmd, true)?;
        let Ok(mut res) = v else {
            // No lock was written when `try_acquire_pessimistic_lock_sync`
            // returns Err; let the protobuf path return the exact KeyError or
            // RegionError.
            return None;
        };
        let key_result = match res.0.pop() {
            None | Some(crate::storage::PessimisticLockKeyResult::Empty) => {
                crate::server::local::FastPessLockKeyResult::Empty
            }
            Some(crate::storage::PessimisticLockKeyResult::Value(v)) => {
                crate::server::local::FastPessLockKeyResult::Value(v)
            }
            Some(crate::storage::PessimisticLockKeyResult::Existence(e)) => {
                crate::server::local::FastPessLockKeyResult::Existence(e)
            }
            Some(crate::storage::PessimisticLockKeyResult::LockedWithConflict {
                value,
                conflict_ts,
            }) => crate::server::local::FastPessLockKeyResult::LockedWithConflict {
                value,
                conflict_ts: conflict_ts.into_inner(),
            },
            Some(crate::storage::PessimisticLockKeyResult::Failed(_))
            | Some(crate::storage::PessimisticLockKeyResult::Waiting) => return None,
        };
        consume_fast_penalty(&self.resource_manager, &req.ctx);
        let elapsed = begin.saturating_elapsed();
        let total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
        if process_nanos > 0 {
            LOCAL_WRITE_STAGES
                .kv_pessimistic_lock
                .scheduler_process
                .observe(nanos_to_secs(process_nanos));
        }
        LOCAL_MSG_HISTOGRAM_STATIC
            .kv_pessimistic_lock
            .observe(elapsed.as_secs_f64());
        Some(Ok(crate::server::local::FastPessLockResponse {
            key_result,
            total_rpc_wall_time_ns,
            process_nanos,
            get_snapshot_nanos: snapshot_nanos,
            total_versions: stats.write.total_op_count() as u64,
            processed_versions: stats.write.processed_keys as u64,
            processed_versions_size: stats.processed_size as u64,
        }))
    }

    fn try_pessimistic_lock_batch_sync_fast(
        &mut self,
        req: crate::server::local::FastPessLockBatchRequest<'_>,
    ) -> Option<Result<crate::server::local::FastPessLockBatchResponse, Error>> {
        use protobuf::ProtobufEnum;

        if req.ctx.cluster_id > 0 && req.ctx.cluster_id != self.cluster_id {
            return Some(Err(Error::ClusterIDMisMatch {
                request_id: req.ctx.cluster_id,
                cluster_id: self.cluster_id,
            }));
        }
        if req.keys.is_empty() {
            return None;
        }
        let wake_up_mode = PessimisticLockWakeUpMode::from_i32(req.wake_up_mode)?;
        let allow_lock_with_conflict = match wake_up_mode {
            PessimisticLockWakeUpMode::WakeUpModeNormal => false,
            PessimisticLockWakeUpMode::WakeUpModeForceLock => true,
        };
        let pb_ctx = build_fast_pb_context(&req.ctx)?;
        let begin = Instant::now();
        let keys: Vec<(Key, bool, bool)> = req
            .keys
            .iter()
            .map(|k| (Key::from_raw(k.key), k.should_not_exist, false))
            .collect();
        let typed = crate::storage::txn::commands::AcquirePessimisticLock::new(
            keys,
            req.primary.to_vec(),
            req.start_version.into(),
            req.lock_ttl,
            req.is_first_lock,
            req.for_update_ts.into(),
            crate::storage::lock_manager::WaitTimeout::from_encoded(req.wait_timeout),
            req.return_values,
            req.min_commit_ts.into(),
            req.check_existence,
            req.lock_only_if_exists,
            allow_lock_with_conflict,
            pb_ctx,
        );
        let crate::storage::txn::commands::Command::AcquirePessimisticLock(cmd) = typed.cmd else {
            unreachable!()
        };
        let (v, stats, snapshot_nanos, process_nanos) =
            self.storage.try_acquire_pessimistic_lock_sync(cmd, true)?;
        let Ok(res) = v else {
            return None;
        };
        let mut results = Vec::with_capacity(res.0.len());
        for kr in res.0 {
            match kr {
                crate::storage::PessimisticLockKeyResult::Empty => {
                    results.push(crate::server::local::FastPessLockKeyResult::Empty);
                }
                crate::storage::PessimisticLockKeyResult::Value(v) => {
                    results.push(crate::server::local::FastPessLockKeyResult::Value(v));
                }
                crate::storage::PessimisticLockKeyResult::Existence(e) => {
                    results.push(crate::server::local::FastPessLockKeyResult::Existence(e));
                }
                crate::storage::PessimisticLockKeyResult::LockedWithConflict {
                    value,
                    conflict_ts,
                } => {
                    results.push(
                        crate::server::local::FastPessLockKeyResult::LockedWithConflict {
                            value,
                            conflict_ts: conflict_ts.into_inner(),
                        },
                    );
                }
                crate::storage::PessimisticLockKeyResult::Failed(_)
                | crate::storage::PessimisticLockKeyResult::Waiting => return None,
            }
        }
        consume_fast_penalty(&self.resource_manager, &req.ctx);
        let elapsed = begin.saturating_elapsed();
        let total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
        if process_nanos > 0 {
            LOCAL_WRITE_STAGES
                .kv_pessimistic_lock
                .scheduler_process
                .observe(nanos_to_secs(process_nanos));
        }
        LOCAL_MSG_HISTOGRAM_STATIC
            .kv_pessimistic_lock
            .observe(elapsed.as_secs_f64());
        Some(Ok(crate::server::local::FastPessLockBatchResponse {
            results,
            total_rpc_wall_time_ns,
            process_nanos,
            get_snapshot_nanos: snapshot_nanos,
            total_versions: stats.write.total_op_count() as u64,
            processed_versions: stats.write.processed_keys as u64,
            processed_versions_size: stats.processed_size as u64,
        }))
    }

    fn try_cop_sync_fast(
        &mut self,
        req: crate::server::local::FastCopRequest<'_>,
    ) -> Option<Result<crate::server::local::FastCopResponse, Error>> {
        if req.ctx.cluster_id > 0 && req.ctx.cluster_id != self.cluster_id {
            return Some(Err(Error::ClusterIDMisMatch {
                request_id: req.ctx.cluster_id,
                cluster_id: self.cluster_id,
            }));
        }
        let pb_ctx = build_fast_pb_context(&req.ctx)?;
        let begin = Instant::now();
        let mut resp = self.copr.try_handle_unary_request_sync_fast(
            self.storage.get_engine_mut(),
            pb_ctx,
            &req,
        )?;
        consume_fast_penalty(&self.resource_manager, &req.ctx);
        let elapsed = begin.saturating_elapsed();
        resp.total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
        if resp.get_snapshot_nanos > 0 {
            LOCAL_READ_STAGES
                .coprocessor
                .snapshot
                .observe(nanos_to_secs(resp.get_snapshot_nanos));
        }
        if resp.process_wall_time_ns > 0 {
            LOCAL_READ_STAGES
                .coprocessor
                .read_process
                .observe(nanos_to_secs(resp.process_wall_time_ns));
        }
        LOCAL_MSG_HISTOGRAM_STATIC
            .coprocessor
            .observe(elapsed.as_secs_f64());
        Some(Ok(resp))
    }

    fn try_prewrite_submit_fast(
        &mut self,
        req: crate::server::local::FastPrewriteRequest<'_>,
        on_done: Box<dyn FnOnce(Option<crate::server::local::FastPrewriteResponse>) + Send>,
    ) -> crate::server::local::FastPrewriteSubmit {
        use kvproto::kvrpcpb;
        use protobuf::ProtobufEnum;

        if req.ctx.cluster_id > 0 && req.ctx.cluster_id != self.cluster_id {
            return crate::server::local::FastPrewriteSubmit::Immediate(Err(
                Error::ClusterIDMisMatch {
                    request_id: req.ctx.cluster_id,
                    cluster_id: self.cluster_id,
                },
            ));
        }
        if req.mutations.is_empty() || req.primary.is_empty() {
            return crate::server::local::FastPrewriteSubmit::Fallback;
        }
        if req.mutations.len() > 1 {
            if req.mutations.len() <= 8 {
                for i in 1..req.mutations.len() {
                    for j in 0..i {
                        if req.mutations[i].key == req.mutations[j].key {
                            return crate::server::local::FastPrewriteSubmit::Fallback;
                        }
                    }
                }
            } else {
                let mut seen = collections::HashSet::with_capacity_and_hasher(
                    req.mutations.len(),
                    Default::default(),
                );
                for m in req.mutations {
                    if !seen.insert(m.key) {
                        return crate::server::local::FastPrewriteSubmit::Fallback;
                    }
                }
            }
        }
        let Some(assertion_level) = kvrpcpb::AssertionLevel::from_i32(req.assertion_level) else {
            return crate::server::local::FastPrewriteSubmit::Fallback;
        };
        let Some(pb_ctx) = build_fast_pb_context(&req.ctx) else {
            return crate::server::local::FastPrewriteSubmit::Fallback;
        };
        let mut mutations = Vec::with_capacity(req.mutations.len());
        for m in req.mutations {
            let Some(op) = kvrpcpb::Op::from_i32(m.op) else {
                return crate::server::local::FastPrewriteSubmit::Fallback;
            };
            let Some(assertion) = kvrpcpb::Assertion::from_i32(m.assertion) else {
                return crate::server::local::FastPrewriteSubmit::Fallback;
            };
            let key = Key::from_raw(m.key);
            let mut_item = match op {
                kvrpcpb::Op::Put => txn_types::Mutation::Put((key, m.value.to_vec()), assertion),
                kvrpcpb::Op::Del => txn_types::Mutation::Delete(key, assertion),
                kvrpcpb::Op::Lock => txn_types::Mutation::Lock(key, assertion),
                kvrpcpb::Op::Insert => {
                    txn_types::Mutation::Insert((key, m.value.to_vec()), assertion)
                }
                kvrpcpb::Op::CheckNotExists => txn_types::Mutation::CheckNotExists(key, assertion),
                _ => return crate::server::local::FastPrewriteSubmit::Fallback,
            };
            mutations.push(mut_item);
        }
        let expected_prev_commit_ts = if req.expected_prev_commit_ts != 0 {
            Some(txn_types::TimeStamp::from(req.expected_prev_commit_ts))
        } else {
            None
        };
        let typed = crate::storage::txn::commands::Prewrite::new(
            mutations,
            req.primary.to_vec(),
            req.start_version.into(),
            req.lock_ttl,
            // Optimistic prewrite must never skip constraint checks (parity
            // with `From<PrewriteRequest>` in `commands/mod.rs`).
            false,
            req.txn_size,
            req.min_commit_ts.into(),
            req.max_commit_ts.into(),
            None,
            true,
            assertion_level,
            pb_ctx,
        );
        let crate::storage::txn::commands::Command::Prewrite(cmd) = typed.cmd else {
            unreachable!()
        };
        let begin = Instant::now();
        // Capture resource_manager unconditionally so `charge_request_base_cost`
        // runs even when penalty_total_cpu_time_ms and penalty_write_bytes are 0.
        let pending_penalty = self.resource_manager.as_ref().map(|rm| {
            (
                rm.clone(),
                std::str::from_utf8(req.ctx.resource_group_name)
                    .unwrap_or("")
                    .to_owned(),
                req.ctx.penalty_total_cpu_time_ms,
                req.ctx.penalty_write_bytes,
                std::str::from_utf8(req.ctx.request_source)
                    .unwrap_or("")
                    .to_owned(),
            )
        });
        let start =
            self.storage
                .try_prewrite_one_pc_async(cmd, expected_prev_commit_ts, move |outcome| {
                    match outcome {
                        Some(
                            crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::Committed {
                                one_pc_commit_ts,
                                stats,
                                snapshot_nanos,
                                process_nanos,
                                async_write_nanos,
                            },
                        ) => {
                            if let Some((rm, group_name, cpu_ms, write_bytes, req_src)) =
                                pending_penalty
                            {
                                rm.consume_penalty_raw(&group_name, cpu_ms, write_bytes, &req_src);
                            }
                            let elapsed = begin.saturating_elapsed();
                            let total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
                            LOCAL_MSG_HISTOGRAM_STATIC
                                .kv_prewrite
                                .observe(elapsed.as_secs_f64());
                            let sched_process_nanos =
                                process_nanos.saturating_add(async_write_nanos);
                            if sched_process_nanos > 0 {
                                LOCAL_WRITE_STAGES
                                    .kv_prewrite
                                    .scheduler_process
                                    .observe(nanos_to_secs(sched_process_nanos));
                            }
                            on_done(Some(crate::server::local::FastPrewriteResponse {
                                outcome: crate::server::local::FastPrewriteOutcome::Committed {
                                    one_pc_commit_ts: one_pc_commit_ts.into_inner(),
                                },
                                total_rpc_wall_time_ns,
                                process_wall_time_ns: process_nanos,
                                wait_wall_time_ns: async_write_nanos,
                                get_snapshot_nanos: snapshot_nanos,
                                total_versions: stats.write.total_op_count() as u64,
                                processed_versions: stats.write.processed_keys as u64,
                                processed_versions_size: stats.processed_size as u64,
                            }));
                        }
                        Some(
                            crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::WriteError(
                                msg,
                            ),
                        ) => {
                            let elapsed = begin.saturating_elapsed();
                            on_done(Some(crate::server::local::FastPrewriteResponse {
                                outcome: crate::server::local::FastPrewriteOutcome::WriteError(msg),
                                total_rpc_wall_time_ns: elapsed.as_nanos() as u64,
                                process_wall_time_ns: 0,
                                wait_wall_time_ns: 0,
                                get_snapshot_nanos: 0,
                                total_versions: 0,
                                processed_versions: 0,
                                processed_versions_size: 0,
                            }));
                        }
                        Some(
                            crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::Fallback,
                        ) => {
                            let elapsed = begin.saturating_elapsed();
                            on_done(Some(crate::server::local::FastPrewriteResponse {
                                outcome: crate::server::local::FastPrewriteOutcome::Fallback,
                                total_rpc_wall_time_ns: elapsed.as_nanos() as u64,
                                process_wall_time_ns: 0,
                                wait_wall_time_ns: 0,
                                get_snapshot_nanos: 0,
                                total_versions: 0,
                                processed_versions: 0,
                                processed_versions_size: 0,
                            }));
                        }
                        _ => on_done(None),
                    }
                });
        match start {
            crate::storage::txn::scheduler::SyncPrewriteOnePcStart::Fallback => {
                crate::server::local::FastPrewriteSubmit::Fallback
            }
            crate::storage::txn::scheduler::SyncPrewriteOnePcStart::Pending(fut) => {
                crate::server::local::FastPrewriteSubmit::Pending(fut)
            }
            crate::storage::txn::scheduler::SyncPrewriteOnePcStart::Immediate(outcome) => {
                consume_fast_penalty(&self.resource_manager, &req.ctx);
                let elapsed = begin.saturating_elapsed();
                let total_rpc_wall_time_ns = elapsed.as_nanos() as u64;
                LOCAL_MSG_HISTOGRAM_STATIC
                    .kv_prewrite
                    .observe(elapsed.as_secs_f64());
                match outcome {
                    crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::WriteConflict {
                        start_ts,
                        conflict_start_ts,
                        conflict_commit_ts,
                        key,
                        primary,
                        reason,
                        stats,
                        snapshot_nanos,
                        process_nanos,
                    } => {
                        if process_nanos > 0 {
                            LOCAL_WRITE_STAGES
                                .kv_prewrite
                                .scheduler_process
                                .observe(nanos_to_secs(process_nanos));
                        }
                        crate::server::local::FastPrewriteSubmit::Immediate(Ok(
                            crate::server::local::FastPrewriteResponse {
                                outcome: crate::server::local::FastPrewriteOutcome::WriteConflict {
                                    start_ts: start_ts.into_inner(),
                                    conflict_ts: conflict_start_ts.into_inner(),
                                    conflict_commit_ts: conflict_commit_ts.into_inner(),
                                    reason: reason.value(),
                                    key,
                                    primary,
                                },
                                total_rpc_wall_time_ns,
                                process_wall_time_ns: process_nanos,
                                wait_wall_time_ns: 0,
                                get_snapshot_nanos: snapshot_nanos,
                                total_versions: stats.write.total_op_count() as u64,
                                processed_versions: stats.write.processed_keys as u64,
                                processed_versions_size: stats.processed_size as u64,
                            },
                        ))
                    }
                    crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::WriteError(msg) => {
                        crate::server::local::FastPrewriteSubmit::Immediate(Err(Error::Other(
                            box_err!("{}", msg),
                        )))
                    }
                    crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::Fallback => {
                        crate::server::local::FastPrewriteSubmit::Fallback
                    }
                    crate::storage::txn::scheduler::SyncPrewriteOnePcOutcome::Committed {
                        ..
                    } => {
                        unreachable!("Committed outcome is delivered via async Pending future")
                    }
                }
            }
        }
    }

    fn health_feedback(&self) -> Option<(HealthFeedback, Duration)> {
        let interval = self.health_feedback_interval?;
        let attacher = HealthFeedbackAttacher::new(
            self.store_id,
            self.health_controller.clone(),
            self.health_feedback_seq.clone(),
            Some(interval),
            self.resource_manager.clone(),
        );
        Some((attacher.gen_health_feedback_pb(), interval))
    }
}

#[inline]
fn consume_fast_penalty(
    resource_manager: &Option<Arc<ResourceGroupManager>>,
    ctx: &crate::server::local::FastContext<'_>,
) {
    if let Some(rm) = resource_manager {
        let group_name = std::str::from_utf8(ctx.resource_group_name).unwrap_or("");
        let req_src = std::str::from_utf8(ctx.request_source).unwrap_or("");
        rm.consume_penalty_raw(
            group_name,
            ctx.penalty_total_cpu_time_ms,
            ctx.penalty_write_bytes,
            req_src,
        );
    }
}

fn build_fast_pb_context(c: &crate::server::local::FastContext<'_>) -> Option<Context> {
    if resource_metering::has_active_data_sinks() {
        return None;
    }
    use kvproto::{
        kvrpcpb::{ApiVersion, CommandPri, IsolationLevel, RequestOrigin},
        metapb::{Peer, PeerRole, RegionEpoch},
    };
    use protobuf::ProtobufEnum;

    let mut ctx = Context::default();
    ctx.set_region_id(c.region_id);
    let mut epoch = RegionEpoch::default();
    epoch.set_conf_ver(c.epoch_conf_ver);
    epoch.set_version(c.epoch_version);
    ctx.set_region_epoch(epoch);
    let mut peer = Peer::default();
    peer.set_id(c.peer_id);
    peer.set_store_id(c.peer_store_id);
    peer.set_role(PeerRole::from_i32(c.peer_role)?);
    ctx.set_peer(peer);
    ctx.set_term(c.term);
    if c.cluster_id != 0 {
        ctx.set_cluster_id(c.cluster_id);
    }
    ctx.set_priority(CommandPri::from_i32(c.priority)?);
    ctx.set_isolation_level(IsolationLevel::from_i32(c.isolation_level)?);
    let api_version = ApiVersion::from_i32(c.api_version)?;
    // `FastContext` does not carry `keyspace_id`; fall back to the full
    // protobuf path for API V2/V3 multi-tenant keyspace requests.
    if api_version != ApiVersion::V1 {
        return None;
    }
    ctx.set_api_version(api_version);
    if c.request_origin != 0 {
        ctx.set_request_origin(RequestOrigin::from_i32(c.request_origin)?);
    }
    ctx.set_not_fill_cache(c.not_fill_cache);
    ctx.set_sync_log(c.sync_log);
    ctx.set_record_time_stat(c.record_time_stat);
    ctx.set_record_scan_stat(c.record_scan_stat);
    ctx.set_max_execution_duration_ms(c.max_execution_duration_ms);
    ctx.set_busy_threshold_ms(c.busy_threshold_ms);
    if c.buckets_version != 0 {
        ctx.set_buckets_version(c.buckets_version);
    }
    if c.task_id != 0 {
        ctx.set_task_id(c.task_id);
    }
    if c.resolved_locks_len > 4 {
        return None;
    }
    if c.resolved_locks_len > 0 {
        let n = usize::from(c.resolved_locks_len);
        ctx.mut_resolved_locks()
            .extend_from_slice(&c.resolved_locks[..n]);
    }
    if !c.request_source.is_empty() {
        ctx.set_request_source(std::str::from_utf8(c.request_source).ok()?.to_owned());
    }
    if !c.resource_group_name.is_empty()
        || c.override_priority != 0
        || c.penalty_total_cpu_time_ms != 0.0
        || c.penalty_write_bytes != 0.0
    {
        let rc = ctx.mut_resource_control_context();
        if !c.resource_group_name.is_empty() {
            rc.set_resource_group_name(std::str::from_utf8(c.resource_group_name).ok()?.to_owned());
        }
        rc.set_override_priority(c.override_priority);
        if c.penalty_total_cpu_time_ms != 0.0 || c.penalty_write_bytes != 0.0 {
            let penalty = rc.mut_penalty();
            penalty.set_total_cpu_time_ms(c.penalty_total_cpu_time_ms);
            penalty.set_write_bytes(c.penalty_write_bytes);
        }
    }
    Some(ctx)
}

fn response_batch_commands_request<F, T>(
    id: u64,
    resp: F,
    tx: Sender<MeasuredSingleResponse>,
    begin: Instant,
    label: GrpcTypeKind,
    source: String,
    resource_priority: ResourcePriority,
    resource_group: String,
) where
    MemoryTraceGuard<batch_commands_response::Response>: From<T>,
    F: Future<Output = Result<T, Error>> + Send + 'static,
    T: Default,
{
    let task = async move {
        let resp_res = resp.await;
        // GrpcRequestDuration must be initialized after the response is ready,
        // because it measures the grpc_wait_time, which is the time from
        // receiving the response to sending it.
        let measure =
            GrpcRequestDuration::new(begin, label, source, resource_priority, resource_group);
        match resp_res {
            Ok(resp) => {
                let task = MeasuredSingleResponse::new(id, resp, measure, None);
                if let Err(e) = tx.send_with(task, WakePolicy::Immediately) {
                    warn!("KvService response batch commands fail"; "err" => ?e);
                }
            }
            Err(server_err @ Error::ClusterIDMisMatch { .. }) => {
                let task = MeasuredSingleResponse::new(id, T::default(), measure, Some(server_err));
                if let Err(e) = tx.send_with(task, WakePolicy::Immediately) {
                    warn!("KvService response batch commands fail"; "err" => ?e);
                }
            }
            _ => {}
        };
    };
    poll_future_notify(task);
}

// If error is returned, there could be some unexpected errors like cluster id
// mismatch.
fn handle_batch_commands_request<E: Engine, L: LockManager, F: KvFormat>(
    cluster_id: u64,
    batcher: &mut Option<ReqBatcher>,
    storage: &Storage<E, L, F>,
    copr: &Endpoint<E>,
    copr_v2: &coprocessor_v2::Endpoint,
    peer: &str,
    id: u64,
    req: batch_commands_request::Request,
    tx: &Sender<MeasuredSingleResponse>,
    resource_manager: &Option<Arc<ResourceGroupManager>>,
) -> Result<(), Error> {
    macro_rules! handle_cluster_id_mismatch {
        ($cluster_id:expr, $req:expr) => {
            let req_cluster_id = $req.get_context().get_cluster_id();
            if req_cluster_id > 0 && req_cluster_id != $cluster_id {
                // Reject the request if the cluster IDs do not match.
                warn!("unexpected request with different cluster id is received in batch command request"; "req" => ?&$req);
                let begin_instant = Instant::now();
                let fut_resp = future::err::<batch_commands_response::Response, Error>(
                    Error::ClusterIDMisMatch{request_id: req_cluster_id, cluster_id: $cluster_id});
                response_batch_commands_request(id, fut_resp, tx.clone(), begin_instant, GrpcTypeKind::invalid,
                String::default(), ResourcePriority::unknown, DEFAULT_RESOURCE_GROUP_NAME.to_owned());
                return Err(Error::ClusterIDMisMatch{request_id: req_cluster_id, cluster_id: $cluster_id});
            }
        };
    }

    // To simplify code and make the logic more clear.
    macro_rules! oneof {
        ($p:path) => {
            |resp| batch_commands_response::Response {
                cmd: Some($p(resp)),
                ..Default::default()
            }
        };
    }

    macro_rules! handle_cmd {
        ($($cmd: ident, $future_fn: ident ( $($arg: expr),* ), $metric_name: ident;)*) => {
            match req.cmd {
                None => {
                    // For some invalid requests.
                    let begin_instant = Instant::now();
                    let resp = future::ok(batch_commands_response::Response::default());
                    response_batch_commands_request(id, resp, tx.clone(), begin_instant, GrpcTypeKind::invalid, String::default(), ResourcePriority::unknown, DEFAULT_RESOURCE_GROUP_NAME.to_owned());
                },
                Some(batch_commands_request::request::Cmd::Get(req)) => {
                    handle_cluster_id_mismatch!(cluster_id, req);
                    let resource_control_ctx = req.get_context().get_resource_control_context();
                    let mut resource_group_priority = ResourcePriority::unknown;
                    if let Some(resource_manager) = resource_manager {
                        resource_manager.consume_penalty(resource_control_ctx, req.get_context().get_request_source());
                        resource_group_priority = ResourcePriority::from(resource_control_ctx.override_priority);
                    }

                    GRPC_RESOURCE_GROUP_COUNTER_VEC
                        .with_label_values(&[ resource_control_ctx.get_resource_group_name(), resource_control_ctx.get_resource_group_name()])
                        .inc();
                    let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
                    if batcher.as_mut().is_some_and(|req_batch| {
                        req_batch.can_batch_get(&req)
                    }) {
                        let key = BatchKey::of(resource_manager, req.get_context());
                        batcher.as_mut().unwrap().add_get_request(key, req, id);
                    } else {
                       let begin_instant = Instant::now();
                       let source = req.get_context().get_request_source().to_owned();
                       let resp = future_get(storage, req)
                            .map_ok(oneof!(batch_commands_response::response::Cmd::Get))
                            .map_err(|e| {GRPC_MSG_FAIL_COUNTER.kv_get.inc(); e});
                        response_batch_commands_request(id, resp, tx.clone(), begin_instant, GrpcTypeKind::kv_get, source, resource_group_priority, resource_group);
                    }
                },
                Some(batch_commands_request::request::Cmd::RawGet(req)) => {
                    handle_cluster_id_mismatch!(cluster_id, req);
                    let resource_control_ctx = req.get_context().get_resource_control_context();
                    let mut resource_group_priority = ResourcePriority::unknown;
                    if let Some(resource_manager) = resource_manager {
                        resource_manager.consume_penalty(resource_control_ctx, req.get_context().get_request_source());
                        resource_group_priority = ResourcePriority::from(resource_control_ctx.override_priority);
                    }
                    GRPC_RESOURCE_GROUP_COUNTER_VEC
                    .with_label_values(&[resource_control_ctx.get_resource_group_name(), resource_control_ctx.get_resource_group_name()])
                    .inc();
                    let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
                    if batcher.as_mut().is_some_and(|req_batch| {
                        req_batch.can_batch_raw_get(&req)
                    }) {
                        let key = BatchKey::of(resource_manager, req.get_context());
                        batcher.as_mut().unwrap().add_raw_get_request(key, req, id);
                    } else {
                       let begin_instant = Instant::now();
                       let source = req.get_context().get_request_source().to_owned();
                       let resp = future_raw_get(storage, req)
                            .map_ok(oneof!(batch_commands_response::response::Cmd::RawGet))
                            .map_err(|e| {GRPC_MSG_FAIL_COUNTER.raw_get.inc(); e});
                        response_batch_commands_request(id, resp, tx.clone(), begin_instant, GrpcTypeKind::raw_get, source, resource_group_priority, resource_group);
                    }
                },
                Some(batch_commands_request::request::Cmd::Coprocessor(req)) => {
                    handle_cluster_id_mismatch!(cluster_id, req);
                    let resource_control_ctx = req.get_context().get_resource_control_context();
                    let mut resource_group_priority = ResourcePriority::unknown;
                    if let Some(resource_manager) = resource_manager {
                        resource_manager.consume_penalty(resource_control_ctx, req.get_context().get_request_source());
                        resource_group_priority = ResourcePriority::from(resource_control_ctx.override_priority );
                    }
                    GRPC_RESOURCE_GROUP_COUNTER_VEC
                    .with_label_values(&[resource_control_ctx.get_resource_group_name(), resource_control_ctx.get_resource_group_name()])
                    .inc();
                    let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
                    let begin_instant = Instant::now();
                    let source = req.get_context().get_request_source().to_owned();
                    let resp = future_copr(copr, Some(peer.to_string()), req)
                        .map_ok(|resp| {
                            resp.map(oneof!(batch_commands_response::response::Cmd::Coprocessor))
                        })
                        .map_err(|e| {GRPC_MSG_FAIL_COUNTER.coprocessor.inc(); e});
                    response_batch_commands_request(id, resp, tx.clone(), begin_instant, GrpcTypeKind::coprocessor, source, resource_group_priority, resource_group);
                },
                Some(batch_commands_request::request::Cmd::GetHealthFeedback(req)) => {
                    handle_cluster_id_mismatch!(cluster_id, req);
                    let begin_instant = Instant::now();
                    let source = req.get_context().get_request_source().to_owned();
                    // The response is empty at this place, and will be filled when collected to
                    // the batch response. See `HealthFeedbackAttacher::attach_if_needed`.
                    let resp = std::future::ready(Ok(GetHealthFeedbackResponse::default()).map(oneof!(batch_commands_response::response::Cmd::GetHealthFeedback)));
                    response_batch_commands_request(id, resp, tx.clone(), begin_instant, GrpcTypeKind::get_health_feedback, source, ResourcePriority::unknown, DEFAULT_RESOURCE_GROUP_NAME.to_owned());
                },
                Some(batch_commands_request::request::Cmd::Empty(req)) => {
                    let begin_instant = Instant::now();
                    let resp = future_handle_empty(req)
                        .map_ok(|resp| batch_commands_response::Response {
                            cmd: Some(batch_commands_response::response::Cmd::Empty(resp)),
                            ..Default::default()
                        })
                        .map_err(|e| {GRPC_MSG_FAIL_COUNTER.invalid.inc(); e});
                    response_batch_commands_request(
                        id,
                        resp,
                        tx.clone(),
                        begin_instant,
                        GrpcTypeKind::invalid,
                        String::default(),
                        ResourcePriority::unknown,
                        DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
                    );
                }
                $(Some(batch_commands_request::request::Cmd::$cmd(req)) => {
                    handle_cluster_id_mismatch!(cluster_id, req);
                    let resource_control_ctx = req.get_context().get_resource_control_context();
                    let mut resource_group_priority = ResourcePriority::unknown;
                    if let Some(resource_manager) = resource_manager {
                        resource_manager.consume_penalty(resource_control_ctx, req.get_context().get_request_source());
                        resource_group_priority = ResourcePriority::from(resource_control_ctx.override_priority);
                    }
                    GRPC_RESOURCE_GROUP_COUNTER_VEC
                        .with_label_values(&[resource_control_ctx.get_resource_group_name(), resource_control_ctx.get_resource_group_name()])
                        .inc();
                    let resource_group = group_label(resource_control_ctx.get_resource_group_name()).to_owned();
                    let begin_instant = Instant::now();
                    let source = req.get_context().get_request_source().to_owned();
                    let resp = $future_fn($($arg,)* req)
                        .map_ok(oneof!(batch_commands_response::response::Cmd::$cmd))
                        .map_err(|e| {GRPC_MSG_FAIL_COUNTER.$metric_name.inc(); e});
                    response_batch_commands_request(id, resp, tx.clone(), begin_instant, GrpcTypeKind::$metric_name, source, resource_group_priority, resource_group);
                })*
                Some(batch_commands_request::request::Cmd::Import(_)) => unimplemented!(),
            }
        }
    }

    handle_cmd! {
        Scan, future_scan(storage), kv_scan;
        Prewrite, future_prewrite(storage), kv_prewrite;
        Commit, future_commit(storage), kv_commit;
        Cleanup, future_cleanup(storage), kv_cleanup;
        BatchGet, future_batch_get(storage), kv_batch_get;
        BatchRollback, future_batch_rollback(storage), kv_batch_rollback;
        TxnHeartBeat, future_txn_heart_beat(storage), kv_txn_heart_beat;
        CheckTxnStatus, future_check_txn_status(storage), kv_check_txn_status;
        CheckSecondaryLocks, future_check_secondary_locks(storage), kv_check_secondary_locks;
        ScanLock, future_scan_lock(storage), kv_scan_lock;
        ResolveLock, future_resolve_lock(storage), kv_resolve_lock;
        Gc, future_gc(), kv_gc;
        DeleteRange, future_delete_range(storage), kv_delete_range;
        PrepareFlashbackToVersion, future_prepare_flashback_to_version(storage.clone()), kv_prepare_flashback_to_version;
        FlashbackToVersion, future_flashback_to_version(storage.clone()), kv_flashback_to_version;
        BufferBatchGet, future_buffer_batch_get(storage), kv_buffer_batch_get;
        Flush, future_flush(storage), kv_flush;
        RawBatchGet, future_raw_batch_get(storage), raw_batch_get;
        RawPut, future_raw_put(storage), raw_put;
        RawBatchPut, future_raw_batch_put(storage), raw_batch_put;
        RawDelete, future_raw_delete(storage), raw_delete;
        RawBatchDelete, future_raw_batch_delete(storage), raw_batch_delete;
        RawScan, future_raw_scan(storage), raw_scan;
        RawDeleteRange, future_raw_delete_range(storage), raw_delete_range;
        RawBatchScan, future_raw_batch_scan(storage), raw_batch_scan;
        RawCoprocessor, future_raw_coprocessor(copr_v2, storage), coprocessor;
        PessimisticLock, future_acquire_pessimistic_lock(storage), kv_pessimistic_lock;
        PessimisticRollback, future_pessimistic_rollback(storage), kv_pessimistic_rollback;
        BroadcastTxnStatus, future_broadcast_txn_status(storage), broadcast_txn_status;
    }

    Ok(())
}

/// These durations were measured by the storage, coprocessor and Raft
/// workers. Zero also represents an unreported or skipped stage.
fn observe_local_request_stages(label: GrpcTypeKind, details: &ExecDetailsV2) {
    fn observe(hist: &prometheus::Histogram, nanos: u64) {
        if nanos > 0 {
            hist.observe(nanos_to_secs(nanos));
        }
    }

    match label {
        GrpcTypeKind::kv_get | GrpcTypeKind::kv_batch_get | GrpcTypeKind::coprocessor => {
            let stages = match label {
                GrpcTypeKind::kv_get => &LOCAL_READ_STAGES.kv_get,
                GrpcTypeKind::kv_batch_get => &LOCAL_READ_STAGES.kv_batch_get,
                _ => &LOCAL_READ_STAGES.coprocessor,
            };
            let scan = details.get_scan_detail_v2();
            observe(
                &stages.read_pool_wait,
                scan.get_read_pool_schedule_wait_nanos(),
            );
            observe(&stages.snapshot, scan.get_get_snapshot_nanos());
            observe(
                &stages.read_process,
                details.get_time_detail_v2().get_process_wall_time_ns(),
            );
        }
        GrpcTypeKind::kv_prewrite | GrpcTypeKind::kv_commit | GrpcTypeKind::kv_pessimistic_lock => {
            let stages = match label {
                GrpcTypeKind::kv_prewrite => &LOCAL_WRITE_STAGES.kv_prewrite,
                GrpcTypeKind::kv_commit => &LOCAL_WRITE_STAGES.kv_commit,
                _ => &LOCAL_WRITE_STAGES.kv_pessimistic_lock,
            };
            let write = details.get_write_detail();
            observe(&stages.latch_wait, write.get_latch_wait_nanos());
            observe(
                &stages.pessimistic_lock_wait,
                write.get_pessimistic_lock_wait_nanos(),
            );
            observe(&stages.scheduler_process, write.get_process_nanos());
            observe(&stages.persist_log, write.get_persist_log_nanos());
            observe(&stages.commit_log, write.get_commit_log_nanos());
            observe(&stages.apply_wait, write.get_apply_batch_wait_nanos());
            observe(&stages.apply_log, write.get_apply_log_nanos());
        }
        _ => {}
    }
}

/// Like `handle_measures_for_batch_commands`, but records the request in
/// `tikv_server_local_msg_duration_seconds` instead of the gRPC histograms, so
/// gRPC metrics only count requests that crossed the network.
fn handle_measures_for_local(measures: &mut MeasuredBatchResponse) {
    use BatchCommandsResponse_Response_oneof_cmd::*;
    let now = Instant::now();
    for (resp, measure) in measures
        .batch_resp
        .mut_responses()
        .iter_mut()
        .zip(mem::take(&mut measures.measures))
    {
        let elapsed = now.saturating_duration_since(measure.begin);
        let secs = elapsed.as_secs_f64();
        match measure.label {
            GrpcTypeKind::kv_get => LOCAL_MSG_HISTOGRAM_STATIC.kv_get.observe(secs),
            GrpcTypeKind::kv_batch_get => LOCAL_MSG_HISTOGRAM_STATIC.kv_batch_get.observe(secs),
            GrpcTypeKind::kv_pessimistic_lock => {
                LOCAL_MSG_HISTOGRAM_STATIC.kv_pessimistic_lock.observe(secs)
            }
            GrpcTypeKind::kv_prewrite => LOCAL_MSG_HISTOGRAM_STATIC.kv_prewrite.observe(secs),
            GrpcTypeKind::kv_commit => LOCAL_MSG_HISTOGRAM_STATIC.kv_commit.observe(secs),
            GrpcTypeKind::coprocessor => LOCAL_MSG_HISTOGRAM_STATIC.coprocessor.observe(secs),
            other => LOCAL_MSG_HISTOGRAM_VEC
                .with_label_values(&[other.get_str()])
                .observe(secs),
        }
        record_request_source_metrics(measure.source, elapsed);
        let exec_details = resp.cmd.as_mut().and_then(|cmd| match cmd {
            Get(resp) => Some(resp.mut_exec_details_v2()),
            Prewrite(resp) => Some(resp.mut_exec_details_v2()),
            Commit(resp) => Some(resp.mut_exec_details_v2()),
            BatchGet(resp) => Some(resp.mut_exec_details_v2()),
            ResolveLock(resp) => Some(resp.mut_exec_details_v2()),
            Coprocessor(resp) => {
                for task in resp.get_batch_responses() {
                    observe_local_request_stages(measure.label, task.get_exec_details_v2());
                }
                Some(resp.mut_exec_details_v2())
            }
            PessimisticLock(resp) => Some(resp.mut_exec_details_v2()),
            CheckTxnStatus(resp) => Some(resp.mut_exec_details_v2()),
            TxnHeartBeat(resp) => Some(resp.mut_exec_details_v2()),
            CheckSecondaryLocks(resp) => Some(resp.mut_exec_details_v2()),
            _ => None,
        });
        if let Some(exec_details) = exec_details {
            observe_local_request_stages(measure.label, exec_details);
            let nanos = elapsed.as_nanos() as u64;
            exec_details
                .mut_time_detail()
                .set_total_rpc_wall_time_ns(nanos);
            exec_details
                .mut_time_detail_v2()
                .set_total_rpc_wall_time_ns(nanos);
        }
    }
}

fn handle_measures_for_batch_commands(measures: &mut MeasuredBatchResponse) {
    use BatchCommandsResponse_Response_oneof_cmd::*;
    let now = Instant::now();
    for (resp, measure) in measures
        .batch_resp
        .mut_responses()
        .iter_mut()
        .zip(mem::take(&mut measures.measures))
    {
        let GrpcRequestDuration {
            label,
            begin,
            source,
            resource_priority,
            resource_group,
            sent,
        } = measure;
        let elapsed = now.saturating_duration_since(begin);
        let wait = now.saturating_duration_since(sent);
        GRPC_MSG_HISTOGRAM_STATIC
            .get(label)
            .get(resource_priority)
            .observe(elapsed.as_secs_f64());
        GRPC_MSG_DURATION_BY_GROUP
            .with_label_values(&[&resource_group])
            .observe(elapsed.as_secs_f64());
        GRPC_BATCH_COMMANDS_WAIT_HISTOGRAM.observe(wait.as_secs_f64());
        record_request_source_metrics(source, elapsed);
        let exec_details = resp.cmd.as_mut().and_then(|cmd| match cmd {
            Get(resp) => Some(resp.mut_exec_details_v2()),
            Prewrite(resp) => Some(resp.mut_exec_details_v2()),
            Commit(resp) => Some(resp.mut_exec_details_v2()),
            BatchGet(resp) => Some(resp.mut_exec_details_v2()),
            ResolveLock(resp) => Some(resp.mut_exec_details_v2()),
            Coprocessor(resp) => Some(resp.mut_exec_details_v2()),
            PessimisticLock(resp) => Some(resp.mut_exec_details_v2()),
            CheckTxnStatus(resp) => Some(resp.mut_exec_details_v2()),
            TxnHeartBeat(resp) => Some(resp.mut_exec_details_v2()),
            CheckSecondaryLocks(resp) => Some(resp.mut_exec_details_v2()),
            _ => None,
        });
        if let Some(exec_details) = exec_details {
            exec_details
                .mut_time_detail()
                .set_total_rpc_wall_time_ns(elapsed.as_nanos() as u64);
            exec_details
                .mut_time_detail_v2()
                .set_total_rpc_wall_time_ns(elapsed.as_nanos() as u64);
            exec_details
                .mut_time_detail_v2()
                .set_kv_grpc_wait_time_ns(wait.as_nanos() as u64);
        }
    }
}

async fn future_handle_empty(
    req: BatchCommandsEmptyRequest,
) -> ServerResult<BatchCommandsEmptyResponse> {
    let mut res = BatchCommandsEmptyResponse::default();
    res.set_test_id(req.get_test_id());
    // `BatchCommandsWaker` processes futures in notify. If delay_time is too small,
    // notify can be called immediately, so the future is polled recursively and
    // lead to deadlock.
    if req.get_delay_time() >= 10 {
        if let Some(deadline) = std::time::Instant::now()
            .checked_add(std::time::Duration::from_millis(req.get_delay_time()))
        {
            let _ = tikv_util::timer::GLOBAL_TIMER_HANDLE
                .delay(deadline)
                .compat()
                .await;
        }
    }
    Ok(res)
}

fn future_get<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: GetRequest,
) -> impl Future<Output = ServerResult<GetResponse>> {
    let tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
        req.get_context(),
        RequestType::KvGet,
        req.get_version(),
    )));
    set_tls_tracker_token(tracker);
    with_tls_tracker(|tracker| {
        tracker.metrics.grpc_req_size = req.compute_size() as u64;
    });
    let start = Instant::now();
    let v = storage.get_entry(
        req.take_context(),
        Key::from_raw(req.get_key()),
        req.get_version().into(),
        req.get_need_commit_ts(),
    );

    async move {
        let v = v.await;
        let duration = start.saturating_elapsed();
        let mut resp = GetResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok((val, stats)) => {
                    let exec_detail_v2 = resp.mut_exec_details_v2();
                    stats
                        .stats
                        .write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                    GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                        tracker.write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                        tracker.merge_time_detail(exec_detail_v2.mut_time_detail_v2());
                        tracker.write_ru_v2(exec_detail_v2.mut_ru_v2());
                    });
                    set_time_detail(exec_detail_v2, duration, &stats.latency_stats);
                    match val {
                        Some(val) => {
                            resp.set_value(val.value);
                            if let Some(commit_ts) = val.commit_ts {
                                resp.set_commit_ts(commit_ts.into_inner());
                            }
                        }
                        None => resp.set_not_found(true),
                    }
                }
                Err(e) => resp.set_error(extract_key_error(&e)),
            }
        }
        GLOBAL_TRACKERS.remove(tracker);
        Ok(resp)
    }
}

fn set_time_detail(
    exec_detail_v2: &mut ExecDetailsV2,
    total_dur: Duration,
    stats: &StageLatencyStats,
) {
    let duration_ns = total_dur.as_nanos() as u64;
    // deprecated. we will remove the `time_detail` field in future version.
    {
        let time_detail = exec_detail_v2.mut_time_detail();
        time_detail.set_kv_read_wall_time_ms(duration_ns / 1_000_000);
        time_detail.set_wait_wall_time_ms(stats.wait_wall_time_ns / 1_000_000);
        time_detail.set_process_wall_time_ms(stats.process_wall_time_ns / 1_000_000);
    }

    let time_detail_v2 = exec_detail_v2.mut_time_detail_v2();
    time_detail_v2.set_kv_read_wall_time_ns(duration_ns);
    time_detail_v2.set_wait_wall_time_ns(stats.wait_wall_time_ns);
    time_detail_v2.set_process_wall_time_ns(stats.process_wall_time_ns);
    // currently, the schedule suspend_wall_time is always 0 for get and
    // batch_get. TODO: once we support aync-io, we may also count the
    // schedule suspend duration here.
}

fn future_scan<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: ScanRequest,
) -> impl Future<Output = ServerResult<ScanResponse>> {
    let tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
        req.get_context(),
        RequestType::KvScan,
        req.get_version(),
    )));
    set_tls_tracker_token(tracker);
    with_tls_tracker(|tracker| {
        tracker.metrics.grpc_req_size = req.compute_size() as u64;
    });
    let end_key = Key::from_raw_maybe_unbounded(req.get_end_key());

    let v = storage.scan(
        req.take_context(),
        Key::from_raw(req.get_start_key()),
        end_key,
        req.get_limit() as usize,
        req.get_sample_step() as usize,
        req.get_version().into(),
        req.get_key_only(),
        req.get_reverse(),
    );

    async move {
        let v = v.await;
        let mut resp = ScanResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok(kv_res) => {
                    resp.set_pairs(map_kv_pairs(kv_res).into());
                }
                Err(e) => {
                    let key_error = extract_key_error(&e);
                    resp.set_error(key_error.clone());
                    // Set key_error in the first kv_pair for backward compatibility.
                    let mut pair = KvPair::default();
                    pair.set_error(key_error);
                    resp.mut_pairs().push(pair);
                }
            }
        }
        GLOBAL_TRACKERS.remove(tracker);
        Ok(resp)
    }
}

fn future_batch_get<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: BatchGetRequest,
) -> impl Future<Output = ServerResult<BatchGetResponse>> {
    let tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
        req.get_context(),
        RequestType::KvBatchGet,
        req.get_version(),
    )));
    set_tls_tracker_token(tracker);
    let start = Instant::now();
    with_tls_tracker(|tracker| {
        tracker.metrics.grpc_req_size = req.compute_size() as u64;
    });
    let keys = req.get_keys().iter().map(|x| Key::from_raw(x)).collect();
    let v = storage.batch_get(
        req.take_context(),
        keys,
        req.get_version().into(),
        req.get_need_commit_ts(),
    );

    async move {
        let v = v.await;
        let duration = start.saturating_elapsed();
        let mut resp = BatchGetResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok((kv_res, stats)) => {
                    let pairs = map_kv_pair_entries(kv_res);
                    let exec_detail_v2 = resp.mut_exec_details_v2();
                    stats
                        .stats
                        .write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                    GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                        tracker.write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                        tracker.merge_time_detail(exec_detail_v2.mut_time_detail_v2());
                        tracker.write_ru_v2(exec_detail_v2.mut_ru_v2());
                    });
                    set_time_detail(exec_detail_v2, duration, &stats.latency_stats);
                    resp.set_pairs(pairs.into());
                }
                Err(e) => {
                    let key_error = extract_key_error(&e);
                    resp.set_error(key_error.clone());
                    // Set key_error in the first kv_pair for backward compatibility.
                    let mut pair = KvPair::default();
                    pair.set_error(key_error);
                    resp.mut_pairs().push(pair);
                }
            }
        }
        GLOBAL_TRACKERS.remove(tracker);
        Ok(resp)
    }
}

fn future_buffer_batch_get<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: BufferBatchGetRequest,
) -> impl Future<Output = ServerResult<BufferBatchGetResponse>> {
    let tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
        req.get_context(),
        RequestType::KvBufferBatchGet,
        req.get_version(),
    )));
    set_tls_tracker_token(tracker);
    with_tls_tracker(|tracker| {
        tracker.metrics.grpc_req_size = req.compute_size() as u64;
    });
    let start = Instant::now();
    let keys = req.get_keys().iter().map(|x| Key::from_raw(x)).collect();
    let v = storage.buffer_batch_get(req.take_context(), keys, req.get_version().into());

    async move {
        let v = v.await;
        let duration = start.saturating_elapsed();
        let mut resp = BufferBatchGetResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok((kv_res, stats)) => {
                    let pairs = map_kv_pairs(kv_res);
                    let exec_detail_v2 = resp.mut_exec_details_v2();
                    {
                        let scan_detail_v2 = exec_detail_v2.mut_scan_detail_v2();
                        stats.stats.write_scan_detail(scan_detail_v2);
                        GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                            tracker.write_scan_detail(scan_detail_v2);
                        });
                    }
                    GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                        tracker.write_ru_v2(exec_detail_v2.mut_ru_v2());
                    });
                    set_time_detail(exec_detail_v2, duration, &stats.latency_stats);
                    resp.set_pairs(pairs.into());
                }
                Err(e) => {
                    let key_error = extract_key_error(&e);
                    resp.set_error(key_error.clone());
                }
            }
        }
        GLOBAL_TRACKERS.remove(tracker);
        Ok(resp)
    }
}

fn future_scan_lock<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: ScanLockRequest,
) -> impl Future<Output = ServerResult<ScanLockResponse>> {
    let tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
        req.get_context(),
        RequestType::KvScanLock,
        req.get_max_version(),
    )));
    set_tls_tracker_token(tracker);
    with_tls_tracker(|tracker| {
        tracker.metrics.grpc_req_size = req.compute_size() as u64;
    });
    let start_key = Key::from_raw_maybe_unbounded(req.get_start_key());
    let end_key = Key::from_raw_maybe_unbounded(req.get_end_key());

    let v = storage.scan_lock(
        req.take_context(),
        req.get_max_version().into(),
        start_key,
        end_key,
        req.get_limit() as usize,
    );

    async move {
        let v = v.await;
        let mut resp = ScanLockResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok(locks) => resp.set_locks(locks.into()),
                Err(e) => resp.set_error(extract_key_error(&e)),
            }
        }
        GLOBAL_TRACKERS.remove(tracker);
        Ok(resp)
    }
}

#[allow(clippy::unused_async)]
async fn future_gc(_: GcRequest) -> ServerResult<GcResponse> {
    Err(Error::Grpc(GrpcError::RpcFailure(RpcStatus::new(
        RpcStatusCode::UNIMPLEMENTED,
    ))))
}

fn future_delete_range<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: DeleteRangeRequest,
) -> impl Future<Output = ServerResult<DeleteRangeResponse>> {
    let (cb, f) = paired_future_callback();
    let res = storage.delete_range(
        req.take_context(),
        Key::from_raw(req.get_start_key()),
        Key::from_raw(req.get_end_key()),
        req.get_notify_only(),
        cb,
    );

    async move {
        let v = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        let mut resp = DeleteRangeResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else if let Err(e) = v {
            resp.set_error(format!("{}", e));
        }
        Ok(resp)
    }
}

// Preparing the flashback for a region will "lock" the region so that
// there is no any read, write or scheduling operation could be proposed before
// the actual flashback operation.
// NOTICE: the caller needs to make sure the version we want to flashback won't
// be between any transactions that have not been fully committed.
pub async fn future_prepare_flashback_to_version<E: Engine, L: LockManager, F: KvFormat>(
    // Keep this param to hint the type of E for the compiler.
    storage: Storage<E, L, F>,
    req: PrepareFlashbackToVersionRequest,
) -> ServerResult<PrepareFlashbackToVersionResponse> {
    let f = storage
        .get_engine()
        .start_flashback(req.get_context(), req.get_start_ts());
    let mut res = f.await.map_err(storage::Error::from);
    if matches!(res, Ok(())) {
        // After the region is put into the flashback state, we need to do a special
        // prewrite to prevent `resolved_ts` from advancing.
        let (cb, f) = paired_future_callback();
        res = storage.sched_txn_command(req.clone().into(), cb);
        if matches!(res, Ok(())) {
            res = f.await.unwrap_or_else(|e| Err(box_err!(e)));
        }
    }
    let mut resp = PrepareFlashbackToVersionResponse::default();
    if let Some(e) = extract_region_error(&res) {
        resp.set_region_error(e);
    } else if let Err(e) = res {
        resp.set_error(format!("{}", e));
    }
    Ok(resp)
}

// Flashback the region to a specific point with the given `version`, please
// make sure the region is "locked" by `PrepareFlashbackToVersion` first,
// otherwise this request will fail.
pub async fn future_flashback_to_version<E: Engine, L: LockManager, F: KvFormat>(
    storage: Storage<E, L, F>,
    req: FlashbackToVersionRequest,
) -> ServerResult<FlashbackToVersionResponse> {
    // Perform the data flashback transaction command. We will check if the region
    // is in the flashback state when proposing the flashback modification.
    let (cb, f) = paired_future_callback();
    let mut res = storage.sched_txn_command(req.clone().into(), cb);
    if matches!(res, Ok(())) {
        res = f.await.unwrap_or_else(|e| Err(box_err!(e)));
    }
    if matches!(res, Ok(())) {
        // Only finish when flashback executed successfully.
        let f = storage.get_engine().end_flashback(req.get_context());
        res = f.await.map_err(storage::Error::from);
    }
    let mut resp = FlashbackToVersionResponse::default();
    if let Some(err) = extract_region_error(&res) {
        resp.set_region_error(err);
    } else if let Err(e) = res {
        resp.set_error(format!("{}", e));
    }
    Ok(resp)
}

fn future_raw_get<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawGetRequest,
) -> impl Future<Output = ServerResult<RawGetResponse>> {
    let v = storage.raw_get(req.take_context(), req.take_cf(), req.take_key());

    async move {
        let v = v.await;
        let mut resp = RawGetResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok(Some(val)) => resp.set_value(val),
                Ok(None) => resp.set_not_found(true),
                Err(e) => resp.set_error(format!("{}", e)),
            }
        }
        Ok(resp)
    }
}

fn future_raw_batch_get<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawBatchGetRequest,
) -> impl Future<Output = ServerResult<RawBatchGetResponse>> {
    let keys = req.take_keys().into();
    let v = storage.raw_batch_get(req.take_context(), req.take_cf(), keys);

    async move {
        let v = v.await;
        let mut resp = RawBatchGetResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            resp.set_pairs(extract_kv_pairs(v).into());
        }
        Ok(resp)
    }
}

fn future_raw_put<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawPutRequest,
) -> impl Future<Output = ServerResult<RawPutResponse>> {
    let (cb, f) = paired_future_callback();
    let for_atomic = req.get_for_cas();
    let res = if for_atomic {
        storage.raw_batch_put_atomic(
            req.take_context(),
            req.take_cf(),
            vec![(req.take_key(), req.take_value())],
            vec![req.get_ttl()],
            cb,
        )
    } else {
        storage.raw_put(
            req.take_context(),
            req.take_cf(),
            req.take_key(),
            req.take_value(),
            req.get_ttl(),
            cb,
        )
    };

    async move {
        let v = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        let mut resp = RawPutResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else if let Err(e) = v {
            resp.set_error(format!("{}", e));
        }
        Ok(resp)
    }
}

fn future_raw_batch_put<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawBatchPutRequest,
) -> impl Future<Output = ServerResult<RawBatchPutResponse>> {
    let cf = req.take_cf();
    let pairs_len = req.get_pairs().len();
    // The TTL for each key in seconds.
    //
    // In some TiKV of old versions, only one TTL can be provided and the TTL will
    // be applied to all keys in the request. For compatibility reasons, if the
    // length of `ttls` is exactly one, then the TTL will be applied to all keys.
    // Otherwise, the length mismatch between `ttls` and `pairs` will return an
    // error.
    let ttls = if req.get_ttls().is_empty() {
        vec![0; pairs_len]
    } else if req.get_ttls().len() == 1 {
        vec![req.get_ttls()[0]; pairs_len]
    } else {
        req.take_ttls()
    };
    let pairs = req
        .take_pairs()
        .into_iter()
        .map(|mut x| (x.take_key(), x.take_value()))
        .collect();

    let (cb, f) = paired_future_callback();
    let for_atomic = req.get_for_cas();
    let res = if for_atomic {
        storage.raw_batch_put_atomic(req.take_context(), cf, pairs, ttls, cb)
    } else {
        storage.raw_batch_put(req.take_context(), cf, pairs, ttls, cb)
    };

    async move {
        let v = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        let mut resp = RawBatchPutResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else if let Err(e) = v {
            resp.set_error(format!("{}", e));
        }
        Ok(resp)
    }
}

fn future_raw_delete<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawDeleteRequest,
) -> impl Future<Output = ServerResult<RawDeleteResponse>> {
    let (cb, f) = paired_future_callback();
    let for_atomic = req.get_for_cas();
    let res = if for_atomic {
        storage.raw_batch_delete_atomic(req.take_context(), req.take_cf(), vec![req.take_key()], cb)
    } else {
        storage.raw_delete(req.take_context(), req.take_cf(), req.take_key(), cb)
    };

    async move {
        let v = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        let mut resp = RawDeleteResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else if let Err(e) = v {
            resp.set_error(format!("{}", e));
        }
        Ok(resp)
    }
}

fn future_raw_batch_delete<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawBatchDeleteRequest,
) -> impl Future<Output = ServerResult<RawBatchDeleteResponse>> {
    let cf = req.take_cf();
    let keys = req.take_keys().into();
    let (cb, f) = paired_future_callback();
    let for_atomic = req.get_for_cas();
    let res = if for_atomic {
        storage.raw_batch_delete_atomic(req.take_context(), cf, keys, cb)
    } else {
        storage.raw_batch_delete(req.take_context(), cf, keys, cb)
    };

    async move {
        let v = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        let mut resp = RawBatchDeleteResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else if let Err(e) = v {
            resp.set_error(format!("{}", e));
        }
        Ok(resp)
    }
}

fn future_raw_scan<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawScanRequest,
) -> impl Future<Output = ServerResult<RawScanResponse>> {
    let end_key = if req.get_end_key().is_empty() {
        None
    } else {
        Some(req.take_end_key())
    };
    let v = storage.raw_scan(
        req.take_context(),
        req.take_cf(),
        req.take_start_key(),
        end_key,
        req.get_limit() as usize,
        req.get_key_only(),
        req.get_reverse(),
    );

    async move {
        let v = v.await;
        let mut resp = RawScanResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            resp.set_kvs(extract_kv_pairs(v).into());
        }
        Ok(resp)
    }
}

fn future_raw_batch_scan<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawBatchScanRequest,
) -> impl Future<Output = ServerResult<RawBatchScanResponse>> {
    let v = storage.raw_batch_scan(
        req.take_context(),
        req.take_cf(),
        req.take_ranges().into(),
        req.get_each_limit() as usize,
        req.get_key_only(),
        req.get_reverse(),
    );

    async move {
        let v = v.await;
        let mut resp = RawBatchScanResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            resp.set_kvs(extract_kv_pairs(v).into());
        }
        Ok(resp)
    }
}

fn future_raw_delete_range<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawDeleteRangeRequest,
) -> impl Future<Output = ServerResult<RawDeleteRangeResponse>> {
    let (cb, f) = paired_future_callback();
    let res = storage.raw_delete_range(
        req.take_context(),
        req.take_cf(),
        req.take_start_key(),
        req.take_end_key(),
        cb,
    );

    async move {
        let v = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        let mut resp = RawDeleteRangeResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else if let Err(e) = v {
            resp.set_error(format!("{}", e));
        }
        Ok(resp)
    }
}

fn future_raw_get_key_ttl<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawGetKeyTtlRequest,
) -> impl Future<Output = ServerResult<RawGetKeyTtlResponse>> {
    let v = storage.raw_get_key_ttl(req.take_context(), req.take_cf(), req.take_key());

    async move {
        let v = v.await;
        let mut resp = RawGetKeyTtlResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok(Some(ttl)) => resp.set_ttl(ttl),
                Ok(None) => resp.set_not_found(true),
                Err(e) => resp.set_error(format!("{}", e)),
            }
        }
        Ok(resp)
    }
}

fn future_raw_compare_and_swap<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawCasRequest,
) -> impl Future<Output = ServerResult<RawCasResponse>> {
    let (cb, f) = paired_future_callback();
    let previous_value = if req.get_previous_not_exist() {
        None
    } else {
        Some(req.take_previous_value())
    };

    let res = storage.raw_compare_and_swap_atomic(
        req.take_context(),
        req.take_cf(),
        req.take_key(),
        previous_value,
        req.take_value(),
        req.get_ttl(),
        cb,
        req.get_delete(),
    );
    async move {
        let v = match res {
            Ok(()) => f.await?,
            Err(e) => Err(e),
        };
        let mut resp = RawCasResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok((val, succeed)) => {
                    if let Some(val) = val {
                        resp.set_previous_value(val);
                    } else {
                        resp.set_previous_not_exist(true);
                    }
                    resp.set_succeed(succeed);
                }
                Err(e) => resp.set_error(format!("{}", e)),
            }
        }
        Ok(resp)
    }
}

fn future_raw_checksum<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: RawChecksumRequest,
) -> impl Future<Output = ServerResult<RawChecksumResponse>> {
    let f = storage.raw_checksum(
        req.take_context(),
        req.get_algorithm(),
        req.take_ranges().into(),
    );
    async move {
        let v = f.await;
        let mut resp = RawChecksumResponse::default();
        if let Some(err) = extract_region_error(&v) {
            resp.set_region_error(err);
        } else {
            match v {
                Ok((checksum, kvs, bytes)) => {
                    resp.set_checksum(checksum);
                    resp.set_total_kvs(kvs);
                    resp.set_total_bytes(bytes);
                }
                Err(e) => resp.set_error(format!("{}", e)),
            }
        }
        Ok(resp)
    }
}

fn future_copr<E: Engine>(
    copr: &Endpoint<E>,
    peer: Option<String>,
    req: Request,
) -> impl Future<Output = ServerResult<MemoryTraceGuard<Response>>> {
    let ret = copr.parse_and_handle_unary_request(req, peer);
    async move { Ok(ret.await) }
}

fn future_raw_coprocessor<E: Engine, L: LockManager, F: KvFormat>(
    copr_v2: &coprocessor_v2::Endpoint,
    storage: &Storage<E, L, F>,
    req: RawCoprocessorRequest,
) -> impl Future<Output = ServerResult<RawCoprocessorResponse>> {
    let ret = copr_v2.handle_request(storage, req);
    async move { Ok(ret.await) }
}

fn future_broadcast_txn_status<E: Engine, L: LockManager, F: KvFormat>(
    storage: &Storage<E, L, F>,
    mut req: BroadcastTxnStatusRequest,
) -> impl Future<Output = ServerResult<BroadcastTxnStatusResponse>> {
    let (cb, f) = paired_future_callback();
    let res = storage.update_txn_status_cache(
        req.take_context(),
        req.take_txn_status().into_iter().collect(),
        cb,
    );

    async move {
        let _ = match res {
            Err(e) => Err(e),
            Ok(_) => f.await?,
        };
        Ok(BroadcastTxnStatusResponse::default())
    }
}

macro_rules! txn_command_future {
    ($fn_name: ident, $req_ty: ident, $resp_ty: ident, ($req: ident) {$($prelude: stmt)*}; ($v: ident, $resp: ident, $tracker: ident) $else_branch: block) => {
        txn_command_future!(inner $fn_name, $req_ty, $resp_ty, ($req) {$($prelude)*}; ($v, $resp, $tracker) {
            $else_branch
            GLOBAL_TRACKERS.with_tracker($tracker, |tracker| {
                tracker.write_scan_detail($resp.mut_exec_details_v2().mut_scan_detail_v2());
                tracker.write_write_detail($resp.mut_exec_details_v2().mut_write_detail());
                tracker.merge_time_detail($resp.mut_exec_details_v2().mut_time_detail_v2());
                tracker.write_ru_v2($resp.mut_exec_details_v2().mut_ru_v2());
            });
        });
    };

    ($fn_name: ident, $req_ty: ident, $resp_ty: ident, ($v: ident, $resp: ident, $tracker: ident) $else_branch: block ) => {
        txn_command_future!(inner $fn_name, $req_ty, $resp_ty, (req) {}; ($v, $resp, $tracker) {
            $else_branch
            GLOBAL_TRACKERS.with_tracker($tracker, |tracker| {
                tracker.write_scan_detail($resp.mut_exec_details_v2().mut_scan_detail_v2());
                tracker.write_write_detail($resp.mut_exec_details_v2().mut_write_detail());
                tracker.merge_time_detail($resp.mut_exec_details_v2().mut_time_detail_v2());
                tracker.write_ru_v2($resp.mut_exec_details_v2().mut_ru_v2());
            });
        });
    };

    ($fn_name: ident, $req_ty: ident, $resp_ty: ident, ($v: ident, $resp: ident) $else_branch: block ) => {
        txn_command_future!(inner $fn_name, $req_ty, $resp_ty, (req) {}; ($v, $resp, tracker) { $else_branch });
    };

    (inner $fn_name: ident, $req_ty: ident, $resp_ty: ident, ($req: ident) {$($prelude: stmt)*}; ($v: ident, $resp: ident, $tracker: ident) $else_branch: block) => {
        fn $fn_name<E: Engine, L: LockManager, F: KvFormat>(
            storage: &Storage<E, L, F>,
            $req: $req_ty,
        ) -> impl Future<Output = ServerResult<$resp_ty>> {
            $($prelude)*
            let grpc_req_size = $req.compute_size() as u64;
            let cmd: crate::storage::txn::commands::TypedCommand<_> = $req.into();
            let $tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
                cmd.cmd.ctx(),
                cmd.cmd.request_type(),
                cmd.cmd.ts().into_inner(),
            )));
            set_tls_tracker_token($tracker);
            with_tls_tracker(|tracker| {
                tracker.metrics.grpc_req_size = grpc_req_size;
            });
            let (cb, f) = paired_future_callback();
            let res = storage.sched_txn_command(cmd, cb);

            async move {
                defer!{{
                    GLOBAL_TRACKERS.remove($tracker);
                }};
                let $v = match res {
                    Err(e) => Err(e),
                    Ok(_) => f.await?,
                };
                let mut $resp = $resp_ty::default();
                if let Some(err) = extract_region_error(&$v) {
                    $resp.set_region_error(err);
                } else {
                    $else_branch
                }
                Ok($resp)
            }
        }
    };
}

txn_command_future!(future_prewrite, PrewriteRequest, PrewriteResponse, (v, resp, tracker) {
    if let Ok(v) = &v {
        resp.set_min_commit_ts(v.min_commit_ts.into_inner());
        resp.set_one_pc_commit_ts(v.one_pc_commit_ts.into_inner());
    }
    resp.set_errors(extract_key_errors(v.map(|v| v.locks)).into());
});
txn_command_future!(future_acquire_pessimistic_lock, PessimisticLockRequest, PessimisticLockResponse,
    (req) {
        let mode = req.get_wake_up_mode()
    };
    (v, resp, tracker) {{
        match v {
            Ok(Ok(res)) => {
                match mode {
                    PessimisticLockWakeUpMode::WakeUpModeForceLock => {
                        let (res, error) = res.into_pb();
                        resp.set_results(res.into());
                        if let Some(e) = error {
                            if let Some(region_error) = extract_region_error_from_error(&e.0) {
                                resp.set_region_error(region_error);
                            } else {
                                resp.set_errors(vec![extract_key_error(&e.0)].into());
                            }
                        }
                    }
                    PessimisticLockWakeUpMode::WakeUpModeNormal => {
                        let (values, not_founds) = res.into_legacy_values_and_not_founds();
                        resp.set_values(values.into());
                        resp.set_not_founds(not_founds);
                    }
                }
            },
            Err(e) | Ok(Err(e)) => {
                resp.set_errors(vec![extract_key_error(&e)].into())
            },
        }
    }}
);
txn_command_future!(future_pessimistic_rollback, PessimisticRollbackRequest, PessimisticRollbackResponse, (v, resp, tracker) {
    resp.set_errors(extract_key_errors(v).into())
});
txn_command_future!(future_batch_rollback, BatchRollbackRequest, BatchRollbackResponse, (v, resp, tracker) {
    if let Err(e) = v {
        resp.set_error(extract_key_error(&e));
    };
});
txn_command_future!(future_resolve_lock, ResolveLockRequest, ResolveLockResponse, (v, resp, tracker) {
    if let Err(e) = v {
        resp.set_error(extract_key_error(&e));
    }
});
txn_command_future!(future_commit, CommitRequest, CommitResponse, (v, resp, tracker) {
    match v {
        Ok(TxnStatus::Committed { commit_ts }) => {
            resp.set_commit_version(commit_ts.into_inner());
        },
        Ok(_) => unreachable!(),
        Err(e) => resp.set_error(extract_key_error(&e)),
    }
});
txn_command_future!(future_cleanup, CleanupRequest, CleanupResponse, (v, resp) {
    if let Err(e) = v {
        if let Some(ts) = extract_committed(&e) {
            resp.set_commit_version(ts.into_inner());
        } else {
            resp.set_error(extract_key_error(&e));
        }
    }
});
txn_command_future!(future_txn_heart_beat, TxnHeartBeatRequest, TxnHeartBeatResponse, (v, resp, tracker) {
    match v {
        Ok(txn_status) => {
            if let TxnStatus::Uncommitted { lock, .. } = txn_status {
                resp.set_lock_ttl(lock.ttl);
            } else {
                unreachable!();
            }
        }
        Err(e) => resp.set_error(extract_key_error(&e)),
    }
});
txn_command_future!(future_check_txn_status, CheckTxnStatusRequest, CheckTxnStatusResponse,
    (v, resp, tracker) {
        match v {
            Ok(txn_status) => match txn_status {
                TxnStatus::RolledBack => resp.set_action(Action::NoAction),
                TxnStatus::TtlExpire => resp.set_action(Action::TtlExpireRollback),
                TxnStatus::LockNotExist => resp.set_action(Action::LockNotExistRollback),
                TxnStatus::Committed { commit_ts } => {
                    resp.set_commit_version(commit_ts.into_inner())
                }
                TxnStatus::Uncommitted { lock, min_commit_ts_pushed } => {
                    if min_commit_ts_pushed {
                        resp.set_action(Action::MinCommitTsPushed);
                    }
                    resp.set_lock_ttl(lock.ttl);
                    let primary = lock.primary.clone();
                    resp.set_lock_info(lock.into_lock_info(primary));
                }
                TxnStatus::PessimisticRollBack => resp.set_action(Action::TtlExpirePessimisticRollback),
                TxnStatus::LockNotExistDoNothing => resp.set_action(Action::LockNotExistDoNothing),
            },
            Err(e) => resp.set_error(extract_key_error(&e)),
        }
});
txn_command_future!(future_check_secondary_locks, CheckSecondaryLocksRequest, CheckSecondaryLocksResponse, (status, resp, tracker) {
    match status {
        Ok(SecondaryLocksStatus::Locked(locks)) => {
            resp.set_locks(locks.into());
        },
        Ok(SecondaryLocksStatus::Committed(ts)) => {
            resp.set_commit_ts(ts.into_inner());
        },
        Ok(SecondaryLocksStatus::RolledBack) => {},
        Err(e) => resp.set_error(extract_key_error(&e)),
    }
});
txn_command_future!(future_mvcc_get_by_key, MvccGetByKeyRequest, MvccGetByKeyResponse, (v, resp) {
    match v {
        Ok(mvcc) => resp.set_info(mvcc.into_proto()),
        Err(e) => resp.set_error(format!("{}", e)),
    }
});
txn_command_future!(future_mvcc_get_by_start_ts, MvccGetByStartTsRequest, MvccGetByStartTsResponse, (v, resp) {
    match v {
        Ok(Some((k, vv))) => {
            resp.set_key(k.into_raw().unwrap());
            resp.set_info(vv.into_proto());
        }
        Ok(None) => {
            resp.set_info(Default::default());
        }
        Err(e) => resp.set_error(format!("{}", e)),
    }
});
txn_command_future!(future_flush, FlushRequest, FlushResponse, (v, resp) {
    resp.set_errors(extract_key_errors(v).into());
});

pub mod batch_commands_response {
    pub type Response = kvproto::tikvpb::BatchCommandsResponseResponse;

    pub mod response {
        pub type Cmd = kvproto::tikvpb::BatchCommandsResponse_Response_oneof_cmd;
    }
}

pub mod batch_commands_request {
    pub type Request = kvproto::tikvpb::BatchCommandsRequestRequest;

    pub mod request {
        pub type Cmd = kvproto::tikvpb::BatchCommandsRequest_Request_oneof_cmd;
    }
}

/// To measure execute time for a given request.
#[derive(Debug)]
pub struct GrpcRequestDuration {
    pub begin: Instant,
    pub label: GrpcTypeKind,
    pub source: String,
    pub resource_priority: ResourcePriority,
    /// Already bounded to a configured group, so it is safe to use directly as
    /// a metric label.
    pub resource_group: String,
    pub sent: Instant,
}

impl GrpcRequestDuration {
    pub fn new(
        begin: Instant,
        label: GrpcTypeKind,
        source: String,
        resource_priority: ResourcePriority,
        resource_group: String,
    ) -> Self {
        GrpcRequestDuration {
            begin,
            label,
            source,
            resource_priority,
            resource_group,
            sent: Instant::now(),
        }
    }
}

/// A single response, will be collected into `MeasuredBatchResponse`.
#[derive(Debug)]
pub struct MeasuredSingleResponse {
    pub id: u64,
    pub resp: MemoryTraceGuard<batch_commands_response::Response>,
    pub measure: GrpcRequestDuration,
    pub server_err: Option<Error>,
}
impl MeasuredSingleResponse {
    pub fn new<T>(id: u64, resp: T, measure: GrpcRequestDuration, server_err: Option<Error>) -> Self
    where
        MemoryTraceGuard<batch_commands_response::Response>: From<T>,
    {
        let resp = resp.into();
        MeasuredSingleResponse {
            id,
            resp,
            measure,
            server_err,
        }
    }
}

/// A batch response.
pub struct MeasuredBatchResponse {
    pub batch_resp: BatchCommandsResponse,
    pub measures: Vec<GrpcRequestDuration>,
    pub server_err: Option<Error>,
}
impl Default for MeasuredBatchResponse {
    fn default() -> Self {
        MeasuredBatchResponse {
            batch_resp: Default::default(),
            measures: Vec::with_capacity(GRPC_MSG_MAX_BATCH_SIZE),
            server_err: None,
        }
    }
}

fn collect_batch_resp(v: &mut MeasuredBatchResponse, mut e: MeasuredSingleResponse) {
    v.batch_resp.mut_request_ids().push(e.id);
    v.batch_resp.mut_responses().push(e.resp.consume());
    v.measures.push(e.measure);
    if let Some(server_err) = e.server_err.take() {
        v.server_err = Some(server_err);
    }
}

fn needs_reject_raft_append(reject_messages_on_memory_ratio: f64) -> bool {
    fail_point!("needs_reject_raft_append", |_| true);
    if reject_messages_on_memory_ratio < f64::EPSILON {
        return false;
    }

    let mut usage = 0;
    if memory_usage_reaches_high_water(&mut usage) {
        let raft_msg_usage = (MEMTRACE_RAFT_ENTRIES.sum() + MEMTRACE_RAFT_MESSAGES.sum()) as u64;
        let cached_entries = get_memory_usage_entry_cache();
        let applying_entries = MEMTRACE_APPLYS.sum() as u64;
        if (raft_msg_usage + cached_entries + applying_entries) as f64
            > usage as f64 * reject_messages_on_memory_ratio
        {
            // FIXME: this doesn't output to logfile.
            debug!("need reject log append on memory limit";
                "raft_messages" => raft_msg_usage,
                "cached_entries" => cached_entries,
                "applying_entries" => applying_entries,
                "current_usage" => usage,
                "reject_ratio" => reject_messages_on_memory_ratio);
            return true;
        }
    }
    false
}

struct HealthFeedbackAttacher {
    store_id: u64,
    health_controller: HealthController,
    last_feedback_time: Option<Instant>,
    seq: Arc<AtomicU64>,
    feedback_interval: Option<Duration>,
    resource_manager: Option<Arc<ResourceGroupManager>>,
}

impl HealthFeedbackAttacher {
    fn new(
        store_id: u64,
        health_controller: HealthController,
        seq: Arc<AtomicU64>,
        feedback_interval: Option<Duration>,
        resource_manager: Option<Arc<ResourceGroupManager>>,
    ) -> Self {
        Self {
            store_id,
            health_controller,
            last_feedback_time: None,
            seq,
            feedback_interval,
            resource_manager,
        }
    }

    fn attach_if_needed(&mut self, resp: &mut BatchCommandsResponse) {
        let mut requested_feedback = None;

        for r in resp.responses.iter_mut().flat_map(|r| &mut r.cmd) {
            if let BatchCommandsResponse_Response_oneof_cmd::GetHealthFeedback(r) = r {
                if requested_feedback.is_none() {
                    requested_feedback = Some(self.gen_health_feedback_pb());
                }
                r.set_health_feedback(requested_feedback.clone().unwrap());
            }
        }

        // If there's any explicit request for health feedback information, attach it
        // to the BatchCommandsResponse no matter how it's configured.
        if let Some(feedback) = requested_feedback {
            self.attach_with(resp, Instant::now_coarse(), feedback);
            return;
        }

        let feedback_interval = match self.feedback_interval {
            Some(i) => i,
            None => return,
        };

        let now = Instant::now_coarse();

        if let Some(last_feedback_time) = self.last_feedback_time {
            if now - last_feedback_time < feedback_interval {
                return;
            }
        }

        self.attach(resp, now);
    }

    fn attach(&mut self, resp: &mut BatchCommandsResponse, now: Instant) {
        self.attach_with(resp, now, self.gen_health_feedback_pb())
    }

    fn attach_with(
        &mut self,
        resp: &mut BatchCommandsResponse,
        now: Instant,
        health_feedback_pb: HealthFeedback,
    ) {
        self.last_feedback_time = Some(now);
        resp.set_health_feedback(health_feedback_pb);
    }

    fn gen_health_feedback_pb(&self) -> HealthFeedback {
        let mut feedback = HealthFeedback::default();
        feedback.set_store_id(self.store_id);
        feedback.set_feedback_seq_no(self.seq.fetch_add(1, Ordering::Relaxed));
        feedback.set_slow_score(self.health_controller.get_raftstore_slow_score() as i32);
        // TODO: set network slow score?
        // Deliberately left unset without a resource manager rather than set
        // empty: the client is allowed to clear what it knows about this store
        // on an empty list, so "nobody is noisy" and "this store does not
        // report noisy groups" must not look alike.
        if let Some(resource_manager) = &self.resource_manager {
            let mut noisy_groups = NoisyGroups::default();
            noisy_groups.set_names(resource_manager.noisy_group_names().into());
            feedback.set_noisy_groups(noisy_groups);
        }
        feedback
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use futures::{channel::oneshot, executor::block_on};
    use tikv_util::sys::thread::StdThreadBuildWrapper;

    use super::*;

    #[test]
    fn test_local_request_stages() {
        let mut details = ExecDetailsV2::default();
        let write = details.mut_write_detail();
        write.set_latch_wait_nanos(250_000);
        write.set_pessimistic_lock_wait_nanos(30_000_000_000);
        write.set_process_nanos(50_000);
        write.set_persist_log_nanos(100_000);
        write.set_commit_log_nanos(200_000);
        write.set_apply_batch_wait_nanos(400_000);
        write.set_apply_log_nanos(800_000);

        let stages = &LOCAL_WRITE_STAGES.kv_pessimistic_lock;
        let expected = [
            (&stages.latch_wait, 250_000),
            (&stages.pessimistic_lock_wait, 30_000_000_000),
            (&stages.scheduler_process, 50_000),
            (&stages.persist_log, 100_000),
            (&stages.commit_log, 200_000),
            (&stages.apply_wait, 400_000),
            (&stages.apply_log, 800_000),
        ];
        let before = expected.map(|(hist, _)| (hist.get_sample_count(), hist.get_sample_sum()));
        observe_local_request_stages(GrpcTypeKind::kv_pessimistic_lock, &details);
        observe_local_request_stages(GrpcTypeKind::kv_pessimistic_lock, &ExecDetailsV2::default());
        for ((hist, nanos), (count, sum)) in expected.into_iter().zip(before) {
            assert_eq!(hist.get_sample_count(), count + 1);
            assert!((hist.get_sample_sum() - sum - nanos_to_secs(nanos)).abs() < 1e-9);
        }
    }

    #[test]
    fn test_local_coprocessor_includes_store_batch_tasks() {
        let stages = &LOCAL_READ_STAGES.coprocessor;
        let before = stages.read_process.get_sample_count();
        let before_sum = stages.read_process.get_sample_sum();
        let mut resp = batch_commands_response::Response::default();
        let cop = resp.mut_coprocessor();
        cop.mut_exec_details_v2()
            .mut_time_detail_v2()
            .set_process_wall_time_ns(10_000);
        let mut child = kvproto::coprocessor::StoreBatchTaskResponse::default();
        child
            .mut_exec_details_v2()
            .mut_time_detail_v2()
            .set_process_wall_time_ns(500_000);
        cop.mut_batch_responses().push(child);
        let mut batch = MeasuredBatchResponse::default();
        batch.batch_resp.mut_responses().push(resp);
        batch.measures.push(GrpcRequestDuration::new(
            Instant::now(),
            GrpcTypeKind::coprocessor,
            String::new(),
            ResourcePriority::unknown,
            DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
        ));
        handle_measures_for_local(&mut batch);
        assert_eq!(stages.read_process.get_sample_count(), before + 2);
        assert!((stages.read_process.get_sample_sum() - before_sum - 0.00051).abs() < 1e-9);
    }

    #[test]
    fn test_submillisecond_read_execution_details() {
        let stats = StageLatencyStats::from_durations(
            Duration::from_micros(100),
            Duration::from_micros(150),
            Duration::from_micros(250),
            Duration::from_micros(350),
        );
        let mut details = ExecDetailsV2::default();
        set_time_detail(&mut details, Duration::from_micros(600), &stats);
        assert_eq!(stats.schedule_wait_time_ns, 100_000);
        assert_eq!(stats.snapshot_wait_time_ns, 150_000);
        assert_eq!(
            details.get_time_detail_v2().get_wait_wall_time_ns(),
            250_000
        );
        assert_eq!(
            details.get_time_detail_v2().get_process_wall_time_ns(),
            350_000
        );
    }

    #[test]
    fn test_kv_get_sets_ru_v2_processed_keys() {
        let storage = crate::storage::TestStorageBuilderApiV1::new(
            crate::storage::lock_manager::MockLockManager::new(),
        )
        .build()
        .unwrap();
        let mut req = GetRequest::default();
        req.set_context(Context::default());
        req.set_key(b"ruv2_get".to_vec());
        req.set_version(10);
        let resp = block_on(future_get(&storage, req)).unwrap();
        assert_eq!(
            resp.get_exec_details_v2()
                .get_ru_v2()
                .get_storage_processed_keys_get(),
            1
        );
    }

    #[test]
    fn test_kv_batch_get_sets_ru_v2_processed_keys() {
        let storage = crate::storage::TestStorageBuilderApiV1::new(
            crate::storage::lock_manager::MockLockManager::new(),
        )
        .build()
        .unwrap();
        let mut req = BatchGetRequest::default();
        req.set_context(Context::default());
        req.set_version(10);
        req.mut_keys().push(b"ruv2_batch_get_1".to_vec());
        req.mut_keys().push(b"ruv2_batch_get_2".to_vec());
        let resp = block_on(future_batch_get(&storage, req)).unwrap();
        assert_eq!(
            resp.get_exec_details_v2()
                .get_ru_v2()
                .get_storage_processed_keys_batch_get(),
            2
        );
    }

    #[test]
    fn test_prewrite_sets_ru_v2_write_bytes() {
        let storage = crate::storage::TestStorageBuilderApiV1::new(
            crate::storage::lock_manager::MockLockManager::new(),
        )
        .build()
        .unwrap();
        let mut req = PrewriteRequest::default();
        req.set_context(Context::default());
        req.set_start_version(10);
        req.set_primary_lock(b"ruv2_prewrite".to_vec());
        req.set_lock_ttl(3000);
        let mut mutation = Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(b"ruv2_prewrite".to_vec());
        mutation.set_value(b"v".to_vec());
        req.mut_mutations().push(mutation);
        let resp = block_on(future_prewrite(&storage, req)).unwrap();
        assert!(
            resp.get_exec_details_v2()
                .get_ru_v2()
                .get_raftstore_store_write_trigger_wb_bytes()
                > 0
        );
    }

    #[test]
    fn test_poll_future_notify_with_slow_source() {
        let (tx, rx) = oneshot::channel::<usize>();
        let (signal_tx, signal_rx) = oneshot::channel();

        thread::Builder::new()
            .name("source".to_owned())
            .spawn_wrapper(move || {
                block_on(signal_rx).unwrap();
                tx.send(100).unwrap();
            })
            .unwrap();

        let (tx1, rx1) = oneshot::channel::<usize>();
        let task = async move {
            let i = rx.await.unwrap();
            assert_eq!(thread::current().name(), Some("source"));
            tx1.send(i + 100).unwrap();
        };
        poll_future_notify(task);
        signal_tx.send(()).unwrap();
        assert_eq!(block_on(rx1).unwrap(), 200);
    }

    #[test]
    fn test_poll_future_notify_with_slow_poller() {
        let (tx, rx) = oneshot::channel::<usize>();
        let (signal_tx, signal_rx) = oneshot::channel();
        thread::Builder::new()
            .name("source".to_owned())
            .spawn_wrapper(move || {
                tx.send(100).unwrap();
                signal_tx.send(()).unwrap();
            })
            .unwrap();

        let (tx1, rx1) = oneshot::channel::<usize>();
        block_on(signal_rx).unwrap();
        let task = async move {
            let i = rx.await.unwrap();
            assert_ne!(thread::current().name(), Some("source"));
            tx1.send(i + 100).unwrap();
        };
        poll_future_notify(task);
        assert_eq!(block_on(rx1).unwrap(), 200);
    }

    #[test]
    fn test_health_feedback_attacher_reports_noisy_groups() {
        let health_controller = HealthController::new();
        let seq = Arc::new(AtomicU64::new(1));
        let resource_manager = Arc::new(ResourceGroupManager::default());

        let mut a = HealthFeedbackAttacher::new(
            1,
            health_controller,
            seq,
            Some(Duration::from_secs(1)),
            Some(resource_manager),
        );
        let mut resp = BatchCommandsResponse::default();
        a.attach_if_needed(&mut resp);

        // A store that reports noisy groups and currently blames nobody must
        // say so positively, so that a client can clear what it knows. That is
        // a present-but-empty message, not an absent one.
        assert!(resp.get_health_feedback().has_noisy_groups());
        assert!(
            resp.get_health_feedback()
                .get_noisy_groups()
                .get_names()
                .is_empty()
        );
    }

    #[test]
    fn test_health_feedback_attacher() {
        let health_controller = HealthController::new();
        let test_reporter = health_controller::reporters::TestReporter::new(&health_controller);
        let seq = Arc::new(AtomicU64::new(1));

        let mut a =
            HealthFeedbackAttacher::new(1, health_controller.clone(), seq.clone(), None, None);
        let mut resp = BatchCommandsResponse::default();
        a.attach_if_needed(&mut resp);
        assert!(!resp.has_health_feedback());

        let mut a = HealthFeedbackAttacher::new(
            1,
            health_controller,
            seq,
            Some(Duration::from_secs(1)),
            None,
        );
        resp = BatchCommandsResponse::default();
        a.attach_if_needed(&mut resp);
        assert!(resp.has_health_feedback());
        assert_eq!(resp.get_health_feedback().get_store_id(), 1);
        assert_eq!(resp.get_health_feedback().get_feedback_seq_no(), 1);
        assert_eq!(resp.get_health_feedback().get_slow_score(), 1);
        // No resource manager, so the field stays absent rather than empty.
        assert!(!resp.get_health_feedback().has_noisy_groups());

        // Skips attaching feedback because last attaching was just done.
        test_reporter.set_raftstore_slow_score(50.);
        resp = BatchCommandsResponse::default();
        a.attach_if_needed(&mut resp);
        assert!(!resp.has_health_feedback());

        // Simulate elapsing enough time by changing the recorded last update time.
        *a.last_feedback_time.as_mut().unwrap() -= Duration::from_millis(1001);
        a.attach_if_needed(&mut resp);
        assert!(resp.has_health_feedback());
        assert_eq!(resp.get_health_feedback().get_store_id(), 1);
        // seq_no increased.
        assert_eq!(resp.get_health_feedback().get_feedback_seq_no(), 2);
        assert_eq!(resp.get_health_feedback().get_slow_score(), 50);

        // Do not skip if feedback info is explicitly requested, i.e.
        // `GetHealthFeedback` request is received from the client.
        let resp_with_get_health_feedback = || {
            let mut resp = BatchCommandsResponse::default();
            let mut resp_item = BatchCommandsResponseResponse::default();
            resp_item.cmd = Some(BatchCommandsResponse_Response_oneof_cmd::GetHealthFeedback(
                GetHealthFeedbackResponse::default(),
            ));
            resp.responses.push(resp_item);
            resp.request_ids.push(1);
            resp
        };
        resp = resp_with_get_health_feedback();
        a.attach_if_needed(&mut resp);
        assert!(resp.has_health_feedback());
        assert_eq!(resp.get_health_feedback().get_store_id(), 1);
        assert_eq!(resp.get_health_feedback().get_feedback_seq_no(), 3);
        assert_eq!(resp.get_health_feedback().get_slow_score(), 50);
        // And the `GetHealthFeedbackResponse` will also be filled with the feedback
        // info.
        fn get_feedback_in_response(resp: &BatchCommandsResponseResponse) -> &HealthFeedback {
            match resp.cmd {
                Some(BatchCommandsResponse_Response_oneof_cmd::GetHealthFeedback(ref f)) => {
                    assert!(!f.has_region_error());
                    f.get_health_feedback()
                }
                _ => panic!("unexpected response body: {:?}", resp),
            }
        }
        assert_eq!(
            get_feedback_in_response(&resp.get_responses()[0]),
            resp.get_health_feedback()
        );

        // If requested, it attaches the feedback info even `feedback_interval` is not
        // given, which means never attaching.
        a.feedback_interval = None;
        a.last_feedback_time = None;
        resp = BatchCommandsResponse::default();
        a.attach_if_needed(&mut resp);
        assert!(!resp.has_health_feedback());
        resp = resp_with_get_health_feedback();
        a.attach_if_needed(&mut resp);
        assert!(resp.has_health_feedback());
        assert_eq!(resp.get_health_feedback().get_store_id(), 1);
        assert_eq!(resp.get_health_feedback().get_feedback_seq_no(), 4);
        assert_eq!(resp.get_health_feedback().get_slow_score(), 50);
        assert_eq!(
            get_feedback_in_response(&resp.get_responses()[0]),
            resp.get_health_feedback()
        );

        // It also works when there are multiple `GetHealthFeedbackResponse` in the
        // batch, and each single `GetHealthFeedback` call gets the same result.
        test_reporter.set_raftstore_slow_score(80.);
        resp = resp_with_get_health_feedback();
        resp.responses.push(resp.responses[0].clone());
        resp.request_ids.push(2);
        a.attach_if_needed(&mut resp);
        assert!(resp.has_health_feedback());
        assert_eq!(resp.get_health_feedback().get_store_id(), 1);
        assert_eq!(resp.get_health_feedback().get_feedback_seq_no(), 5);
        assert_eq!(resp.get_health_feedback().get_slow_score(), 80);
        for i in 0..2 {
            assert_eq!(
                get_feedback_in_response(&resp.get_responses()[i]),
                resp.get_health_feedback(),
                "{}-th response in BatchCommandsResponse mismatches",
                i
            );
        }
    }
}
