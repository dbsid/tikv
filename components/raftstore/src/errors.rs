// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error as StdError, io, net, result};

use crossbeam::channel::TrySendError;
use error_code::{self, ErrorCode, ErrorCodeExt};
use kvproto::{errorpb, metapb, raft_serverpb};
use protobuf::ProtobufError;
use thiserror::Error;
use tikv_util::{
    codec,
    deadline::{DeadlineError, set_deadline_exceeded_busy_error},
};

use super::{coprocessor::Error as CopError, store::SnapError};

pub const RAFTSTORE_IS_BUSY: &str = "raftstore is busy";

/// Describes why a message is discarded.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum DiscardReason {
    /// Channel is disconnected, message can't be delivered.
    Disconnected,
    /// Message is dropped due to some filter rules, usually in tests.
    Filtered,
    /// Channel is paused. Maybe target store is not in allowlist.
    Paused,
    /// Channel runs out of capacity, message can't be delivered.
    Full,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("{0} peer in merging mode, can't do proposal")]
    ProposalInMergingMode(u64),

    #[error("read index not ready, reason {}, region {}", .reason, .region_id)]
    ReadIndexNotReady {
        reason: &'static str,
        region_id: u64,
    },

    #[error("raft entry is too large, region {}, entry size {}", .region_id, .entry_size)]
    RaftEntryTooLarge { region_id: u64, entry_size: u64 },

    #[error("to store id {}, mine {}", .to_store_id, .my_store_id)]
    StoreNotMatch { to_store_id: u64, my_store_id: u64 },

    #[error("region {0} not found")]
    RegionNotFound(u64),

    #[error("region {0} not initialized yet")]
    RegionNotInitialized(u64),

    #[error("peer is not leader for region {0}, leader may {1:?}")]
    NotLeader(u64, Option<metapb::Peer>),

    /// raft-rs rejected the proposal before appending it, so the entry can
    /// never commit. Clients receive it as `NotLeader`.
    #[error("peer is not leader for region {0}, raft: proposal dropped")]
    ProposalDropped(u64),

    /// raft-rs rejected the proposal before appending it because uncommitted
    /// log size reached `max_uncommitted_size` on an active leader. Clients
    /// receive it as `ServerIsBusy` so they back off without invalidating the
    /// leader cache.
    #[error("region {0} uncommitted raft log size limit exceeded, raft: proposal dropped")]
    ProposalDroppedUncommittedSize(u64),

    #[error("store ids {0:?}, errmsg {1}")]
    DiskFull(Vec<u64>, String),

    #[error("region {0} is in the recovery progress")]
    RecoveryInProgress(u64),

    #[error("region {0} is in the flashback progress with start_ts {1}")]
    FlashbackInProgress(u64, u64),

    #[error("region {0} not prepared the flashback")]
    FlashbackNotPrepared(u64),

    #[error(
        "key {} is not in region key range [{}, {}) for region {}",
        log_wrappers::Value::key(.0),
        log_wrappers::Value::key(.1.get_start_key()),
        log_wrappers::Value::key(.1.get_end_key()),
        .1.get_id()
    )]
    KeyNotInRegion(Vec<u8>, metapb::Region),

    #[error("peer {} is not ready, safe_ts {}, region {}", .peer_id, .safe_ts, .region_id)]
    DataIsNotReady {
        region_id: u64,
        peer_id: u64,
        safe_ts: u64,
    },

    #[error("{0:?}")]
    Other(#[from] Box<dyn StdError + Sync + Send>),

    // Following is for From other errors.
    #[error("Io {0}")]
    Io(#[from] io::Error),

    #[error("Engine {0:?}")]
    Engine(#[from] engine_traits::Error),

    #[error("Protobuf {0}")]
    Protobuf(#[from] ProtobufError),

    #[error("Codec {0}")]
    Codec(#[from] codec::Error),

    #[error("AddrParse {0}")]
    AddrParse(#[from] net::AddrParseError),

    #[error("Pd {0}")]
    Pd(#[from] pd_client::Error),

    #[error("Raft {0}")]
    Raft(#[from] raft::Error),

    #[error("Timeout {0}")]
    Timeout(String),

    #[error("EpochNotMatch {0}")]
    EpochNotMatch(String, Vec<metapb::Region>),

    #[error("stale command")]
    StaleCommand,

    #[error("Coprocessor {0}")]
    Coprocessor(#[from] CopError),

    #[error("Discard due to {0:?}")]
    Transport(DiscardReason),

    #[error("Snapshot {0}")]
    Snapshot(#[from] SnapError),

    #[error("SstImporter {0}")]
    SstImporter(#[from] sst_importer::Error),

    #[error("Encryption {0}")]
    Encryption(#[from] encryption::Error),

    #[error("Deadline is exceeded")]
    DeadlineExceeded,

    #[error("Prepare merge is pending due to unapplied proposals")]
    PendingPrepareMerge,

    #[error("Region not exist but not tombstone, region: {}, local_state: {:?}", .region_id, .local_state)]
    RegionNotRegistered {
        region_id: u64,
        local_state: raft_serverpb::RegionLocalState,
    },

    #[error("peer is a witness of region {0}")]
    IsWitness(u64),

    #[error("mismatch peer id {} != {}", .request_peer_id, .store_peer_id)]
    MismatchPeerId {
        request_peer_id: u64,
        store_peer_id: u64,
    },
}

pub type Result<T> = result::Result<T, Error>;

impl Error {
    /// Maps an error returned by `RawNode::propose` or
    /// `RawNode::propose_conf_change` to a raftstore error.
    ///
    /// raft-rs returns `ProposalDropped` only before it appends the entry: a
    /// leader transfer is in progress, the uncommitted-size limit is reached,
    /// there is no leader, or this peer is no longer a member. The entry can
    /// never commit. When `uncommitted_size_exceeded` is true (active leader
    /// with no transfer in progress and still in its configuration), map it to
    /// `Error::ProposalDroppedUncommittedSize` (`ServerIsBusy`) so clients back
    /// off without invalidating their leader cache; otherwise map it to
    /// `Error::ProposalDropped` (`NotLeader`). Every other raft error is
    /// returned unchanged.
    pub fn from_raft_propose_with_uncommitted_size(
        region_id: u64,
        err: raft::Error,
        uncommitted_size_exceeded: bool,
    ) -> Error {
        match err {
            raft::Error::ProposalDropped if uncommitted_size_exceeded => {
                Error::ProposalDroppedUncommittedSize(region_id)
            }
            raft::Error::ProposalDropped => Error::ProposalDropped(region_id),
            err => Error::Raft(err),
        }
    }

    /// Maps an error returned by `RawNode::propose` assuming the drop is not
    /// uncommitted-size backpressure.
    pub fn from_raft_propose(region_id: u64, err: raft::Error) -> Error {
        Self::from_raft_propose_with_uncommitted_size(region_id, err, false)
    }
}

impl From<Error> for errorpb::Error {
    fn from(err: Error) -> errorpb::Error {
        let mut errorpb = errorpb::Error::default();
        errorpb.set_message(format!("{}", err));

        match err {
            Error::RegionNotFound(region_id) => {
                errorpb.mut_region_not_found().set_region_id(region_id);
            }
            Error::NotLeader(region_id, leader) => {
                if let Some(leader) = leader {
                    errorpb.mut_not_leader().set_leader(leader);
                }
                errorpb.mut_not_leader().set_region_id(region_id);
            }
            Error::ProposalDropped(region_id) => {
                errorpb.mut_not_leader().set_region_id(region_id);
            }
            Error::ProposalDroppedUncommittedSize(_) => {
                let mut server_is_busy_err = errorpb::ServerIsBusy::default();
                server_is_busy_err.set_reason(RAFTSTORE_IS_BUSY.to_owned());
                errorpb.set_server_is_busy(server_is_busy_err);
            }
            Error::DiskFull(store_id, reason) => {
                errorpb.mut_disk_full().set_store_id(store_id);
                errorpb.mut_disk_full().set_reason(reason)
            }
            Error::RaftEntryTooLarge {
                region_id,
                entry_size,
            } => {
                errorpb.mut_raft_entry_too_large().set_region_id(region_id);
                errorpb
                    .mut_raft_entry_too_large()
                    .set_entry_size(entry_size);
            }
            Error::StoreNotMatch {
                to_store_id,
                my_store_id,
            } => {
                errorpb
                    .mut_store_not_match()
                    .set_request_store_id(to_store_id);
                errorpb
                    .mut_store_not_match()
                    .set_actual_store_id(my_store_id);
            }
            Error::KeyNotInRegion(key, region) => {
                errorpb.mut_key_not_in_region().set_key(key);
                errorpb
                    .mut_key_not_in_region()
                    .set_region_id(region.get_id());
                errorpb
                    .mut_key_not_in_region()
                    .set_start_key(region.get_start_key().to_vec());
                errorpb
                    .mut_key_not_in_region()
                    .set_end_key(region.get_end_key().to_vec());
            }
            Error::EpochNotMatch(_, new_regions) => {
                let mut e = errorpb::EpochNotMatch::default();
                e.set_current_regions(new_regions.into());
                errorpb.set_epoch_not_match(e);
            }
            Error::StaleCommand => {
                errorpb.set_stale_command(errorpb::StaleCommand::default());
            }
            Error::ReadIndexNotReady { reason, region_id } => {
                errorpb
                    .mut_read_index_not_ready()
                    .set_reason(reason.to_string());
                errorpb.mut_read_index_not_ready().set_region_id(region_id);
            }
            Error::ProposalInMergingMode(region_id) => {
                errorpb
                    .mut_proposal_in_merging_mode()
                    .set_region_id(region_id);
            }
            Error::Transport(DiscardReason::Full) => {
                let mut server_is_busy_err = errorpb::ServerIsBusy::default();
                server_is_busy_err.set_reason(RAFTSTORE_IS_BUSY.to_owned());
                errorpb.set_server_is_busy(server_is_busy_err);
            }
            Error::Engine(engine_traits::Error::NotInRange {
                key,
                region_id,
                start,
                end,
            }) => {
                errorpb.mut_key_not_in_region().set_key(key);
                errorpb.mut_key_not_in_region().set_region_id(region_id);
                errorpb
                    .mut_key_not_in_region()
                    .set_start_key(start.to_vec());
                errorpb.mut_key_not_in_region().set_end_key(end.to_vec());
            }
            Error::DataIsNotReady {
                region_id,
                peer_id,
                safe_ts,
            } => {
                let mut e = errorpb::DataIsNotReady::default();
                e.set_region_id(region_id);
                e.set_peer_id(peer_id);
                e.set_safe_ts(safe_ts);
                errorpb.set_data_is_not_ready(e);
            }
            Error::RegionNotInitialized(region_id) => {
                let mut e = errorpb::RegionNotInitialized::default();
                e.set_region_id(region_id);
                errorpb.set_region_not_initialized(e);
            }
            Error::RecoveryInProgress(region_id) => {
                let mut e = errorpb::RecoveryInProgress::default();
                e.set_region_id(region_id);
                errorpb.set_recovery_in_progress(e);
            }
            Error::FlashbackInProgress(region_id, flashback_start_ts) => {
                let mut e = errorpb::FlashbackInProgress::default();
                e.set_region_id(region_id);
                e.set_flashback_start_ts(flashback_start_ts);
                errorpb.set_flashback_in_progress(e);
            }
            Error::FlashbackNotPrepared(region_id) => {
                let mut e = errorpb::FlashbackNotPrepared::default();
                e.set_region_id(region_id);
                errorpb.set_flashback_not_prepared(e);
            }
            Error::IsWitness(region_id) => {
                let mut e = errorpb::IsWitness::default();
                e.set_region_id(region_id);
                errorpb.set_is_witness(e);
            }
            Error::MismatchPeerId {
                request_peer_id,
                store_peer_id,
            } => {
                let mut e = errorpb::MismatchPeerId::default();
                e.set_request_peer_id(request_peer_id);
                e.set_store_peer_id(store_peer_id);
                errorpb.set_mismatch_peer_id(e);
            }
            Error::DeadlineExceeded => {
                set_deadline_exceeded_busy_error(&mut errorpb);
            }
            Error::Coprocessor(CopError::RequireDelay {
                after,
                reason: hint,
            }) => {
                let mut e = errorpb::ServerIsBusy::new();
                e.set_backoff_ms(after.as_millis() as _);
                e.set_reason(hint);
                errorpb.set_server_is_busy(e);
            }
            _ => {}
        };

        errorpb
    }
}

impl<T> From<TrySendError<T>> for Error {
    #[inline]
    fn from(e: TrySendError<T>) -> Error {
        match e {
            TrySendError::Full(_) => Error::Transport(DiscardReason::Full),
            TrySendError::Disconnected(_) => Error::Transport(DiscardReason::Disconnected),
        }
    }
}

impl From<DeadlineError> for Error {
    fn from(_: DeadlineError) -> Self {
        Error::DeadlineExceeded
    }
}

impl ErrorCodeExt for Error {
    fn error_code(&self) -> ErrorCode {
        match self {
            Error::ProposalInMergingMode(_) => error_code::raftstore::PROPOSAL_IN_MERGING_MODE,
            Error::ReadIndexNotReady { .. } => error_code::raftstore::READ_INDEX_NOT_READY,
            Error::RaftEntryTooLarge { .. } => error_code::raftstore::ENTRY_TOO_LARGE,
            Error::StoreNotMatch { .. } => error_code::raftstore::STORE_NOT_MATCH,
            Error::RegionNotFound(_) => error_code::raftstore::REGION_NOT_FOUND,
            Error::NotLeader(..) => error_code::raftstore::NOT_LEADER,
            Error::ProposalDropped(_) | Error::ProposalDroppedUncommittedSize(_) => {
                error_code::raft::PROPOSAL_DROPPED
            }
            Error::DiskFull(..) => error_code::raftstore::DISK_FULL,
            Error::RecoveryInProgress(..) => error_code::raftstore::RECOVERY_IN_PROGRESS,
            Error::FlashbackInProgress(..) => error_code::raftstore::FLASHBACK_IN_PROGRESS,
            Error::FlashbackNotPrepared(..) => error_code::raftstore::FLASHBACK_NOT_PREPARED,
            Error::StaleCommand => error_code::raftstore::STALE_COMMAND,
            Error::RegionNotInitialized(_) => error_code::raftstore::REGION_NOT_INITIALIZED,
            Error::KeyNotInRegion(..) => error_code::raftstore::KEY_NOT_IN_REGION,
            Error::Io(_) => error_code::raftstore::IO,
            Error::Engine(e) => e.error_code(),
            Error::Protobuf(_) => error_code::raftstore::PROTOBUF,
            Error::Codec(e) => e.error_code(),
            Error::AddrParse(_) => error_code::raftstore::ADDR_PARSE,
            Error::Pd(e) => e.error_code(),
            Error::Raft(e) => e.error_code(),
            Error::Timeout(_) => error_code::raftstore::TIMEOUT,
            Error::EpochNotMatch(..) => error_code::raftstore::EPOCH_NOT_MATCH,
            Error::Coprocessor(e) => e.error_code(),
            Error::Transport(_) => error_code::raftstore::TRANSPORT,
            Error::Snapshot(e) => e.error_code(),
            Error::SstImporter(e) => e.error_code(),
            Error::Encryption(e) => e.error_code(),
            Error::DataIsNotReady { .. } => error_code::raftstore::DATA_IS_NOT_READY,
            Error::DeadlineExceeded => error_code::raftstore::DEADLINE_EXCEEDED,
            Error::PendingPrepareMerge => error_code::raftstore::PENDING_PREPARE_MERGE,
            Error::IsWitness(..) => error_code::raftstore::IS_WITNESS,
            Error::MismatchPeerId { .. } => error_code::raftstore::MISMATCH_PEER_ID,

            Error::Other(_) | Error::RegionNotRegistered { .. } => error_code::raftstore::UNKNOWN,
        }
    }
}

#[cfg(test)]
mod tests {
    use kvproto::errorpb;

    use crate::Error;

    #[test]
    fn test_deadline_exceeded_error() {
        let err: errorpb::Error = Error::DeadlineExceeded.into();
        assert_eq!(
            err.get_server_is_busy().reason,
            "deadline is exceeded".to_string()
        );
        assert_eq!(err.get_message(), "Deadline is exceeded");
    }

    #[test]
    fn test_raft_propose_error_mapping() {
        use error_code::ErrorCodeExt;

        let err = Error::from_raft_propose(7, raft::Error::ProposalDropped);
        assert!(matches!(err, Error::ProposalDropped(7)), "{:?}", err);
        assert_eq!(err.error_code(), error_code::raft::PROPOSAL_DROPPED);
        let pb: errorpb::Error = err.into();
        assert!(pb.has_not_leader(), "{:?}", pb);
        assert_eq!(pb.get_not_leader().get_region_id(), 7);
        assert!(!pb.get_not_leader().has_leader());
        assert!(
            pb.get_message().contains("raft: proposal dropped"),
            "{:?}",
            pb
        );

        let busy_err =
            Error::from_raft_propose_with_uncommitted_size(7, raft::Error::ProposalDropped, true);
        assert!(
            matches!(busy_err, Error::ProposalDroppedUncommittedSize(7)),
            "{:?}",
            busy_err
        );
        assert_eq!(busy_err.error_code(), error_code::raft::PROPOSAL_DROPPED);
        let busy_pb: errorpb::Error = busy_err.into();
        assert!(busy_pb.has_server_is_busy(), "{:?}", busy_pb);
        assert!(!busy_pb.has_not_leader(), "{:?}", busy_pb);
        assert_eq!(
            busy_pb.get_server_is_busy().get_reason(),
            super::RAFTSTORE_IS_BUSY
        );
        assert!(
            busy_pb.get_message().contains("raft: proposal dropped"),
            "{:?}",
            busy_pb
        );

        assert!(matches!(
            Error::from_raft_propose(7, raft::Error::StepLocalMsg),
            Error::Raft(raft::Error::StepLocalMsg)
        ));
    }
}
