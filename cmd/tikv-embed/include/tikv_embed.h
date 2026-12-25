// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
//
// C ABI of the embedded TiKV / CSE static library (cmd/tikv-embed).
#ifndef TIKV_EMBED_H
#define TIKV_EMBED_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define TIKV_EMBED_ABI_VERSION 5
#define TIKV_EMBED_API_VERSION 1

#define TIKV_EMBED_ENGINE_UNKNOWN 0
#define TIKV_EMBED_ENGINE_CLASSIC_TIKV 1
#define TIKV_EMBED_ENGINE_CSE 2

#define TIKV_EMBED_CAP_FAST_SYNC_READ (1ULL << 0)
#define TIKV_EMBED_CAP_FAST_COP_SYNC (1ULL << 1)
#define TIKV_EMBED_CAP_DIRECT_GET (1ULL << 2)
#define TIKV_EMBED_CAP_DIRECT_1PC_PREWRITE (1ULL << 3)
#define TIKV_EMBED_CAP_HEALTH_FEEDBACK (1ULL << 4)
#define TIKV_EMBED_CAP_COP_MAX_KEYS_READ (1ULL << 5)
#define TIKV_EMBED_CAP_PREWRITE_PHASE_CODES (1ULL << 6)

// Returns the compiled C ABI version (TIKV_EMBED_ABI_VERSION). Callers must
// assert this matches their expected version before registering callbacks or
// issuing FFI calls.
uint32_t tikv_embed_abi_version(void);

#define TIKV_EMBED_OK 0
#define TIKV_EMBED_UNAVAILABLE 1
#define TIKV_EMBED_BAD_REQUEST 2
#define TIKV_EMBED_ERROR 3
#define TIKV_EMBED_TIMEOUT 4
#define TIKV_EMBED_EXITED 5
#define TIKV_EMBED_ALREADY_STARTED 6
#define TIKV_EMBED_PENDING 7
#define TIKV_EMBED_WOULD_BLOCK 8
#define TIKV_EMBED_WRITE_CONFLICT 9
#define TIKV_EMBED_PREWRITE_OK 10
#define TIKV_EMBED_PRE_SUBMIT_ERROR 11
#define TIKV_EMBED_UNDETERMINED 12
#define TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING 13

#define TIKV_EMBED_PESS_RES_EMPTY 0
#define TIKV_EMBED_PESS_RES_VALUE 1
#define TIKV_EMBED_PESS_RES_EXISTENCE 2
#define TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT 3

// Static identity, ABI layout sizes, and capability bitmask of the linked
// engine static library. String pointers have static storage duration and are
// NUL-terminated; callers must NOT pass them to tikv_embed_free.
typedef struct {
  uint32_t abi_version;
  uint32_t api_version;
  uint32_t engine_kind;
  uint32_t info_size;
  uint32_t ctx_size;
  uint32_t sync_meta_size;
  uint64_t capabilities;
  const char *engine_name;
  const char *engine_git_hash;
} tikv_embed_engine_info_t;

// Populates *out with static compile-time identity, ABI layout sizes, and
// supported capability flags of the linked engine library. Safe to call before
// tikv_embed_start. Returns TIKV_EMBED_OK, or TIKV_EMBED_BAD_REQUEST if out is
// NULL.
int32_t tikv_embed_engine_info(tikv_embed_engine_info_t *out);

// Starts the embedded TiKV store on a background thread. argv uses tikv-server
// flags without the program name, e.g. {"--config=tikv.toml", "--addr=...", ...}.
int32_t tikv_embed_start(const char *const *argv, int32_t argc);

// Waits until the local store serves requests.
int32_t tikv_embed_wait_ready(uint64_t timeout_ms);

// Returns the local store ID, or 0 before it is known.
uint64_t tikv_embed_store_id(void);

// Flat scalar request context for zero-protobuf synchronous Get / BatchGet /
// PessimisticLock / Coprocessor / Prewrite. Contains only scalar fields so
// callers passing &ctx across cgo never embed Go pointers inside a C struct.
//
// Invariants:
// - resolved_locks_len must be <= 4 (larger values return TIKV_EMBED_WOULD_BLOCK).
// - api_version supports APIVersion V1 (0) and V2 (2); when has_keyspace_id != 0,
//   keyspace_id sets kvrpcpb.Context.keyspace_id.
// - Context fields not represented here (such as committed_locks, stale_read,
//   replica_read, trace_id, txn_source, disk_full_opt, or is_retry_request)
//   must fall back to tikv_embed_submit when set.
// - out_buf must not alias any input buffer.
typedef struct {
  uint64_t region_id;
  uint64_t epoch_conf_ver;
  uint64_t epoch_version;
  uint64_t peer_id;
  uint64_t peer_store_id;
  int32_t peer_role;
  uint64_t term;
  uint64_t cluster_id;
  uint64_t max_execution_duration_ms;
  uint64_t override_priority;
  uint64_t buckets_version;
  uint64_t task_id;
  uint64_t resolved_locks[4];
  double penalty_total_cpu_time_ms;
  double penalty_write_bytes;
  int32_t priority;
  int32_t isolation_level;
  int32_t api_version;
  int32_t request_origin;
  uint32_t busy_threshold_ms;
  uint32_t keyspace_id;
  uint8_t not_fill_cache;
  uint8_t sync_log;
  uint8_t record_time_stat;
  uint8_t record_scan_stat;
  uint8_t resolved_locks_len;
  uint8_t has_keyspace_id;
} tikv_embed_ctx_t;

// Flat response metadata returned by zero-protobuf synchronous C ABI calls
// on TIKV_EMBED_OK.
//
// For tikv_embed_cop_sync: when has_cop_range != 0, the output buffer holds
// [resp.data][range.start (cop_range_start_len bytes)][range.end (cop_range_end_len bytes)].
typedef struct {
  uint64_t total_rpc_wall_time_ns;
  uint64_t process_wall_time_ns;
  uint64_t wait_wall_time_ns;
  uint64_t kv_read_wall_time_ns;
  uint64_t get_snapshot_nanos;
  uint64_t total_versions;
  uint64_t processed_versions;
  uint64_t processed_versions_size;
  uint64_t commit_ts;
  uint64_t locked_with_conflict_ts;
  uint64_t cache_last_version;
  uint64_t latest_buckets_version;
  uint32_t cop_range_start_len;
  uint32_t cop_range_end_len;
  uint8_t not_found;
  uint8_t key_result_type;
  uint8_t key_existence;
  uint8_t is_cache_hit;
  uint8_t can_be_cached;
  uint8_t has_cop_range;
} tikv_embed_sync_meta_t;

// Borrowed-buffer completion callback of tikv_embed_submit and
// tikv_embed_prewrite_submit for asynchronous completions. resp is borrowed for
// the duration of the callback and freed by tikv-embed once the callback
// returns; the callee must copy any bytes it needs and must NOT call
// tikv_embed_free on resp.
//
// The callback runs on a tikv-embed thread, or synchronously on the submitting
// thread when the request completes on its first poll, so it may fire before
// tikv_embed_submit / tikv_embed_prewrite_submit returns TIKV_EMBED_PENDING.
// The caller must be ready to receive the completion for token before it
// submits, and the callback must not block.
typedef void (*tikv_embed_done_fn)(uint64_t token, int32_t code,
                                   const uint8_t *resp, size_t resp_len);

// Installs the borrowed-buffer completion callback. Only the first non-NULL
// call has an effect.
void tikv_embed_set_done_v2(tikv_embed_done_fn done);

// Zero-protobuf synchronous point Get on the calling thread. On happy-path
// completion, writes raw value bytes (if found) into out_buf[..out_cap] or
// *heap_out, fills *meta_out, and returns TIKV_EMBED_OK. On any lock, region
// error, or lease miss, returns TIKV_EMBED_WOULD_BLOCK so the caller falls
// back to tikv_embed_submit.
int32_t tikv_embed_get_sync(const tikv_embed_ctx_t *ctx,
                            const uint8_t *request_source,
                            size_t request_source_len,
                            const uint8_t *resource_group_name,
                            size_t resource_group_name_len, const uint8_t *key,
                            size_t key_len, uint64_t version,
                            uint8_t need_commit_ts, uint8_t *out_buf,
                            size_t out_cap, size_t *out_len,
                            uint8_t **heap_out,
                            tikv_embed_sync_meta_t *meta_out);

// Zero-protobuf synchronous BatchGet on the calling thread.
// keys_buf encodes key_count packed entries of [u32 LE key_len][key bytes].
// On happy-path completion, writes [u32 LE pair_count] followed by pair_count
// entries of [u32 LE key_len][u32 LE val_len][u64 LE commit_ts][key][val].
int32_t tikv_embed_batch_get_sync(const tikv_embed_ctx_t *ctx,
                                  const uint8_t *request_source,
                                  size_t request_source_len,
                                  const uint8_t *resource_group_name,
                                  size_t resource_group_name_len,
                                  const uint8_t *keys_buf, size_t keys_len,
                                  size_t key_count, uint64_t version,
                                  uint8_t need_commit_ts, uint8_t *out_buf,
                                  size_t out_cap, size_t *out_len,
                                  uint8_t **heap_out,
                                  tikv_embed_sync_meta_t *meta_out);

// Zero-protobuf synchronous single-key exclusive PessimisticLock on the
// calling thread.
int32_t tikv_embed_pessimistic_lock_sync(
    const tikv_embed_ctx_t *ctx, const uint8_t *request_source,
    size_t request_source_len, const uint8_t *resource_group_name,
    size_t resource_group_name_len, const uint8_t *key, size_t key_len,
    uint8_t should_not_exist, const uint8_t *primary, size_t primary_len,
    uint64_t start_version, uint64_t lock_ttl, uint64_t for_update_ts,
    int64_t wait_timeout, uint64_t min_commit_ts, int32_t wake_up_mode,
    uint8_t is_first_lock, uint8_t return_values, uint8_t check_existence,
    uint8_t lock_only_if_exists, uint8_t *out_buf, size_t out_cap,
    size_t *out_len, uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

// Zero-protobuf synchronous multi-key exclusive PessimisticLock on the calling
// thread.
int32_t tikv_embed_pessimistic_lock_batch_sync(
    const tikv_embed_ctx_t *ctx, const uint8_t *request_source,
    size_t request_source_len, const uint8_t *resource_group_name,
    size_t resource_group_name_len, const uint8_t *keys_buf, size_t keys_len,
    size_t key_count, const uint8_t *primary, size_t primary_len,
    uint64_t start_version, uint64_t lock_ttl, uint64_t for_update_ts,
    int64_t wait_timeout, uint64_t min_commit_ts, int32_t wake_up_mode,
    uint8_t is_first_lock, uint8_t return_values, uint8_t check_existence,
    uint8_t lock_only_if_exists, uint8_t *out_buf, size_t out_cap,
    size_t *out_len, uint8_t **heap_out, tikv_embed_sync_meta_t *meta_out);

// Zero-outer-protobuf synchronous unary DAG Coprocessor (including paged
// requests) on the calling thread.
// ranges_buf encodes range_count packed entries of
// [u32 LE start_len][u32 LE end_len][start bytes][end bytes].
int32_t tikv_embed_cop_sync(
    const tikv_embed_ctx_t *ctx, const uint8_t *request_source,
    size_t request_source_len, const uint8_t *resource_group_name,
    size_t resource_group_name_len, int64_t tp, const uint8_t *data,
    size_t data_len, const uint8_t *ranges_buf, size_t ranges_len,
    size_t range_count, uint64_t start_ts, uint8_t is_cache_enabled,
    uint64_t cache_if_match_version, uint64_t paging_size,
    uint64_t max_keys_read, uint64_t paging_size_bytes, uint8_t *out_buf,
    size_t out_cap, size_t *out_len, uint8_t **heap_out,
    tikv_embed_sync_meta_t *meta_out);

// Non-blocking zero-protobuf optimistic 1PC Prewrite. Performs latch acquire,
// snapshot, MVCC processing, and Raft proposal submission on the calling
// thread, then returns TIKV_EMBED_PENDING and delivers Raft commit/apply
// completion asynchronously via tikv_embed_set_done_v2 (with
// TIKV_EMBED_PREWRITE_OK, TIKV_EMBED_WOULD_BLOCK, TIKV_EMBED_UNDETERMINED, or
// TIKV_EMBED_ERROR). Immediate outcomes (TIKV_EMBED_WRITE_CONFLICT,
// TIKV_EMBED_WOULD_BLOCK, TIKV_EMBED_UNAVAILABLE, TIKV_EMBED_BAD_REQUEST,
// TIKV_EMBED_PRE_SUBMIT_ERROR, TIKV_EMBED_UNDETERMINED, TIKV_EMBED_ERROR, or
// TIKV_EMBED_OK) do NOT invoke the callback;
// TIKV_EMBED_UNDETERMINED_CALLBACK_PENDING indicates the commit outcome is
// undetermined and an async callback for token may still arrive later.
int32_t tikv_embed_prewrite_submit(
    uint64_t token, const tikv_embed_ctx_t *ctx,
    const uint8_t *request_source, size_t request_source_len,
    const uint8_t *resource_group_name, size_t resource_group_name_len,
    const uint8_t *mutations_buf, size_t mutations_len, size_t mutation_count,
    const uint8_t *primary, size_t primary_len, uint64_t start_version,
    uint64_t lock_ttl, uint64_t txn_size, uint64_t min_commit_ts,
    uint64_t max_commit_ts, uint64_t expected_prev_commit_ts,
    int32_t assertion_level, uint8_t skip_constraint_check, uint8_t *out_buf,
    size_t out_cap, size_t *out_len, uint8_t **heap_out,
    tikv_embed_sync_meta_t *meta_out);

// Asynchronously dispatches an encoded tikvpb.BatchCommandsRequest.Request to
// the local store. Returns TIKV_EMBED_PENDING when accepted (completion will be
// delivered exactly once via tikv_embed_set_done_v2 with token), or
// TIKV_EMBED_UNAVAILABLE / TIKV_EMBED_BAD_REQUEST / TIKV_EMBED_ERROR when
// rejected before execution (no callback).
int32_t tikv_embed_submit(const uint8_t *req, size_t req_len, uint64_t token);

// Writes the local store's health feedback (an encoded kvrpcpb.HealthFeedback,
// release with tikv_embed_free) and the interval to ask again. Returns
// TIKV_EMBED_UNAVAILABLE if the store is not ready or feedback is disabled.
int32_t tikv_embed_health_feedback(uint8_t **out, size_t *out_len,
                                   uint64_t *interval_ms);

// Releases a heap buffer allocated by tikv_embed_*_sync (*heap_out) or
// tikv_embed_health_feedback (*out).
void tikv_embed_free(uint8_t *ptr, size_t len);

// Stops the embedded TiKV store and waits up to timeout_ms for it to exit.
int32_t tikv_embed_stop(bool graceful, uint64_t timeout_ms);

#ifdef __cplusplus
}
#endif

#endif // TIKV_EMBED_H
