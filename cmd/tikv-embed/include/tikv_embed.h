// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
//
// C ABI of the embedded TiKV library (cmd/tikv-embed).
#ifndef TIKV_EMBED_H
#define TIKV_EMBED_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define TIKV_EMBED_ABI_VERSION 3

// Returns the compiled C ABI version (TIKV_EMBED_ABI_VERSION). Callers should
// assert this matches their headers before registering callbacks or issuing
// synchronous FFI calls.
uint32_t tikv_embed_abi_version(void);

#define TIKV_EMBED_OK 0
#define TIKV_EMBED_UNAVAILABLE 1
#define TIKV_EMBED_BAD_REQUEST 2
#define TIKV_EMBED_ERROR 3
#define TIKV_EMBED_TIMEOUT 4
#define TIKV_EMBED_EXITED 5
#define TIKV_EMBED_ALREADY_STARTED 6

// Starts TiKV on a background thread. argv uses tikv-server flags without the
// program name, e.g. {"--config=tikv.toml", "--addr=127.0.0.1:20160", ...}.
int32_t tikv_embed_start(const char *const *argv, int32_t argc);

// Waits until the local store serves requests.
int32_t tikv_embed_wait_ready(uint64_t timeout_ms);

// Returns the local store ID, or 0 before it is known.
uint64_t tikv_embed_store_id(void);

#define TIKV_EMBED_PENDING 7
#define TIKV_EMBED_WOULD_BLOCK 8
#define TIKV_EMBED_WRITE_CONFLICT 9
#define TIKV_EMBED_PREWRITE_OK 10

#define TIKV_EMBED_PESS_RES_EMPTY 0
#define TIKV_EMBED_PESS_RES_VALUE 1
#define TIKV_EMBED_PESS_RES_EXISTENCE 2
#define TIKV_EMBED_PESS_RES_LOCKED_WITH_CONFLICT 3

// Flat scalar request context for zero-protobuf synchronous Get / BatchGet /
// PessimisticLock / Coprocessor / Prewrite. Contains only scalar fields so
// callers passing &ctx across cgo never embed Go pointers inside a C struct.
//
// Invariants:
// - resolved_locks_len must be <= 4 (larger values return TIKV_EMBED_WOULD_BLOCK).
// - Context fields not represented here (such as committed_locks, stale_read,
//   replica_read, resource_group_tag, trace_id, source_stmt, txn_source,
//   disk_full_opt, or is_retry_request) are not supported on the zero-protobuf
//   fast path; callers must fall back to tikv_embed_submit when any of them
//   are set.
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
  uint8_t not_fill_cache;
  uint8_t sync_log;
  uint8_t record_time_stat;
  uint8_t record_scan_stat;
  uint8_t resolved_locks_len;
} tikv_embed_ctx_t;

// Flat response metadata returned by zero-protobuf synchronous C ABI calls
// on TIKV_EMBED_OK.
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
  uint8_t not_found;
  uint8_t key_result_type;
  uint8_t key_existence;
  uint8_t is_cache_hit;
  uint8_t can_be_cached;
} tikv_embed_sync_meta_t;

// Completion callback of tikv_embed_submit for requests that did not finish
// within the synchronous wait. code is TIKV_EMBED_OK (resp holds an encoded
// tikvpb.BatchCommandsResponse.Response) or TIKV_EMBED_ERROR (resp holds an
// error message). resp is borrowed for the duration of the callback and freed
// by tikv-embed once the callback returns; the callee must copy any bytes it
// needs and must NOT call tikv_embed_free on resp. It runs on a TiKV thread
// (or synchronously on the calling thread when wait_us == 0 and the request
// future completes immediately on its first poll) and must not block.
typedef void (*tikv_embed_done_fn)(uint64_t token, int32_t code,
                                   const uint8_t *resp, size_t resp_len);

// Installs the v2 borrowed-buffer completion callback. Only the first call has
// an effect.
void tikv_embed_set_done_v2(tikv_embed_done_fn done);

// Tries to execute an encoded tikvpb.BatchCommandsRequest.Request
// synchronously on the calling thread without touching TiKV worker pools.
// When the response fits in out_buf[..out_cap], it is written there directly,
// *out_len is set to its length, and *heap_out remains NULL (no tikv_embed_free
// needed). Otherwise *heap_out is set to a heap buffer of length *out_len that
// the caller releases with tikv_embed_free.
// Returns TIKV_EMBED_OK, TIKV_EMBED_WOULD_BLOCK (caller should fall back to
// tikv_embed_submit), TIKV_EMBED_UNAVAILABLE, TIKV_EMBED_BAD_REQUEST, or
// TIKV_EMBED_ERROR.
int32_t tikv_embed_call_sync(const uint8_t *req, size_t req_len,
                             uint8_t *out_buf, size_t out_cap, size_t *out_len,
                             uint8_t **heap_out);

// Zero-protobuf synchronous point Get on the calling thread. On happy-path
// completion, writes the raw value bytes (if found) into out_buf[..out_cap] or
// *heap_out, fills *meta_out, and returns TIKV_EMBED_OK. On any error, lock,
// region error, or lease miss, returns TIKV_EMBED_WOULD_BLOCK so the caller
// falls back to the standard protobuf path.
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
// entries of [u32 LE key_len][u32 LE val_len][u64 LE commit_ts][key][val] into
// out_buf[..out_cap] or *heap_out, fills *meta_out, and returns TIKV_EMBED_OK.
// On any error, lock, region error, or lease miss, returns
// TIKV_EMBED_WOULD_BLOCK so the caller falls back to the protobuf path.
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
// calling thread. On happy-path completion, writes the returned value bytes
// (if any) into out_buf[..out_cap] or *heap_out, fills *meta_out, and returns
// TIKV_EMBED_OK. On any error, lock wait, region error, or lease miss (where
// no lock was written), returns TIKV_EMBED_WOULD_BLOCK so the caller falls
// back to the standard protobuf path.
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
// thread. keys_buf encodes key_count packed entries of
// [u32 LE key_len][u8 flags (bit0 = should_not_exist)][key bytes].
// On happy-path completion, writes [u32 LE result_count] followed by
// result_count entries of:
// [u8 res_type][u8 flags (bit0 = existence, bit1 = not_found)][u32 LE val_len]
// [u64 LE conflict_ts][val bytes] into out_buf[..out_cap] or *heap_out.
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

// Zero-outer-protobuf synchronous unary DAG Coprocessor on the calling thread.
// ranges_buf encodes range_count packed entries of
// [u32 LE start_len][u32 LE end_len][start bytes][end bytes].
// On happy-path completion, writes raw response data bytes into out_buf or
// *heap_out, fills *meta_out, and returns TIKV_EMBED_OK.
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

// Zero-protobuf optimistic 1PC Prewrite with optional bounded synchronous wait
// (`wait_us` microseconds). Performs latch acquire, snapshot, MVCC processing,
// and Raft submission on the calling thread.
//
// Wire formats:
// - `mutations_buf` encodes `mutation_count` (> 0, with unique keys) packed
//   entries of:
//   [i32 LE op][i32 LE assertion][u32 LE key_len][u32 LE val_len][key][val].
// - `primary_len` must be > 0 (returns `TIKV_EMBED_BAD_REQUEST` if empty or if
//   `mutations_buf` contains duplicate keys).
// - On `TIKV_EMBED_WRITE_CONFLICT`, `out_buf` / `*heap_out` holds:
//   [u64 LE start_ts][u64 LE conflict_ts][u64 LE conflict_commit_ts]
//   [i32 LE reason][u32 LE key_len][u32 LE primary_len][key][primary].
// - If `wait_us > 0`, waits up to `wait_us` on a condition variable for Raft
//   commit/apply and returns `TIKV_EMBED_OK` / `TIKV_EMBED_WRITE_CONFLICT` /
//   `TIKV_EMBED_WOULD_BLOCK` directly without invoking the completion callback.
// - If it does not finish within `wait_us` (or `wait_us == 0`), returns
//   `TIKV_EMBED_PENDING` and delivers completion via `tikv_embed_set_done_v2`
//   with `TIKV_EMBED_PREWRITE_OK` (64-byte payload of 8 x uint64 LE:
//   commit_ts, total_rpc_wall_time_ns, process_wall_time_ns, wait_wall_time_ns,
//   get_snapshot_nanos, total_versions, processed_versions,
//   processed_versions_size) or `TIKV_EMBED_WOULD_BLOCK`. Any other immediate
//   return code means the callback will NOT be invoked.
//
// `expected_prev_commit_ts` contract:
// - When non-zero (`mutation_count` must be 1), TiKV verifies that the latest
//   effective write on the key is a valid (non-GC-fenced) Put whose commit_ts
//   equals `expected_prev_commit_ts`, returning `TIKV_EMBED_WRITE_CONFLICT`
//   otherwise. Standard protobuf `kvrpcpb.PrewriteRequest` has NO equivalent
//   field; if this call returns `TIKV_EMBED_WOULD_BLOCK` while
//   `expected_prev_commit_ts != 0`, the caller MUST NOT blindly fall back to
//   protobuf Prewrite without re-reading and re-verifying the key first.
int32_t tikv_embed_prewrite_submit(
    uint64_t token, uint64_t wait_us, const tikv_embed_ctx_t *ctx,
    const uint8_t *request_source, size_t request_source_len,
    const uint8_t *resource_group_name, size_t resource_group_name_len,
    const uint8_t *mutations_buf, size_t mutations_len, size_t mutation_count,
    const uint8_t *primary, size_t primary_len, uint64_t start_version,
    uint64_t lock_ttl, uint64_t txn_size, uint64_t min_commit_ts,
    uint64_t max_commit_ts, uint64_t expected_prev_commit_ts,
    int32_t assertion_level, uint8_t skip_constraint_check, uint8_t *out_buf,
    size_t out_cap, size_t *out_len, uint8_t **heap_out,
    tikv_embed_sync_meta_t *meta_out);

// Starts an encoded tikvpb.BatchCommandsRequest.Request and waits at most
// wait_us for it. TIKV_EMBED_OK / TIKV_EMBED_ERROR: finished; *resp holds the
// response or an error message (release with tikv_embed_free), no callback.
// TIKV_EMBED_PENDING: the callback is called exactly once with token.
// TIKV_EMBED_UNAVAILABLE ("use gRPC", also before a callback is installed) and
// TIKV_EMBED_BAD_REQUEST: not accepted, no callback.
int32_t tikv_embed_submit(const uint8_t *req, size_t req_len, uint64_t token,
                          uint64_t wait_us, uint8_t **resp, size_t *resp_len);

// Writes the local store's health feedback (an encoded kvrpcpb.HealthFeedback,
// release with tikv_embed_free) and the interval to ask again. Returns
// TIKV_EMBED_UNAVAILABLE if the store is not ready or feedback is disabled.
int32_t tikv_embed_health_feedback(uint8_t **out, size_t *out_len,
                                   uint64_t *interval_ms);

void tikv_embed_free(uint8_t *ptr, size_t len);

// Stops TiKV and waits up to timeout_ms for it to exit.
int32_t tikv_embed_stop(bool graceful, uint64_t timeout_ms);

#ifdef __cplusplus
}
#endif

#endif // TIKV_EMBED_H
