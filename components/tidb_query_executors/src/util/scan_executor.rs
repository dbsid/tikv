// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::{KvFormat, keyspace::KvPairEntry};
use async_trait::async_trait;
use kvproto::coprocessor::KeyRange;
use rand::{Rng, SeedableRng, rngs::StdRng};
use tidb_query_common::{
    Result,
    metrics::{ExecutorName, record_executor_work},
    storage::{
        IntervalRange, Range, Storage,
        scanner::{RangesScanner, RangesScannerOptions},
    },
};
use tidb_query_datatype::{
    codec::{batch::LazyBatchColumnVec, datum, table},
    expr::EvalContext,
};
use tipb::{ColumnInfo, FieldType};
use txn_types::TimeStamp;

use crate::interface::*;

/// Common interfaces for table scan and index scan implementations.
pub trait ScanExecutorImpl: Send {
    /// Gets the schema.
    fn schema(&self) -> &[FieldType];

    /// Gets a mutable reference of the executor context.
    fn mut_context(&mut self) -> &mut EvalContext;

    fn build_column_vec(&self, scan_rows: usize) -> LazyBatchColumnVec;

    /// Accepts a key value pair and fills the column vector.
    ///
    /// The column vector does not need to be regular when there are errors
    /// during this process. However if there is no error, the column vector
    /// must be regular.
    fn process_kv_pair(
        &mut self,
        key: &[u8],
        value: &[u8],
        columns: &mut LazyBatchColumnVec,
        commit_ts: Option<TimeStamp>,
    ) -> Result<()>;
}

/// A shared executor implementation for both table scan and index scan.
/// Implementation differences between table scan and index scan are further
/// given via `ScanExecutorImpl`.
pub struct ScanExecutor<S: Storage, I: ScanExecutorImpl, F: KvFormat> {
    executor_name: ExecutorName,

    /// The internal scanning implementation.
    imp: I,

    /// The scanner that scans over ranges.
    scanner: RangesScanner<S, F>,

    /// A flag indicating whether this executor is ended. When table is drained
    /// or there was an error scanning the table, this flag will be set to
    /// `true` and `next_batch` should be never called again.
    is_ended: bool,

    /// The row sampler of an Analyze request. It is `None` unless the
    /// request samples rows for NDV. Without it, no row is skipped.
    ///
    /// With it, `fill_column_vec` skips a visible row with probability
    /// `1 - keep_rate` before `process_kv_pair` fills the column vectors.
    row_sampler: Option<RowSampler>,
}

struct RowSampler {
    /// The probability that a visible row is kept.
    keep_rate: f64,
    rng: StdRng,
}

pub struct ScanExecutorOptions<S, I> {
    pub executor_name: ExecutorName,
    pub imp: I,
    pub storage: S,
    pub key_ranges: Vec<KeyRange>,
    pub is_backward: bool,
    pub is_key_only: bool,
    pub accept_point_range: bool,
    pub accept_common_handle_point_cols: usize,
    pub is_scanned_range_aware: bool,
    pub load_commit_ts: bool,
}

/// Returns true if `range` is an exact single-row point range for a clustered
/// (common-handle) table whose primary key consists of `primary_col_count`
/// non-prefix columns.
#[inline]
pub(crate) fn is_common_handle_point_range<F: KvFormat>(
    range: &KeyRange,
    primary_col_count: usize,
) -> bool {
    if primary_col_count == 0 || !tidb_query_common::util::is_point(range) {
        return false;
    }
    let Ok((_, raw_start)) = F::parse_keyspace(range.get_start()) else {
        return false;
    };
    if raw_start.len() <= table::PREFIX_LEN || table::check_record_key(raw_start).is_err() {
        return false;
    }
    let mut rem = &raw_start[table::PREFIX_LEN..];
    // TiDB's `kv.NewCommonHandle` zero-pads every stored common handle shorter
    // than 9 bytes to 9 bytes (keeping it distinct from 8-byte IntHandle),
    // whereas `CommonHandleRangesToKVRanges` constructs point KeyRanges from
    // the unpadded encoded datum (e.g., single-column DECIMAL(10, 2) is 8
    // bytes). Using PointGetter on an unpadded <9-byte start key would miss
    // the padded stored row key.
    if rem.len() < 9 {
        return false;
    }
    for _ in 0..primary_col_count {
        if rem.is_empty() {
            return false;
        }
        let flag = rem[0];
        match flag {
            datum::INT_FLAG
            | datum::UINT_FLAG
            | datum::BYTES_FLAG
            | datum::FLOAT_FLAG
            | datum::DURATION_FLAG
            | datum::DECIMAL_FLAG => {}
            _ => return false,
        }
        let Ok((encoded, rest)) = datum::split_datum(rem, false) else {
            return false;
        };
        // MySQL/TiDB DECIMAL(M, D) enforces 1 <= M <= 65 and D <= 30.
        if flag == datum::DECIMAL_FLAG
            && (encoded.len() < 3 || encoded[1] == 0 || encoded[1] > 65 || encoded[2] > 30)
        {
            return false;
        }
        if flag == datum::BYTES_FLAG {
            let payload = &encoded[1..];
            if payload.is_empty() || payload.len() % 9 != 0 {
                return false;
            }
            let marker = *payload.last().unwrap();
            if !(0xF7..=0xFE).contains(&marker) {
                return false;
            }
            let pad_len = (!marker) as usize;
            let group = &payload[payload.len() - 9..];
            if group[8 - pad_len..8].iter().any(|&b| b != 0) {
                return false;
            }
        }
        rem = rest;
    }
    rem.is_empty()
}

impl<S: Storage, I: ScanExecutorImpl, F: KvFormat> ScanExecutor<S, I, F> {
    pub fn new(
        ScanExecutorOptions {
            executor_name,
            imp,
            storage,
            mut key_ranges,
            is_backward,
            is_key_only,
            accept_point_range,
            accept_common_handle_point_cols,
            is_scanned_range_aware,
            load_commit_ts,
        }: ScanExecutorOptions<S, I>,
    ) -> Result<Self> {
        tidb_query_datatype::codec::table::check_table_ranges::<F>(&key_ranges)?;
        if is_backward {
            key_ranges.reverse();
        }
        Ok(Self {
            executor_name,
            imp,
            scanner: RangesScanner::new(RangesScannerOptions {
                storage,
                ranges: key_ranges
                    .into_iter()
                    .map(|r| {
                        let is_point = accept_point_range
                            || (accept_common_handle_point_cols > 0
                                && is_common_handle_point_range::<F>(
                                    &r,
                                    accept_common_handle_point_cols,
                                ));
                        Range::from_pb_range(r, is_point)
                    })
                    .collect(),
                scan_backward_in_range: is_backward,
                is_key_only,
                is_scanned_range_aware,
                load_commit_ts,
            }),
            is_ended: false,
            row_sampler: None,
        })
    }

    pub fn sample_rows(&mut self, keep_rate: f64) {
        self.row_sampler = Some(RowSampler {
            keep_rate,
            rng: StdRng::from_entropy(),
        });
    }

    /// Fills a column vector and returns whether or not all ranges are drained.
    ///
    /// The columns are ensured to be regular even if there are errors during
    /// the process.
    async fn fill_column_vec(
        &mut self,
        scan_rows: usize,
        columns: &mut LazyBatchColumnVec,
    ) -> Result<bool> {
        assert!(scan_rows > 0);

        let mut scanned_kv_bytes: u64 = 0;
        for i in 0..scan_rows {
            let some_row = match self.scanner.next_opt(i == scan_rows - 1).await {
                Ok(r) => r,
                Err(e) => {
                    // Persist partial work already done in this batch before propagating errors.
                    if scanned_kv_bytes > 0 {
                        record_executor_work(self.executor_name, scanned_kv_bytes);
                    }
                    return Err(e.into());
                }
            };
            if let Some(row) = some_row {
                // Retrieved one row from point range or non-point range.

                let (key, value) = row.kv();
                scanned_kv_bytes =
                    scanned_kv_bytes.saturating_add((key.len() + value.len()) as u64);
                if let Some(sampler) = &mut self.row_sampler {
                    if sampler.rng.gen_range(0.0..1.0) >= sampler.keep_rate {
                        continue;
                    }
                }
                if let Err(e) = self
                    .imp
                    .process_kv_pair(key, value, columns, row.commit_ts())
                {
                    // When there are errors in `process_kv_pair`, columns' length may not be
                    // identical. For example, the filling process may be partially done so that
                    // first several columns have N rows while the rest have N-1 rows. Since we do
                    // not immediately fail when there are errors, these irregular columns may
                    // further cause future executors to panic. So let's truncate these columns to
                    // make they all have N-1 rows in that case.
                    columns.truncate_into_equal_length();
                    if scanned_kv_bytes > 0 {
                        record_executor_work(self.executor_name, scanned_kv_bytes);
                    }
                    return Err(e);
                }
            } else {
                // Drained
                if scanned_kv_bytes > 0 {
                    record_executor_work(self.executor_name, scanned_kv_bytes);
                }
                return Ok(true);
            }
        }

        if scanned_kv_bytes > 0 {
            record_executor_work(self.executor_name, scanned_kv_bytes);
        }
        // Not drained
        Ok(false)
    }
}

/// Extracts `FieldType` from `ColumnInfo`.
// TODO: Embed FieldType in ColumnInfo directly in Cop DAG v2 to remove this
// function.
pub fn field_type_from_column_info(ci: &ColumnInfo) -> FieldType {
    let mut field_type = FieldType::default();
    field_type.set_tp(ci.get_tp());
    field_type.set_flag(ci.get_flag() as u32); // FIXME: This `as u32` is really awful.
    field_type.set_flen(ci.get_column_len());
    field_type.set_decimal(ci.get_decimal());
    field_type.set_collate(ci.get_collation());
    field_type.set_elems(protobuf::RepeatedField::from(ci.get_elems()));
    // Note: Charset is not provided in column info.
    field_type
}

/// Checks whether the given columns info are supported.
pub fn check_columns_info_supported(columns_info: &[ColumnInfo]) -> Result<()> {
    use tidb_query_datatype::{EvalType, FieldTypeAccessor};

    for column in columns_info {
        if column.get_pk_handle() {
            box_try!(EvalType::try_from(column.as_accessor().tp()));
        }
    }
    Ok(())
}

#[async_trait]
impl<S: Storage, I: ScanExecutorImpl, F: KvFormat> BatchExecutor for ScanExecutor<S, I, F> {
    type StorageStats = S::Statistics;

    #[inline]
    fn schema(&self) -> &[FieldType] {
        self.imp.schema()
    }

    #[inline]
    fn intermediate_schema(&self, index: usize) -> Result<&[FieldType]> {
        Err(other_err!(
            "The intermediate schema is not found until root executor, index: {}",
            index
        ))
    }

    #[inline]
    fn consume_and_fill_intermediate_results(
        &mut self,
        _results: &mut [Vec<BatchExecuteResult>],
    ) -> Result<()> {
        // Do nothing.
        Ok(())
    }

    #[inline]
    async fn next_batch(&mut self, scan_rows: usize) -> BatchExecuteResult {
        assert!(!self.is_ended);
        assert!(scan_rows > 0);

        let mut logical_columns = self.imp.build_column_vec(scan_rows);
        let is_drained = self.fill_column_vec(scan_rows, &mut logical_columns).await;

        logical_columns.assert_columns_equal_length();
        let logical_rows_len = logical_columns.rows_len();
        let logical_rows = (0..logical_rows_len).collect();

        // TODO
        // If `is_drained.is_err()`, it means that there is an error after
        // *successfully* retrieving these rows. After that, if we only consumes
        // some of the rows (TopN / Limit), we should ignore this error.

        let is_drained = match is_drained {
            // Note: `self.is_ended` is only used for assertion purpose.
            Err(e) => {
                self.is_ended = true;
                Err(e)
            }
            Ok(true) => {
                self.is_ended = true;
                Ok(BatchExecIsDrain::Drain)
            }
            Ok(false) => Ok(BatchExecIsDrain::Remain),
        };

        BatchExecuteResult {
            physical_columns: logical_columns,
            logical_rows,
            is_drained,
            warnings: self.imp.mut_context().take_warnings(),
        }
    }

    #[inline]
    fn collect_exec_stats(&mut self, dest: &mut ExecuteStats) {
        self.scanner
            .collect_scanned_rows_per_range(&mut dest.scanned_rows_per_range);
    }

    #[inline]
    fn peek_scanned_rows_sum(&self) -> usize {
        self.scanner.peek_scanned_rows_sum()
    }

    #[inline]
    fn peek_scanned_bytes_sum(&self) -> usize {
        self.scanner.peek_scanned_bytes_sum()
    }

    #[inline]
    fn collect_storage_stats(&mut self, dest: &mut Self::StorageStats) {
        self.scanner.collect_storage_stats(dest);
    }

    #[inline]
    fn take_scanned_range(&mut self) -> IntervalRange {
        // TODO: check if there is a better way to reuse this method impl.
        self.scanner.take_scanned_range()
    }

    #[inline]
    fn can_be_cached(&self) -> bool {
        self.scanner.can_be_cached()
    }
}

#[cfg(test)]
mod tests {
    use api_version::{ApiV1, ApiV2};
    use tidb_query_common::util::convert_to_prefix_next;
    use tidb_query_datatype::{
        codec::{Datum, datum, mysql::Decimal, table},
        expr::EvalContext,
    };

    use super::*;

    fn make_common_handle_key(table_id: i64, datums: &[Datum]) -> Vec<u8> {
        let mut ctx = EvalContext::default();
        let encoded = datum::encode_key(&mut ctx, datums).unwrap();
        table::encode_common_handle(table_id, &encoded)
    }

    fn make_point_range(start: Vec<u8>) -> KeyRange {
        let mut end = start.clone();
        convert_to_prefix_next(&mut end);
        let mut kr = KeyRange::default();
        kr.set_start(start);
        kr.set_end(end);
        kr
    }

    #[test]
    fn test_is_common_handle_point_range() {
        let full_int_key = make_common_handle_key(42, &[Datum::I64(1), Datum::I64(100)]);
        let full_int_range = make_point_range(full_int_key.clone());
        assert!(is_common_handle_point_range::<ApiV1>(&full_int_range, 2));
        // Fewer PK columns encoded than table's PK -> prefix range, not point.
        assert!(!is_common_handle_point_range::<ApiV1>(&full_int_range, 3));
        // More datums than PK columns -> not point.
        assert!(!is_common_handle_point_range::<ApiV1>(&full_int_range, 1));
        assert!(!is_common_handle_point_range::<ApiV1>(&full_int_range, 0));

        // Mixed INT + BYTES common handle.
        let full_bytes_key =
            make_common_handle_key(42, &[Datum::I64(7), Datum::Bytes(b"hello_world".to_vec())]);
        let full_bytes_range = make_point_range(full_bytes_key.clone());
        assert!(is_common_handle_point_range::<ApiV1>(&full_bytes_range, 2));
        assert!(!is_common_handle_point_range::<ApiV1>(&full_bytes_range, 3));

        // Short (<9 byte) single-column DECIMAL(10, 2) common handle: TiDB
        // zero-pads stored keys to 9 bytes while KeyRange start is 8 bytes, so
        // it must NOT be treated as a point range.
        let short_dec: Decimal = "12.34".parse().unwrap();
        let short_dec = short_dec.convert_to(&mut EvalContext::default(), 10, 2).unwrap();
        let short_dec_key = make_common_handle_key(42, &[Datum::Dec(short_dec)]);
        assert!(short_dec_key.len() - table::PREFIX_LEN < 9);
        let short_dec_range = make_point_range(short_dec_key);
        assert!(!is_common_handle_point_range::<ApiV1>(&short_dec_range, 1));

        // >= 9 byte DECIMAL(20, 2) common handle is never zero-padded.
        let wide_dec: Decimal = "123456789012345678.90".parse().unwrap();
        let wide_dec = wide_dec.convert_to(&mut EvalContext::default(), 20, 2).unwrap();
        let wide_dec_key = make_common_handle_key(42, &[Datum::Dec(wide_dec)]);
        assert!(wide_dec_key.len() - table::PREFIX_LEN >= 9);
        let wide_dec_range = make_point_range(wide_dec_key);
        assert!(is_common_handle_point_range::<ApiV1>(&wide_dec_range, 1));

        // Crafted malformed DECIMAL_FLAG with precision > 65 or frac > 30 must return false.
        let mut bad_dec_prec = vec![datum::DECIMAL_FLAG, 255, 255];
        bad_dec_prec.resize(3 + 114, 0xFF);
        let bad_dec_prec_range = make_point_range(table::encode_common_handle(42, &bad_dec_prec));
        assert!(!is_common_handle_point_range::<ApiV1>(
            &bad_dec_prec_range,
            1
        ));
        let mut bad_dec_frac = vec![datum::DECIMAL_FLAG, 40, 31];
        bad_dec_frac.resize(3 + 18, 0x80);
        let bad_dec_frac_range = make_point_range(table::encode_common_handle(42, &bad_dec_frac));
        assert!(!is_common_handle_point_range::<ApiV1>(
            &bad_dec_frac_range,
            1
        ));

        // BYTES_FLAG ending with 0xFF marker (e.g., crafted/LowExclude) must return false.
        let mut ff_bytes_key = full_bytes_key.clone();
        *ff_bytes_key.last_mut().unwrap() = 0xFF;
        let ff_bytes_range = make_point_range(ff_bytes_key);
        assert!(!is_common_handle_point_range::<ApiV1>(&ff_bytes_range, 2));

        // BYTES_FLAG with non-zero padding byte in final 9-byte group must return false.
        let mut bad_pad_key = make_common_handle_key(42, &[Datum::Bytes(b"abc".to_vec())]);
        let pad_pos = bad_pad_key.len() - 2; // padding byte before marker
        bad_pad_key[pad_pos] = 0x01;
        let bad_pad_range = make_point_range(bad_pad_key);
        assert!(!is_common_handle_point_range::<ApiV1>(&bad_pad_range, 1));

        // ApiV2 keyspace-prefixed common handle key.
        let mut v2_key = vec![b'x', 0, 0, 1];
        v2_key.extend_from_slice(&full_int_key);
        let v2_range = make_point_range(v2_key);
        assert!(is_common_handle_point_range::<ApiV2>(&v2_range, 2));
        assert!(!is_common_handle_point_range::<ApiV2>(&v2_range, 3));

        // Non-point interval range [k1, k2) where k2 != prefix_next(k1).
        let k2 = make_common_handle_key(42, &[Datum::I64(1), Datum::I64(105)]);
        let mut interval = KeyRange::default();
        interval.set_start(full_int_key.clone());
        interval.set_end(k2);
        assert!(!is_common_handle_point_range::<ApiV1>(&interval, 2));

        // Extra trailing bytes -> not a valid exact point key.
        let mut bad_key = full_int_key;
        bad_key.push(0x01);
        let bad_range = make_point_range(bad_key);
        assert!(!is_common_handle_point_range::<ApiV1>(&bad_range, 2));
    }
}
