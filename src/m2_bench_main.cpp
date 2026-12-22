#include "simulated_file.hpp"
#include "versioned_block_cache.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <bcrypt.h>
#pragma comment(lib, "bcrypt.lib")
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <latch>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "arrow/array/array_base.h"
#include "arrow/array/array_primitive.h"
#include "arrow/io/caching.h"
#include "arrow/io/file.h"
#include "arrow/io/interfaces.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/util/thread_pool.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/properties.h"
#include "parquet/statistics.h"

namespace fs = std::filesystem;

namespace {

using SteadyClock = std::chrono::steady_clock;

constexpr const char* kExpectedNaturalSha256 =
    "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510";
constexpr const char* kExpectedLayoutSha256 =
    "6183f33df41a35bbb8ffef2a1e5d2b36cbd08eaf7611af7ac96420a409475814";

constexpr int64_t kExpectedQ1Rows = 106245;
constexpr int64_t kExpectedQ1FareCents = 773721078LL;
constexpr int64_t kExpectedQ1TotalCents = 999425911LL;
constexpr uint64_t kExpectedQ1RowHash = 0x985cb7e3421357ccULL;

constexpr int64_t kExpectedQ2Rows = 33841;
constexpr int64_t kExpectedQ2DistMilli = 533986740LL;
constexpr int64_t kExpectedQ2TipCents = 38090476LL;
constexpr uint64_t kExpectedQ2RowHash = 0xc9bced41bf4a88d0ULL;

enum class QueryId {
  kQ1JfkHighFare4Col,
  kQ2MidJanWindow6Col,
};

struct QuerySpec {
  QueryId id;
  std::string name;
  std::vector<int> projected_cols;
};

struct QueryDigest {
  int64_t matched_rows = 0;
  int64_t agg1_exact = 0;
  int64_t agg2_exact = 0;
  uint64_t row_multiset_hash = 0;
};

uint64_t SplitMix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

uint64_t HashMatchedRow(int64_t a, int64_t b, int64_t c, int64_t d) {
  uint64_t h = SplitMix64(static_cast<uint64_t>(a));
  h ^= SplitMix64(static_cast<uint64_t>(b) + 0x100000001b3ULL);
  h ^= SplitMix64(static_cast<uint64_t>(c) + 0x27d4eb2f165667c5ULL);
  h ^= SplitMix64(static_cast<uint64_t>(d) + 0x517cc1b727220a95ULL);
  return SplitMix64(h);
}

void VerifyQueryTruth(QueryId qid, const QueryDigest& got) {
  if (qid == QueryId::kQ1JfkHighFare4Col) {
    if (got.matched_rows != kExpectedQ1Rows ||
        got.agg1_exact != kExpectedQ1FareCents ||
        got.agg2_exact != kExpectedQ1TotalCents ||
        got.row_multiset_hash != kExpectedQ1RowHash) {
      throw std::runtime_error("Q1 result verification FAILED");
    }
  } else {
    if (got.matched_rows != kExpectedQ2Rows ||
        got.agg1_exact != kExpectedQ2DistMilli ||
        got.agg2_exact != kExpectedQ2TipCents ||
        got.row_multiset_hash != kExpectedQ2RowHash) {
      throw std::runtime_error("Q2 result verification FAILED");
    }
  }
}

double ComputeMedian(std::vector<double> vals) {
  if (vals.empty()) return 0.0;
  std::sort(vals.begin(), vals.end());
  const size_t n = vals.size();
  if (n % 2 == 1) return vals[n / 2];
  return 0.5 * (vals[n / 2 - 1] + vals[n / 2]);
}

std::string FormatSamples(const std::vector<double>& vals) {
  std::ostringstream oss;
  oss << std::fixed << std::setprecision(2);
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i > 0) oss << ';';
    oss << vals[i];
  }
  return oss.str();
}

std::string FormatIntSamples(const std::vector<int64_t>& vals) {
  std::ostringstream oss;
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i > 0) oss << ';';
    oss << vals[i];
  }
  return oss.str();
}

#ifdef _WIN32
std::string ComputeFileSha256Hex(const fs::path& file_path) {
  BCRYPT_ALG_HANDLE h_alg = nullptr;
  BCRYPT_HASH_HANDLE h_hash = nullptr;
  if (BCryptOpenAlgorithmProvider(&h_alg, BCRYPT_SHA256_ALGORITHM, nullptr, 0) != 0) {
    throw std::runtime_error("BCryptOpenAlgorithmProvider failed");
  }
  DWORD hash_obj_len = 0;
  DWORD cb_data = 0;
  BCryptGetProperty(
      h_alg, BCRYPT_OBJECT_LENGTH, reinterpret_cast<PUCHAR>(&hash_obj_len), sizeof(DWORD), &cb_data, 0);
  std::vector<uint8_t> hash_obj(hash_obj_len);
  if (BCryptCreateHash(h_alg, &h_hash, hash_obj.data(), hash_obj_len, nullptr, 0, 0) != 0) {
    BCryptCloseAlgorithmProvider(h_alg, 0);
    throw std::runtime_error("BCryptCreateHash failed");
  }

  std::ifstream ifs(file_path, std::ios::binary);
  if (!ifs) {
    BCryptDestroyHash(h_hash);
    BCryptCloseAlgorithmProvider(h_alg, 0);
    throw std::runtime_error("Cannot open file for SHA-256: " + file_path.string());
  }
  std::vector<char> buf(4 * 1024 * 1024);
  while (ifs) {
    ifs.read(buf.data(), static_cast<std::streamsize>(buf.size()));
    const std::streamsize got = ifs.gcount();
    if (got > 0) {
      BCryptHashData(
          h_hash, reinterpret_cast<PUCHAR>(buf.data()), static_cast<ULONG>(got), 0);
    }
  }

  uint8_t digest[32]{};
  BCryptFinishHash(h_hash, digest, sizeof(digest), 0);
  BCryptDestroyHash(h_hash);
  BCryptCloseAlgorithmProvider(h_alg, 0);

  std::ostringstream oss;
  oss << std::hex << std::setfill('0');
  for (uint8_t b : digest) {
    oss << std::setw(2) << static_cast<int>(b);
  }
  return oss.str();
}
#endif

void EnsureLayoutSampleExists(const fs::path& natural_path, const fs::path& layout_path) {
  if (fs::exists(layout_path)) {
    const auto sha = ComputeFileSha256Hex(layout_path);
    if (sha == kExpectedLayoutSha256) {
      return;
    }
  }
  auto infile = arrow::io::ReadableFile::Open(natural_path.string()).ValueOrDie();
  auto reader = parquet::arrow::OpenFile(infile, arrow::default_memory_pool()).ValueOrDie();
  std::shared_ptr<arrow::Table> table = reader->ReadTable().ValueOrDie();

  const fs::path tmp_path = layout_path.string() + ".tmp";
  std::error_code rm_ec;
  fs::remove(tmp_path, rm_ec);
  auto outfile = arrow::io::FileOutputStream::Open(tmp_path.string()).ValueOrDie();
  auto writer_props = parquet::WriterProperties::Builder()
                          .compression(parquet::Compression::ZSTD)
                          ->compression_level(1)
                          ->enable_statistics()
                          ->max_row_group_length(65536)
                          ->build();
  auto arrow_writer_props =
      parquet::ArrowWriterProperties::Builder().store_schema()->build();
  auto writer = parquet::arrow::FileWriter::Open(
                    *table->schema(),
                    arrow::default_memory_pool(),
                    outfile,
                    writer_props,
                    arrow_writer_props)
                    .ValueOrDie();
  auto st = writer->WriteTable(*table, 65536);
  if (!st.ok()) {
    throw std::runtime_error("WriteTable failed: " + st.ToString());
  }
  st = writer->Close();
  if (!st.ok()) {
    throw std::runtime_error("FileWriter::Close failed: " + st.ToString());
  }
  if (!outfile->Close().ok()) {
    throw std::runtime_error("Close layout output failed");
  }
  const auto written_sha = ComputeFileSha256Hex(tmp_path);
  if (written_sha != kExpectedLayoutSha256) {
    std::error_code ec;
    fs::remove(tmp_path, ec);
    throw std::runtime_error("Generated layout Parquet SHA-256 mismatch: " + written_sha);
  }
  fs::rename(tmp_path, layout_path);
}

bool RowGroupMatchesFilter(const parquet::RowGroupMetaData& rg, QueryId qid) {
  constexpr int64_t kJan01Us = 1704067200LL * 1'000'000LL;
  constexpr int64_t kFeb01Us = 1706745600LL * 1'000'000LL;
  constexpr int64_t kJan15Us = 1705276800LL * 1'000'000LL;
  constexpr int64_t kJan18Us = 1705536000LL * 1'000'000LL;

  bool keep = true;
  if (qid == QueryId::kQ1JfkHighFare4Col) {
    auto cc_ts = rg.ColumnChunk(1);
    if (cc_ts->is_stats_set() && cc_ts->statistics() && cc_ts->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::Int64Statistics*>(cc_ts->statistics().get());
      if (s->max() < kJan01Us || s->min() >= kFeb01Us) keep = false;
    }
    auto cc_pu = rg.ColumnChunk(7);
    if (keep && cc_pu->is_stats_set() && cc_pu->statistics() && cc_pu->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::Int32Statistics*>(cc_pu->statistics().get());
      if (s->max() < 132 || s->min() > 132) keep = false;
    }
    auto cc_fare = rg.ColumnChunk(10);
    if (keep && cc_fare->is_stats_set() && cc_fare->statistics() &&
        cc_fare->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::DoubleStatistics*>(cc_fare->statistics().get());
      if (s->max() < 50.0) keep = false;
    }
  } else {
    auto cc_ts = rg.ColumnChunk(1);
    if (cc_ts->is_stats_set() && cc_ts->statistics() && cc_ts->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::Int64Statistics*>(cc_ts->statistics().get());
      if (s->max() < kJan15Us || s->min() >= kJan18Us) keep = false;
    }
    auto cc_dist = rg.ColumnChunk(4);
    if (keep && cc_dist->is_stats_set() && cc_dist->statistics() &&
        cc_dist->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::DoubleStatistics*>(cc_dist->statistics().get());
      if (s->max() < 5.0) keep = false;
    }
    auto cc_tip = rg.ColumnChunk(13);
    if (keep && cc_tip->is_stats_set() && cc_tip->statistics() &&
        cc_tip->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::DoubleStatistics*>(cc_tip->statistics().get());
      if (s->max() <= 0.0) keep = false;
    }
  }
  return keep;
}

std::vector<int> SelectRowGroups(const parquet::FileMetaData& meta,
                                 QueryId qid,
                                 int64_t* out_logical_compressed_bytes,
                                 const std::vector<int>& projected_cols) {
  std::vector<int> selected;
  int64_t bytes = 0;
  for (int rg_idx = 0; rg_idx < meta.num_row_groups(); ++rg_idx) {
    auto rg = meta.RowGroup(rg_idx);
    if (RowGroupMatchesFilter(*rg, qid)) {
      selected.push_back(rg_idx);
      for (int col : projected_cols) {
        bytes += rg->ColumnChunk(col)->total_compressed_size();
      }
    }
  }
  if (out_logical_compressed_bytes != nullptr) {
    *out_logical_compressed_bytes = bytes;
  }
  return selected;
}

QueryDigest EvaluateBatch(const arrow::RecordBatch& batch, QueryId qid) {
  constexpr int64_t kJan01Us = 1704067200LL * 1'000'000LL;
  constexpr int64_t kFeb01Us = 1706745600LL * 1'000'000LL;
  constexpr int64_t kJan15Us = 1705276800LL * 1'000'000LL;
  constexpr int64_t kJan18Us = 1705536000LL * 1'000'000LL;

  QueryDigest d;
  const int64_t nrows = batch.num_rows();
  if (qid == QueryId::kQ1JfkHighFare4Col) {
    const auto& ts_arr = static_cast<const arrow::TimestampArray&>(*batch.column(0));
    const auto& pu_arr = static_cast<const arrow::Int32Array&>(*batch.column(1));
    const auto& fare_arr = static_cast<const arrow::DoubleArray&>(*batch.column(2));
    const auto& total_arr = static_cast<const arrow::DoubleArray&>(*batch.column(3));

    for (int64_t i = 0; i < nrows; ++i) {
      if (ts_arr.IsNull(i) || pu_arr.IsNull(i) || fare_arr.IsNull(i) || total_arr.IsNull(i)) {
        continue;
      }
      const int64_t ts = ts_arr.Value(i);
      const int32_t pu = pu_arr.Value(i);
      const double fare = fare_arr.Value(i);
      if (ts >= kJan01Us && ts < kFeb01Us && pu == 132 && fare >= 50.0) {
        const int64_t fare_c = std::llround(fare * 100.0);
        const int64_t total_c = std::llround(total_arr.Value(i) * 100.0);
        ++d.matched_rows;
        d.agg1_exact += fare_c;
        d.agg2_exact += total_c;
        d.row_multiset_hash += HashMatchedRow(ts, pu, fare_c, total_c);
      }
    }
  } else {
    const auto& vend_arr = static_cast<const arrow::Int32Array&>(*batch.column(0));
    const auto& ts_arr = static_cast<const arrow::TimestampArray&>(*batch.column(1));
    const auto& dist_arr = static_cast<const arrow::DoubleArray&>(*batch.column(2));
    const auto& pu_arr = static_cast<const arrow::Int32Array&>(*batch.column(3));
    const auto& do_arr = static_cast<const arrow::Int32Array&>(*batch.column(4));
    const auto& tip_arr = static_cast<const arrow::DoubleArray&>(*batch.column(5));

    for (int64_t i = 0; i < nrows; ++i) {
      if (vend_arr.IsNull(i) || ts_arr.IsNull(i) || dist_arr.IsNull(i) ||
          pu_arr.IsNull(i) || do_arr.IsNull(i) || tip_arr.IsNull(i)) {
        continue;
      }
      const int64_t ts = ts_arr.Value(i);
      const double dist = dist_arr.Value(i);
      const double tip = tip_arr.Value(i);
      const int32_t vend = vend_arr.Value(i);
      const int32_t pu = pu_arr.Value(i);
      const int32_t dol = do_arr.Value(i);
      if (ts >= kJan15Us && ts < kJan18Us && dist >= 5.0 && tip > 0.0 && vend > 0 &&
          pu > 0 && dol > 0) {
        const int64_t dist_m = std::llround(dist * 1000.0);
        const int64_t tip_c = std::llround(tip * 100.0);
        ++d.matched_rows;
        d.agg1_exact += dist_m;
        d.agg2_exact += tip_c;
        const int64_t packed_ids =
            (static_cast<int64_t>(vend) << 32) ^ (static_cast<int64_t>(pu) << 16) ^ dol;
        d.row_multiset_hash += HashMatchedRow(ts, packed_ids, dist_m, tip_c);
      }
    }
  }
  return d;
}

struct QueryRunResult {
  SteadyClock::time_point start_tp{};
  SteadyClock::time_point end_tp{};
  double start_rel_ms = 0.0;
  double end_rel_ms = 0.0;
  double e2e_ms = 0.0;
  double footer_ms = 0.0;
  double scan_ms = 0.0;
  int64_t logical_compressed_bytes = 0;
  std::string object_key;
  std::string bound_version;
  size_t hot_object_resident_blocks_after = 0;
  size_t q2_hot_blocks_after = 0;
  int64_t cache_used_bytes_after = 0;
  prc::QueryStatsSnapshot stats;
};

size_t CountResidentKeys(const prc::VersionedBlockCache& cache,
                         const std::vector<prc::BlockKey>& keys) {
  size_t cnt = 0;
  for (const auto& k : keys) {
    if (cache.ContainsBlock(k)) {
      ++cnt;
    }
  }
  return cnt;
}

QueryRunResult RunParquetQueryOnStore(
    const prc::VersionedObjectStore& store,
    const std::string& ns,
    const std::string& object_key,
    const QuerySpec& qspec,
    const std::shared_ptr<prc::VersionedBlockCache>& maybe_cache,
    const arrow::io::IOContext& io_ctx,
    const arrow::io::CacheOptions& arrow_cache_opts,
    SteadyClock::time_point scenario_t0,
    const std::vector<prc::BlockKey>& q2_hot_keys = {}) {
  auto origin = store.OpenCurrent(ns, object_key).ValueOrDie();
  auto tracker = std::make_shared<prc::QueryStatsTracker>();

  std::shared_ptr<arrow::io::RandomAccessFile> reader_file;
  prc::CachedRandomAccessFile* cached_ptr = nullptr;
  prc::DirectVersionedRandomAccessFile* direct_ptr = nullptr;
  if (maybe_cache != nullptr) {
    auto cf =
        prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(origin, maybe_cache, tracker, io_ctx);
    cached_ptr = cf.get();
    reader_file = std::move(cf);
  } else {
    auto df = prc::BlockCacheTestAccess::MakeInstrumentedDirectFile(origin, tracker, io_ctx);
    direct_ptr = df.get();
    reader_file = std::move(df);
  }

  const auto t0 = SteadyClock::now();

  auto raw_pq = parquet::ParquetFileReader::Open(reader_file);
  auto meta = raw_pq->metadata();

  parquet::ArrowReaderProperties arrow_props(/*use_threads=*/true);
  arrow_props.set_batch_size(65536);
  arrow_props.set_pre_buffer(true);
  arrow_props.set_io_context(io_ctx);
  arrow_props.set_cache_options(arrow_cache_opts);

  auto file_reader =
      parquet::arrow::FileReader::Make(arrow::default_memory_pool(), std::move(raw_pq), arrow_props)
          .ValueOrDie();

  const auto t_after_open = SteadyClock::now();
  if (cached_ptr != nullptr) {
    prc::BlockCacheTestAccess::EnterDataPhase(*cached_ptr);
  } else {
    prc::BlockCacheTestAccess::EnterDataPhase(*direct_ptr);
  }

  int64_t logical_bytes = 0;
  const auto rgs = SelectRowGroups(*meta, qspec.id, &logical_bytes, qspec.projected_cols);

  QueryDigest digest;
  auto rb_reader = file_reader->GetRecordBatchReader(rgs, qspec.projected_cols).ValueOrDie();
  std::shared_ptr<arrow::RecordBatch> batch;
  while (true) {
    auto st = rb_reader->ReadNext(&batch);
    if (!st.ok()) {
      throw std::runtime_error("ReadNext failed: " + st.ToString());
    }
    if (!batch) break;
    const auto part = EvaluateBatch(*batch, qspec.id);
    digest.matched_rows += part.matched_rows;
    digest.agg1_exact += part.agg1_exact;
    digest.agg2_exact += part.agg2_exact;
    digest.row_multiset_hash += part.row_multiset_hash;
  }

  // Release RecordBatchReader BEFORE FileReader per Arrow lifetime contract.
  rb_reader.reset();
  file_reader.reset();
  auto cst = reader_file->Close();
  if (!cst.ok()) {
    throw std::runtime_error("Close failed: " + cst.ToString());
  }
  const auto t1 = SteadyClock::now();

  VerifyQueryTruth(qspec.id, digest);

  QueryRunResult res;
  res.start_tp = t0;
  res.end_tp = t1;
  res.start_rel_ms = std::chrono::duration<double, std::milli>(t0 - scenario_t0).count();
  res.end_rel_ms = std::chrono::duration<double, std::milli>(t1 - scenario_t0).count();
  res.e2e_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
  res.footer_ms = std::chrono::duration<double, std::milli>(t_after_open - t0).count();
  res.scan_ms = std::chrono::duration<double, std::milli>(t1 - t_after_open).count();
  res.logical_compressed_bytes = logical_bytes;
  res.object_key = object_key;
  res.bound_version = origin->immutable_version();
  if (maybe_cache != nullptr) {
    res.hot_object_resident_blocks_after =
        maybe_cache->CountResidentBlocksForObject(ns, "hot_trips_rg64k.parquet", "gen_v1");
    res.q2_hot_blocks_after = CountResidentKeys(*maybe_cache, q2_hot_keys);
    res.cache_used_bytes_after = maybe_cache->SnapshotStats().used_bytes;
  }
  res.stats = tracker->Snapshot();
  return res;
}

struct ModeSpec {
  std::string mode_name;
  bool enabled = false;
  prc::EvictionPolicy policy = prc::EvictionPolicy::kS3Fifo;
  int64_t block_size = 1024 * 1024;
  int64_t max_bytes = 16 * 1024 * 1024;
  bool coalesce_missing = false;
};

struct PhaseSummaryRow {
  std::string scenario;
  std::string phase;
  std::string mode_name;
  int64_t block_size_bytes = 0;
  int64_t cache_cap_bytes = 0;
  int trials = 0;
  int overlapped_trials = 0;
  double first_trial_ms = 0.0;
  double min_ms = 0.0;
  double median_ms = 0.0;
  double max_ms = 0.0;
  int64_t total_block_lookups = 0;
  int64_t total_resident_hits = 0;
  int64_t total_inflight_waits = 0;
  int64_t total_misses_claimed = 0;
  double block_hit_rate = 0.0;
  double byte_hit_rate = 0.0;
  double avg_remote_gets = 0.0;
  int64_t avg_remote_bytes = 0;
  size_t hot_object_resident_blocks_after = 0;
  size_t q2_hot_blocks_resident_after = 0;
  int64_t cache_used_bytes_after = 0;
  std::string samples_ms;
};

struct TrialLogRow {
  std::string scenario;
  std::string phase;
  std::string mode_name;
  int trial_idx = 0;
  bool included_in_summary = false;
  std::string overlapped_bg_scan = "na";
  std::string object_key;
  std::string version;
  double start_rel_ms = 0.0;
  double end_rel_ms = 0.0;
  double e2e_ms = 0.0;
  double footer_ms = 0.0;
  double scan_ms = 0.0;
  int64_t logical_read_bytes = 0;
  int64_t resident_hit_bytes = 0;
  int64_t inflight_wait_bytes = 0;
  int64_t coalesced_hole_bytes = 0;
  int64_t block_lookups = 0;
  int64_t resident_hits = 0;
  int64_t inflight_waits = 0;
  int64_t inflight_wait_failures = 0;
  int64_t misses_claimed = 0;
  int64_t remote_gets = 0;
  int64_t remote_bytes = 0;
  int64_t remote_failed_gets = 0;
  int64_t slot_waits = 0;
  int64_t host_overruns = 0;
  int64_t wakeup_lates = 0;
  double max_wakeup_overshoot_ms = 0.0;
  int peak_backend_inflight = 0;
  size_t hot_object_resident_blocks_after = 0;
  size_t q2_hot_blocks_after = 0;
  int64_t cache_used_bytes_after = 0;
};

PhaseSummaryRow SummarizeTrials(
    const std::string& scenario,
    const std::string& phase,
    const ModeSpec& mode,
    const std::vector<QueryRunResult>& runs,
    int overlapped_trials,
    const std::shared_ptr<prc::VersionedBlockCache>& cache,
    const std::string& hot_ns,
    const std::string& hot_key,
    const std::string& hot_ver,
    const std::vector<prc::BlockKey>& q2_hot_keys) {
  PhaseSummaryRow row;
  row.scenario = scenario;
  row.phase = phase;
  row.mode_name = mode.mode_name;
  row.block_size_bytes = mode.enabled ? mode.block_size : 0;
  row.cache_cap_bytes = mode.enabled ? mode.max_bytes : 0;
  row.trials = static_cast<int>(runs.size());
  row.overlapped_trials = overlapped_trials;

  std::vector<double> lat;
  lat.reserve(runs.size());
  int64_t sum_gets = 0;
  int64_t sum_rem_bytes = 0;
  int64_t sum_logical_bytes = 0;
  int64_t sum_hit_bytes = 0;

  for (const auto& r : runs) {
    lat.push_back(r.e2e_ms);
    row.total_block_lookups += r.stats.block_lookups;
    row.total_resident_hits += r.stats.cache_resident_hits;
    row.total_inflight_waits += r.stats.inflight_wait_hits;
    row.total_misses_claimed += r.stats.cache_misses_claimed;
    sum_gets += r.stats.remote_total_gets;
    sum_rem_bytes += r.stats.remote_total_bytes;
    sum_logical_bytes += r.stats.logical_read_bytes;
    sum_hit_bytes += r.stats.cache_resident_hit_bytes;
  }

  if (!lat.empty()) {
    row.first_trial_ms = lat.front();
    row.min_ms = *std::min_element(lat.begin(), lat.end());
    row.median_ms = ComputeMedian(lat);
    row.max_ms = *std::max_element(lat.begin(), lat.end());
    row.samples_ms = FormatSamples(lat);
    row.avg_remote_gets =
        static_cast<double>(sum_gets) / static_cast<double>(runs.size());
    row.avg_remote_bytes =
        static_cast<int64_t>(std::llround(static_cast<double>(sum_rem_bytes) / runs.size()));
  }
  if (row.total_block_lookups > 0) {
    row.block_hit_rate =
        static_cast<double>(row.total_resident_hits) / static_cast<double>(row.total_block_lookups);
  }
  if (sum_logical_bytes > 0) {
    row.byte_hit_rate =
        static_cast<double>(sum_hit_bytes) / static_cast<double>(sum_logical_bytes);
  }
  if (cache != nullptr) {
    row.hot_object_resident_blocks_after =
        cache->CountResidentBlocksForObject(hot_ns, hot_key, hot_ver);
    row.q2_hot_blocks_resident_after = CountResidentKeys(*cache, q2_hot_keys);
    row.cache_used_bytes_after = cache->SnapshotStats().used_bytes;
  }
  return row;
}

void RecordTrialsToLog(std::vector<TrialLogRow>* log_out,
                       const std::string& scenario,
                       const std::string& phase,
                       const std::string& mode_name,
                       bool included_in_summary,
                       const std::vector<std::string>& overlap_flags,
                       const std::vector<QueryRunResult>& runs) {
  for (size_t i = 0; i < runs.size(); ++i) {
    const auto& r = runs[i];
    const std::string ov = (i < overlap_flags.size()) ? overlap_flags[i] : "na";
    log_out->push_back(TrialLogRow{
        scenario,
        phase,
        mode_name,
        static_cast<int>(i),
        included_in_summary,
        ov,
        r.object_key,
        r.bound_version,
        r.start_rel_ms,
        r.end_rel_ms,
        r.e2e_ms,
        r.footer_ms,
        r.scan_ms,
        r.stats.logical_read_bytes,
        r.stats.cache_resident_hit_bytes,
        r.stats.inflight_wait_bytes,
        r.stats.coalesced_hole_bytes,
        r.stats.block_lookups,
        r.stats.cache_resident_hits,
        r.stats.inflight_wait_hits,
        r.stats.inflight_wait_failures,
        r.stats.cache_misses_claimed,
        r.stats.remote_total_gets,
        r.stats.remote_total_bytes,
        r.stats.remote_failed_gets,
        r.stats.remote_slot_waits,
        r.stats.host_read_overrun_count,
        r.stats.wakeup_late_count,
        r.stats.max_wakeup_overshoot_ms,
        r.stats.max_observed_backend_inflight,
        r.hot_object_resident_blocks_after,
        r.q2_hot_blocks_after,
        r.cache_used_bytes_after,
    });
  }
}

std::shared_ptr<prc::VersionedBlockCache> MakeCacheForMode(const ModeSpec& m) {
  if (!m.enabled) return nullptr;
  prc::BlockCacheConfig cfg;
  cfg.block_size = m.block_size;
  cfg.max_bytes = m.max_bytes;
  cfg.policy = m.policy;
  cfg.coalesce_missing_blocks = m.coalesce_missing;
  return std::make_shared<prc::VersionedBlockCache>(cfg);
}

}  // namespace

int main(int argc, char** argv) {
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;
  std::string natural_path = "data/yellow_tripdata_2024-01.parquet";
  std::string layout_path = "data/yellow_tripdata_2024-01_rg64k_zstd.parquet";
  std::string out_dir = "results/m2";

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--natural-file" && i + 1 < argc) {
      natural_path = argv[++i];
    } else if (arg == "--layout-file" && i + 1 < argc) {
      layout_path = argv[++i];
    } else if (arg == "--out-dir" && i + 1 < argc) {
      out_dir = argv[++i];
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      return 2;
    }
  }

  try {
    bool ecoqos_disabled_ok = false;
    uint32_t ecoqos_win32_err = 0;
#ifdef _WIN32
    PROCESS_POWER_THROTTLING_STATE pts{};
    pts.Version = PROCESS_POWER_THROTTLING_CURRENT_VERSION;
    pts.ControlMask = PROCESS_POWER_THROTTLING_EXECUTION_SPEED |
                      PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION;
    pts.StateMask = 0;
    if (SetProcessInformation(
            GetCurrentProcess(), ProcessPowerThrottling, &pts, sizeof(pts)) != 0) {
      ecoqos_disabled_ok = true;
    } else {
      ecoqos_win32_err = static_cast<uint32_t>(GetLastError());
    }
#endif
    std::cout << "[m2_bench] ecoqos_throttling_disabled="
              << (ecoqos_disabled_ok ? "true" : "false")
              << " win32_err=" << ecoqos_win32_err
              << " cpu_sse42=" << (prc::HasHardwareSse42() ? "true" : "false") << "\n";

    fs::create_directories(out_dir);

    std::cout << "[m2_bench] Verifying input Parquet SHA-256 & warming host page cache...\n";
    const auto nat_sha = ComputeFileSha256Hex(natural_path);
    if (nat_sha != kExpectedNaturalSha256) {
      throw std::runtime_error("Natural Parquet SHA-256 mismatch: " + nat_sha);
    }
    EnsureLayoutSampleExists(natural_path, layout_path);

    if (!arrow::internal::GetCpuThreadPool()->SetCapacity(4).ok()) {
      throw std::runtime_error("Failed to set CPU thread pool to 4");
    }
    if (!arrow::io::SetIOThreadPoolCapacity(8).ok()) {
      throw std::runtime_error("Failed to set IO thread pool to 8");
    }
    auto io_pool_8 = arrow::internal::ThreadPool::Make(8).ValueOrDie();
    auto io_pool_2 = arrow::internal::ThreadPool::Make(2).ValueOrDie();
    auto io_pool_1 = arrow::internal::ThreadPool::Make(1).ValueOrDie();
    arrow::io::IOContext io_ctx_8(arrow::default_memory_pool(), io_pool_8.get());
    arrow::io::IOContext io_ctx_2(arrow::default_memory_pool(), io_pool_2.get());
    arrow::io::IOContext io_ctx_1(arrow::default_memory_pool(), io_pool_1.get());

    // Shared 8-slot simulated network backend (35 ms TTFB + 128 MiB/s per connection).
    // Never calls ResetMetrics() between queries; 100% reconciled against m2_trials.csv.
    prc::SimulatedNetworkConfig net_cfg;
    net_cfg.scope = prc::BandwidthScope::kPerConnection;
    net_cfg.target_ttfb_ms = 35.0;
    net_cfg.target_bandwidth_mib_s = 128.0;
    net_cfg.max_concurrent_requests = 8;
    auto shared_backend = std::make_shared<prc::SimulatedNetworkBackend>(net_cfg);

    prc::VersionedObjectStore store;
    const std::string kNs = "lake";
    const std::string kHotKey = "hot_trips_rg64k.parquet";
    const std::string kHotVer = "gen_v1";

    auto pub_hot = store.PublishVersion(
        prc::SimulatedFileOriginHandle::Open(kNs, kHotKey, kHotVer, layout_path, shared_backend)
            .ValueOrDie());
    if (!pub_hot.ok()) throw std::runtime_error(pub_hot.ToString());

    // 16 distinct cold partitions: 0..5 for Scenario 1, 6..10 for Scenario 2, 11..15 for Scenario 4.
    for (int p = 0; p < 16; ++p) {
      const std::string cold_key = "cold_part_" + std::to_string(p) + ".parquet";
      auto pub_c = store.PublishVersion(
          prc::SimulatedFileOriginHandle::Open(
              kNs, cold_key, "gen_cold_v1", natural_path, shared_backend)
              .ValueOrDie());
      if (!pub_c.ok()) throw std::runtime_error(pub_c.ToString());
    }

    const QuerySpec q1_scan{QueryId::kQ1JfkHighFare4Col, "Q1_jfk_high_fare_4col", {1, 7, 10, 16}};
    const QuerySpec q2_hot{
        QueryId::kQ2MidJanWindow6Col, "Q2_mid_jan_window_6col", {0, 1, 4, 7, 8, 13}};
    const auto arrow_defaults = arrow::io::CacheOptions::Defaults();

    const std::vector<ModeSpec> primary_modes = {
        {"no_cross_query_cache", false, prc::EvictionPolicy::kLru, 0, 0, false},
        {"lru_16mib", true, prc::EvictionPolicy::kLru, 1024 * 1024, 16 * 1024 * 1024, false},
        {"s3fifo_16mib", true, prc::EvictionPolicy::kS3Fifo, 1024 * 1024, 16 * 1024 * 1024, false},
    };

    std::vector<PhaseSummaryRow> summaries;
    std::vector<TrialLogRow> trial_logs;

    // Discover the exact 13 BlockKeys touched by Hot Q2 on an isolated 0-latency probe store
    // BEFORE snapshotting shared_backend, so Q2 hot-set retention is tracked independently of Q1.
    std::vector<prc::BlockKey> q2_hot_keys;
    {
      prc::SimulatedNetworkConfig probe_net_cfg;
      probe_net_cfg.scope = prc::BandwidthScope::kPerConnection;
      probe_net_cfg.target_ttfb_ms = 0.0;
      probe_net_cfg.target_bandwidth_mib_s = 100000.0;
      probe_net_cfg.max_concurrent_requests = 8;
      auto probe_backend = std::make_shared<prc::SimulatedNetworkBackend>(probe_net_cfg);
      prc::VersionedObjectStore probe_store;
      auto probe_origin =
          prc::SimulatedFileOriginHandle::Open(kNs, kHotKey, kHotVer, layout_path, probe_backend)
              .ValueOrDie();
      const int64_t hot_fsize = probe_origin->file_size();
      if (!probe_store.PublishVersion(probe_origin).ok()) {
        throw std::runtime_error("Failed to publish probe hot origin");
      }
      prc::BlockCacheConfig probe_cfg;
      probe_cfg.block_size = 1024 * 1024;
      probe_cfg.max_bytes = 64 * 1024 * 1024;
      probe_cfg.policy = prc::EvictionPolicy::kLru;
      auto probe_cache = std::make_shared<prc::VersionedBlockCache>(probe_cfg);
      (void)RunParquetQueryOnStore(probe_store,
                                   kNs,
                                   kHotKey,
                                   q2_hot,
                                   probe_cache,
                                   io_ctx_8,
                                   arrow_defaults,
                                   SteadyClock::now());
      const int64_t num_hot_obj_blocks =
          (hot_fsize + probe_cfg.block_size - 1) / probe_cfg.block_size;
      for (int64_t b = 0; b < num_hot_obj_blocks; ++b) {
        prc::BlockKey cand{kNs, kHotKey, kHotVer, b * probe_cfg.block_size};
        if (probe_cache->ContainsBlock(cand)) {
          q2_hot_keys.push_back(std::move(cand));
        }
      }
      if (q2_hot_keys.size() != 13) {
        throw std::runtime_error("Expected exactly 13 Q2 hot block keys, got " +
                                 std::to_string(q2_hot_keys.size()));
      }
    }

    const auto backend_snap_start = shared_backend->SnapshotMetrics();

    // ---------------- Scenario 1: Mixed Hot Q2 + Concurrent Cold Scan (Pre / During / Post) ----------------
    // Background thread scans 6 distinct cold partitions (195.9 MiB, ~1.25-1.55s) while 5 Hot Q2
    // queries launch on a shared 200 ms wall-clock schedule so all 5/5 genuinely overlap the scan!
    std::cout << "[m2_bench] Running Scenario 1: mixed_hot_with_concurrent_scan_16mib...\n";
    for (const auto& mode : primary_modes) {
      auto cache = MakeCacheForMode(mode);
      const auto scenario_t0 = SteadyClock::now();

      std::vector<QueryRunResult> warm_runs;
      for (int w = 0; w < 3; ++w) {
        warm_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      RecordTrialsToLog(&trial_logs,
                        "mixed_hot_with_concurrent_scan_16mib",
                        "0_warmup_hot",
                        mode.mode_name,
                        /*included_in_summary=*/false,
                        {},
                        warm_runs);

      // Phase 1: pre_scan (N=5 Hot Q2)
      std::vector<QueryRunResult> pre_runs;
      for (int i = 0; i < 5; ++i) {
        pre_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      summaries.push_back(SummarizeTrials("mixed_hot_with_concurrent_scan_16mib",
                                          "1_pre_scan_hot",
                                          mode,
                                          pre_runs,
                                          /*overlapped_trials=*/0,
                                          cache,
                                          kNs,
                                          kHotKey,
                                          kHotVer,
                                          q2_hot_keys));
      RecordTrialsToLog(&trial_logs,
                        "mixed_hot_with_concurrent_scan_16mib",
                        "1_pre_scan_hot",
                        mode.mode_name,
                        /*included_in_summary=*/true,
                        std::vector<std::string>(5, "false"),
                        pre_runs);

      // Phase 2: during_scan (6 cold partitions in background + 5 Hot Q2 on 200 ms cadence)
      constexpr int kBgColdPartitions = 6;
      std::vector<QueryRunResult> bg_scans(kBgColdPartitions);
      std::latch scan_started(1);
      std::thread scan_thread([&]() {
        scan_started.count_down();
        for (int s = 0; s < kBgColdPartitions; ++s) {
          bg_scans[s] = RunParquetQueryOnStore(
              store,
              kNs,
              "cold_part_" + std::to_string(s) + ".parquet",
              q1_scan,
              cache,
              io_ctx_8,
              arrow_defaults,
              scenario_t0,
              q2_hot_keys);
        }
      });

      scan_started.wait();
      prc::PreciseSleepForMs(25.0);
      const auto hot_sched_t0 = SteadyClock::now();

      std::vector<QueryRunResult> during_runs;
      for (int i = 0; i < 5; ++i) {
        const auto target_tp = hot_sched_t0 + std::chrono::milliseconds(i * 200);
        if (SteadyClock::now() < target_tp) {
          prc::PreciseSleepUntil(target_tp);
        }
        during_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      scan_thread.join();

      int overlapped_cnt = 0;
      std::vector<std::string> overlap_flags;
      for (const auto& r : during_runs) {
        bool ov = false;
        for (const auto& bg : bg_scans) {
          if (r.start_tp < bg.end_tp && r.end_tp > bg.start_tp) {
            ov = true;
            break;
          }
        }
        if (ov) ++overlapped_cnt;
        overlap_flags.push_back(ov ? "true" : "false");
      }
      if (overlapped_cnt != 5) {
        throw std::runtime_error(
            "Expected all 5/5 during_scan hot queries to overlap active background scan in mode " +
            mode.mode_name + ", got " + std::to_string(overlapped_cnt));
      }

      summaries.push_back(SummarizeTrials("mixed_hot_with_concurrent_scan_16mib",
                                          "2_during_scan_hot",
                                          mode,
                                          during_runs,
                                          overlapped_cnt,
                                          cache,
                                          kNs,
                                          kHotKey,
                                          kHotVer,
                                          q2_hot_keys));
      RecordTrialsToLog(&trial_logs,
                        "mixed_hot_with_concurrent_scan_16mib",
                        "2_during_scan_hot",
                        mode.mode_name,
                        /*included_in_summary=*/true,
                        overlap_flags,
                        during_runs);
      RecordTrialsToLog(&trial_logs,
                        "mixed_hot_with_concurrent_scan_16mib",
                        "2_during_bg_cold_scan",
                        mode.mode_name,
                        /*included_in_summary=*/false,
                        {},
                        bg_scans);

      // Phase 3: post_scan_hot (N=5 Hot Q2 strictly after background scan_thread joined)
      std::vector<QueryRunResult> post_runs;
      for (int i = 0; i < 5; ++i) {
        post_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      summaries.push_back(SummarizeTrials("mixed_hot_with_concurrent_scan_16mib",
                                          "3_post_scan_hot",
                                          mode,
                                          post_runs,
                                          /*overlapped_trials=*/0,
                                          cache,
                                          kNs,
                                          kHotKey,
                                          kHotVer,
                                          q2_hot_keys));
      RecordTrialsToLog(&trial_logs,
                        "mixed_hot_with_concurrent_scan_16mib",
                        "3_post_scan_hot",
                        mode.mode_name,
                        /*included_in_summary=*/true,
                        std::vector<std::string>(5, "false"),
                        post_runs);
    }

    // ---------------- Scenario 2: Periodic [1 Cold Scan -> 1 Hot Q2] x 5 Cycles ----------------
    std::cout << "[m2_bench] Running Scenario 2: periodic_scan_interleaved_16mib...\n";
    for (const auto& mode : primary_modes) {
      auto cache = MakeCacheForMode(mode);
      const auto scenario_t0 = SteadyClock::now();
      std::vector<QueryRunResult> warm_runs;
      for (int w = 0; w < 3; ++w) {
        warm_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      RecordTrialsToLog(&trial_logs,
                        "periodic_scan_interleaved_16mib",
                        "0_warmup_hot",
                        mode.mode_name,
                        /*included_in_summary=*/false,
                        {},
                        warm_runs);

      std::vector<QueryRunResult> periodic_cold_scans;
      std::vector<QueryRunResult> post_each_scan_hot;
      for (int c = 0; c < 5; ++c) {
        const std::string cold_key = "cold_part_" + std::to_string(6 + c) + ".parquet";
        periodic_cold_scans.push_back(RunParquetQueryOnStore(
            store, kNs, cold_key, q1_scan, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
        post_each_scan_hot.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      summaries.push_back(SummarizeTrials("periodic_scan_interleaved_16mib",
                                          "post_each_cold_scan_hot",
                                          mode,
                                          post_each_scan_hot,
                                          /*overlapped_trials=*/0,
                                          cache,
                                          kNs,
                                          kHotKey,
                                          kHotVer,
                                          q2_hot_keys));
      RecordTrialsToLog(&trial_logs,
                        "periodic_scan_interleaved_16mib",
                        "periodic_bg_cold_scan",
                        mode.mode_name,
                        /*included_in_summary=*/false,
                        {},
                        periodic_cold_scans);
      RecordTrialsToLog(&trial_logs,
                        "periodic_scan_interleaved_16mib",
                        "post_each_cold_scan_hot",
                        mode.mode_name,
                        /*included_in_summary=*/true,
                        std::vector<std::string>(5, "false"),
                        post_each_scan_hot);
    }

    // ---------------- Scenario 3: Pure Hot Point Queries Without Scan (Tie Boundary) ----------------
    std::cout << "[m2_bench] Running Scenario 3: pure_hot_no_scan_16mib...\n";
    for (const auto& mode : primary_modes) {
      auto cache = MakeCacheForMode(mode);
      const auto scenario_t0 = SteadyClock::now();
      std::vector<QueryRunResult> warm_runs;
      for (int w = 0; w < 3; ++w) {
        warm_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      RecordTrialsToLog(&trial_logs,
                        "pure_hot_no_scan_16mib",
                        "0_warmup_hot",
                        mode.mode_name,
                        /*included_in_summary=*/false,
                        {},
                        warm_runs);

      std::vector<QueryRunResult> hot_runs;
      for (int i = 0; i < 5; ++i) {
        hot_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      summaries.push_back(SummarizeTrials("pure_hot_no_scan_16mib",
                                          "steady_hot_only",
                                          mode,
                                          hot_runs,
                                          /*overlapped_trials=*/0,
                                          cache,
                                          kNs,
                                          kHotKey,
                                          kHotVer,
                                          q2_hot_keys));
      RecordTrialsToLog(&trial_logs,
                        "pure_hot_no_scan_16mib",
                        "steady_hot_only",
                        mode.mode_name,
                        /*included_in_summary=*/true,
                        std::vector<std::string>(5, "false"),
                        hot_runs);
    }

    // ---------------- Scenario 4: Pure One-Shot Cold Scans (Negative Boundary) ----------------
    std::cout << "[m2_bench] Running Scenario 4: pure_cold_oneshot_scan_16mib...\n";
    for (const auto& mode : primary_modes) {
      auto cache = MakeCacheForMode(mode);
      const auto scenario_t0 = SteadyClock::now();
      std::vector<QueryRunResult> cold_runs;
      for (int i = 0; i < 5; ++i) {
        const std::string cold_key = "cold_part_" + std::to_string(11 + i) + ".parquet";
        cold_runs.push_back(RunParquetQueryOnStore(
            store, kNs, cold_key, q1_scan, cache, io_ctx_8, arrow_defaults, scenario_t0, q2_hot_keys));
      }
      summaries.push_back(SummarizeTrials("pure_cold_oneshot_scan_16mib",
                                          "oneshot_cold_scan",
                                          mode,
                                          cold_runs,
                                          /*overlapped_trials=*/0,
                                          cache,
                                          kNs,
                                          kHotKey,
                                          kHotVer,
                                          q2_hot_keys));
      RecordTrialsToLog(&trial_logs,
                        "pure_cold_oneshot_scan_16mib",
                        "oneshot_cold_scan",
                        mode.mode_name,
                        /*included_in_summary=*/true,
                        std::vector<std::string>(5, "false"),
                        cold_runs);
    }

    // ---------------- Diagnostic Sweep: io_threads (1/2/8) & hole coalescing budgets ----------------
    std::cout << "[m2_bench] Running diagnostic sweep (io_threads=1/2/8 & coalesce budgets)...\n";
    struct DiagRow {
      std::string diag_case;
      int io_threads = 0;
      bool coalesce_switch = false;
      int64_t max_hole_bytes = 0;
      double max_overread_ratio = 0.0;
      int trials = 0;
      double median_ms = 0.0;
      int64_t avg_remote_gets = 0;
      int64_t avg_remote_bytes = 0;
      int64_t avg_coalesced_hole_bytes = 0;
      int peak_backend_inflight = 0;
      std::string gets_samples;
      std::string samples_ms;
    };
    std::vector<DiagRow> diag_rows;

    // 1) Cold Q2 through S3-FIFO with io_threads = 1, 2, 8
    for (int threads : {1, 2, 8}) {
      const auto& ctx = (threads == 1) ? io_ctx_1 : (threads == 2 ? io_ctx_2 : io_ctx_8);
      const auto diag_t0 = SteadyClock::now();
      std::vector<QueryRunResult> druns;
      std::vector<double> lats;
      std::vector<int64_t> gets_vec;
      int64_t sum_gets = 0;
      int64_t sum_bytes = 0;
      int max_inf = 0;
      for (int i = 0; i < 3; ++i) {
        ModeSpec m{
            "s3fifo_16mib", true, prc::EvictionPolicy::kS3Fifo, 1024 * 1024, 16 * 1024 * 1024, false};
        auto c = MakeCacheForMode(m);
        auto r = RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, c, ctx, arrow_defaults, diag_t0, q2_hot_keys);
        druns.push_back(r);
        lats.push_back(r.e2e_ms);
        gets_vec.push_back(r.stats.remote_total_gets);
        sum_gets += r.stats.remote_total_gets;
        sum_bytes += r.stats.remote_total_bytes;
        max_inf = std::max(max_inf, r.stats.max_observed_backend_inflight);
      }
      RecordTrialsToLog(&trial_logs,
                        "diag_cold_q2_io_threads_sweep",
                        "io_threads_" + std::to_string(threads),
                        "s3fifo_16mib",
                        /*included_in_summary=*/false,
                        {},
                        druns);
      diag_rows.push_back(DiagRow{
          "cold_q2_io_threads_sweep",
          threads,
          false,
          0,
          0.0,
          3,
          ComputeMedian(lats),
          static_cast<int64_t>(std::llround(sum_gets / 3.0)),
          static_cast<int64_t>(std::llround(sum_bytes / 3.0)),
          0,
          max_inf,
          FormatIntSamples(gets_vec),
          FormatSamples(lats),
      });
    }

    // 2) Partial-hit Q1 (after Q2 warmed 13 blocks in 7/2/4 MiB islands):
    //    Compare OFF, conservative (hole<=2MiB, ratio<=0.50), and wider (hole<=4MiB, ratio<=1.00).
    struct CoalDiagCfg {
      std::string label;
      bool en;
      int64_t max_hole;
      double max_ratio;
    };
    const std::vector<CoalDiagCfg> coal_cfgs = {
        {"coal_off", false, 0, 0.0},
        {"coal_on_2mib_50pct", true, 2 * 1024 * 1024, 0.50},
        {"coal_on_4mib_100pct", true, 4 * 1024 * 1024, 1.00},
    };
    for (const auto& cc : coal_cfgs) {
      const auto diag_t0 = SteadyClock::now();
      std::vector<QueryRunResult> warm_runs;
      std::vector<QueryRunResult> q1_runs;
      std::vector<double> lats;
      std::vector<int64_t> gets_vec;
      int64_t sum_gets = 0;
      int64_t sum_bytes = 0;
      int64_t sum_holes = 0;
      int max_inf = 0;
      for (int i = 0; i < 3; ++i) {
        prc::BlockCacheConfig cfg;
        cfg.block_size = 1024 * 1024;
        cfg.max_bytes = 64 * 1024 * 1024;
        cfg.policy = prc::EvictionPolicy::kS3Fifo;
        cfg.coalesce_missing_blocks = cc.en;
        cfg.max_coalesce_hole_bytes = cc.max_hole;
        cfg.max_coalesce_range_bytes = 16 * 1024 * 1024;
        cfg.max_coalesce_overread_ratio = cc.max_ratio;
        auto c = std::make_shared<prc::VersionedBlockCache>(cfg);
        warm_runs.push_back(RunParquetQueryOnStore(
            store, kNs, kHotKey, q2_hot, c, io_ctx_8, arrow_defaults, diag_t0, q2_hot_keys));
        auto r = RunParquetQueryOnStore(
            store, kNs, kHotKey, q1_scan, c, io_ctx_8, arrow_defaults, diag_t0, q2_hot_keys);
        q1_runs.push_back(r);
        lats.push_back(r.e2e_ms);
        gets_vec.push_back(r.stats.remote_total_gets);
        sum_gets += r.stats.remote_total_gets;
        sum_bytes += r.stats.remote_total_bytes;
        sum_holes += r.stats.coalesced_hole_bytes;
        max_inf = std::max(max_inf, r.stats.max_observed_backend_inflight);
      }
      RecordTrialsToLog(&trial_logs,
                        "diag_partial_hit_q1_after_q2_warm",
                        cc.label + "_warmup_q2",
                        "s3fifo_64mib",
                        /*included_in_summary=*/false,
                        {},
                        warm_runs);
      RecordTrialsToLog(&trial_logs,
                        "diag_partial_hit_q1_after_q2_warm",
                        cc.label,
                        "s3fifo_64mib",
                        /*included_in_summary=*/false,
                        {},
                        q1_runs);
      diag_rows.push_back(DiagRow{
          "partial_hit_q1_after_q2_warm",
          8,
          cc.en,
          cc.max_hole,
          cc.max_ratio,
          3,
          ComputeMedian(lats),
          static_cast<int64_t>(std::llround(sum_gets / 3.0)),
          static_cast<int64_t>(std::llround(sum_bytes / 3.0)),
          static_cast<int64_t>(std::llround(sum_holes / 3.0)),
          max_inf,
          FormatIntSamples(gets_vec),
          FormatSamples(lats),
      });
    }

    // Reconcile 100% of logged trial_logs rows against shared_backend->SnapshotMetrics()!
    const auto backend_snap_end = shared_backend->SnapshotMetrics();
    const int64_t delta_gets =
        backend_snap_end.total_requests - backend_snap_start.total_requests;
    const int64_t delta_bytes =
        backend_snap_end.total_bytes - backend_snap_start.total_bytes;
    const int64_t delta_failed =
        backend_snap_end.failed_requests - backend_snap_start.failed_requests;

    int64_t logged_all_gets = 0;
    int64_t logged_all_bytes = 0;
    int64_t logged_all_failed = 0;
    int64_t logged_summary_gets = 0;
    int64_t logged_summary_bytes = 0;
    for (const auto& t : trial_logs) {
      logged_all_gets += t.remote_gets;
      logged_all_bytes += t.remote_bytes;
      logged_all_failed += t.remote_failed_gets;
      if (t.included_in_summary) {
        logged_summary_gets += t.remote_gets;
        logged_summary_bytes += t.remote_bytes;
      }
    }
    if (delta_gets != logged_all_gets || delta_bytes != logged_all_bytes ||
        delta_failed != logged_all_failed) {
      throw std::runtime_error(
          "Logged m2_trials.csv sum diverged from shared backend delta! delta_gets=" +
          std::to_string(delta_gets) + " logged_gets=" + std::to_string(logged_all_gets) +
          " delta_bytes=" + std::to_string(delta_bytes) +
          " logged_bytes=" + std::to_string(logged_all_bytes));
    }
    std::cout << "[m2_bench] Reconciled 100% of backend traffic against m2_trials.csv: "
              << "total_rows=" << trial_logs.size()
              << " total_gets=" << delta_gets
              << " total_bytes=" << delta_bytes
              << " failed_gets=" << delta_failed << "\n";

    // Write CSV outputs cleanly via .tmp + rename.
    const fs::path summary_tmp = fs::path(out_dir) / "m2_comparison.csv.tmp";
    const fs::path summary_dst = fs::path(out_dir) / "m2_comparison.csv";
    {
      std::ofstream ofs(summary_tmp, std::ios::binary | std::ios::trunc);
      ofs << "scenario,phase,mode_name,block_size_bytes,cache_cap_bytes,trials,overlapped_trials,"
             "first_trial_ms,min_ms,median_ms,max_ms,p99_ms,"
             "total_block_lookups,total_resident_hits,total_inflight_waits,total_misses_claimed,"
             "block_hit_rate,byte_hit_rate,avg_remote_gets,avg_remote_bytes,"
             "hot_object_resident_blocks_after,q2_hot_blocks_resident_after,cache_used_bytes_after,samples_ms\n";
      ofs << std::fixed;
      for (const auto& s : summaries) {
        ofs << s.scenario << ',' << s.phase << ',' << s.mode_name << ','
            << s.block_size_bytes << ',' << s.cache_cap_bytes << ',' << s.trials << ','
            << s.overlapped_trials << ','
            << std::setprecision(2) << s.first_trial_ms << ',' << s.min_ms << ','
            << s.median_ms << ',' << s.max_ms << ",N/A,"
            << s.total_block_lookups << ',' << s.total_resident_hits << ','
            << s.total_inflight_waits << ',' << s.total_misses_claimed << ','
            << std::setprecision(4) << s.block_hit_rate << ',' << s.byte_hit_rate << ','
            << std::setprecision(1) << s.avg_remote_gets << ',' << s.avg_remote_bytes << ','
            << s.hot_object_resident_blocks_after << ',' << s.q2_hot_blocks_resident_after << ','
            << s.cache_used_bytes_after << ",\""
            << s.samples_ms << "\"\n";
      }
      ofs.flush();
      if (!ofs.good()) throw std::runtime_error("Failed writing m2_comparison.csv.tmp");
    }

    const fs::path trials_tmp = fs::path(out_dir) / "m2_trials.csv.tmp";
    const fs::path trials_dst = fs::path(out_dir) / "m2_trials.csv";
    {
      std::ofstream ofs(trials_tmp, std::ios::binary | std::ios::trunc);
      ofs << "scenario,phase,mode_name,trial_idx,included_in_summary,overlapped_bg_scan,"
             "object_key,immutable_version,start_rel_ms,end_rel_ms,e2e_ms,footer_ms,scan_ms,"
             "logical_read_bytes,resident_hit_bytes,inflight_wait_bytes,coalesced_hole_bytes,"
             "block_lookups,resident_hits,inflight_waits,inflight_wait_failures,misses_claimed,"
             "remote_gets,remote_bytes,remote_failed_gets,slot_waits,host_overruns,wakeup_lates,"
             "max_wakeup_overshoot_ms,peak_backend_inflight,"
             "hot_object_resident_blocks_after,q2_hot_blocks_after,cache_used_bytes_after\n";
      ofs << std::fixed << std::setprecision(2);
      for (const auto& t : trial_logs) {
        ofs << t.scenario << ',' << t.phase << ',' << t.mode_name << ',' << t.trial_idx << ','
            << (t.included_in_summary ? "true" : "false") << ',' << t.overlapped_bg_scan << ','
            << t.object_key << ',' << t.version << ',' << t.start_rel_ms << ',' << t.end_rel_ms
            << ',' << t.e2e_ms << ',' << t.footer_ms << ',' << t.scan_ms << ','
            << t.logical_read_bytes << ',' << t.resident_hit_bytes << ','
            << t.inflight_wait_bytes << ',' << t.coalesced_hole_bytes << ','
            << t.block_lookups << ',' << t.resident_hits << ',' << t.inflight_waits << ','
            << t.inflight_wait_failures << ',' << t.misses_claimed << ','
            << t.remote_gets << ',' << t.remote_bytes << ',' << t.remote_failed_gets << ','
            << t.slot_waits << ',' << t.host_overruns << ',' << t.wakeup_lates << ','
            << t.max_wakeup_overshoot_ms << ',' << t.peak_backend_inflight << ','
            << t.hot_object_resident_blocks_after << ',' << t.q2_hot_blocks_after << ','
            << t.cache_used_bytes_after << '\n';
      }
      ofs.flush();
      if (!ofs.good()) throw std::runtime_error("Failed writing m2_trials.csv.tmp");
    }

    const fs::path diag_tmp = fs::path(out_dir) / "m2_diag.csv.tmp";
    const fs::path diag_dst = fs::path(out_dir) / "m2_diag.csv";
    {
      std::ofstream ofs(diag_tmp, std::ios::binary | std::ios::trunc);
      ofs << "diag_case,io_threads,coalesce_missing_blocks,max_hole_bytes,max_overread_ratio,"
             "trials,median_ms,avg_remote_gets,avg_remote_bytes,avg_coalesced_hole_bytes,"
             "peak_backend_inflight,gets_samples,samples_ms\n";
      ofs << std::fixed << std::setprecision(2);
      for (const auto& d : diag_rows) {
        ofs << d.diag_case << ',' << d.io_threads << ','
            << (d.coalesce_switch ? "true" : "false") << ',' << d.max_hole_bytes << ','
            << d.max_overread_ratio << ',' << d.trials << ',' << d.median_ms << ','
            << d.avg_remote_gets << ',' << d.avg_remote_bytes << ','
            << d.avg_coalesced_hole_bytes << ',' << d.peak_backend_inflight << ",\""
            << d.gets_samples << "\",\"" << d.samples_ms << "\"\n";
      }
      ofs.flush();
      if (!ofs.good()) throw std::runtime_error("Failed writing m2_diag.csv.tmp");
    }

    const fs::path rec_tmp = fs::path(out_dir) / "m2_backend_reconcile.csv.tmp";
    const fs::path rec_dst = fs::path(out_dir) / "m2_backend_reconcile.csv";
    {
      std::ofstream ofs(rec_tmp, std::ios::binary | std::ios::trunc);
      ofs << "ecoqos_disabled_ok,ecoqos_win32_err,cpu_sse42,"
             "total_trial_rows,summary_trial_rows,"
             "backend_start_gets,backend_end_gets,backend_delta_gets,trials_all_sum_gets,trials_summary_sum_gets,"
             "backend_start_bytes,backend_end_bytes,backend_delta_bytes,trials_all_sum_bytes,trials_summary_sum_bytes,"
             "backend_delta_failed_gets,trials_all_sum_failed_gets,"
             "backend_host_overruns,backend_wakeup_lates,backend_max_wakeup_overshoot_ms\n";
      int64_t summary_rows = 0;
      for (const auto& t : trial_logs) {
        if (t.included_in_summary) ++summary_rows;
      }
      ofs << (ecoqos_disabled_ok ? "true" : "false") << ',' << ecoqos_win32_err << ','
          << (prc::HasHardwareSse42() ? "true" : "false") << ','
          << trial_logs.size() << ',' << summary_rows << ','
          << backend_snap_start.total_requests << ',' << backend_snap_end.total_requests << ','
          << delta_gets << ',' << logged_all_gets << ',' << logged_summary_gets << ','
          << backend_snap_start.total_bytes << ',' << backend_snap_end.total_bytes << ','
          << delta_bytes << ',' << logged_all_bytes << ',' << logged_summary_bytes << ','
          << delta_failed << ',' << logged_all_failed << ','
          << backend_snap_end.host_read_overrun_count << ','
          << backend_snap_end.wakeup_late_count << ','
          << std::fixed << std::setprecision(2) << backend_snap_end.max_wakeup_overshoot_ms << '\n';
      ofs.flush();
      if (!ofs.good()) throw std::runtime_error("Failed writing m2_backend_reconcile.csv.tmp");
    }

    fs::rename(summary_tmp, summary_dst);
    fs::rename(trials_tmp, trials_dst);
    fs::rename(diag_tmp, diag_dst);
    fs::rename(rec_tmp, rec_dst);

    std::cout << "[m2_bench] Completed cleanly (4 CSV files staged).\n";
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "[m2_bench] ERROR: " << ex.what() << "\n";
    return 1;
  }
}
