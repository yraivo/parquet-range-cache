#include "simulated_file.hpp"
#include "versioned_block_cache.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <bcrypt.h>
#include <psapi.h>
#pragma comment(lib, "bcrypt.lib")
#pragma comment(lib, "psapi.lib")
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
#include "arrow/buffer.h"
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

constexpr int64_t kMiB = 1024LL * 1024LL;

enum class QueryId {
  kQ1JfkHighFare4Col,
  kQ2MidJanWindow6Col,
  kQ3WeeklyThuAfternoon6Col,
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

  bool operator==(const QueryDigest& o) const = default;
};

QueryDigest g_expected_q3_digest{};
bool g_q3_digest_initialized = false;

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
  } else if (qid == QueryId::kQ2MidJanWindow6Col) {
    if (got.matched_rows != kExpectedQ2Rows ||
        got.agg1_exact != kExpectedQ2DistMilli ||
        got.agg2_exact != kExpectedQ2TipCents ||
        got.row_multiset_hash != kExpectedQ2RowHash) {
      throw std::runtime_error("Q2 result verification FAILED");
    }
  } else {
    if (!g_q3_digest_initialized) {
      if (got.matched_rows <= 0) {
        throw std::runtime_error("Q3 reference run matched 0 rows");
      }
      g_expected_q3_digest = got;
      g_q3_digest_initialized = true;
    } else if (!(got == g_expected_q3_digest)) {
      throw std::runtime_error("Q3 result verification FAILED");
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

void FlushAndCloseOrThrow(std::ofstream& os, const fs::path& path) {
  os.flush();
  os.close();
  if (!os) {
    throw std::runtime_error("Failed writing or closing CSV file: " + path.string());
  }
}

struct ProcessMemorySample {
  int64_t working_set_bytes = 0;
  int64_t peak_working_set_bytes = 0;
  int64_t private_bytes = 0;
  int64_t peak_pagefile_bytes = 0;
};

struct ProcessCpuSample {
  double user_ms = 0.0;
  double kernel_ms = 0.0;
  double total_ms = 0.0;
};

#ifdef _WIN32
ProcessMemorySample SampleProcessMemory() {
  PROCESS_MEMORY_COUNTERS_EX pmc{};
  pmc.cb = sizeof(pmc);
  if (GetProcessMemoryInfo(
          GetCurrentProcess(), reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&pmc), sizeof(pmc)) == 0) {
    throw std::runtime_error("GetProcessMemoryInfo failed");
  }
  ProcessMemorySample s;
  s.working_set_bytes = static_cast<int64_t>(pmc.WorkingSetSize);
  s.peak_working_set_bytes = static_cast<int64_t>(pmc.PeakWorkingSetSize);
  s.private_bytes = static_cast<int64_t>(pmc.PrivateUsage);
  s.peak_pagefile_bytes = static_cast<int64_t>(pmc.PeakPagefileUsage);
  return s;
}

double FileTimeToMs(const FILETIME& ft) {
  ULARGE_INTEGER ui{};
  ui.LowPart = ft.dwLowDateTime;
  ui.HighPart = ft.dwHighDateTime;
  return static_cast<double>(ui.QuadPart) / 10000.0;
}

ProcessCpuSample SampleProcessCpu() {
  FILETIME ft_create{}, ft_exit{}, ft_kernel{}, ft_user{};
  if (GetProcessTimes(GetCurrentProcess(), &ft_create, &ft_exit, &ft_kernel, &ft_user) == 0) {
    throw std::runtime_error("GetProcessTimes failed");
  }
  ProcessCpuSample s;
  s.user_ms = FileTimeToMs(ft_user);
  s.kernel_ms = FileTimeToMs(ft_kernel);
  s.total_ms = s.user_ms + s.kernel_ms;
  return s;
}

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

struct EcoQosState {
  bool disabled_ok = false;
  uint32_t win32_err = 0;
};

EcoQosState DisableEcoQosForProcess() {
  EcoQosState st;
#ifdef _WIN32
  PROCESS_POWER_THROTTLING_STATE pts{};
  pts.Version = PROCESS_POWER_THROTTLING_CURRENT_VERSION;
  pts.ControlMask = PROCESS_POWER_THROTTLING_EXECUTION_SPEED |
                    PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION;
  pts.StateMask = 0;
  if (SetProcessInformation(
          GetCurrentProcess(), ProcessPowerThrottling, &pts, sizeof(pts)) != 0) {
    st.disabled_ok = true;
  } else {
    st.win32_err = static_cast<uint32_t>(GetLastError());
  }
#endif
  return st;
}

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

  fs::create_directories(layout_path.parent_path());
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
  std::cout << "[m3_prepare] Generated 46-RG layout sample sha256=" << written_sha << "\n";
}

bool OverlapsAnyWeeklyThuWindow(int64_t min_us, int64_t max_us) {
  constexpr int64_t kJan01Us = 1704067200LL * 1'000'000LL;
  constexpr int64_t kDayUs = 86400LL * 1'000'000LL;
  // Four Thursdays in Jan 2024 (Jan 4, 11, 18, 25), 14:00-16:00 UTC each.
  for (int d : {3, 10, 17, 24}) {
    const int64_t w0 = kJan01Us + d * kDayUs + 14LL * 3600LL * 1'000'000LL;
    const int64_t w1 = kJan01Us + d * kDayUs + 16LL * 3600LL * 1'000'000LL;
    if (max_us >= w0 && min_us < w1) {
      return true;
    }
  }
  return false;
}

bool InAnyWeeklyThuWindow(int64_t ts_us) {
  return OverlapsAnyWeeklyThuWindow(ts_us, ts_us);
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
  } else if (qid == QueryId::kQ2MidJanWindow6Col) {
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
  } else {
    auto cc_ts = rg.ColumnChunk(1);
    if (cc_ts->is_stats_set() && cc_ts->statistics() && cc_ts->statistics()->HasMinMax()) {
      const auto* s = static_cast<const parquet::Int64Statistics*>(cc_ts->statistics().get());
      if (!OverlapsAnyWeeklyThuWindow(s->min(), s->max())) keep = false;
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
      const bool ts_ok = (qid == QueryId::kQ2MidJanWindow6Col)
                             ? (ts >= kJan15Us && ts < kJan18Us)
                             : InAnyWeeklyThuWindow(ts);
      if (ts_ok && dist >= 5.0 && tip > 0.0 && vend > 0 && pu > 0 && dol > 0) {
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

struct HotKeyPlacement {
  size_t resident_total = 0;
  size_t in_small = 0;
  size_t in_main = 0;
  size_t in_ghost = 0;
};

HotKeyPlacement InspectKeyPlacement(const prc::VersionedBlockCache* cache,
                                    const std::vector<prc::BlockKey>& keys) {
  HotKeyPlacement p;
  if (cache == nullptr) return p;
  for (const auto& k : keys) {
    bool is_s = false, is_m = false, is_g = false;
    if (prc::BlockCacheTestAccess::DebugInspectBlockForTesting(*cache, k, &is_s, &is_m,
                                                              &is_g, nullptr)) {
      if (is_g) {
        ++p.in_ghost;
      } else {
        ++p.resident_total;
        if (is_s) ++p.in_small;
        if (is_m) ++p.in_main;
      }
    }
  }
  return p;
}

struct QueryRunResult {
  SteadyClock::time_point start_tp{};
  SteadyClock::time_point end_tp{};
  double planned_start_rel_ms = -1.0;
  double start_rel_ms = 0.0;
  double end_rel_ms = 0.0;
  double e2e_ms = 0.0;
  double footer_ms = 0.0;
  double scan_ms = 0.0;
  int64_t logical_compressed_bytes = 0;
  std::string backend_label;
  std::string object_key;
  std::string bound_version;
  size_t hot_object_resident_blocks_after = 0;
  size_t q2_hot_blocks_after = 0;
  int64_t cache_used_bytes_after = 0;
  size_t expected_crc_entries_after = 0;
  prc::QueryStatsSnapshot stats;
};

QueryRunResult RunParquetQueryOnStore(
    const prc::VersionedObjectStore& store,
    const std::string& backend_label,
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
  res.backend_label = backend_label;
  res.object_key = object_key;
  res.bound_version = origin->immutable_version();
  if (maybe_cache != nullptr) {
    const auto csnap = maybe_cache->SnapshotStats();
    res.hot_object_resident_blocks_after =
        maybe_cache->CountResidentBlocksForObject(ns, "hot_trips_rg64k.parquet", "gen_v1");
    res.q2_hot_blocks_after = InspectKeyPlacement(maybe_cache.get(), q2_hot_keys).resident_total;
    res.cache_used_bytes_after = csnap.used_bytes;
    res.expected_crc_entries_after = csnap.expected_crc_entries;
  }
  res.stats = tracker->Snapshot();
  return res;
}

struct TrialLogRow {
  std::string backend_label;
  std::string suite;
  std::string phase;
  std::string mode_name;
  int trial_idx = 0;
  bool included_in_summary = false;
  std::string overlapped_bg_scan = "na";
  std::string object_key;
  std::string version;
  double planned_start_rel_ms = -1.0;
  double start_rel_ms = 0.0;
  double end_rel_ms = 0.0;
  double e2e_ms = 0.0;
  double footer_ms = 0.0;
  double scan_ms = 0.0;
  int64_t logical_read_bytes = 0;
  int64_t resident_hit_bytes = 0;
  int64_t inflight_wait_bytes = 0;
  int64_t block_align_extra_bytes = 0;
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
  size_t expected_crc_entries_after = 0;
};

void RecordTrials(std::vector<TrialLogRow>* log_out,
                  const std::string& suite,
                  const std::string& phase,
                  const std::string& mode_name,
                  bool included_in_summary,
                  const std::vector<std::string>& overlap_flags,
                  const std::vector<QueryRunResult>& runs) {
  for (size_t i = 0; i < runs.size(); ++i) {
    const auto& r = runs[i];
    const std::string ov = (i < overlap_flags.size()) ? overlap_flags[i] : "na";
    log_out->push_back(TrialLogRow{
        r.backend_label,
        suite,
        phase,
        mode_name,
        static_cast<int>(i),
        included_in_summary,
        ov,
        r.object_key,
        r.bound_version,
        r.planned_start_rel_ms,
        r.start_rel_ms,
        r.end_rel_ms,
        r.e2e_ms,
        r.footer_ms,
        r.scan_ms,
        r.stats.logical_read_bytes,
        r.stats.cache_resident_hit_bytes,
        r.stats.inflight_wait_bytes,
        r.stats.block_align_extra_bytes,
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
        r.expected_crc_entries_after,
    });
  }
}

void WriteTrialsCsvHeader(std::ostream& os) {
  os << "backend_label,suite,phase,mode_name,trial_idx,included_in_summary,overlapped_bg_scan,"
     << "object_key,immutable_version,planned_start_rel_ms,start_rel_ms,end_rel_ms,e2e_ms,"
     << "footer_ms,scan_ms,logical_read_bytes,resident_hit_bytes,inflight_wait_bytes,"
     << "block_align_extra_bytes,coalesced_hole_bytes,block_lookups,resident_hits,"
     << "inflight_waits,inflight_wait_failures,misses_claimed,remote_gets,remote_bytes,"
     << "remote_failed_gets,slot_waits,host_overruns,wakeup_lates,max_wakeup_overshoot_ms,"
     << "peak_backend_inflight,hot_object_resident_blocks_after,q2_hot_blocks_after,"
     << "cache_used_bytes_after,expected_crc_entries_after\n";
}

void WriteTrialsCsvRows(std::ostream& os, const std::vector<TrialLogRow>& rows) {
  os << std::fixed;
  for (const auto& t : rows) {
    os << t.backend_label << "," << t.suite << "," << t.phase << "," << t.mode_name << ","
       << t.trial_idx << "," << (t.included_in_summary ? "true" : "false") << ","
       << t.overlapped_bg_scan << "," << t.object_key << "," << t.version << ","
       << std::setprecision(2) << t.planned_start_rel_ms << "," << t.start_rel_ms << ","
       << t.end_rel_ms << "," << t.e2e_ms << ","
       << t.footer_ms << "," << t.scan_ms << "," << t.logical_read_bytes << ","
       << t.resident_hit_bytes << "," << t.inflight_wait_bytes << ","
       << t.block_align_extra_bytes << "," << t.coalesced_hole_bytes << "," << t.block_lookups
       << "," << t.resident_hits << "," << t.inflight_waits << "," << t.inflight_wait_failures
       << "," << t.misses_claimed << "," << t.remote_gets << "," << t.remote_bytes << ","
       << t.remote_failed_gets << "," << t.slot_waits << "," << t.host_overruns << ","
       << t.wakeup_lates << "," << std::setprecision(2) << t.max_wakeup_overshoot_ms << ","
       << t.peak_backend_inflight << "," << t.hot_object_resident_blocks_after << ","
       << t.q2_hot_blocks_after << "," << t.cache_used_bytes_after << ","
       << t.expected_crc_entries_after << "\n";
  }
}

struct BackendReconcileRow {
  std::string backend_label;
  bool ecoqos_disabled_ok = false;
  uint32_t ecoqos_win32_err = 0;
  bool cpu_sse42 = false;
  int total_trial_rows = 0;
  int summary_trial_rows = 0;
  int64_t backend_start_gets = 0;
  int64_t backend_end_gets = 0;
  int64_t backend_delta_gets = 0;
  int64_t trials_all_sum_gets = 0;
  int64_t trials_summary_sum_gets = 0;
  int64_t backend_start_bytes = 0;
  int64_t backend_end_bytes = 0;
  int64_t backend_delta_bytes = 0;
  int64_t trials_all_sum_bytes = 0;
  int64_t trials_summary_sum_bytes = 0;
  int64_t backend_delta_failed_gets = 0;
  int64_t trials_all_sum_failed_gets = 0;
  int64_t backend_host_overruns = 0;
  int64_t backend_wakeup_lates = 0;
  double backend_max_wakeup_overshoot_ms = 0.0;
};

BackendReconcileRow ReconcileBackendOrThrow(
    const std::string& label,
    const EcoQosState& eco,
    const prc::BackendMetricsSnapshot& start_snap,
    const prc::BackendMetricsSnapshot& end_snap,
    const std::vector<TrialLogRow>& all_rows) {
  BackendReconcileRow r;
  r.backend_label = label;
  r.ecoqos_disabled_ok = eco.disabled_ok;
  r.ecoqos_win32_err = eco.win32_err;
  r.cpu_sse42 = prc::HasHardwareSse42();
  r.backend_start_gets = start_snap.total_requests;
  r.backend_end_gets = end_snap.total_requests;
  r.backend_delta_gets = end_snap.total_requests - start_snap.total_requests;
  r.backend_start_bytes = start_snap.total_bytes;
  r.backend_end_bytes = end_snap.total_bytes;
  r.backend_delta_bytes = end_snap.total_bytes - start_snap.total_bytes;
  r.backend_delta_failed_gets = end_snap.failed_requests - start_snap.failed_requests;
  r.backend_host_overruns = end_snap.host_read_overrun_count - start_snap.host_read_overrun_count;
  r.backend_wakeup_lates = end_snap.wakeup_late_count - start_snap.wakeup_late_count;
  r.backend_max_wakeup_overshoot_ms = end_snap.max_wakeup_overshoot_ms;

  for (const auto& t : all_rows) {
    if (t.backend_label != label) continue;
    ++r.total_trial_rows;
    r.trials_all_sum_gets += t.remote_gets;
    r.trials_all_sum_bytes += t.remote_bytes;
    r.trials_all_sum_failed_gets += t.remote_failed_gets;
    if (t.included_in_summary) {
      ++r.summary_trial_rows;
      r.trials_summary_sum_gets += t.remote_gets;
      r.trials_summary_sum_bytes += t.remote_bytes;
    }
  }

  if (r.trials_all_sum_gets != r.backend_delta_gets ||
      r.trials_all_sum_bytes != r.backend_delta_bytes ||
      r.trials_all_sum_failed_gets != r.backend_delta_failed_gets) {
    std::ostringstream err;
    err << "Backend traffic reconciliation FAILED on [" << label << "]: backend_delta=("
        << r.backend_delta_gets << " gets, " << r.backend_delta_bytes << " bytes, "
        << r.backend_delta_failed_gets << " failed) vs trials_sum=(" << r.trials_all_sum_gets
        << " gets, " << r.trials_all_sum_bytes << " bytes, " << r.trials_all_sum_failed_gets
        << " failed)";
    throw std::runtime_error(err.str());
  }
  return r;
}

void WriteReconcileCsvHeader(std::ostream& os) {
  os << "backend_label,ecoqos_disabled_ok,ecoqos_win32_err,cpu_sse42,total_trial_rows,"
     << "summary_trial_rows,backend_start_gets,backend_end_gets,backend_delta_gets,"
     << "trials_all_sum_gets,trials_summary_sum_gets,backend_start_bytes,backend_end_bytes,"
     << "backend_delta_bytes,trials_all_sum_bytes,trials_summary_sum_bytes,"
     << "backend_delta_failed_gets,trials_all_sum_failed_gets,backend_host_overruns,"
     << "backend_wakeup_lates,backend_max_wakeup_overshoot_ms\n";
}

void WriteReconcileCsvRow(std::ostream& os, const BackendReconcileRow& r) {
  os << r.backend_label << "," << (r.ecoqos_disabled_ok ? "true" : "false") << ","
     << r.ecoqos_win32_err << "," << (r.cpu_sse42 ? "true" : "false") << ","
     << r.total_trial_rows << "," << r.summary_trial_rows << "," << r.backend_start_gets << ","
     << r.backend_end_gets << "," << r.backend_delta_gets << "," << r.trials_all_sum_gets << ","
     << r.trials_summary_sum_gets << "," << r.backend_start_bytes << "," << r.backend_end_bytes
     << "," << r.backend_delta_bytes << "," << r.trials_all_sum_bytes << ","
     << r.trials_summary_sum_bytes << "," << r.backend_delta_failed_gets << ","
     << r.trials_all_sum_failed_gets << "," << r.backend_host_overruns << ","
     << r.backend_wakeup_lates << "," << std::fixed << std::setprecision(2)
     << r.backend_max_wakeup_overshoot_ms << "\n";
}

std::vector<prc::BlockKey> DiscoverQ2HotKeys(const std::string& layout_path,
                                             const std::string& ns,
                                             const std::string& hot_key,
                                             const std::string& hot_ver,
                                             const arrow::io::IOContext& io_ctx) {
  prc::SimulatedNetworkConfig probe_net_cfg;
  probe_net_cfg.scope = prc::BandwidthScope::kZeroInjection;
  probe_net_cfg.max_concurrent_requests = 8;
  auto probe_backend = std::make_shared<prc::SimulatedNetworkBackend>(probe_net_cfg);
  prc::VersionedObjectStore probe_store;
  auto probe_origin =
      prc::SimulatedFileOriginHandle::Open(ns, hot_key, hot_ver, layout_path, probe_backend)
          .ValueOrDie();
  const int64_t hot_fsize = probe_origin->file_size();
  if (!probe_store.PublishVersion(probe_origin).ok()) {
    throw std::runtime_error("Failed to publish probe hot origin");
  }
  prc::BlockCacheConfig probe_cfg;
  probe_cfg.block_size = kMiB;
  probe_cfg.max_bytes = 64 * kMiB;
  probe_cfg.policy = prc::EvictionPolicy::kLru;
  auto probe_cache = std::make_shared<prc::VersionedBlockCache>(probe_cfg);
  const QuerySpec q2_hot{
      QueryId::kQ2MidJanWindow6Col, "Q2_mid_jan_window_6col", {0, 1, 4, 7, 8, 13}};
  (void)RunParquetQueryOnStore(probe_store,
                               "probe",
                               ns,
                               hot_key,
                               q2_hot,
                               probe_cache,
                               io_ctx,
                               arrow::io::CacheOptions::Defaults(),
                               SteadyClock::now());
  std::vector<prc::BlockKey> keys;
  const int64_t num_blocks = (hot_fsize + probe_cfg.block_size - 1) / probe_cfg.block_size;
  for (int64_t b = 0; b < num_blocks; ++b) {
    prc::BlockKey cand{ns, hot_key, hot_ver, b * probe_cfg.block_size};
    if (probe_cache->ContainsBlock(cand)) {
      keys.push_back(std::move(cand));
    }
  }
  if (keys.size() != 13) {
    throw std::runtime_error("Expected 13 Q2 hot block keys, got " + std::to_string(keys.size()));
  }
  return keys;
}

// ---------------- Subprocess Mode: Isolated Memory & Metadata Overhead Probe ----------------

int RunMemProbeSubprocess(const std::string& case_name,
                          const std::string& natural_path,
                          const std::string& mem_csv_path,
                          const std::string& trials_csv_path,
                          const std::string& reconcile_csv_path) {
  const auto eco = DisableEcoQosForProcess();
  if (!arrow::internal::GetCpuThreadPool()->SetCapacity(4).ok()) {
    throw std::runtime_error("Failed to set CPU thread pool to 4");
  }
  if (!arrow::io::SetIOThreadPoolCapacity(8).ok()) {
    throw std::runtime_error("Failed to set IO thread pool to 8");
  }
  auto io_pool_8 = arrow::internal::ThreadPool::Make(8).ValueOrDie();
  arrow::io::IOContext io_ctx_8(arrow::default_memory_pool(), io_pool_8.get());

  prc::SimulatedNetworkConfig zcfg;
  zcfg.scope = prc::BandwidthScope::kZeroInjection;
  zcfg.max_concurrent_requests = 8;
  auto backend = std::make_shared<prc::SimulatedNetworkBackend>(zcfg);
  const std::string backend_label = "mem_probe_" + case_name;

  // Publish identical 64-object catalog across all 3 memory probe cases.
  constexpr int kTotalPartitions = 64;
  const std::string kNs = "lake";
  prc::VersionedObjectStore store;
  for (int p = 0; p < kTotalPartitions; ++p) {
    const std::string okey = "mem_cold_part_" + std::to_string(p) + ".parquet";
    auto h = prc::SimulatedFileOriginHandle::Open(
                 kNs, okey, "gen_mem_v1", natural_path, backend)
                 .ValueOrDie();
    if (!store.PublishVersion(h).ok()) {
      throw std::runtime_error("PublishVersion failed in mem_probe");
    }
  }

  const bool use_cache = (case_name != "no_cache_unique_64keys");
  const bool repeat_same_key = (case_name == "s3fifo_16mib_repeat_1key");
  if (!use_cache && case_name != "no_cache_unique_64keys") {
    throw std::runtime_error("Unknown mem_probe case: " + case_name);
  }
  if (use_cache && !repeat_same_key && case_name != "s3fifo_16mib_unique_64keys") {
    throw std::runtime_error("Unknown mem_probe case: " + case_name);
  }

  std::shared_ptr<prc::VersionedBlockCache> cache;
  if (use_cache) {
    prc::BlockCacheConfig ccfg;
    ccfg.block_size = kMiB;
    ccfg.max_bytes = 16 * kMiB;
    ccfg.policy = prc::EvictionPolicy::kS3Fifo;
    ccfg.coalesce_missing_blocks = false;
    cache = std::make_shared<prc::VersionedBlockCache>(ccfg);
  }

  const auto mem_init = SampleProcessMemory();
  const auto snap_start = backend->SnapshotMetrics();
  const auto t0 = SteadyClock::now();

  struct MemCheckpointRow {
    int scans_completed = 0;
    int64_t resident_budget_bytes = 0;
    int64_t cache_used_bytes = 0;
    size_t resident_blocks = 0;
    size_t ghost_entries = 0;
    size_t inflight_entries = 0;
    size_t expected_crc_entries = 0;
    ProcessMemorySample mem;
    int64_t private_delta_from_init_bytes = 0;
    int64_t working_set_delta_from_init_bytes = 0;
  };

  auto capture_checkpoint = [&](int scans_done) {
    MemCheckpointRow row;
    row.scans_completed = scans_done;
    if (cache != nullptr) {
      const auto cs = cache->SnapshotStats();
      row.resident_budget_bytes = cs.max_bytes;
      row.cache_used_bytes = cs.used_bytes;
      row.resident_blocks = cs.resident_blocks;
      row.ghost_entries = cs.ghost_entries;
      row.inflight_entries = cs.inflight_entries;
      row.expected_crc_entries = cs.expected_crc_entries;
    }
    row.mem = SampleProcessMemory();
    row.private_delta_from_init_bytes = row.mem.private_bytes - mem_init.private_bytes;
    row.working_set_delta_from_init_bytes = row.mem.working_set_bytes - mem_init.working_set_bytes;
    return row;
  };

  std::vector<MemCheckpointRow> checkpoints;
  checkpoints.push_back(capture_checkpoint(0));

  const QuerySpec q1_scan{QueryId::kQ1JfkHighFare4Col, "Q1_jfk_high_fare_4col", {1, 7, 10, 16}};
  const auto arrow_defaults = arrow::io::CacheOptions::Defaults();

  std::vector<QueryRunResult> runs;
  runs.reserve(kTotalPartitions);
  for (int s = 0; s < kTotalPartitions; ++s) {
    const int key_idx = repeat_same_key ? 0 : s;
    const std::string okey = "mem_cold_part_" + std::to_string(key_idx) + ".parquet";
    runs.push_back(RunParquetQueryOnStore(
        store, backend_label, kNs, okey, q1_scan, cache, io_ctx_8, arrow_defaults, t0));
    const int done = s + 1;
    if (done == 1 || done == 8 || done == 16 || done == 32 || done == 64) {
      checkpoints.push_back(capture_checkpoint(done));
    }
  }

  std::vector<TrialLogRow> trial_rows;
  RecordTrials(&trial_rows,
               "memory_overhead_probe",
               case_name,
               case_name,
               /*included_in_summary=*/false,
               {},
               runs);
  const auto snap_end = backend->SnapshotMetrics();
  const auto rec_row = ReconcileBackendOrThrow(backend_label, eco, snap_start, snap_end, trial_rows);

  const bool write_mem_header = !fs::exists(mem_csv_path) || fs::file_size(mem_csv_path) == 0;
  {
    std::ofstream mos(mem_csv_path, std::ios::app);
    if (!mos) throw std::runtime_error("Cannot open " + mem_csv_path);
    if (write_mem_header) {
      mos << "case_name,scans_completed,resident_budget_bytes,cache_used_bytes,resident_blocks,"
          << "ghost_entries,inflight_entries,expected_crc_entries,working_set_bytes,"
          << "peak_working_set_bytes,private_bytes,peak_pagefile_bytes,"
          << "working_set_delta_from_init_bytes,private_delta_from_init_bytes\n";
    }
    for (const auto& c : checkpoints) {
      mos << case_name << "," << c.scans_completed << "," << c.resident_budget_bytes << ","
          << c.cache_used_bytes << "," << c.resident_blocks << "," << c.ghost_entries << ","
          << c.inflight_entries << "," << c.expected_crc_entries << ","
          << c.mem.working_set_bytes << "," << c.mem.peak_working_set_bytes << ","
          << c.mem.private_bytes << "," << c.mem.peak_pagefile_bytes << ","
          << c.working_set_delta_from_init_bytes << "," << c.private_delta_from_init_bytes << "\n";
    }
    FlushAndCloseOrThrow(mos, mem_csv_path);
  }

  const bool write_trials_header =
      !fs::exists(trials_csv_path) || fs::file_size(trials_csv_path) == 0;
  {
    std::ofstream tos(trials_csv_path, std::ios::app);
    if (!tos) throw std::runtime_error("Cannot open " + trials_csv_path);
    if (write_trials_header) WriteTrialsCsvHeader(tos);
    WriteTrialsCsvRows(tos, trial_rows);
    FlushAndCloseOrThrow(tos, trials_csv_path);
  }

  const bool write_rec_header =
      !fs::exists(reconcile_csv_path) || fs::file_size(reconcile_csv_path) == 0;
  {
    std::ofstream ros(reconcile_csv_path, std::ios::app);
    if (!ros) throw std::runtime_error("Cannot open " + reconcile_csv_path);
    if (write_rec_header) WriteReconcileCsvHeader(ros);
    WriteReconcileCsvRow(ros, rec_row);
    FlushAndCloseOrThrow(ros, reconcile_csv_path);
  }

  const auto& fin = checkpoints.back();
  std::cout << "[m3_mem_probe] case=" << case_name << " scans=64"
            << " used_bytes=" << fin.cache_used_bytes
            << " expected_crc_entries=" << fin.expected_crc_entries
            << " peak_ws_mib=" << std::fixed << std::setprecision(2)
            << (static_cast<double>(fin.mem.peak_working_set_bytes) / static_cast<double>(kMiB))
            << " peak_private_mib="
            << (static_cast<double>(fin.mem.peak_pagefile_bytes) / static_cast<double>(kMiB))
            << "\n";
  return 0;
}

// ---------------- Main M3 Ablation Suite (Ablations 1, 2, 3 + Zero-Latency CPU) ----------------

int RunMainAblationSuite(const std::string& natural_path,
                         const std::string& layout_path,
                         const std::string& out_dir) {
  const auto eco = DisableEcoQosForProcess();
  std::cout << "[m3_bench] ecoqos_throttling_disabled=" << (eco.disabled_ok ? "true" : "false")
            << " win32_err=" << eco.win32_err
            << " cpu_sse42=" << (prc::HasHardwareSse42() ? "true" : "false") << "\n";

  fs::create_directories(out_dir);

  if (!arrow::internal::GetCpuThreadPool()->SetCapacity(4).ok()) {
    throw std::runtime_error("Failed to set CPU thread pool to 4");
  }
  if (!arrow::io::SetIOThreadPoolCapacity(8).ok()) {
    throw std::runtime_error("Failed to set IO thread pool to 8");
  }
  auto io_pool_8 = arrow::internal::ThreadPool::Make(8).ValueOrDie();
  arrow::io::IOContext io_ctx_8(arrow::default_memory_pool(), io_pool_8.get());

  const std::string kNs = "lake";
  const std::string kHotKey = "hot_trips_rg64k.parquet";
  const std::string kHotVer = "gen_v1";

  const auto q2_hot_keys = DiscoverQ2HotKeys(layout_path, kNs, kHotKey, kHotVer, io_ctx_8);

  const QuerySpec q1_scan{QueryId::kQ1JfkHighFare4Col, "Q1_jfk_high_fare_4col", {1, 7, 10, 16}};
  const QuerySpec q2_hot{
      QueryId::kQ2MidJanWindow6Col, "Q2_mid_jan_window_6col", {0, 1, 4, 7, 8, 13}};
  const QuerySpec q3_weekly_scattered{
      QueryId::kQ3WeeklyThuAfternoon6Col, "Q3_weekly_thu_afternoon_6col", {0, 1, 4, 7, 8, 13}};

  // Initialize & cross-verify Q3 truth on BOTH the unpruned 3-RG natural file and pruned 46-RG file,
  // and extract the exact Q3 warm BlockKeys BEFORE snapshotting main_suite backends.
  std::vector<prc::BlockKey> q3_warm_keys;
  {
    prc::SimulatedNetworkConfig pcfg{prc::BandwidthScope::kZeroInjection, 0.0, 0.0, 8};
    auto pback = std::make_shared<prc::SimulatedNetworkBackend>(pcfg);
    prc::VersionedObjectStore pstore;
    auto nat_origin =
        prc::SimulatedFileOriginHandle::Open(kNs, "q3_nat.parquet", "gen_nat", natural_path, pback)
            .ValueOrDie();
    auto lay_origin =
        prc::SimulatedFileOriginHandle::Open(kNs, kHotKey, kHotVer, layout_path, pback)
            .ValueOrDie();
    const int64_t hot_fsize = lay_origin->file_size();
    if (!pstore.PublishVersion(nat_origin).ok() || !pstore.PublishVersion(lay_origin).ok()) {
      throw std::runtime_error("Publish Q3 probe failed");
    }
    // First run on unpruned 3-RG natural file establishes ground-truth digest; second run on 46-RG verifies!
    (void)RunParquetQueryOnStore(
        pstore, "q3_probe_nat", kNs, "q3_nat.parquet", q3_weekly_scattered, nullptr, io_ctx_8,
        arrow::io::CacheOptions::Defaults(), SteadyClock::now());
    (void)RunParquetQueryOnStore(
        pstore, "q3_probe_direct", kNs, kHotKey, q3_weekly_scattered, nullptr, io_ctx_8,
        arrow::io::CacheOptions::Defaults(), SteadyClock::now());
    prc::BlockCacheConfig ccfg{kMiB, 64 * kMiB, prc::EvictionPolicy::kLru, false};
    auto pcache = std::make_shared<prc::VersionedBlockCache>(ccfg);
    (void)RunParquetQueryOnStore(
        pstore, "q3_probe_cached", kNs, kHotKey, q3_weekly_scattered, pcache, io_ctx_8,
        arrow::io::CacheOptions::Defaults(), SteadyClock::now());
    const int64_t num_blocks = (hot_fsize + kMiB - 1) / kMiB;
    std::ostringstream blk_list;
    for (int64_t b = 0; b < num_blocks; ++b) {
      prc::BlockKey cand{kNs, kHotKey, kHotVer, b * kMiB};
      if (pcache->ContainsBlock(cand)) {
        if (!q3_warm_keys.empty()) blk_list << ";";
        blk_list << b;
        q3_warm_keys.push_back(std::move(cand));
      }
    }
    std::cout << "[m3_bench] Initialized & cross-verified Q3 truth (3-RG vs 46-RG):"
              << " matched_rows=" << g_expected_q3_digest.matched_rows
              << " agg1=" << g_expected_q3_digest.agg1_exact
              << " agg2=" << g_expected_q3_digest.agg2_exact
              << " hash=0x" << std::hex << g_expected_q3_digest.row_multiset_hash << std::dec
              << " warm_blocks=" << q3_warm_keys.size()
              << " block_indices=[" << blk_list.str() << "]\n";
  }

  auto arrow_defaults = arrow::io::CacheOptions::Defaults();
  arrow_defaults.lazy = false;
  arrow_defaults.prefetch_limit = 0;

  auto arrow_net_metrics = arrow::io::CacheOptions::MakeFromNetworkMetrics(35, 128);
  arrow_net_metrics.lazy = false;
  arrow_net_metrics.prefetch_limit = 0;

  // Control preset: isolates hole_size_limit=4.48 MiB while keeping range_size_limit=32 MiB.
  auto arrow_hole448_range32m = arrow_defaults;
  arrow_hole448_range32m.hole_size_limit = arrow_net_metrics.hole_size_limit;

  // Three reconciled backends: per-connection slow net, shared-bandwidth slow net, zero-injection local.
  prc::SimulatedNetworkConfig per_conn_cfg{prc::BandwidthScope::kPerConnection, 35.0, 128.0, 8};
  prc::SimulatedNetworkConfig shared_pipe_cfg{prc::BandwidthScope::kGlobalShared, 35.0, 256.0, 8};
  prc::SimulatedNetworkConfig zero_lat_cfg{prc::BandwidthScope::kZeroInjection, 0.0, 0.0, 8};

  const std::string kPerConnLabel = "sim_per_conn_35ms_128mibs";
  const std::string kSharedPipeLabel = "sim_global_shared_35ms_256mibs";
  const std::string kZeroLatLabel = "local_zero_injection";

  auto per_conn_backend = std::make_shared<prc::SimulatedNetworkBackend>(per_conn_cfg);
  auto shared_pipe_backend = std::make_shared<prc::SimulatedNetworkBackend>(shared_pipe_cfg);
  auto zero_lat_backend = std::make_shared<prc::SimulatedNetworkBackend>(zero_lat_cfg);

  auto populate_store_for_backend = [&](prc::VersionedObjectStore* s,
                                        const std::shared_ptr<prc::SimulatedNetworkBackend>& b,
                                        int num_cold_parts) {
    if (!s->PublishVersion(
              prc::SimulatedFileOriginHandle::Open(kNs, kHotKey, kHotVer, layout_path, b)
                  .ValueOrDie())
             .ok()) {
      throw std::runtime_error("Publish hot failed");
    }
    for (int p = 0; p < num_cold_parts; ++p) {
      const std::string ckey = "cold_part_" + std::to_string(p) + ".parquet";
      if (!s->PublishVersion(
                prc::SimulatedFileOriginHandle::Open(kNs, ckey, "gen_cold_v1", natural_path, b)
                    .ValueOrDie())
               .ok()) {
        throw std::runtime_error("Publish cold failed");
      }
    }
  };

  prc::VersionedObjectStore per_conn_store;
  prc::VersionedObjectStore shared_pipe_store;
  prc::VersionedObjectStore zero_lat_store;
  populate_store_for_backend(&per_conn_store, per_conn_backend, 24);
  populate_store_for_backend(&shared_pipe_store, shared_pipe_backend, 2);
  populate_store_for_backend(&zero_lat_store, zero_lat_backend, 6);

  const auto per_conn_snap0 = per_conn_backend->SnapshotMetrics();
  const auto shared_pipe_snap0 = shared_pipe_backend->SnapshotMetrics();
  const auto zero_lat_snap0 = zero_lat_backend->SnapshotMetrics();

  std::vector<TrialLogRow> trial_logs;

  // =========================================================================
  // Ablation 1: Cross-Query Reuse vs Per-Query Block Grouping (m3_ablation_reuse.csv)
  // =========================================================================
  std::cout << "[m3_bench] Stage 1/4: Running Ablation 1 (cross-query reuse vs per-query fresh cache)...\n";

  enum class ReuseModeKind {
    kNoCacheDirect,
    kPerQueryFreshS3Fifo16M,
    kSharedLru16M,
    kSharedS3Fifo16M,
  };
  struct ReuseModeSpec {
    std::string name;
    ReuseModeKind kind;
  };
  const std::vector<ReuseModeSpec> reuse_modes = {
      {"no_cache_direct", ReuseModeKind::kNoCacheDirect},
      {"per_query_fresh_16mib_s3fifo", ReuseModeKind::kPerQueryFreshS3Fifo16M},
      {"shared_16mib_lru", ReuseModeKind::kSharedLru16M},
      {"shared_16mib_s3fifo", ReuseModeKind::kSharedS3Fifo16M},
  };

  struct ReuseSummaryRow {
    std::string workload;
    std::string mode_name;
    int64_t resident_budget_bytes = 0;
    int trials = 0;
    double first_trial_ms = 0.0;
    double min_ms = 0.0;
    double median_ms = 0.0;
    double max_ms = 0.0;
    double block_hit_rate = 0.0;
    double byte_hit_rate = 0.0;
    double avg_remote_gets = 0.0;
    int64_t avg_logical_read_bytes = 0;
    int64_t avg_remote_bytes = 0;
    int64_t avg_block_align_extra_bytes = 0;
    int64_t avg_coalesced_hole_bytes = 0;
    size_t q2_hot_blocks_after = 0;
    size_t expected_crc_entries_after = 0;
    std::string samples_ms;
  };
  std::vector<ReuseSummaryRow> reuse_rows;

  auto make_16m_cache = [](prc::EvictionPolicy pol) {
    prc::BlockCacheConfig cfg;
    cfg.block_size = kMiB;
    cfg.max_bytes = 16 * kMiB;
    cfg.policy = pol;
    cfg.coalesce_missing_blocks = false;
    return std::make_shared<prc::VersionedBlockCache>(cfg);
  };

  auto summarize_reuse = [&](const std::string& workload,
                             const ReuseModeSpec& m,
                             const std::vector<QueryRunResult>& runs,
                             const std::shared_ptr<prc::VersionedBlockCache>& last_cache) {
    ReuseSummaryRow row;
    row.workload = workload;
    row.mode_name = m.name;
    row.resident_budget_bytes = (m.kind == ReuseModeKind::kNoCacheDirect) ? 0 : (16 * kMiB);
    row.trials = static_cast<int>(runs.size());
    std::vector<double> lat;
    int64_t sum_lookups = 0, sum_hits = 0, sum_gets = 0;
    int64_t sum_log_b = 0, sum_hit_b = 0, sum_rem_b = 0, sum_align_b = 0, sum_hole_b = 0;
    for (const auto& r : runs) {
      lat.push_back(r.e2e_ms);
      sum_lookups += r.stats.block_lookups;
      sum_hits += r.stats.cache_resident_hits;
      sum_gets += r.stats.remote_total_gets;
      sum_log_b += r.stats.logical_read_bytes;
      sum_hit_b += r.stats.cache_resident_hit_bytes;
      sum_rem_b += r.stats.remote_total_bytes;
      sum_align_b += r.stats.block_align_extra_bytes;
      sum_hole_b += r.stats.coalesced_hole_bytes;
    }
    row.first_trial_ms = lat.front();
    row.min_ms = *std::min_element(lat.begin(), lat.end());
    row.median_ms = ComputeMedian(lat);
    row.max_ms = *std::max_element(lat.begin(), lat.end());
    row.samples_ms = FormatSamples(lat);
    if (sum_lookups > 0) row.block_hit_rate = static_cast<double>(sum_hits) / sum_lookups;
    if (sum_log_b > 0) row.byte_hit_rate = static_cast<double>(sum_hit_b) / sum_log_b;
    const double n = static_cast<double>(runs.size());
    row.avg_remote_gets = static_cast<double>(sum_gets) / n;
    row.avg_logical_read_bytes = static_cast<int64_t>(std::llround(sum_log_b / n));
    row.avg_remote_bytes = static_cast<int64_t>(std::llround(sum_rem_b / n));
    row.avg_block_align_extra_bytes = static_cast<int64_t>(std::llround(sum_align_b / n));
    row.avg_coalesced_hole_bytes = static_cast<int64_t>(std::llround(sum_hole_b / n));
    if (last_cache != nullptr) {
      row.q2_hot_blocks_after = InspectKeyPlacement(last_cache.get(), q2_hot_keys).resident_total;
      row.expected_crc_entries_after = last_cache->SnapshotStats().expected_crc_entries;
    }
    return row;
  };

  // 1A: Narrow-column point/window query (Hot Q2 on 46-RG table)
  for (const auto& m : reuse_modes) {
    const auto t0 = SteadyClock::now();
    std::shared_ptr<prc::VersionedBlockCache> shared_cache;
    if (m.kind == ReuseModeKind::kSharedLru16M) shared_cache = make_16m_cache(prc::EvictionPolicy::kLru);
    if (m.kind == ReuseModeKind::kSharedS3Fifo16M) shared_cache = make_16m_cache(prc::EvictionPolicy::kS3Fifo);

    std::vector<QueryRunResult> warm;
    for (int w = 0; w < 3; ++w) {
      auto qcache = (m.kind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_cache;
      warm.push_back(RunParquetQueryOnStore(
          per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, qcache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
    }
    RecordTrials(&trial_logs, "ablation1_reuse", "narrow_point_hot_q2_warmup", m.name, false, {}, warm);

    std::vector<QueryRunResult> runs;
    std::shared_ptr<prc::VersionedBlockCache> last_c = shared_cache;
    for (int i = 0; i < 5; ++i) {
      auto qcache = (m.kind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_cache;
      last_c = qcache;
      runs.push_back(RunParquetQueryOnStore(
          per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, qcache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
    }
    RecordTrials(&trial_logs, "ablation1_reuse", "narrow_point_hot_q2", m.name, true, {}, runs);
    reuse_rows.push_back(summarize_reuse("narrow_point_hot_q2", m, runs, last_c));
  }

  // 1B: Hot Q2 interleaved with one-shot 32.65 MiB cold partition scans
  for (const auto& m : reuse_modes) {
    const auto t0 = SteadyClock::now();
    std::shared_ptr<prc::VersionedBlockCache> shared_cache;
    if (m.kind == ReuseModeKind::kSharedLru16M) shared_cache = make_16m_cache(prc::EvictionPolicy::kLru);
    if (m.kind == ReuseModeKind::kSharedS3Fifo16M) shared_cache = make_16m_cache(prc::EvictionPolicy::kS3Fifo);

    std::vector<QueryRunResult> warm;
    for (int w = 0; w < 3; ++w) {
      auto qcache = (m.kind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_cache;
      warm.push_back(RunParquetQueryOnStore(
          per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, qcache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
    }
    RecordTrials(
        &trial_logs, "ablation1_reuse", "hot_q2_under_periodic_scan_warmup", m.name, false, {}, warm);

    std::vector<QueryRunResult> cold_runs;
    std::vector<QueryRunResult> hot_runs;
    std::shared_ptr<prc::VersionedBlockCache> last_c = shared_cache;
    for (int i = 0; i < 5; ++i) {
      auto ccache = (m.kind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_cache;
      cold_runs.push_back(RunParquetQueryOnStore(per_conn_store,
                                                 kPerConnLabel,
                                                 kNs,
                                                 "cold_part_" + std::to_string(6 + i) + ".parquet",
                                                 q1_scan,
                                                 ccache,
                                                 io_ctx_8,
                                                 arrow_defaults,
                                                 t0,
                                                 q2_hot_keys));
      auto hcache = (m.kind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_cache;
      last_c = hcache;
      hot_runs.push_back(RunParquetQueryOnStore(
          per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, hcache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
    }
    RecordTrials(
        &trial_logs, "ablation1_reuse", "hot_q2_under_periodic_scan_bg_cold", m.name, false, {}, cold_runs);
    RecordTrials(&trial_logs, "ablation1_reuse", "hot_q2_under_periodic_scan", m.name, true, {}, hot_runs);
    reuse_rows.push_back(summarize_reuse("hot_q2_under_periodic_scan", m, hot_runs, last_c));
  }

  // 1C: Pure sequential one-shot cold scan (3-RG Q1 across 5 distinct partitions)
  for (const auto& m : reuse_modes) {
    const auto t0 = SteadyClock::now();
    std::shared_ptr<prc::VersionedBlockCache> shared_cache;
    if (m.kind == ReuseModeKind::kSharedLru16M) shared_cache = make_16m_cache(prc::EvictionPolicy::kLru);
    if (m.kind == ReuseModeKind::kSharedS3Fifo16M) shared_cache = make_16m_cache(prc::EvictionPolicy::kS3Fifo);

    std::vector<QueryRunResult> runs;
    std::shared_ptr<prc::VersionedBlockCache> last_c = shared_cache;
    for (int i = 0; i < 5; ++i) {
      auto qcache = (m.kind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_cache;
      last_c = qcache;
      runs.push_back(RunParquetQueryOnStore(per_conn_store,
                                            kPerConnLabel,
                                            kNs,
                                            "cold_part_" + std::to_string(12 + i) + ".parquet",
                                            q1_scan,
                                            qcache,
                                            io_ctx_8,
                                            arrow_defaults,
                                            t0,
                                            q2_hot_keys));
    }
    RecordTrials(&trial_logs, "ablation1_reuse", "pure_cold_oneshot_scan_q1", m.name, true, {}, runs);
    reuse_rows.push_back(summarize_reuse("pure_cold_oneshot_scan_q1", m, runs, last_c));
  }

  // =========================================================================
  // Ablation 2: Budget & Eviction Policy Boundaries (12 / 16 / 32 / 48 MiB)
  // =========================================================================
  std::cout << "[m3_bench] Stage 2/4: Running Ablation 2 (12/16/32/48 MiB LRU vs S3-FIFO boundaries)...\n";

  struct BudgetRow {
    std::string pattern;
    std::string phase;
    std::string policy_name;
    int64_t resident_budget_bytes = 0;
    int trials = 0;
    int overlapped_trials = 0;
    size_t q2_warm_resident = 0;
    size_t q2_warm_small = 0;
    size_t q2_warm_main = 0;
    int64_t q2_before_recovery_or_last_hot = -1;
    double first_trial_ms = 0.0;
    double min_ms = 0.0;
    double median_ms = 0.0;
    double max_ms = 0.0;
    double block_hit_rate = 0.0;
    double byte_hit_rate = 0.0;
    double avg_remote_gets = 0.0;
    int64_t avg_remote_bytes = 0;
    size_t q2_hot_blocks_after = 0;
    int64_t cache_used_bytes_after = 0;
    size_t expected_crc_entries_after = 0;
    std::string samples_ms;
  };
  std::vector<BudgetRow> budget_rows;

  const std::vector<int64_t> budgets_mib = {12, 16, 32, 48};

  auto build_budget_row = [&](const std::string& pattern,
                              const std::string& phase,
                              const std::string& pol_name,
                              int64_t cap_bytes,
                              int overlapped,
                              const HotKeyPlacement& warm_pl,
                              int64_t pre_recovery_q2,
                              const std::vector<QueryRunResult>& runs,
                              const std::shared_ptr<prc::VersionedBlockCache>& cache) {
    BudgetRow r;
    r.pattern = pattern;
    r.phase = phase;
    r.policy_name = pol_name;
    r.resident_budget_bytes = cap_bytes;
    r.trials = static_cast<int>(runs.size());
    r.overlapped_trials = overlapped;
    r.q2_warm_resident = warm_pl.resident_total;
    r.q2_warm_small = warm_pl.in_small;
    r.q2_warm_main = warm_pl.in_main;
    r.q2_before_recovery_or_last_hot = pre_recovery_q2;

    std::vector<double> lat;
    int64_t sum_lookups = 0, sum_hits = 0, sum_gets = 0, sum_rem_b = 0, sum_log_b = 0, sum_hit_b = 0;
    for (const auto& q : runs) {
      lat.push_back(q.e2e_ms);
      sum_lookups += q.stats.block_lookups;
      sum_hits += q.stats.cache_resident_hits;
      sum_gets += q.stats.remote_total_gets;
      sum_rem_b += q.stats.remote_total_bytes;
      sum_log_b += q.stats.logical_read_bytes;
      sum_hit_b += q.stats.cache_resident_hit_bytes;
    }
    r.first_trial_ms = lat.front();
    r.min_ms = *std::min_element(lat.begin(), lat.end());
    r.median_ms = ComputeMedian(lat);
    r.max_ms = *std::max_element(lat.begin(), lat.end());
    r.samples_ms = FormatSamples(lat);
    if (sum_lookups > 0) r.block_hit_rate = static_cast<double>(sum_hits) / sum_lookups;
    if (sum_log_b > 0) r.byte_hit_rate = static_cast<double>(sum_hit_b) / sum_log_b;
    r.avg_remote_gets = static_cast<double>(sum_gets) / static_cast<double>(runs.size());
    r.avg_remote_bytes =
        static_cast<int64_t>(std::llround(static_cast<double>(sum_rem_b) / runs.size()));
    if (cache != nullptr) {
      const auto cs = cache->SnapshotStats();
      r.q2_hot_blocks_after = InspectKeyPlacement(cache.get(), q2_hot_keys).resident_total;
      r.cache_used_bytes_after = cs.used_bytes;
      r.expected_crc_entries_after = cs.expected_crc_entries;
    }
    return r;
  };

  for (int64_t bmib : budgets_mib) {
    for (auto pol : {prc::EvictionPolicy::kLru, prc::EvictionPolicy::kS3Fifo}) {
      const int64_t cap_bytes = bmib * kMiB;
      const std::string pol_str = (pol == prc::EvictionPolicy::kLru) ? "lru" : "s3fifo";
      const std::string mode_tag = pol_str + "_" + std::to_string(bmib) + "mib";

      // Pattern A: Concurrent 6-partition cold scan (pre / during / post)
      {
        prc::BlockCacheConfig ccfg{kMiB, cap_bytes, pol, false};
        auto cache = std::make_shared<prc::VersionedBlockCache>(ccfg);
        const auto t0 = SteadyClock::now();

        std::vector<QueryRunResult> warm;
        for (int w = 0; w < 3; ++w) {
          warm.push_back(RunParquetQueryOnStore(
              per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
        }
        const auto warm_pl = InspectKeyPlacement(cache.get(), q2_hot_keys);
        RecordTrials(
            &trial_logs, "ablation2_budgets_concurrent", "0_warmup_hot", mode_tag, false, {}, warm);

        std::vector<QueryRunResult> pre_runs;
        for (int i = 0; i < 5; ++i) {
          pre_runs.push_back(RunParquetQueryOnStore(
              per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
        }
        RecordTrials(&trial_logs,
                     "ablation2_budgets_concurrent",
                     "1_pre_scan_hot",
                     mode_tag,
                     true,
                     std::vector<std::string>(5, "false"),
                     pre_runs);
        budget_rows.push_back(build_budget_row("concurrent_6part_scan",
                                               "1_pre_scan_hot",
                                               pol_str,
                                               cap_bytes,
                                               0,
                                               warm_pl,
                                               -1,
                                               pre_runs,
                                               cache));

        constexpr int kBgParts = 6;
        std::vector<QueryRunResult> bg_scans(kBgParts);
        std::latch scan_started(1);
        std::thread scan_th([&]() {
          scan_started.count_down();
          for (int s = 0; s < kBgParts; ++s) {
            bg_scans[s] = RunParquetQueryOnStore(per_conn_store,
                                                 kPerConnLabel,
                                                 kNs,
                                                 "cold_part_" + std::to_string(s) + ".parquet",
                                                 q1_scan,
                                                 cache,
                                                 io_ctx_8,
                                                 arrow_defaults,
                                                 t0,
                                                 q2_hot_keys);
          }
        });

        scan_started.wait();
        prc::PreciseSleepForMs(25.0);
        const auto sched_t0 = SteadyClock::now();

        std::vector<QueryRunResult> during_runs;
        for (int i = 0; i < 5; ++i) {
          const auto target_tp = sched_t0 + std::chrono::milliseconds(i * 200);
          const double planned_rel =
              std::chrono::duration<double, std::milli>(target_tp - t0).count();
          if (SteadyClock::now() < target_tp) {
            prc::PreciseSleepUntil(target_tp);
          }
          auto qr = RunParquetQueryOnStore(
              per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, t0, q2_hot_keys);
          qr.planned_start_rel_ms = planned_rel;
          during_runs.push_back(std::move(qr));
        }
        scan_th.join();

        // Capture Q2 hot-block retention IMMEDIATELY after scan ends BEFORE recovery trial 0!
        const int64_t q2_right_after_scan =
            static_cast<int64_t>(InspectKeyPlacement(cache.get(), q2_hot_keys).resident_total);

        int ov_cnt = 0;
        std::vector<std::string> ov_flags;
        for (const auto& r : during_runs) {
          bool ov = false;
          for (const auto& bg : bg_scans) {
            if (r.start_tp < bg.end_tp && r.end_tp > bg.start_tp) {
              ov = true;
              break;
            }
          }
          if (ov) ++ov_cnt;
          ov_flags.push_back(ov ? "true" : "false");
        }
        if (ov_cnt != 5) {
          throw std::runtime_error("Expected 5/5 overlap in " + mode_tag + ", got " +
                                   std::to_string(ov_cnt));
        }
        if (during_runs.back().end_tp > bg_scans.back().end_tp) {
          throw std::runtime_error(
              "Last during_scan hot query finished AFTER background scan ended in " + mode_tag +
              " (q2_before_recovery would include post-scan refill)");
        }

        RecordTrials(&trial_logs,
                     "ablation2_budgets_concurrent",
                     "2_during_scan_hot",
                     mode_tag,
                     true,
                     ov_flags,
                     during_runs);
        RecordTrials(&trial_logs,
                     "ablation2_budgets_concurrent",
                     "2_during_bg_cold_scan",
                     mode_tag,
                     false,
                     {},
                     bg_scans);
        budget_rows.push_back(build_budget_row("concurrent_6part_scan",
                                               "2_during_scan_hot",
                                               pol_str,
                                               cap_bytes,
                                               ov_cnt,
                                               warm_pl,
                                               q2_right_after_scan,
                                               during_runs,
                                               cache));

        std::vector<QueryRunResult> post_runs;
        for (int i = 0; i < 5; ++i) {
          post_runs.push_back(RunParquetQueryOnStore(
              per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
        }
        RecordTrials(&trial_logs,
                     "ablation2_budgets_concurrent",
                     "3_post_scan_hot",
                     mode_tag,
                     true,
                     std::vector<std::string>(5, "false"),
                     post_runs);
        budget_rows.push_back(build_budget_row("concurrent_6part_scan",
                                               "3_post_scan_hot",
                                               pol_str,
                                               cap_bytes,
                                               0,
                                               warm_pl,
                                               q2_right_after_scan,
                                               post_runs,
                                               cache));
      }

      // Pattern B: Periodic 1-partition cold scan (32.65 MiB) -> 1 Hot Q2 (tests 48 MiB tie boundary!)
      {
        prc::BlockCacheConfig ccfg{kMiB, cap_bytes, pol, false};
        auto cache = std::make_shared<prc::VersionedBlockCache>(ccfg);
        const auto t0 = SteadyClock::now();

        std::vector<QueryRunResult> warm;
        for (int w = 0; w < 3; ++w) {
          warm.push_back(RunParquetQueryOnStore(
              per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
        }
        const auto warm_pl = InspectKeyPlacement(cache.get(), q2_hot_keys);
        RecordTrials(
            &trial_logs, "ablation2_budgets_periodic", "0_warmup_hot", mode_tag, false, {}, warm);

        std::vector<QueryRunResult> cold_runs;
        std::vector<QueryRunResult> hot_runs;
        int64_t last_pre_hot_q2 = 0;
        for (int i = 0; i < 5; ++i) {
          cold_runs.push_back(RunParquetQueryOnStore(per_conn_store,
                                                     kPerConnLabel,
                                                     kNs,
                                                     "cold_part_" + std::to_string(17 + i) + ".parquet",
                                                     q1_scan,
                                                     cache,
                                                     io_ctx_8,
                                                     arrow_defaults,
                                                     t0,
                                                     q2_hot_keys));
          last_pre_hot_q2 =
              static_cast<int64_t>(InspectKeyPlacement(cache.get(), q2_hot_keys).resident_total);
          hot_runs.push_back(RunParquetQueryOnStore(
              per_conn_store, kPerConnLabel, kNs, kHotKey, q2_hot, cache, io_ctx_8, arrow_defaults, t0, q2_hot_keys));
        }
        RecordTrials(
            &trial_logs, "ablation2_budgets_periodic", "periodic_bg_cold_scan", mode_tag, false, {}, cold_runs);
        RecordTrials(
            &trial_logs, "ablation2_budgets_periodic", "post_each_cold_scan_hot", mode_tag, true, {}, hot_runs);
        budget_rows.push_back(build_budget_row("periodic_1part_scan",
                                               "post_each_cold_scan_hot",
                                               pol_str,
                                               cap_bytes,
                                               0,
                                               warm_pl,
                                               last_pre_hot_q2,
                                               hot_runs,
                                               cache));
      }
    }
  }

  // =========================================================================
  // Ablation 3: Upper Arrow CacheOptions x Block-Layer Hole Coalescing
  // =========================================================================
  std::cout << "[m3_bench] Stage 3/4: Running Ablation 3 (Arrow CacheOptions x block hole coalescing)...\n";

  struct CoalSweepCase {
    std::string warmup_profile;
    const QuerySpec* warmup_qspec = nullptr;
    const std::vector<prc::BlockKey>* expected_warm_keys = nullptr;
    std::string backend_label;
    const prc::VersionedObjectStore* store = nullptr;
    std::string arrow_preset_name;
    arrow::io::CacheOptions arrow_q1_opts;
    std::string coal_name;
    bool coalesce_missing = false;
    int64_t max_hole_bytes = 0;
    double max_overread_ratio = 0.0;
  };

  const std::vector<CoalSweepCase> coal_cases = {
      // Profile A (Q2 3-day contiguous window -> 7 MiB + 2 MiB cached islands):
      // 1) Narrow upper window (Defaults: hole=8KiB, range=32MiB) on per-conn backend
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_defaults_8k_32m", arrow_defaults, "coal_off", false, 0, 0.0},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_defaults_8k_32m", arrow_defaults, "coal_1m_50pct", true, 1 * kMiB, 0.50},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_defaults_8k_32m", arrow_defaults, "coal_4m_100pct", true, 4 * kMiB, 1.00},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_defaults_8k_32m", arrow_defaults, "coal_8m_100pct", true, 8 * kMiB, 1.00},

      // 2) Wide upper window (MakeFromNetworkMetrics: hole=4.48MiB, range=40.32MiB) on per-conn backend
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_off", false, 0, 0.0},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_1m_50pct", true, 1 * kMiB, 0.50},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_4m_100pct", true, 4 * kMiB, 1.00},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_8m_100pct", true, 8 * kMiB, 1.00},

      // 3) Isolated hole-limit control (hole=4.48MiB, range=32MiB matching Defaults) on per-conn backend
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_hole4m48_range32m", arrow_hole448_range32m, "coal_off", false, 0, 0.0},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_hole4m48_range32m", arrow_hole448_range32m, "coal_4m_100pct", true, 4 * kMiB, 1.00},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kPerConnLabel, &per_conn_store, "arrow_hole4m48_range32m", arrow_hole448_range32m, "coal_8m_100pct", true, 8 * kMiB, 1.00},

      // 4) Shared 256 MiB/s pipe backend: wide upper window x coal_off / 4m / 8m
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kSharedPipeLabel, &shared_pipe_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_off", false, 0, 0.0},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kSharedPipeLabel, &shared_pipe_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_4m_100pct", true, 4 * kMiB, 1.00},
      {"q2_contiguous_3day_13blk", &q2_hot, &q2_hot_keys, kSharedPipeLabel, &shared_pipe_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_8m_100pct", true, 8 * kMiB, 1.00},

      // Profile B (Q3 4-Thursday scattered 2h windows -> multiple <= 4 MiB cached islands):
      // Demonstrates when block-layer hole coalescing cuts serial split GETs and wins on wall-clock latency!
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_defaults_8k_32m", arrow_defaults, "coal_off", false, 0, 0.0},
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_defaults_8k_32m", arrow_defaults, "coal_4m_100pct", true, 4 * kMiB, 1.00},
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_off", false, 0, 0.0},
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_2m_50pct", true, 2 * kMiB, 0.50},
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_net_metrics_4m48_40m32", arrow_net_metrics, "coal_4m_100pct", true, 4 * kMiB, 1.00},
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_hole4m48_range32m", arrow_hole448_range32m, "coal_off", false, 0, 0.0},
      {"q3_weekly_scattered_islands", &q3_weekly_scattered, &q3_warm_keys, kPerConnLabel, &per_conn_store, "arrow_hole4m48_range32m", arrow_hole448_range32m, "coal_4m_100pct", true, 4 * kMiB, 1.00},
  };

  struct CoalSummaryRow {
    std::string warmup_profile;
    std::string backend_label;
    std::string arrow_preset_name;
    int64_t arrow_hole_limit_bytes = 0;
    int64_t arrow_range_limit_bytes = 0;
    std::string coal_name;
    bool coalesce_missing = false;
    int64_t max_coal_hole_bytes = 0;
    int64_t max_coal_range_bytes = 0;
    double max_coal_overread_ratio = 0.0;
    int trials = 0;
    double min_ms = 0.0;
    double median_ms = 0.0;
    double max_ms = 0.0;
    double avg_remote_gets = 0.0;
    int64_t avg_logical_read_bytes = 0;
    int64_t avg_remote_bytes = 0;
    int64_t avg_coalesced_hole_bytes = 0;
    double avg_misses_claimed = 0.0;
    double avg_resident_hits = 0.0;
    double avg_slot_waits = 0.0;
    size_t warm_blocks_verified = 0;
    std::string samples_ms;
  };
  std::vector<CoalSummaryRow> coal_rows;

  constexpr int64_t kCoalMaxRangeBytes = 48 * kMiB;

  for (const auto& cc : coal_cases) {
    const std::string tag =
        cc.warmup_profile + "__" + cc.backend_label + "__" + cc.arrow_preset_name + "__" + cc.coal_name;
    const auto t0 = SteadyClock::now();
    std::vector<QueryRunResult> warm_runs;
    std::vector<QueryRunResult> q1_runs;

    for (int i = 0; i < 5; ++i) {
      // Warmup on a dedicated non-coalescing config? Even cleaner: warm on the cache directly with
      // arrow_defaults (hole=8KiB -> all reads <= 2 blocks, zero interior gap blocks!) and assert
      // exact expected_warm_blocks resident before running Q1!
      prc::BlockCacheConfig bcfg;
      bcfg.block_size = kMiB;
      bcfg.max_bytes = 64 * kMiB;
      bcfg.policy = prc::EvictionPolicy::kS3Fifo;
      bcfg.coalesce_missing_blocks = cc.coalesce_missing;
      bcfg.max_coalesce_hole_bytes = cc.max_hole_bytes;
      bcfg.max_coalesce_range_bytes = kCoalMaxRangeBytes;
      bcfg.max_coalesce_overread_ratio = cc.max_overread_ratio;
      auto cache = std::make_shared<prc::VersionedBlockCache>(bcfg);

      auto w_res = RunParquetQueryOnStore(*cc.store,
                                          cc.backend_label,
                                          kNs,
                                          kHotKey,
                                          *cc.warmup_qspec,
                                          cache,
                                          io_ctx_8,
                                          arrow_defaults,
                                          t0,
                                          q2_hot_keys);
      const size_t exp_cnt = cc.expected_warm_keys->size();
      if (cache->SnapshotStats().resident_blocks != exp_cnt ||
          InspectKeyPlacement(cache.get(), *cc.expected_warm_keys).resident_total != exp_cnt ||
          w_res.stats.coalesced_hole_bytes != 0) {
        throw std::runtime_error("Warmup did not produce exact expected resident key set in " + tag);
      }
      warm_runs.push_back(std::move(w_res));

      q1_runs.push_back(RunParquetQueryOnStore(*cc.store,
                                               cc.backend_label,
                                               kNs,
                                               kHotKey,
                                               q1_scan,
                                               cache,
                                               io_ctx_8,
                                               cc.arrow_q1_opts,
                                               t0,
                                               q2_hot_keys));
    }

    RecordTrials(&trial_logs, "ablation3_coalesce", "warmup", tag, false, {}, warm_runs);
    RecordTrials(&trial_logs, "ablation3_coalesce", "partial_hit_q1", tag, true, {}, q1_runs);

    CoalSummaryRow row;
    row.warmup_profile = cc.warmup_profile;
    row.backend_label = cc.backend_label;
    row.arrow_preset_name = cc.arrow_preset_name;
    row.arrow_hole_limit_bytes = cc.arrow_q1_opts.hole_size_limit;
    row.arrow_range_limit_bytes = cc.arrow_q1_opts.range_size_limit;
    row.coal_name = cc.coal_name;
    row.coalesce_missing = cc.coalesce_missing;
    row.max_coal_hole_bytes = cc.max_hole_bytes;
    row.max_coal_range_bytes = kCoalMaxRangeBytes;
    row.max_coal_overread_ratio = cc.max_overread_ratio;
    row.trials = static_cast<int>(q1_runs.size());
    row.warm_blocks_verified = cc.expected_warm_keys->size();

    std::vector<double> lat;
    int64_t sum_gets = 0, sum_log_b = 0, sum_rem_b = 0, sum_hole_b = 0;
    int64_t sum_claims = 0, sum_hits = 0, sum_waits = 0;
    for (const auto& r : q1_runs) {
      lat.push_back(r.e2e_ms);
      sum_gets += r.stats.remote_total_gets;
      sum_log_b += r.stats.logical_read_bytes;
      sum_rem_b += r.stats.remote_total_bytes;
      sum_hole_b += r.stats.coalesced_hole_bytes;
      sum_claims += r.stats.cache_misses_claimed;
      sum_hits += r.stats.cache_resident_hits;
      sum_waits += r.stats.remote_slot_waits;
    }
    const double n = static_cast<double>(q1_runs.size());
    row.min_ms = *std::min_element(lat.begin(), lat.end());
    row.median_ms = ComputeMedian(lat);
    row.max_ms = *std::max_element(lat.begin(), lat.end());
    row.samples_ms = FormatSamples(lat);
    row.avg_remote_gets = sum_gets / n;
    row.avg_logical_read_bytes = static_cast<int64_t>(std::llround(sum_log_b / n));
    row.avg_remote_bytes = static_cast<int64_t>(std::llround(sum_rem_b / n));
    row.avg_coalesced_hole_bytes = static_cast<int64_t>(std::llround(sum_hole_b / n));
    row.avg_misses_claimed = sum_claims / n;
    row.avg_resident_hits = sum_hits / n;
    row.avg_slot_waits = sum_waits / n;
    coal_rows.push_back(std::move(row));
  }

  // =========================================================================
  // Stage 4: Local Zero-Injection Latency & Pure CPU Microbenchmark
  // =========================================================================
  std::cout << "[m3_bench] Stage 4/4: Running Local Zero-Latency Check & memcpy/CRC32C CPU microbench...\n";
  {
    auto warm_file_pages = [](const std::string& p) {
      auto rf = arrow::io::ReadableFile::Open(p).ValueOrDie();
      const int64_t fsz = rf->GetSize().ValueOrDie();
      auto buf = rf->ReadAt(0, fsz).ValueOrDie();
      if (buf->size() != fsz) {
        throw std::runtime_error("Host page-cache warmup short read on " + p);
      }
      return fsz;
    };
    const int64_t w_nat = warm_file_pages(natural_path);
    const int64_t w_lay = warm_file_pages(layout_path);
    std::cout << "[m3_bench] Warmed host file cache before zero-latency suite: natural_bytes="
              << w_nat << " layout_bytes=" << w_lay << "\n";
  }

  struct ZeroLatRow {
    std::string kind;
    std::string case_name;
    int trials = 0;
    int64_t processed_bytes_per_trial = 0;
    double min_wall_ms = 0.0;
    double median_wall_ms = 0.0;
    double max_wall_ms = 0.0;
    double avg_cpu_user_ms = 0.0;
    double avg_cpu_kernel_ms = 0.0;
    double avg_cpu_total_ms = 0.0;
    double throughput_gib_s = 0.0;
    double avg_remote_gets = 0.0;
    int64_t avg_remote_bytes = 0;
    std::string samples_wall_ms;
  };
  std::vector<ZeroLatRow> zero_rows;

  constexpr int kZeroTrials = 15;

  auto run_zero_query_group = [&](const std::string& case_name,
                                  const QuerySpec& qspec,
                                  bool is_hot_layout,
                                  ReuseModeKind mkind) {
    const auto t0 = SteadyClock::now();
    std::shared_ptr<prc::VersionedBlockCache> shared_c;
    if (mkind == ReuseModeKind::kSharedLru16M) shared_c = make_16m_cache(prc::EvictionPolicy::kLru);
    if (mkind == ReuseModeKind::kSharedS3Fifo16M) shared_c = make_16m_cache(prc::EvictionPolicy::kS3Fifo);

    if (is_hot_layout && (mkind == ReuseModeKind::kSharedLru16M || mkind == ReuseModeKind::kSharedS3Fifo16M)) {
      std::vector<QueryRunResult> warm;
      for (int w = 0; w < 3; ++w) {
        warm.push_back(RunParquetQueryOnStore(zero_lat_store,
                                              kZeroLatLabel,
                                              kNs,
                                              kHotKey,
                                              qspec,
                                              shared_c,
                                              io_ctx_8,
                                              arrow_defaults,
                                              t0,
                                              q2_hot_keys));
      }
      RecordTrials(&trial_logs, "zero_latency_cpu", case_name + "_warmup", case_name, false, {}, warm);
    }

    const auto cpu0 = SampleProcessCpu();
    std::vector<QueryRunResult> runs;
    runs.reserve(kZeroTrials);
    for (int i = 0; i < kZeroTrials; ++i) {
      auto qcache = (mkind == ReuseModeKind::kPerQueryFreshS3Fifo16M)
                        ? make_16m_cache(prc::EvictionPolicy::kS3Fifo)
                        : shared_c;
      const std::string okey =
          is_hot_layout ? kHotKey : ("cold_part_" + std::to_string(i % 6) + ".parquet");
      runs.push_back(RunParquetQueryOnStore(zero_lat_store,
                                            kZeroLatLabel,
                                            kNs,
                                            okey,
                                            qspec,
                                            qcache,
                                            io_ctx_8,
                                            arrow_defaults,
                                            t0,
                                            q2_hot_keys));
    }
    const auto cpu1 = SampleProcessCpu();
    RecordTrials(&trial_logs, "zero_latency_cpu", case_name, case_name, true, {}, runs);

    ZeroLatRow zr;
    zr.kind = "e2e_parquet_query";
    zr.case_name = case_name;
    zr.trials = kZeroTrials;
    std::vector<double> lat;
    int64_t sum_gets = 0, sum_rem_b = 0, sum_log_b = 0;
    for (const auto& r : runs) {
      lat.push_back(r.e2e_ms);
      sum_gets += r.stats.remote_total_gets;
      sum_rem_b += r.stats.remote_total_bytes;
      sum_log_b += r.stats.logical_read_bytes;
    }
    const double n = static_cast<double>(kZeroTrials);
    zr.processed_bytes_per_trial = static_cast<int64_t>(std::llround(sum_log_b / n));
    zr.min_wall_ms = *std::min_element(lat.begin(), lat.end());
    zr.median_wall_ms = ComputeMedian(lat);
    zr.max_wall_ms = *std::max_element(lat.begin(), lat.end());
    zr.avg_cpu_user_ms = (cpu1.user_ms - cpu0.user_ms) / n;
    zr.avg_cpu_kernel_ms = (cpu1.kernel_ms - cpu0.kernel_ms) / n;
    zr.avg_cpu_total_ms = (cpu1.total_ms - cpu0.total_ms) / n;
    if (zr.median_wall_ms > 0.0) {
      zr.throughput_gib_s =
          (static_cast<double>(zr.processed_bytes_per_trial) / (1024.0 * 1024.0 * 1024.0)) /
          (zr.median_wall_ms / 1000.0);
    }
    zr.avg_remote_gets = sum_gets / n;
    zr.avg_remote_bytes = static_cast<int64_t>(std::llround(sum_rem_b / n));
    zr.samples_wall_ms = FormatSamples(lat);
    zero_rows.push_back(std::move(zr));
  };

  run_zero_query_group("q2_hot_no_cache_direct", q2_hot, true, ReuseModeKind::kNoCacheDirect);
  run_zero_query_group(
      "q2_hot_per_query_cold_fill_16mib", q2_hot, true, ReuseModeKind::kPerQueryFreshS3Fifo16M);
  run_zero_query_group("q2_hot_warm_hit_16mib_lru", q2_hot, true, ReuseModeKind::kSharedLru16M);
  run_zero_query_group("q2_hot_warm_hit_16mib_s3fifo", q2_hot, true, ReuseModeKind::kSharedS3Fifo16M);
  run_zero_query_group("q1_cold_no_cache_direct", q1_scan, false, ReuseModeKind::kNoCacheDirect);
  run_zero_query_group(
      "q1_cold_per_query_block_fill_16mib", q1_scan, false, ReuseModeKind::kPerQueryFreshS3Fifo16M);

  // Pre-allocated 1 MiB block microbenchmarks (16 x 1 MiB = 16 MiB per pass, 15 passes, 240 MiB/pass? Let's use 64 MiB per trial x 9 trials = 576 MiB so each trial is crisp & measurable!)
  {
    constexpr int kBlocks = 64;  // 64 MiB per trial
    constexpr int kMicroTrials = 9;
    auto src_buf = arrow::AllocateBuffer(kBlocks * kMiB).ValueOrDie();
    auto dst_buf = arrow::AllocateBuffer(kBlocks * kMiB).ValueOrDie();
    for (int64_t i = 0; i < src_buf->size(); ++i) {
      src_buf->mutable_data()[i] = static_cast<uint8_t>((i * 1315423911ULL) & 0xFFU);
    }
    std::memset(dst_buf->mutable_data(), 0, static_cast<size_t>(dst_buf->size()));

    // Warmup
    uint64_t crc_sink = 0;
    for (int b = 0; b < kBlocks; ++b) {
      std::memcpy(dst_buf->mutable_data() + b * kMiB,
                  src_buf->data() + b * kMiB,
                  static_cast<size_t>(kMiB));
      crc_sink ^= prc::ComputeCrc32c(dst_buf->data() + b * kMiB, static_cast<size_t>(kMiB));
    }

    // (1) Pure 1 MiB memcpy
    {
      std::vector<double> lat;
      const auto c0 = SampleProcessCpu();
      for (int t = 0; t < kMicroTrials; ++t) {
        const auto s0 = SteadyClock::now();
        for (int b = 0; b < kBlocks; ++b) {
          std::memcpy(dst_buf->mutable_data() + b * kMiB,
                      src_buf->data() + b * kMiB,
                      static_cast<size_t>(kMiB));
          crc_sink += dst_buf->data()[b * kMiB + (t & 63)];
        }
        const auto s1 = SteadyClock::now();
        lat.push_back(std::chrono::duration<double, std::milli>(s1 - s0).count());
      }
      const auto c1 = SampleProcessCpu();
      ZeroLatRow mr;
      mr.kind = "cpu_microbench";
      mr.case_name = "memcpy_64x1mib_blocks";
      mr.trials = kMicroTrials;
      mr.processed_bytes_per_trial = kBlocks * kMiB;
      mr.min_wall_ms = *std::min_element(lat.begin(), lat.end());
      mr.median_wall_ms = ComputeMedian(lat);
      mr.max_wall_ms = *std::max_element(lat.begin(), lat.end());
      mr.avg_cpu_user_ms = (c1.user_ms - c0.user_ms) / kMicroTrials;
      mr.avg_cpu_kernel_ms = (c1.kernel_ms - c0.kernel_ms) / kMicroTrials;
      mr.avg_cpu_total_ms = (c1.total_ms - c0.total_ms) / kMicroTrials;
      mr.throughput_gib_s =
          (static_cast<double>(mr.processed_bytes_per_trial) / (1024.0 * 1024.0 * 1024.0)) /
          (mr.median_wall_ms / 1000.0);
      mr.samples_wall_ms = FormatSamples(lat);
      zero_rows.push_back(std::move(mr));
    }

    // (2) Pure 1 MiB hardware SSE4.2 CRC32C
    {
      std::vector<double> lat;
      const auto c0 = SampleProcessCpu();
      for (int t = 0; t < kMicroTrials; ++t) {
        const auto s0 = SteadyClock::now();
        for (int b = 0; b < kBlocks; ++b) {
          crc_sink ^= prc::ComputeCrc32c(src_buf->data() + b * kMiB, static_cast<size_t>(kMiB));
        }
        const auto s1 = SteadyClock::now();
        lat.push_back(std::chrono::duration<double, std::milli>(s1 - s0).count());
      }
      const auto c1 = SampleProcessCpu();
      ZeroLatRow cr;
      cr.kind = "cpu_microbench";
      cr.case_name = prc::HasHardwareSse42() ? "crc32c_sse42_64x1mib_blocks"
                                             : "crc32c_sw_64x1mib_blocks";
      cr.trials = kMicroTrials;
      cr.processed_bytes_per_trial = kBlocks * kMiB;
      cr.min_wall_ms = *std::min_element(lat.begin(), lat.end());
      cr.median_wall_ms = ComputeMedian(lat);
      cr.max_wall_ms = *std::max_element(lat.begin(), lat.end());
      cr.avg_cpu_user_ms = (c1.user_ms - c0.user_ms) / kMicroTrials;
      cr.avg_cpu_kernel_ms = (c1.kernel_ms - c0.kernel_ms) / kMicroTrials;
      cr.avg_cpu_total_ms = (c1.total_ms - c0.total_ms) / kMicroTrials;
      cr.throughput_gib_s =
          (static_cast<double>(cr.processed_bytes_per_trial) / (1024.0 * 1024.0 * 1024.0)) /
          (cr.median_wall_ms / 1000.0);
      cr.samples_wall_ms = FormatSamples(lat);
      zero_rows.push_back(std::move(cr));
    }
    std::cout << "[m3_bench] microbench crc_sink=0x" << std::hex << crc_sink << std::dec << "\n";
  }

  // Reconcile all 3 backends against trial_logs!
  const auto rec_per_conn = ReconcileBackendOrThrow(
      kPerConnLabel, eco, per_conn_snap0, per_conn_backend->SnapshotMetrics(), trial_logs);
  const auto rec_shared_pipe = ReconcileBackendOrThrow(
      kSharedPipeLabel, eco, shared_pipe_snap0, shared_pipe_backend->SnapshotMetrics(), trial_logs);
  const auto rec_zero_lat = ReconcileBackendOrThrow(
      kZeroLatLabel, eco, zero_lat_snap0, zero_lat_backend->SnapshotMetrics(), trial_logs);

  // Write CSV outputs
  {
    const fs::path p = fs::path(out_dir) / "m3_ablation_reuse.csv";
    std::ofstream os(p);
    if (!os) throw std::runtime_error("Cannot open " + p.string());
    os << "workload,mode_name,resident_budget_bytes,trials,first_trial_ms,min_ms,median_ms,max_ms,"
       << "p99_ms,block_hit_rate,byte_hit_rate,avg_remote_gets,avg_logical_read_bytes,"
       << "avg_remote_bytes,avg_block_align_extra_bytes,avg_coalesced_hole_bytes,"
       << "q2_hot_blocks_after,expected_crc_entries_after,samples_ms\n";
    os << std::fixed;
    for (const auto& r : reuse_rows) {
      os << r.workload << "," << r.mode_name << "," << r.resident_budget_bytes << "," << r.trials
         << "," << std::setprecision(2) << r.first_trial_ms << "," << r.min_ms << ","
         << r.median_ms << "," << r.max_ms << ",N/A," << std::setprecision(4) << r.block_hit_rate
         << "," << r.byte_hit_rate << "," << std::setprecision(1) << r.avg_remote_gets << ","
         << r.avg_logical_read_bytes << "," << r.avg_remote_bytes << ","
         << r.avg_block_align_extra_bytes << "," << r.avg_coalesced_hole_bytes << ","
         << r.q2_hot_blocks_after << "," << r.expected_crc_entries_after << ",\"" << r.samples_ms
         << "\"\n";
    }
    FlushAndCloseOrThrow(os, p);
  }

  {
    const fs::path p = fs::path(out_dir) / "m3_ablation_budgets.csv";
    std::ofstream os(p);
    if (!os) throw std::runtime_error("Cannot open " + p.string());
    os << "pattern,phase,policy_name,resident_budget_bytes,trials,overlapped_trials,"
       << "q2_warm_resident,q2_warm_small,q2_warm_main,q2_before_recovery_or_last_hot,"
       << "first_trial_ms,min_ms,median_ms,max_ms,p99_ms,block_hit_rate,byte_hit_rate,"
       << "avg_remote_gets,avg_remote_bytes,q2_hot_blocks_after,cache_used_bytes_after,"
       << "expected_crc_entries_after,samples_ms\n";
    os << std::fixed;
    for (const auto& r : budget_rows) {
      os << r.pattern << "," << r.phase << "," << r.policy_name << "," << r.resident_budget_bytes
         << "," << r.trials << "," << r.overlapped_trials << "," << r.q2_warm_resident << ","
         << r.q2_warm_small << "," << r.q2_warm_main << "," << r.q2_before_recovery_or_last_hot
         << "," << std::setprecision(2) << r.first_trial_ms << "," << r.min_ms << ","
         << r.median_ms << "," << r.max_ms << ",N/A," << std::setprecision(4) << r.block_hit_rate
         << "," << r.byte_hit_rate << "," << std::setprecision(1) << r.avg_remote_gets << ","
         << r.avg_remote_bytes << "," << r.q2_hot_blocks_after << "," << r.cache_used_bytes_after
         << "," << r.expected_crc_entries_after << ",\"" << r.samples_ms << "\"\n";
    }
    FlushAndCloseOrThrow(os, p);
  }

  {
    const fs::path p = fs::path(out_dir) / "m3_ablation_coalesce.csv";
    std::ofstream os(p);
    if (!os) throw std::runtime_error("Cannot open " + p.string());
    os << "warmup_profile,backend_label,arrow_preset_name,arrow_hole_limit_bytes,"
       << "arrow_range_limit_bytes,coal_name,coalesce_missing_blocks,max_coal_hole_bytes,"
       << "max_coal_range_bytes,max_coal_overread_ratio,trials,min_ms,median_ms,max_ms,p99_ms,"
       << "avg_remote_gets,avg_logical_read_bytes,avg_remote_bytes,avg_coalesced_hole_bytes,"
       << "avg_misses_claimed,avg_resident_hits,avg_slot_waits,warm_blocks_verified,samples_ms\n";
    os << std::fixed;
    for (const auto& r : coal_rows) {
      os << r.warmup_profile << "," << r.backend_label << "," << r.arrow_preset_name << ","
         << r.arrow_hole_limit_bytes << "," << r.arrow_range_limit_bytes << "," << r.coal_name
         << "," << (r.coalesce_missing ? "true" : "false") << "," << r.max_coal_hole_bytes << ","
         << r.max_coal_range_bytes << "," << std::setprecision(2) << r.max_coal_overread_ratio
         << "," << r.trials << "," << r.min_ms << "," << r.median_ms << "," << r.max_ms << ",N/A,"
         << std::setprecision(1) << r.avg_remote_gets << "," << r.avg_logical_read_bytes << ","
         << r.avg_remote_bytes << "," << r.avg_coalesced_hole_bytes << "," << std::setprecision(1)
         << r.avg_misses_claimed << "," << r.avg_resident_hits << "," << r.avg_slot_waits << ","
         << r.warm_blocks_verified << ",\"" << r.samples_ms << "\"\n";
    }
    FlushAndCloseOrThrow(os, p);
  }

  {
    const fs::path p = fs::path(out_dir) / "m3_zero_latency_cpu.csv";
    std::ofstream os(p);
    if (!os) throw std::runtime_error("Cannot open " + p.string());
    os << "kind,case_name,trials,processed_bytes_per_trial,min_wall_ms,median_wall_ms,max_wall_ms,"
       << "p99_ms,avg_cpu_user_ms,avg_cpu_kernel_ms,avg_cpu_total_ms,throughput_gib_s,"
       << "avg_remote_gets,avg_remote_bytes,samples_wall_ms\n";
    os << std::fixed;
    for (const auto& r : zero_rows) {
      os << r.kind << "," << r.case_name << "," << r.trials << "," << r.processed_bytes_per_trial
         << "," << std::setprecision(2) << r.min_wall_ms << "," << r.median_wall_ms << ","
         << r.max_wall_ms << ",N/A," << std::setprecision(3) << r.avg_cpu_user_ms << ","
         << r.avg_cpu_kernel_ms << "," << r.avg_cpu_total_ms << "," << std::setprecision(2)
         << r.throughput_gib_s << "," << std::setprecision(1) << r.avg_remote_gets << ","
         << r.avg_remote_bytes << ",\"" << r.samples_wall_ms << "\"\n";
    }
    FlushAndCloseOrThrow(os, p);
  }

  const fs::path trials_path = fs::path(out_dir) / "m3_trials.csv";
  const bool need_trials_hdr = !fs::exists(trials_path) || fs::file_size(trials_path) == 0;
  {
    std::ofstream tos(trials_path, std::ios::app);
    if (!tos) throw std::runtime_error("Cannot open " + trials_path.string());
    if (need_trials_hdr) WriteTrialsCsvHeader(tos);
    WriteTrialsCsvRows(tos, trial_logs);
    FlushAndCloseOrThrow(tos, trials_path);
  }

  const fs::path rec_path = fs::path(out_dir) / "m3_backend_reconcile.csv";
  const bool need_rec_hdr = !fs::exists(rec_path) || fs::file_size(rec_path) == 0;
  {
    std::ofstream ros(rec_path, std::ios::app);
    if (!ros) throw std::runtime_error("Cannot open " + rec_path.string());
    if (need_rec_hdr) WriteReconcileCsvHeader(ros);
    WriteReconcileCsvRow(ros, rec_per_conn);
    WriteReconcileCsvRow(ros, rec_shared_pipe);
    WriteReconcileCsvRow(ros, rec_zero_lat);
    FlushAndCloseOrThrow(ros, rec_path);
  }

  std::cout << "[m3_bench] Reconciled 100% of main_suite backends:"
            << " per_conn_gets=" << rec_per_conn.backend_delta_gets
            << " shared_pipe_gets=" << rec_shared_pipe.backend_delta_gets
            << " zero_lat_gets=" << rec_zero_lat.backend_delta_gets << "\n";
  std::cout << "[m3_bench] Completed cleanly.\n";
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  std::string mode = "main_suite";
  std::string case_name;
  std::string natural_path = "data/yellow_tripdata_2024-01.parquet";
  std::string layout_path = "data/yellow_tripdata_2024-01_rg64k_zstd.parquet";
  std::string out_dir = "results/m3";
  std::string mem_csv_path;
  std::string trials_csv_path;
  std::string reconcile_csv_path;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--mode" && i + 1 < argc) {
      mode = argv[++i];
    } else if (arg == "--case" && i + 1 < argc) {
      case_name = argv[++i];
    } else if (arg == "--natural-file" && i + 1 < argc) {
      natural_path = argv[++i];
    } else if (arg == "--layout-file" && i + 1 < argc) {
      layout_path = argv[++i];
    } else if (arg == "--out-dir" && i + 1 < argc) {
      out_dir = argv[++i];
    } else if (arg == "--append-mem-csv" && i + 1 < argc) {
      mem_csv_path = argv[++i];
    } else if (arg == "--append-trials-csv" && i + 1 < argc) {
      trials_csv_path = argv[++i];
    } else if (arg == "--append-reconcile-csv" && i + 1 < argc) {
      reconcile_csv_path = argv[++i];
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      return 2;
    }
  }

  try {
    if (mode == "prepare_inputs") {
      const auto nat_sha = ComputeFileSha256Hex(natural_path);
      if (nat_sha != kExpectedNaturalSha256) {
        throw std::runtime_error("Natural Parquet SHA-256 mismatch: " + nat_sha);
      }
      EnsureLayoutSampleExists(natural_path, layout_path);
      std::cout << "[m3_prepare] Verified natural & 46-RG Parquet inputs.\n";
      return 0;
    }
    if (mode == "mem_probe") {
      if (case_name.empty() || mem_csv_path.empty() || trials_csv_path.empty() ||
          reconcile_csv_path.empty()) {
        throw std::runtime_error("mem_probe requires --case and --append-*-csv paths");
      }
      return RunMemProbeSubprocess(
          case_name, natural_path, mem_csv_path, trials_csv_path, reconcile_csv_path);
    }
    if (mode == "main_suite") {
      return RunMainAblationSuite(natural_path, layout_path, out_dir);
    }
    throw std::runtime_error("Unsupported --mode: " + mode);
  } catch (const std::exception& ex) {
    std::cerr << "[FATAL] " << ex.what() << "\n";
    return 1;
  }
}
