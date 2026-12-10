#ifdef _WIN32
#include <windows.h>
#include <bcrypt.h>
#endif

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "arrow/array/array_primitive.h"
#include "arrow/config.h"
#include "arrow/io/caching.h"
#include "arrow/io/file.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/util/future.h"
#include "arrow/util/thread_pool.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/properties.h"
#include "parquet/statistics.h"

#include "simulated_file.hpp"

namespace fs = std::filesystem;
using SteadyClock = std::chrono::steady_clock;

namespace {

constexpr const char* kExpectedNaturalSha256 =
    "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510";
constexpr const char* kExpectedLayoutZstdSha256 =
    "6183f33df41a35bbb8ffef2a1e5d2b36cbd08eaf7611af7ac96420a409475814";
constexpr int kExpectedNumColumns = 19;
constexpr int64_t kExpectedNumRows = 2964624;

// Independently verified full-scan ground-truth answers & row-multiset hashes.
constexpr int64_t kExpectedQ1Rows = 106245;
constexpr int64_t kExpectedQ1FareCents = 773721078LL;
constexpr int64_t kExpectedQ1TotalCents = 999425911LL;
constexpr uint64_t kExpectedQ1RowHash = 0x985cb7e3421357ccULL;

constexpr int64_t kExpectedQ2Rows = 33841;
constexpr int64_t kExpectedQ2DistMilli = 533986740LL;
constexpr int64_t kExpectedQ2TipCents = 38090476LL;
constexpr uint64_t kExpectedQ2RowHash = 0xc9bced41bf4a88d0ULL;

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

class SafeStagedCsvWriter {
 public:
  explicit SafeStagedCsvWriter(const fs::path& target_path)
      : target_path_(target_path),
        tmp_path_(target_path.string() + ".tmp"),
        ofs_(tmp_path_, std::ios::binary | std::ios::trunc) {
    if (!ofs_.is_open() || !ofs_.good()) {
      throw std::runtime_error("Failed to open temporary output file: " +
                               tmp_path_.generic_string());
    }
  }

  std::ofstream& stream() { return ofs_; }

  void FlushAndCloseTmp() {
    if (closed_tmp_) return;
    ofs_.flush();
    if (!ofs_.good()) {
      throw std::runtime_error("Write/flush failed on temporary output file: " +
                               tmp_path_.generic_string());
    }
    ofs_.close();
    if (ofs_.fail()) {
      throw std::runtime_error("Close failed on temporary output file: " +
                               tmp_path_.generic_string());
    }
    closed_tmp_ = true;
  }

  static void CommitAllTransactional(std::vector<SafeStagedCsvWriter*>& writers) {
    for (auto* w : writers) {
      const fs::path pre_bak(w->target_path_.string() + ".bak");
      if (fs::exists(pre_bak)) {
        throw std::runtime_error("Refusing to overwrite pre-existing unrecovered backup: " +
                                 pre_bak.generic_string());
      }
    }

    for (auto* w : writers) {
      w->FlushAndCloseTmp();
    }

    struct BackupEntry {
      fs::path target;
      fs::path backup;
      bool had_existing = false;
      bool installed_new = false;
    };
    std::vector<BackupEntry> plan;
    plan.reserve(writers.size());

    try {
      for (auto* w : writers) {
        BackupEntry entry;
        entry.target = w->target_path_;
        entry.backup = fs::path(w->target_path_.string() + ".bak");
        std::error_code ec;
        if (fs::exists(entry.target)) {
          fs::rename(entry.target, entry.backup, ec);
          if (ec) {
            throw std::runtime_error("Cannot stage backup for existing output " +
                                     entry.target.generic_string() + ": " + ec.message());
          }
          entry.had_existing = true;
        }
        ec.clear();
        fs::rename(w->tmp_path_, entry.target, ec);
        if (ec) {
          if (entry.had_existing) {
            std::error_code restore_ec;
            fs::rename(entry.backup, entry.target, restore_ec);
            if (restore_ec) {
              plan.push_back(entry);
              throw std::runtime_error("Publish failed on " + entry.target.generic_string() +
                                       " AND immediate restore failed (" +
                                       restore_ec.message() + "); backup preserved at " +
                                       entry.backup.generic_string());
            }
          }
          throw std::runtime_error("Failed to publish output " +
                                   entry.target.generic_string() + ": " + ec.message());
        }
        entry.installed_new = true;
        w->committed_ = true;
        plan.push_back(entry);
      }

      for (const auto& entry : plan) {
        if (entry.had_existing) {
          std::error_code ec;
          fs::remove(entry.backup, ec);
        }
      }
    } catch (const std::exception& publish_ex) {
      std::vector<std::string> rollback_errors;
      for (auto it = plan.rbegin(); it != plan.rend(); ++it) {
        std::error_code ec;
        if (it->installed_new && fs::exists(it->target)) {
          fs::remove(it->target, ec);
          if (ec) {
            rollback_errors.push_back("remove(" + it->target.generic_string() +
                                      "): " + ec.message());
            continue;
          }
        }
        if (it->had_existing && fs::exists(it->backup)) {
          ec.clear();
          fs::rename(it->backup, it->target, ec);
          if (ec) {
            rollback_errors.push_back("restore(" + it->backup.generic_string() +
                                      "): " + ec.message());
          }
        }
      }
      if (!rollback_errors.empty()) {
        std::ostringstream oss;
        oss << "CRITICAL: Commit failed (" << publish_ex.what()
            << ") AND rollback incomplete; surviving .bak files preserved on disk: ";
        for (size_t i = 0; i < rollback_errors.size(); ++i) {
          if (i > 0) oss << "; ";
          oss << rollback_errors[i];
        }
        throw std::runtime_error(oss.str());
      }
      throw;
    }
  }

  ~SafeStagedCsvWriter() {
    if (!committed_) {
      if (ofs_.is_open()) {
        ofs_.close();
      }
      std::error_code ec;
      fs::remove(tmp_path_, ec);
    }
  }

 private:
  fs::path target_path_;
  fs::path tmp_path_;
  std::ofstream ofs_;
  bool closed_tmp_ = false;
  bool committed_ = false;
};

std::string ComputeFileSha256Hex(const std::string& path) {
#ifdef _WIN32
  BCRYPT_ALG_HANDLE h_alg = nullptr;
  BCRYPT_HASH_HANDLE h_hash = nullptr;
  DWORD hash_obj_len = 0;
  DWORD cb_data = 0;
  DWORD hash_len = 0;

  if (BCryptOpenAlgorithmProvider(&h_alg, BCRYPT_SHA256_ALGORITHM, nullptr, 0) != 0) {
    throw std::runtime_error("BCryptOpenAlgorithmProvider failed");
  }
  if (BCryptGetProperty(h_alg, BCRYPT_OBJECT_LENGTH, reinterpret_cast<PUCHAR>(&hash_obj_len),
                        sizeof(DWORD), &cb_data, 0) != 0 ||
      BCryptGetProperty(h_alg, BCRYPT_HASH_LENGTH, reinterpret_cast<PUCHAR>(&hash_len),
                        sizeof(DWORD), &cb_data, 0) != 0) {
    BCryptCloseAlgorithmProvider(h_alg, 0);
    throw std::runtime_error("BCryptGetProperty failed");
  }

  std::vector<UCHAR> hash_obj(hash_obj_len);
  std::vector<UCHAR> hash_val(hash_len);
  if (BCryptCreateHash(h_alg, &h_hash, hash_obj.data(), hash_obj_len, nullptr, 0, 0) != 0) {
    BCryptCloseAlgorithmProvider(h_alg, 0);
    throw std::runtime_error("BCryptCreateHash failed");
  }

  std::ifstream ifs(path, std::ios::binary);
  if (!ifs) {
    BCryptDestroyHash(h_hash);
    BCryptCloseAlgorithmProvider(h_alg, 0);
    throw std::runtime_error("Failed to open file for SHA-256: " + path);
  }

  std::vector<char> buf(1024 * 1024);
  while (ifs) {
    ifs.read(buf.data(), static_cast<std::streamsize>(buf.size()));
    std::streamsize got = ifs.gcount();
    if (got > 0) {
      if (BCryptHashData(h_hash, reinterpret_cast<PUCHAR>(buf.data()),
                         static_cast<ULONG>(got), 0) != 0) {
        BCryptDestroyHash(h_hash);
        BCryptCloseAlgorithmProvider(h_alg, 0);
        throw std::runtime_error("BCryptHashData failed");
      }
    }
  }

  if (BCryptFinishHash(h_hash, hash_val.data(), hash_len, 0) != 0) {
    BCryptDestroyHash(h_hash);
    BCryptCloseAlgorithmProvider(h_alg, 0);
    throw std::runtime_error("BCryptFinishHash failed");
  }
  BCryptDestroyHash(h_hash);
  BCryptCloseAlgorithmProvider(h_alg, 0);

  std::ostringstream oss;
  oss << std::hex << std::setfill('0');
  for (UCHAR b : hash_val) {
    oss << std::setw(2) << static_cast<int>(b);
  }
  return oss.str();
#else
  throw std::runtime_error("SHA-256 helper only implemented for Win32 BCrypt");
#endif
}

double ComputeMedian(std::vector<double> vals) {
  if (vals.empty()) {
    return 0.0;
  }
  std::sort(vals.begin(), vals.end());
  const size_t n = vals.size();
  if (n % 2 == 1) {
    return vals[n / 2];
  }
  return 0.5 * (vals[n / 2 - 1] + vals[n / 2]);
}

std::string FormatSamplesList(const std::vector<double>& vals) {
  std::ostringstream oss;
  oss << std::fixed << std::setprecision(2);
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i > 0) oss << ";";
    oss << vals[i];
  }
  return oss.str();
}

std::string FormatIntVector(const std::vector<int>& vals) {
  std::ostringstream oss;
  oss << "[";
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i > 0) oss << ";";
    oss << vals[i];
  }
  oss << "]";
  return oss.str();
}

struct SampleInfo {
  std::string sample_id;
  std::string sample_kind;
  std::string rel_path;
  std::string sha256;
  std::string codec_name;
  bool has_column_stats = false;
  int64_t file_size_bytes = 0;
  int64_t footer_size_bytes = 0;
  int num_columns = 0;
  int num_row_groups = 0;
  int64_t num_rows = 0;
};

SampleInfo InspectVerifyAndWarmSample(const std::string& sample_id,
                                      const std::string& sample_kind,
                                      const std::string& rel_path,
                                      const std::string& expected_sha256,
                                      int expected_rgs,
                                      parquet::Compression::type expected_codec,
                                      bool expected_stats) {
  SampleInfo info;
  info.sample_id = sample_id;
  info.sample_kind = sample_kind;
  info.rel_path = rel_path;
  info.sha256 = ComputeFileSha256Hex(rel_path);

  if (!expected_sha256.empty() && info.sha256 != expected_sha256) {
    throw std::runtime_error("Pinned SHA-256 mismatch for " + rel_path + ": expected " +
                             expected_sha256 + ", got " + info.sha256);
  }

  auto rf = arrow::io::ReadableFile::Open(rel_path).ValueOrDie();
  info.file_size_bytes = rf->GetSize().ValueOrDie();
  auto pq_reader = parquet::ParquetFileReader::Open(rf);
  auto meta = pq_reader->metadata();
  info.footer_size_bytes = meta->size();
  info.num_columns = meta->num_columns();
  info.num_row_groups = meta->num_row_groups();
  info.num_rows = meta->num_rows();

  if (info.num_columns != kExpectedNumColumns || info.num_rows != kExpectedNumRows ||
      info.num_row_groups != expected_rgs) {
    throw std::runtime_error("Schema/row/rg contract mismatch on " + rel_path);
  }

  const auto* ts_col = meta->schema()->Column(1);
  if (ts_col->physical_type() != parquet::Type::INT64 || !ts_col->logical_type() ||
      !ts_col->logical_type()->is_timestamp()) {
    throw std::runtime_error("Column 1 timestamp schema mismatch on " + rel_path);
  }
  const auto* ts_lt =
      static_cast<const parquet::TimestampLogicalType*>(ts_col->logical_type().get());
  if (ts_lt->time_unit() != parquet::LogicalType::TimeUnit::MICROS) {
    throw std::runtime_error("Expected microsecond timestamp unit on " + rel_path);
  }

  for (int rg = 0; rg < info.num_row_groups; ++rg) {
    auto rg_meta = meta->RowGroup(rg);
    for (int col = 0; col < info.num_columns; ++col) {
      auto cc = rg_meta->ColumnChunk(col);
      if (cc->compression() != expected_codec) {
        throw std::runtime_error("Unexpected compression codec on " + rel_path);
      }
      if (cc->is_stats_set() != expected_stats) {
        throw std::runtime_error("Unexpected statistics presence flag on " + rel_path);
      }
    }
  }
  info.codec_name = (expected_codec == parquet::Compression::ZSTD) ? "ZSTD" : "OTHER";
  info.has_column_stats = expected_stats;
  return info;
}

bool ValidateExistingRewrittenSample(const std::string& dst_path, int expected_rgs) {
  if (!fs::exists(dst_path) || fs::file_size(dst_path) == 0) {
    return false;
  }
  try {
    (void)InspectVerifyAndWarmSample("check",
                                     "layout_rewritten_64k_rg_zstd",
                                     dst_path,
                                     kExpectedLayoutZstdSha256,
                                     expected_rgs,
                                     parquet::Compression::ZSTD,
                                     /*expected_stats=*/true);
    return true;
  } catch (...) {
    return false;
  }
}

void EnsureRewrittenLayoutSampleZstd(const std::string& src_path,
                                     const std::string& dst_path,
                                     int64_t row_group_rows,
                                     int expected_rgs) {
  if (ValidateExistingRewrittenSample(dst_path, expected_rgs)) {
    std::cout << "[layout-sample] Verified existing ZSTD layout sample " << dst_path << "\n";
    return;
  }

  fs::create_directories(fs::path(dst_path).parent_path());
  const std::string tmp_path = dst_path + ".tmp";
  std::error_code ec;
  fs::remove(tmp_path, ec);

  std::cout << "[layout-sample] Generating ZSTD layout-sensitivity sample " << dst_path
            << " (row_group_rows=" << row_group_rows << ", codec=ZSTD, stats=true)...\n";

  auto rf = arrow::io::ReadableFile::Open(src_path).ValueOrDie();
  auto reader = parquet::arrow::OpenFile(rf, arrow::default_memory_pool()).ValueOrDie();
  reader->set_use_threads(true);
  auto table = reader->ReadTable().ValueOrDie();

  auto sink = arrow::io::FileOutputStream::Open(tmp_path).ValueOrDie();
  parquet::WriterProperties::Builder wp_builder;
  wp_builder.compression(parquet::Compression::ZSTD);
  wp_builder.compression_level(1);
  wp_builder.enable_statistics();
  wp_builder.max_row_group_length(row_group_rows);
  auto writer_props = wp_builder.build();

  parquet::ArrowWriterProperties::Builder awp_builder;
  awp_builder.store_schema();
  auto arrow_writer_props = awp_builder.build();

  auto writer = parquet::arrow::FileWriter::Open(
                    *table->schema(), arrow::default_memory_pool(), sink, writer_props,
                    arrow_writer_props)
                    .ValueOrDie();
  auto st = writer->WriteTable(*table, row_group_rows);
  if (!st.ok()) {
    throw std::runtime_error("WriteTable failed: " + st.ToString());
  }
  st = writer->Close();
  if (!st.ok()) {
    throw std::runtime_error("FileWriter::Close failed: " + st.ToString());
  }
  st = sink->Close();
  if (!st.ok()) {
    throw std::runtime_error("Sink Close failed: " + st.ToString());
  }

  (void)InspectVerifyAndWarmSample("verify_tmp",
                                   "layout_rewritten_64k_rg_zstd",
                                   tmp_path,
                                   kExpectedLayoutZstdSha256,
                                   expected_rgs,
                                   parquet::Compression::ZSTD,
                                   /*expected_stats=*/true);

  fs::rename(tmp_path, dst_path, ec);
  if (ec) {
    fs::remove(dst_path, ec);
    ec.clear();
    fs::rename(tmp_path, dst_path, ec);
    if (ec) {
      throw std::runtime_error("Failed to publish layout sample: " + ec.message());
    }
  }
  std::cout << "[layout-sample] Published " << dst_path << " (" << fs::file_size(dst_path)
            << " bytes)\n";
}

struct CalibrationResult {
  std::string backend_label;
  prc::BandwidthScope scope;
  double configured_ttfb_ms = 0.0;
  double configured_bw_mib_s = 0.0;
  int max_concurrency = 8;

  std::vector<double> c1_64b_samples_ms;
  double c1_64b_median_ms = 0.0;

  std::vector<double> c1_16mib_samples_ms;
  double c1_16mib_median_ms = 0.0;
  double c1_net_transfer_mib_s = 0.0;
  double c1_effective_goodput_mib_s = 0.0;

  std::vector<double> c8_wave_samples_ms;
  double c8_wave_median_ms = 0.0;
  double c8_aggregate_goodput_mib_s = 0.0;
  double c8_aggregate_net_transfer_mib_s = 0.0;
  int c8_peak_inflight = 0;

  std::vector<double> c16_oversub_samples_ms;
  double c16_oversub_median_ms = 0.0;
  int c16_peak_inflight = 0;
  int64_t c16_slot_wait_count = 0;
  double c16_max_slot_wait_ms = 0.0;

  // Mixed staggered probe with independent Future completion callbacks:
  // 1x16 MiB submitted at t=0, 4x64 B submitted after PreciseSleepForMs(10.0)
  double mixed_actual_stagger_ms = 0.0;
  double mixed_16mib_own_ms = 0.0;
  double mixed_staggered_64b_min_ms = 0.0;
  double mixed_staggered_64b_max_ms = 0.0;
  bool mixed_big_reserved_link_first = false;

  int64_t host_read_overrun_count = 0;
  double max_host_read_overrun_ms = 0.0;
  int64_t wakeup_late_count = 0;
  double max_wakeup_overshoot_ms = 0.0;

  int64_t arrow_input_ttfb_ms = 0;
  int64_t arrow_input_c1_bw_mib_s = 0;
};

CalibrationResult CalibrateSimulatedBackend(
    const std::string& backend_label,
    const prc::SimulatedNetworkConfig& net_cfg,
    const std::string& backing_file_path,
    const arrow::io::IOContext& io_ctx_8,
    const arrow::io::IOContext& io_ctx_16) {
  CalibrationResult res;
  res.backend_label = backend_label;
  res.scope = net_cfg.scope;
  res.configured_ttfb_ms = net_cfg.target_ttfb_ms;
  res.configured_bw_mib_s = net_cfg.target_bandwidth_mib_s;
  res.max_concurrency = net_cfg.max_concurrent_requests;

  auto backend = std::make_shared<prc::SimulatedNetworkBackend>(net_cfg);
  auto sim_file =
      prc::SimulatedRandomAccessFile::Open(backing_file_path, backend, io_ctx_8).ValueOrDie();
  sim_file->EnterDataPhase();

  for (int w = 0; w < 2; ++w) {
    (void)sim_file->ReadAt(0, 64).ValueOrDie();
  }
  backend->ResetMetrics();

  auto accumulate_overruns = [&](const prc::BackendMetricsSnapshot& snap) {
    res.host_read_overrun_count += snap.host_read_overrun_count;
    res.max_host_read_overrun_ms =
        std::max(res.max_host_read_overrun_ms, snap.max_host_read_overrun_ms);
    res.wakeup_late_count += snap.wakeup_late_count;
    res.max_wakeup_overshoot_ms =
        std::max(res.max_wakeup_overshoot_ms, snap.max_wakeup_overshoot_ms);
  };

  // Probe 1: c=1, 64-byte Range GET (N=15)
  for (int i = 0; i < 15; ++i) {
    const int64_t off = (i * 4096) % (32 * 1024 * 1024);
    auto t0 = SteadyClock::now();
    auto buf = sim_file->ReadAt(off, 64).ValueOrDie();
    auto t1 = SteadyClock::now();
    if (buf->size() != 64) {
      throw std::runtime_error("Calibration 64B short read");
    }
    res.c1_64b_samples_ms.push_back(
        std::chrono::duration<double, std::milli>(t1 - t0).count());
  }
  res.c1_64b_median_ms = ComputeMedian(res.c1_64b_samples_ms);

  // Probe 2: c=1, 16 MiB Range GET (N=9 after 1 warmup)
  constexpr int64_t k16MiB = 16 * 1024 * 1024;
  (void)sim_file->ReadAt(0, k16MiB).ValueOrDie();
  for (int i = 0; i < 9; ++i) {
    const int64_t off = (i % 2) * k16MiB;
    auto t0 = SteadyClock::now();
    auto buf = sim_file->ReadAt(off, k16MiB).ValueOrDie();
    auto t1 = SteadyClock::now();
    if (buf->size() != k16MiB) {
      throw std::runtime_error("Calibration 16MiB short read");
    }
    res.c1_16mib_samples_ms.push_back(
        std::chrono::duration<double, std::milli>(t1 - t0).count());
  }
  res.c1_16mib_median_ms = ComputeMedian(res.c1_16mib_samples_ms);

  const double delta_ms = res.c1_16mib_median_ms - res.c1_64b_median_ms;
  if (delta_ms <= 1.0) {
    throw std::runtime_error("Invalid calibration two-point delta_ms: " +
                             std::to_string(delta_ms));
  }
  res.c1_net_transfer_mib_s = 16.0 / (delta_ms / 1000.0);
  res.c1_effective_goodput_mib_s = 16.0 / (res.c1_16mib_median_ms / 1000.0);

  if (std::abs(res.c1_64b_median_ms - net_cfg.target_ttfb_ms) > 2.0 ||
      std::abs(res.c1_net_transfer_mib_s - net_cfg.target_bandwidth_mib_s) /
              net_cfg.target_bandwidth_mib_s >
          0.05) {
    throw std::runtime_error("Simulator calibration drifted outside 5% / 2ms tolerance on " +
                             backend_label);
  }
  accumulate_overruns(backend->SnapshotMetrics());

  // Probe 3: c=8 concurrent 4 MiB Range GETs (32 MiB wave, N=9)
  constexpr int kWaveConn = 8;
  constexpr int64_t kPerConnBytes = 4 * 1024 * 1024;
  backend->ResetMetrics();
  for (int i = 0; i < 9; ++i) {
    auto t0 = SteadyClock::now();
    std::vector<arrow::Future<std::shared_ptr<arrow::Buffer>>> futs;
    futs.reserve(kWaveConn);
    for (int c = 0; c < kWaveConn; ++c) {
      futs.push_back(sim_file->ReadAsync(io_ctx_8, c * kPerConnBytes, kPerConnBytes));
    }
    for (auto& f : futs) {
      auto buf = f.result().ValueOrDie();
      if (buf->size() != kPerConnBytes) {
        throw std::runtime_error("Calibration c=8 short read");
      }
    }
    auto t1 = SteadyClock::now();
    res.c8_wave_samples_ms.push_back(
        std::chrono::duration<double, std::milli>(t1 - t0).count());
  }
  res.c8_wave_median_ms = ComputeMedian(res.c8_wave_samples_ms);
  const double total_wave_mib =
      static_cast<double>(kWaveConn * kPerConnBytes) / (1024.0 * 1024.0);
  res.c8_aggregate_goodput_mib_s = total_wave_mib / (res.c8_wave_median_ms / 1000.0);
  res.c8_aggregate_net_transfer_mib_s =
      total_wave_mib / ((res.c8_wave_median_ms - res.c1_64b_median_ms) / 1000.0);

  auto snap_after_c8 = backend->SnapshotMetrics();
  res.c8_peak_inflight = snap_after_c8.max_observed_inflight;
  accumulate_overruns(snap_after_c8);

  // Probe 4: Over-subscription queueing verification (c=16 concurrent 64 B reads vs 8 slots, N=5)
  backend->ResetMetrics();
  for (int i = 0; i < 5; ++i) {
    auto t0 = SteadyClock::now();
    std::vector<arrow::Future<std::shared_ptr<arrow::Buffer>>> futs;
    futs.reserve(16);
    for (int c = 0; c < 16; ++c) {
      futs.push_back(sim_file->ReadAsync(io_ctx_16, c * 4096, 64));
    }
    for (auto& f : futs) {
      (void)f.result().ValueOrDie();
    }
    auto t1 = SteadyClock::now();
    res.c16_oversub_samples_ms.push_back(
        std::chrono::duration<double, std::milli>(t1 - t0).count());
  }
  res.c16_oversub_median_ms = ComputeMedian(res.c16_oversub_samples_ms);
  auto snap_after_c16 = backend->SnapshotMetrics();
  res.c16_peak_inflight = snap_after_c16.max_observed_inflight;
  res.c16_slot_wait_count = snap_after_c16.slot_wait_count;
  res.c16_max_slot_wait_ms = snap_after_c16.max_slot_wait_ms;
  accumulate_overruns(snap_after_c16);

  if (res.c16_peak_inflight != net_cfg.max_concurrent_requests ||
      res.c16_slot_wait_count < 40) {
    throw std::runtime_error("Over-subscription slot limiter verification failed on " +
                             backend_label);
  }

  // Self-check: verify derived Future::Then strictly synchronizes delayed callback completion.
  {
    const auto t_cb0 = SteadyClock::now();
    auto delayed_tp_fut = sim_file->ReadAsync(io_ctx_8, 0, 64)
                              .Then([](const std::shared_ptr<arrow::Buffer>& buf)
                                        -> arrow::Result<SteadyClock::time_point> {
                                if (buf->size() != 64) {
                                  return arrow::Status::IOError("short read in Then check");
                                }
                                (void)prc::PreciseSleepForMs(12.0);
                                return SteadyClock::now();
                              });
    const auto cb_done_tp = delayed_tp_fut.result().ValueOrDie();
    const double cb_elapsed_ms =
        std::chrono::duration<double, std::milli>(cb_done_tp - t_cb0).count();
    if (cb_elapsed_ms < net_cfg.target_ttfb_ms + 10.0) {
      throw std::runtime_error("Derived Future::Then failed delayed-callback sync check");
    }
  }

  // Probe 5: Mixed 1x16 MiB (t=0) + staggered 4x64 B (t=+10.0 ms via PreciseSleepForMs),
  // awaiting derived Future<time_point> from Future::Then (race-free, zero stack captures).
  backend->ResetMetrics();
  backend->SetTraceEnabled(true);
  {
    const auto t_big_submit = SteadyClock::now();
    auto big_tp_fut = sim_file->ReadAsync(io_ctx_8, 0, k16MiB)
                          .Then([](const std::shared_ptr<arrow::Buffer>& buf)
                                    -> arrow::Result<SteadyClock::time_point> {
                            if (buf->size() != k16MiB) {
                              return arrow::Status::IOError("Calibration mixed 16MiB short read");
                            }
                            return SteadyClock::now();
                          });

    (void)prc::PreciseSleepForMs(10.0);
    const auto t_small_batch_start = SteadyClock::now();
    res.mixed_actual_stagger_ms =
        std::chrono::duration<double, std::milli>(t_small_batch_start - t_big_submit).count();

    std::vector<SteadyClock::time_point> small_submit_tps(4);
    std::vector<arrow::Future<SteadyClock::time_point>> small_tp_futs;
    small_tp_futs.reserve(4);
    for (int s = 0; s < 4; ++s) {
      small_submit_tps[s] = SteadyClock::now();
      small_tp_futs.push_back(
          sim_file->ReadAsync(io_ctx_8, (s + 1) * 4096, 64)
              .Then([](const std::shared_ptr<arrow::Buffer>& buf)
                        -> arrow::Result<SteadyClock::time_point> {
                if (buf->size() != 64) {
                  return arrow::Status::IOError("Calibration mixed 64B short read");
                }
                return SteadyClock::now();
              }));
    }

    const auto big_done_tp = big_tp_fut.result().ValueOrDie();
    std::vector<double> small_lat_ms;
    small_lat_ms.reserve(4);
    for (size_t s = 0; s < small_tp_futs.size(); ++s) {
      const auto small_done_tp = small_tp_futs[s].result().ValueOrDie();
      small_lat_ms.push_back(
          std::chrono::duration<double, std::milli>(small_done_tp - small_submit_tps[s])
              .count());
    }

    res.mixed_16mib_own_ms =
        std::chrono::duration<double, std::milli>(big_done_tp - t_big_submit).count();
    res.mixed_staggered_64b_min_ms =
        *std::min_element(small_lat_ms.begin(), small_lat_ms.end());
    res.mixed_staggered_64b_max_ms =
        *std::max_element(small_lat_ms.begin(), small_lat_ms.end());
  }
  backend->SetTraceEnabled(false);
  auto mixed_events = backend->ConsumeTraceEvents();
  for (const auto& ev : mixed_events) {
    if (ev.actual_bytes == k16MiB) {
      res.mixed_big_reserved_link_first =
          (net_cfg.scope == prc::BandwidthScope::kGlobalShared && ev.link_reservation_seq == 0);
    }
  }
  accumulate_overruns(backend->SnapshotMetrics());

  res.arrow_input_ttfb_ms = static_cast<int64_t>(std::llround(res.c1_64b_median_ms));
  res.arrow_input_c1_bw_mib_s = static_cast<int64_t>(std::llround(res.c1_net_transfer_mib_s));

  (void)sim_file->Close();
  return res;
}

enum class QueryId {
  kQ1JfkHighFare4Col,
  kQ2MidJanWindow6Col,
};

struct QuerySpec {
  QueryId id;
  std::string name;
  std::vector<int> projected_cols;
  std::string projected_col_names;
  std::string predicate_desc;
};

struct QueryDigest {
  int64_t matched_rows = 0;
  int64_t agg1_exact = 0;
  int64_t agg2_exact = 0;
  uint64_t row_multiset_hash = 0;

  bool operator==(const QueryDigest& o) const {
    return matched_rows == o.matched_rows && agg1_exact == o.agg1_exact &&
           agg2_exact == o.agg2_exact && row_multiset_hash == o.row_multiset_hash;
  }

  std::string ToSummaryString(QueryId qid) const {
    std::ostringstream oss;
    if (qid == QueryId::kQ1JfkHighFare4Col) {
      oss << "matched_rows=" << matched_rows << std::fixed << std::setprecision(2)
          << ";sum_fare_usd=" << (static_cast<double>(agg1_exact) / 100.0)
          << ";sum_total_usd=" << (static_cast<double>(agg2_exact) / 100.0)
          << ";row_hash=0x" << std::hex << std::setw(16) << std::setfill('0')
          << row_multiset_hash;
    } else {
      oss << "matched_rows=" << matched_rows << std::fixed << std::setprecision(3)
          << ";sum_dist_miles=" << (static_cast<double>(agg1_exact) / 1000.0)
          << std::setprecision(2)
          << ";sum_tip_usd=" << (static_cast<double>(agg2_exact) / 100.0)
          << ";row_hash=0x" << std::hex << std::setw(16) << std::setfill('0')
          << row_multiset_hash;
    }
    return oss.str();
  }
};

void VerifyAgainstHardcodedGroundTruth(QueryId qid, const QueryDigest& d) {
  if (qid == QueryId::kQ1JfkHighFare4Col) {
    if (d.matched_rows != kExpectedQ1Rows || d.agg1_exact != kExpectedQ1FareCents ||
        d.agg2_exact != kExpectedQ1TotalCents || d.row_multiset_hash != kExpectedQ1RowHash) {
      throw std::runtime_error("Q1 ground-truth/hash mismatch: got " + d.ToSummaryString(qid));
    }
  } else {
    if (d.matched_rows != kExpectedQ2Rows || d.agg1_exact != kExpectedQ2DistMilli ||
        d.agg2_exact != kExpectedQ2TipCents || d.row_multiset_hash != kExpectedQ2RowHash) {
      throw std::runtime_error("Q2 ground-truth/hash mismatch: got " + d.ToSummaryString(qid));
    }
  }
}

std::vector<QuerySpec> BuildQuerySpecs() {
  return {
      QuerySpec{
          QueryId::kQ1JfkHighFare4Col,
          "Q1_jfk_high_fare_4col",
          {1, 7, 10, 16},
          "tpep_pickup_datetime;PULocationID;fare_amount;total_amount",
          "2024-01-01<=pickup<2024-02-01 AND PULocationID==132 AND fare_amount>=50.0 AND total_amount IS NOT NULL",
      },
      QuerySpec{
          QueryId::kQ2MidJanWindow6Col,
          "Q2_mid_jan_window_6col",
          {0, 1, 4, 7, 8, 13},
          "VendorID;tpep_pickup_datetime;trip_distance;PULocationID;DOLocationID;tip_amount",
          "2024-01-15<=pickup<2024-01-18 AND trip_distance>=5.0 AND tip_amount>0.0 AND VendorID>0 AND PULocationID>0 AND DOLocationID>0",
      },
  };
}

struct LogicalSelection {
  std::vector<int> selected_rgs;
  int64_t logical_chunks = 0;
  int64_t logical_compressed_bytes = 0;
  int64_t logical_uncompressed_bytes = 0;
};

LogicalSelection SelectRowGroupsAndLogicalBytes(const parquet::FileMetaData& meta,
                                                const QuerySpec& qspec) {
  constexpr int64_t kJan01Us = 1704067200LL * 1'000'000LL;
  constexpr int64_t kFeb01Us = 1706745600LL * 1'000'000LL;
  constexpr int64_t kJan15Us = 1705276800LL * 1'000'000LL;
  constexpr int64_t kJan18Us = 1705536000LL * 1'000'000LL;

  LogicalSelection sel;
  for (int rg = 0; rg < meta.num_row_groups(); ++rg) {
    auto rg_meta = meta.RowGroup(rg);
    bool keep = true;

    if (qspec.id == QueryId::kQ1JfkHighFare4Col) {
      auto cc_ts = rg_meta->ColumnChunk(1);
      if (cc_ts->is_stats_set() && cc_ts->statistics() && cc_ts->statistics()->HasMinMax()) {
        const auto* s =
            static_cast<const parquet::Int64Statistics*>(cc_ts->statistics().get());
        if (s->max() < kJan01Us || s->min() >= kFeb01Us) keep = false;
      }
      auto cc_pu = rg_meta->ColumnChunk(7);
      if (keep && cc_pu->is_stats_set() && cc_pu->statistics() &&
          cc_pu->statistics()->HasMinMax()) {
        const auto* s =
            static_cast<const parquet::Int32Statistics*>(cc_pu->statistics().get());
        if (s->max() < 132 || s->min() > 132) keep = false;
      }
      auto cc_fare = rg_meta->ColumnChunk(10);
      if (keep && cc_fare->is_stats_set() && cc_fare->statistics() &&
          cc_fare->statistics()->HasMinMax()) {
        const auto* s =
            static_cast<const parquet::DoubleStatistics*>(cc_fare->statistics().get());
        if (s->max() < 50.0) keep = false;
      }
    } else if (qspec.id == QueryId::kQ2MidJanWindow6Col) {
      auto cc_ts = rg_meta->ColumnChunk(1);
      if (cc_ts->is_stats_set() && cc_ts->statistics() && cc_ts->statistics()->HasMinMax()) {
        const auto* s =
            static_cast<const parquet::Int64Statistics*>(cc_ts->statistics().get());
        if (s->max() < kJan15Us || s->min() >= kJan18Us) keep = false;
      }
      auto cc_dist = rg_meta->ColumnChunk(4);
      if (keep && cc_dist->is_stats_set() && cc_dist->statistics() &&
          cc_dist->statistics()->HasMinMax()) {
        const auto* s =
            static_cast<const parquet::DoubleStatistics*>(cc_dist->statistics().get());
        if (s->max() < 5.0) keep = false;
      }
      auto cc_tip = rg_meta->ColumnChunk(13);
      if (keep && cc_tip->is_stats_set() && cc_tip->statistics() &&
          cc_tip->statistics()->HasMinMax()) {
        const auto* s =
            static_cast<const parquet::DoubleStatistics*>(cc_tip->statistics().get());
        if (s->max() <= 0.0) keep = false;
      }
    }

    if (keep) {
      sel.selected_rgs.push_back(rg);
      for (int col : qspec.projected_cols) {
        auto cc = rg_meta->ColumnChunk(col);
        ++sel.logical_chunks;
        sel.logical_compressed_bytes += cc->total_compressed_size();
        sel.logical_uncompressed_bytes += cc->total_uncompressed_size();
      }
    }
  }
  return sel;
}

QueryDigest EvaluateBatchPredicate(const arrow::RecordBatch& batch, QueryId qid) {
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

enum class ConsumeApi {
  kRecordBatchStream,
  kReadRowGroupsTable,
};

struct BaselineModeSpec {
  std::string mode_name;
  bool diagnostic_only = false;
  bool pre_buffer = false;
  bool use_threads = true;
  int io_concurrency = 8;
  ConsumeApi consume_api = ConsumeApi::kRecordBatchStream;
  arrow::io::CacheOptions cache_options = arrow::io::CacheOptions::LazyDefaults();
};

std::vector<BaselineModeSpec> BuildBaselineModes(int64_t cal_ttfb_ms,
                                                 int64_t cal_bw_mib_s,
                                                 int io_concurrency) {
  auto lazy_def = arrow::io::CacheOptions::LazyDefaults();
  auto eager_def = arrow::io::CacheOptions::Defaults();
  auto net_opts = arrow::io::CacheOptions::MakeFromNetworkMetrics(cal_ttfb_ms, cal_bw_mib_s);
  auto net_lazy_pf2 = net_opts;
  net_lazy_pf2.lazy = true;
  net_lazy_pf2.prefetch_limit = 2;

  return {
      BaselineModeSpec{"prebuffer_off", false, false, true, io_concurrency,
                       ConsumeApi::kRecordBatchStream, lazy_def},
      BaselineModeSpec{"arrow_lazy_defaults", false, true, true, io_concurrency,
                       ConsumeApi::kRecordBatchStream, lazy_def},
      BaselineModeSpec{"arrow_network_metrics", false, true, true, io_concurrency,
                       ConsumeApi::kRecordBatchStream, net_opts},
      BaselineModeSpec{"arrow_eager_defaults_aligned", false, true, true, io_concurrency,
                       ConsumeApi::kRecordBatchStream, eager_def},
      BaselineModeSpec{"arrow_network_lazy_pf2", false, true, true, io_concurrency,
                       ConsumeApi::kRecordBatchStream, net_lazy_pf2},
      BaselineModeSpec{"diagnostic_serial", true, false, false, 1,
                       ConsumeApi::kRecordBatchStream, lazy_def},
  };
}

struct SingleRunOutcome {
  double e2e_ms = 0.0;
  double footer_open_ms = 0.0;
  double data_scan_ms = 0.0;
  LogicalSelection logical;
  prc::BackendMetricsSnapshot backend_metrics;
  std::vector<prc::ReadTraceEvent> trace_events;
  QueryDigest digest;
};

SingleRunOutcome ExecuteSingleQueryTrial(
    const SampleInfo& sample,
    const QuerySpec& qspec,
    const BaselineModeSpec& mode,
    const std::shared_ptr<prc::SimulatedNetworkBackend>& shared_backend,
    const arrow::io::IOContext& io_ctx,
    bool capture_trace = false) {
  shared_backend->ResetMetrics();
  shared_backend->SetTraceEnabled(capture_trace);

  auto sim_file =
      prc::SimulatedRandomAccessFile::Open(sample.rel_path, shared_backend, io_ctx)
          .ValueOrDie();

  const auto t0 = SteadyClock::now();

  parquet::ReaderProperties pq_props = parquet::default_reader_properties();
  auto raw_pq_reader = parquet::ParquetFileReader::Open(sim_file, pq_props);
  auto meta = raw_pq_reader->metadata();

  parquet::ArrowReaderProperties arrow_props(mode.use_threads);
  arrow_props.set_batch_size(65536);
  arrow_props.set_pre_buffer(mode.pre_buffer);
  arrow_props.set_io_context(io_ctx);
  if (mode.pre_buffer) {
    arrow_props.set_cache_options(mode.cache_options);
  }

  auto file_reader =
      parquet::arrow::FileReader::Make(
          arrow::default_memory_pool(), std::move(raw_pq_reader), arrow_props)
          .ValueOrDie();

  const auto t_after_open = SteadyClock::now();
  sim_file->EnterDataPhase();

  LogicalSelection logical = SelectRowGroupsAndLogicalBytes(*meta, qspec);

  QueryDigest total_digest;
  if (!logical.selected_rgs.empty()) {
    if (mode.consume_api == ConsumeApi::kRecordBatchStream) {
      auto rb_reader =
          file_reader->GetRecordBatchReader(logical.selected_rgs, qspec.projected_cols)
              .ValueOrDie();
      std::shared_ptr<arrow::RecordBatch> batch;
      while (true) {
        auto st = rb_reader->ReadNext(&batch);
        if (!st.ok()) {
          throw std::runtime_error("ReadNext failed: " + st.ToString());
        }
        if (!batch) {
          break;
        }
        auto part = EvaluateBatchPredicate(*batch, qspec.id);
        total_digest.matched_rows += part.matched_rows;
        total_digest.agg1_exact += part.agg1_exact;
        total_digest.agg2_exact += part.agg2_exact;
        total_digest.row_multiset_hash += part.row_multiset_hash;
      }
    } else {
      auto table =
          file_reader->ReadRowGroups(logical.selected_rgs, qspec.projected_cols)
              .ValueOrDie();
      arrow::TableBatchReader tbr(*table);
      std::shared_ptr<arrow::RecordBatch> batch;
      while (true) {
        auto st = tbr.ReadNext(&batch);
        if (!st.ok()) {
          throw std::runtime_error("TableBatchReader::ReadNext failed: " + st.ToString());
        }
        if (!batch) {
          break;
        }
        auto part = EvaluateBatchPredicate(*batch, qspec.id);
        total_digest.matched_rows += part.matched_rows;
        total_digest.agg1_exact += part.agg1_exact;
        total_digest.agg2_exact += part.agg2_exact;
        total_digest.row_multiset_hash += part.row_multiset_hash;
      }
    }
  }

  file_reader.reset();
  auto close_st = sim_file->Close();
  if (!close_st.ok()) {
    throw std::runtime_error("sim_file->Close failed: " + close_st.ToString());
  }
  const auto t1 = SteadyClock::now();

  shared_backend->SetTraceEnabled(false);

  SingleRunOutcome out;
  out.e2e_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
  out.footer_open_ms =
      std::chrono::duration<double, std::milli>(t_after_open - t0).count();
  out.data_scan_ms =
      std::chrono::duration<double, std::milli>(t1 - t_after_open).count();
  out.logical = std::move(logical);
  out.backend_metrics = shared_backend->SnapshotMetrics();
  if (capture_trace) {
    out.trace_events = shared_backend->ConsumeTraceEvents();
  }
  out.digest = total_digest;
  return out;
}

}  // namespace

int main(int argc, char** argv) {
  std::string natural_path = "data/yellow_tripdata_2024-01.parquet";
  std::string rewritten_path = "data/yellow_tripdata_2024-01_rg64k_zstd.parquet";
  std::string out_dir = "results/m1";
  double sim_ttfb_ms = 35.0;
  double sim_per_conn_bw_mib_s = 128.0;
  double sim_global_shared_bw_mib_s = 256.0;
  int io_concurrency = 8;
  int cpu_threads = 4;
  int local_trials = 9;
  int sim_natural_trials = 7;
  int sim_layout_trials = 5;
  bool include_layout_sample = true;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--natural-file" && i + 1 < argc) {
      natural_path = argv[++i];
    } else if (arg == "--layout-file" && i + 1 < argc) {
      rewritten_path = argv[++i];
    } else if (arg == "--out-dir" && i + 1 < argc) {
      out_dir = argv[++i];
    } else if (arg == "--no-layout-sample") {
      include_layout_sample = false;
    } else if (arg == "--sim-ttfb-ms" && i + 1 < argc) {
      sim_ttfb_ms = std::stod(argv[++i]);
    } else if (arg == "--sim-bw-mib-s" && i + 1 < argc) {
      sim_per_conn_bw_mib_s = std::stod(argv[++i]);
    } else if (arg == "--local-trials" && i + 1 < argc) {
      local_trials = std::stoi(argv[++i]);
    } else if (arg == "--sim-natural-trials" && i + 1 < argc) {
      sim_natural_trials = std::stoi(argv[++i]);
    } else if (arg == "--sim-layout-trials" && i + 1 < argc) {
      sim_layout_trials = std::stoi(argv[++i]);
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      return 2;
    }
  }

  try {
    fs::create_directories(out_dir);

    auto st_cpu = arrow::internal::GetCpuThreadPool()->SetCapacity(cpu_threads);
    if (!st_cpu.ok()) {
      throw std::runtime_error("SetCpuThreadPoolCapacity failed: " + st_cpu.ToString());
    }
    auto st_io = arrow::io::SetIOThreadPoolCapacity(io_concurrency);
    if (!st_io.ok()) {
      throw std::runtime_error("SetIOThreadPoolCapacity failed: " + st_io.ToString());
    }

    auto io_pool_16 = arrow::internal::ThreadPool::Make(16).ValueOrDie();
    auto io_pool_8 = arrow::internal::ThreadPool::Make(io_concurrency).ValueOrDie();
    auto io_pool_1 = arrow::internal::ThreadPool::Make(1).ValueOrDie();
    arrow::io::IOContext io_ctx_16(arrow::default_memory_pool(), io_pool_16.get());
    arrow::io::IOContext io_ctx_8(arrow::default_memory_pool(), io_pool_8.get());
    arrow::io::IOContext io_ctx_1(arrow::default_memory_pool(), io_pool_1.get());

    std::vector<SampleInfo> samples;
    samples.push_back(InspectVerifyAndWarmSample("nyc_tlc_2024_01_natural",
                                                 "natural_public_zstd_nostats",
                                                 natural_path,
                                                 kExpectedNaturalSha256,
                                                 /*expected_rgs=*/3,
                                                 parquet::Compression::ZSTD,
                                                 /*expected_stats=*/false));
    if (include_layout_sample) {
      EnsureRewrittenLayoutSampleZstd(natural_path, rewritten_path, 65536, /*expected_rgs=*/46);
      samples.push_back(InspectVerifyAndWarmSample("nyc_tlc_2024_01_rg64k_zstd",
                                                   "layout_rewritten_64k_rg_zstd_stats",
                                                   rewritten_path,
                                                   kExpectedLayoutZstdSha256,
                                                   /*expected_rgs=*/46,
                                                   parquet::Compression::ZSTD,
                                                   /*expected_stats=*/true));
    }

    for (const auto& s : samples) {
      std::cout << "[sample] id=" << s.sample_id << " kind=" << s.sample_kind
                << " codec=" << s.codec_name
                << " stats=" << (s.has_column_stats ? "true" : "false")
                << " size=" << s.file_size_bytes
                << " footer=" << s.footer_size_bytes
                << " sha256=" << s.sha256
                << " cols=" << s.num_columns << " rgs=" << s.num_row_groups
                << " rows=" << s.num_rows << "\n";
    }

    SafeStagedCsvWriter cal_writer(fs::path(out_dir) / "m1_calibration.csv");
    SafeStagedCsvWriter base_writer(fs::path(out_dir) / "m1_baselines.csv");
    SafeStagedCsvWriter trials_writer(fs::path(out_dir) / "m1_trials.csv");
    SafeStagedCsvWriter trace_writer(fs::path(out_dir) / "m1_io_trace_sample.csv");
    SafeStagedCsvWriter diag_writer(fs::path(out_dir) / "m1_interface_diag.csv");

    // Step 1: Independent Simulator Calibration
    prc::SimulatedNetworkConfig per_conn_cfg{
        prc::BandwidthScope::kPerConnection, sim_ttfb_ms, sim_per_conn_bw_mib_s,
        io_concurrency};
    prc::SimulatedNetworkConfig global_shared_cfg{
        prc::BandwidthScope::kGlobalShared, sim_ttfb_ms, sim_global_shared_bw_mib_s,
        io_concurrency};

    std::cout << "\n[calibration] Running independent simulator calibration & queueing probes...\n";
    auto cal_per_conn = CalibrateSimulatedBackend(
        "sim_per_conn_35ms_128mibs", per_conn_cfg, natural_path, io_ctx_8, io_ctx_16);
    auto cal_global_shared = CalibrateSimulatedBackend(
        "sim_global_shared_35ms_256mibs", global_shared_cfg, natural_path, io_ctx_8, io_ctx_16);

    {
      auto& cal_csv = cal_writer.stream();
      cal_csv << "backend_label,bandwidth_scope,configured_ttfb_ms,configured_bw_mib_s,"
                 "max_concurrency,c1_64b_median_ms,c1_64b_samples_ms,c1_16mib_median_ms,"
                 "c1_16mib_samples_ms,c1_net_transfer_mib_s,c1_effective_goodput_mib_s,"
                 "c8_32mib_wave_median_ms,c8_32mib_wave_samples_ms,"
                 "c8_aggregate_goodput_mib_s,c8_aggregate_net_transfer_mib_s,"
                 "c8_peak_inflight,c16_oversub_64b_median_ms,c16_oversub_samples_ms,"
                 "c16_peak_inflight,c16_slot_wait_count,c16_max_slot_wait_ms,"
                 "mixed_actual_stagger_ms,mixed_16mib_own_ms,mixed_staggered_64b_min_ms,"
                 "mixed_staggered_64b_max_ms,mixed_big_reserved_link_first,"
                 "host_read_overrun_count,max_host_read_overrun_ms,"
                 "wakeup_late_count,max_wakeup_overshoot_ms,"
                 "arrow_input_ttfb_ms,arrow_input_c1_bw_mib_s\n";
      for (const auto& c : {cal_per_conn, cal_global_shared}) {
        cal_csv << std::fixed << std::setprecision(2)
                << c.backend_label << "," << prc::BandwidthScopeToString(c.scope) << ","
                << c.configured_ttfb_ms << "," << c.configured_bw_mib_s << ","
                << c.max_concurrency << "," << c.c1_64b_median_ms << ",\""
                << FormatSamplesList(c.c1_64b_samples_ms) << "\","
                << c.c1_16mib_median_ms << ",\""
                << FormatSamplesList(c.c1_16mib_samples_ms) << "\","
                << c.c1_net_transfer_mib_s << "," << c.c1_effective_goodput_mib_s << ","
                << c.c8_wave_median_ms << ",\""
                << FormatSamplesList(c.c8_wave_samples_ms) << "\","
                << c.c8_aggregate_goodput_mib_s << ","
                << c.c8_aggregate_net_transfer_mib_s << "," << c.c8_peak_inflight << ","
                << c.c16_oversub_median_ms << ",\""
                << FormatSamplesList(c.c16_oversub_samples_ms) << "\","
                << c.c16_peak_inflight << "," << c.c16_slot_wait_count << ","
                << c.c16_max_slot_wait_ms << "," << c.mixed_actual_stagger_ms << ","
                << c.mixed_16mib_own_ms << "," << c.mixed_staggered_64b_min_ms << ","
                << c.mixed_staggered_64b_max_ms << ","
                << (c.mixed_big_reserved_link_first ? "true" : "false") << ","
                << c.host_read_overrun_count << "," << c.max_host_read_overrun_ms << ","
                << c.wakeup_late_count << "," << c.max_wakeup_overshoot_ms << ","
                << c.arrow_input_ttfb_ms << "," << c.arrow_input_c1_bw_mib_s << "\n";

        std::cout << "[calibration] " << c.backend_label
                  << " scope=" << prc::BandwidthScopeToString(c.scope)
                  << " | c1_64B=" << c.c1_64b_median_ms << " ms"
                  << " | c1_16MiB_net=" << c.c1_net_transfer_mib_s << " MiB/s"
                  << " | c8_32MiB_agg_net=" << c.c8_aggregate_net_transfer_mib_s
                  << " MiB/s (peak=" << c.c8_peak_inflight << ")"
                  << " | c16_oversub=" << c.c16_oversub_median_ms
                  << " ms (waits=" << c.c16_slot_wait_count << ")"
                  << " | mixed(stagger=" << c.mixed_actual_stagger_ms
                  << "ms, 16M_own=" << c.mixed_16mib_own_ms
                  << "ms, 64B_range=" << c.mixed_staggered_64b_min_ms << ".."
                  << c.mixed_staggered_64b_max_ms
                  << "ms, big_first=" << (c.mixed_big_reserved_link_first ? "true" : "false")
                  << ") | host_overrun=" << c.host_read_overrun_count
                  << " wakeup_late=" << c.wakeup_late_count << "\n";
      }
    }

    // Step 2: Run M1 Layered Baselines + Untimed Trace Pass + Per-Trial Audit
    auto queries = BuildQuerySpecs();

    struct BackendSuite {
      std::string label;
      prc::SimulatedNetworkConfig net_cfg;
      int64_t arrow_ttfb_ms;
      int64_t arrow_bw_mib_s;
      bool natural_only;
    };

    std::vector<BackendSuite> suites = {
        BackendSuite{"local_zero_injection",
                     prc::SimulatedNetworkConfig{prc::BandwidthScope::kZeroInjection, 0.0,
                                                 0.0, io_concurrency},
                     cal_per_conn.arrow_input_ttfb_ms,
                     cal_per_conn.arrow_input_c1_bw_mib_s,
                     false},
        BackendSuite{"sim_per_conn_35ms_128mibs",
                     per_conn_cfg,
                     cal_per_conn.arrow_input_ttfb_ms,
                     cal_per_conn.arrow_input_c1_bw_mib_s,
                     false},
        BackendSuite{"sim_global_shared_35ms_256mibs",
                     global_shared_cfg,
                     cal_global_shared.arrow_input_ttfb_ms,
                     cal_global_shared.arrow_input_c1_bw_mib_s,
                     true},
    };

    auto& base_csv = base_writer.stream();
    base_csv << "sample_id,sample_kind,codec,has_stats,file_sha256,file_size_bytes,"
                "footer_size_bytes,total_cols,total_rgs,backend_label,bandwidth_scope,"
                "backend_target_ttfb_ms,backend_target_bw_mib_s,arrow_input_ttfb_ms,"
                "arrow_input_bw_mib_s,query_name,projected_cols,predicate,selected_rgs,"
                "selected_rg_count,logical_chunks,logical_compressed_bytes,mode_name,"
                "diagnostic_only,consume_api,reader_lifecycle,warmup_applied,pre_buffer,"
                "lazy,prefetch_limit,hole_size_limit_bytes,range_size_limit_bytes,"
                "backend_slot_cap,io_concurrency,cpu_threads,footer_requests,footer_bytes,"
                "data_requests,data_bytes,total_requests,total_bytes,data_byte_amp_ratio,"
                "max_observed_inflight,total_slot_waits,max_slot_wait_ms,"
                "host_read_overrun_count,max_host_read_overrun_ms,"
                "wakeup_late_count,max_wakeup_overshoot_ms,"
                "trials,min_ms,median_ms,max_ms,p99_ms,median_footer_ms,median_data_ms,"
                "samples_ms,query_summary\n";

    auto& trials_csv = trials_writer.stream();
    trials_csv << "sample_id,backend_label,query_name,mode_name,trial_idx,footer_requests,"
                  "footer_bytes,data_requests,data_bytes,max_observed_inflight,"
                  "slot_wait_count,max_slot_wait_ms,host_read_overrun_count,"
                  "max_host_read_overrun_ms,wakeup_late_count,max_wakeup_overshoot_ms,"
                  "footer_open_ms,data_scan_ms,e2e_ms\n";

    auto& trace_csv = trace_writer.stream();
    trace_csv << "sample_id,backend_label,query_name,mode_name,seq,link_reservation_seq,"
                 "phase,offset,requested_bytes,actual_bytes,inflight_at_entry,"
                 "slot_wait_ms,host_read_ms,service_ms\n";

    for (const auto& sample : samples) {
      for (const auto& suite : suites) {
        if (suite.natural_only && sample.sample_id != "nyc_tlc_2024_01_natural") {
          continue;
        }
        auto modes =
            BuildBaselineModes(suite.arrow_ttfb_ms, suite.arrow_bw_mib_s, io_concurrency);

        for (const auto& qspec : queries) {
          if (suite.natural_only && qspec.id != QueryId::kQ1JfkHighFare4Col) {
            continue;
          }

          for (const auto& mode : modes) {
            prc::SimulatedNetworkConfig mode_net_cfg = suite.net_cfg;
            if (mode.diagnostic_only) {
              mode_net_cfg.max_concurrent_requests = 1;
            }
            auto mode_backend =
                std::make_shared<prc::SimulatedNetworkBackend>(mode_net_cfg);
            const auto& active_io_ctx = (mode.io_concurrency == 1) ? io_ctx_1 : io_ctx_8;

            int num_trials = local_trials;
            if (suite.net_cfg.scope != prc::BandwidthScope::kZeroInjection) {
              num_trials = (sample.num_row_groups == 3) ? sim_natural_trials
                                                        : sim_layout_trials;
              if (mode.diagnostic_only && sample.num_row_groups > 10 &&
                  qspec.id == QueryId::kQ1JfkHighFare4Col) {
                num_trials = 3;
              }
            }

            const bool do_warmup =
                (!mode.diagnostic_only ||
                 suite.net_cfg.scope == prc::BandwidthScope::kZeroInjection);
            const bool record_trace_on_warmup =
                (suite.label == "sim_per_conn_35ms_128mibs" && !mode.diagnostic_only);

            if (do_warmup) {
              auto warm = ExecuteSingleQueryTrial(
                  sample, qspec, mode, mode_backend, active_io_ctx, record_trace_on_warmup);
              VerifyAgainstHardcodedGroundTruth(qspec.id, warm.digest);
              if (record_trace_on_warmup) {
                for (const auto& ev : warm.trace_events) {
                  trace_csv << sample.sample_id << "," << suite.label << ","
                            << qspec.name << "," << mode.mode_name << "," << ev.seq << ","
                            << ev.link_reservation_seq << ","
                            << (ev.is_footer_phase ? "footer" : "data") << ","
                            << ev.offset << "," << ev.requested_bytes << ","
                            << ev.actual_bytes << "," << ev.inflight_at_entry << ","
                            << std::fixed << std::setprecision(2) << ev.slot_wait_ms << ","
                            << ev.host_read_ms << "," << ev.service_ms << "\n";
                }
              }
            }

            std::vector<double> e2e_samples;
            std::vector<double> footer_samples;
            std::vector<double> data_samples;
            SingleRunOutcome first_out;
            int max_inflight_across_trials = 0;
            int64_t total_slot_waits = 0;
            double max_slot_wait_ms = 0.0;
            int64_t total_host_overruns = 0;
            double max_host_overrun_ms = 0.0;
            int64_t total_wakeup_late = 0;
            double max_overshoot_ms = 0.0;

            for (int t = 0; t < num_trials; ++t) {
              auto out = ExecuteSingleQueryTrial(
                  sample, qspec, mode, mode_backend, active_io_ctx, /*capture_trace=*/false);

              VerifyAgainstHardcodedGroundTruth(qspec.id, out.digest);

              if (t == 0) {
                first_out = out;
              } else {
                if (out.backend_metrics.footer_requests !=
                        first_out.backend_metrics.footer_requests ||
                    out.backend_metrics.footer_bytes !=
                        first_out.backend_metrics.footer_bytes ||
                    out.backend_metrics.data_requests !=
                        first_out.backend_metrics.data_requests ||
                    out.backend_metrics.data_bytes !=
                        first_out.backend_metrics.data_bytes) {
                  throw std::runtime_error("Non-deterministic request/byte count across trials on " +
                                           mode.mode_name);
                }
              }

              trials_csv << sample.sample_id << "," << suite.label << "," << qspec.name
                         << "," << mode.mode_name << "," << t << ","
                         << out.backend_metrics.footer_requests << ","
                         << out.backend_metrics.footer_bytes << ","
                         << out.backend_metrics.data_requests << ","
                         << out.backend_metrics.data_bytes << ","
                         << out.backend_metrics.max_observed_inflight << ","
                         << out.backend_metrics.slot_wait_count << "," << std::fixed
                         << std::setprecision(2) << out.backend_metrics.max_slot_wait_ms
                         << "," << out.backend_metrics.host_read_overrun_count << ","
                         << out.backend_metrics.max_host_read_overrun_ms << ","
                         << out.backend_metrics.wakeup_late_count << ","
                         << out.backend_metrics.max_wakeup_overshoot_ms << ","
                         << out.footer_open_ms << "," << out.data_scan_ms << ","
                         << out.e2e_ms << "\n";

              e2e_samples.push_back(out.e2e_ms);
              footer_samples.push_back(out.footer_open_ms);
              data_samples.push_back(out.data_scan_ms);
              max_inflight_across_trials = std::max(
                  max_inflight_across_trials, out.backend_metrics.max_observed_inflight);
              total_slot_waits += out.backend_metrics.slot_wait_count;
              max_slot_wait_ms =
                  std::max(max_slot_wait_ms, out.backend_metrics.max_slot_wait_ms);
              total_host_overruns += out.backend_metrics.host_read_overrun_count;
              max_host_overrun_ms =
                  std::max(max_host_overrun_ms, out.backend_metrics.max_host_read_overrun_ms);
              total_wakeup_late += out.backend_metrics.wakeup_late_count;
              max_overshoot_ms = std::max(
                  max_overshoot_ms, out.backend_metrics.max_wakeup_overshoot_ms);
            }

            const double min_ms =
                *std::min_element(e2e_samples.begin(), e2e_samples.end());
            const double max_ms =
                *std::max_element(e2e_samples.begin(), e2e_samples.end());
            const double med_ms = ComputeMedian(e2e_samples);
            const double med_footer_ms = ComputeMedian(footer_samples);
            const double med_data_ms = ComputeMedian(data_samples);
            const double data_amp =
                (first_out.logical.logical_compressed_bytes > 0)
                    ? (static_cast<double>(first_out.backend_metrics.data_bytes) /
                       static_cast<double>(first_out.logical.logical_compressed_bytes))
                    : 0.0;

            const int64_t hole_lim =
                mode.pre_buffer ? mode.cache_options.hole_size_limit : 0;
            const int64_t range_lim =
                mode.pre_buffer ? mode.cache_options.range_size_limit : 0;
            const std::string lazy_str =
                mode.pre_buffer ? (mode.cache_options.lazy ? "true" : "false") : "N/A";
            const std::string pf_str =
                mode.pre_buffer ? std::to_string(mode.cache_options.prefetch_limit)
                                : "N/A";

            base_csv << sample.sample_id << "," << sample.sample_kind << ","
                     << sample.codec_name << ","
                     << (sample.has_column_stats ? "true" : "false") << ","
                     << sample.sha256 << "," << sample.file_size_bytes << ","
                     << sample.footer_size_bytes << "," << sample.num_columns << ","
                     << sample.num_row_groups << "," << suite.label << ","
                     << prc::BandwidthScopeToString(mode_net_cfg.scope) << ","
                     << std::fixed << std::setprecision(2) << mode_net_cfg.target_ttfb_ms
                     << "," << mode_net_cfg.target_bandwidth_mib_s << ","
                     << suite.arrow_ttfb_ms << "," << suite.arrow_bw_mib_s << ","
                     << qspec.name << ",\"" << qspec.projected_col_names << "\",\""
                     << qspec.predicate_desc << "\",\""
                     << FormatIntVector(first_out.logical.selected_rgs) << "\","
                     << first_out.logical.selected_rgs.size() << ","
                     << first_out.logical.logical_chunks << ","
                     << first_out.logical.logical_compressed_bytes << ","
                     << mode.mode_name << ","
                     << (mode.diagnostic_only ? "true" : "false") << ","
                     << "GetRecordBatchReader,per_query_fresh_cold,"
                     << (do_warmup ? "true" : "false") << ","
                     << (mode.pre_buffer ? "true" : "false") << "," << lazy_str << ","
                     << pf_str << "," << hole_lim << "," << range_lim << ","
                     << mode_net_cfg.max_concurrent_requests << ","
                     << mode.io_concurrency << ","
                     << (mode.use_threads ? cpu_threads : 1) << ","
                     << first_out.backend_metrics.footer_requests << ","
                     << first_out.backend_metrics.footer_bytes << ","
                     << first_out.backend_metrics.data_requests << ","
                     << first_out.backend_metrics.data_bytes << ","
                     << first_out.backend_metrics.total_requests << ","
                     << first_out.backend_metrics.total_bytes << "," << std::fixed
                     << std::setprecision(4) << data_amp << ","
                     << max_inflight_across_trials << "," << total_slot_waits << ","
                     << std::setprecision(2) << max_slot_wait_ms << ","
                     << total_host_overruns << "," << max_host_overrun_ms << ","
                     << total_wakeup_late << "," << max_overshoot_ms << "," << num_trials
                     << "," << min_ms << ","
                     << med_ms << "," << max_ms << ",N/A," << med_footer_ms << ","
                     << med_data_ms << ",\"" << FormatSamplesList(e2e_samples) << "\",\""
                     << first_out.digest.ToSummaryString(qspec.id) << "\"\n";

            std::cout << "[run] " << sample.sample_id << " | " << suite.label << " | "
                      << qspec.name << " | " << std::setw(28) << std::left
                      << mode.mode_name << std::right
                      << " | rgs=" << first_out.logical.selected_rgs.size() << "/"
                      << sample.num_row_groups
                      << " | GETs=" << first_out.backend_metrics.footer_requests << "+"
                      << first_out.backend_metrics.data_requests
                      << " | data_bytes=" << first_out.backend_metrics.data_bytes
                      << " (amp=" << std::fixed << std::setprecision(3) << data_amp
                      << "x) | median=" << std::setprecision(2) << med_ms << " ms"
                      << " (n=" << num_trials << ", peak=" << max_inflight_across_trials
                      << ")\n"
                      << std::flush;
          }
        }
      }
    }

    // Step 3: Interface & CPU Thread-Pool Diagnostic Sweep on Natural Q2 (sim_per_conn)
    std::cout << "\n[diag] Running consumption-interface & cpu_threads sweep on Natural Q2...\n";
    auto& diag_csv = diag_writer.stream();
    diag_csv << "consume_api,cpu_threads,mode_name,data_requests,data_bytes,"
                "max_observed_inflight,trials,median_ms,samples_ms\n";
    {
      const auto& nat_sample = samples.front();
      const auto& q2_spec = queries[1];
      auto diag_backend = std::make_shared<prc::SimulatedNetworkBackend>(per_conn_cfg);
      auto lazy_def = arrow::io::CacheOptions::LazyDefaults();
      auto eager_def = arrow::io::CacheOptions::Defaults();
      auto net_opts = arrow::io::CacheOptions::MakeFromNetworkMetrics(
          cal_per_conn.arrow_input_ttfb_ms, cal_per_conn.arrow_input_c1_bw_mib_s);

      struct DiagCase {
        ConsumeApi api;
        std::string api_label;
        int cpu_cap;
        BaselineModeSpec mode;
      };
      std::vector<DiagCase> diag_cases = {
          {ConsumeApi::kRecordBatchStream, "GetRecordBatchReader", 1,
           BaselineModeSpec{"prebuffer_off", true, false, true, 8,
                            ConsumeApi::kRecordBatchStream, lazy_def}},
          {ConsumeApi::kRecordBatchStream, "GetRecordBatchReader", 4,
           BaselineModeSpec{"prebuffer_off", true, false, true, 8,
                            ConsumeApi::kRecordBatchStream, lazy_def}},
          {ConsumeApi::kRecordBatchStream, "GetRecordBatchReader", 8,
           BaselineModeSpec{"prebuffer_off", true, false, true, 8,
                            ConsumeApi::kRecordBatchStream, lazy_def}},
          {ConsumeApi::kReadRowGroupsTable, "ReadRowGroups_Table", 4,
           BaselineModeSpec{"prebuffer_off", true, false, true, 8,
                            ConsumeApi::kReadRowGroupsTable, lazy_def}},
          {ConsumeApi::kReadRowGroupsTable, "ReadRowGroups_Table", 8,
           BaselineModeSpec{"prebuffer_off", true, false, true, 8,
                            ConsumeApi::kReadRowGroupsTable, lazy_def}},
          {ConsumeApi::kReadRowGroupsTable, "ReadRowGroups_Table", 4,
           BaselineModeSpec{"arrow_lazy_defaults", true, true, true, 8,
                            ConsumeApi::kReadRowGroupsTable, lazy_def}},
          {ConsumeApi::kReadRowGroupsTable, "ReadRowGroups_Table", 4,
           BaselineModeSpec{"arrow_eager_defaults_aligned", true, true, true, 8,
                            ConsumeApi::kReadRowGroupsTable, eager_def}},
          {ConsumeApi::kReadRowGroupsTable, "ReadRowGroups_Table", 4,
           BaselineModeSpec{"arrow_network_metrics", true, true, true, 8,
                            ConsumeApi::kReadRowGroupsTable, net_opts}},
      };

      for (const auto& dc : diag_cases) {
        auto st = arrow::internal::GetCpuThreadPool()->SetCapacity(dc.cpu_cap);
        if (!st.ok()) {
          throw std::runtime_error("SetCapacity failed in diag sweep: " + st.ToString());
        }
        std::vector<double> d_samples;
        int d_peak = 0;
        SingleRunOutcome d_first;
        for (int t = 0; t < 3; ++t) {
          auto out = ExecuteSingleQueryTrial(
              nat_sample, q2_spec, dc.mode, diag_backend, io_ctx_8, false);
          VerifyAgainstHardcodedGroundTruth(q2_spec.id, out.digest);
          if (t == 0) d_first = out;
          d_samples.push_back(out.e2e_ms);
          d_peak = std::max(d_peak, out.backend_metrics.max_observed_inflight);
        }
        const double d_med = ComputeMedian(d_samples);
        diag_csv << dc.api_label << "," << dc.cpu_cap << "," << dc.mode.mode_name << ","
                 << d_first.backend_metrics.data_requests << ","
                 << d_first.backend_metrics.data_bytes << "," << d_peak << ",3,"
                 << std::fixed << std::setprecision(2) << d_med << ",\""
                 << FormatSamplesList(d_samples) << "\"\n";
        std::cout << "[diag] api=" << dc.api_label << " cpu=" << dc.cpu_cap
                  << " mode=" << dc.mode.mode_name
                  << " | data_GETs=" << d_first.backend_metrics.data_requests
                  << " | peak_inflight=" << d_peak
                  << " | median=" << std::fixed << std::setprecision(2) << d_med << " ms\n"
                  << std::flush;
      }
      (void)arrow::internal::GetCpuThreadPool()->SetCapacity(cpu_threads);
    }

    std::vector<SafeStagedCsvWriter*> all_writers = {
        &cal_writer, &base_writer, &trials_writer, &trace_writer, &diag_writer};
    SafeStagedCsvWriter::CommitAllTransactional(all_writers);

    (void)io_pool_16->Shutdown(true);
    (void)io_pool_8->Shutdown(true);
    (void)io_pool_1->Shutdown(true);
    std::cout << "\n[ok] All M1 calibration, baseline, trace, and diagnostic outputs committed.\n";
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "[fatal] " << ex.what() << "\n";
    return 1;
  }
}
