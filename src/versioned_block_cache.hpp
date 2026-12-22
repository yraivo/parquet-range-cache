#pragma once

#include "parquet_range_cache/block_cache.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/io/file.h"
#include "block_cache_internal.hpp"
#include "simulated_file.hpp"

namespace prc {

// Structured keys for VersionedObjectStore (collision-free regardless of delimiters in names).
struct ObjectIdKey {
  std::string ns;
  std::string object_key;

  bool operator==(const ObjectIdKey& other) const = default;
};

struct ObjectIdKeyHash {
  size_t operator()(const ObjectIdKey& k) const noexcept;
};

struct ObjectVersionKey {
  std::string ns;
  std::string object_key;
  std::string immutable_version;

  bool operator==(const ObjectVersionKey& other) const = default;
};

struct ObjectVersionKeyHash {
  size_t operator()(const ObjectVersionKey& k) const noexcept;
};

// Per-query counters safe for concurrent Arrow I/O threads without backend ResetMetrics().
struct QueryStatsSnapshot {
  int64_t logical_read_calls = 0;
  int64_t logical_read_bytes = 0;
  int64_t get_size_calls = 0;

  int64_t block_lookups = 0;
  int64_t cache_resident_hits = 0;
  int64_t cache_resident_hit_bytes = 0;
  int64_t inflight_wait_hits = 0;
  int64_t inflight_wait_failures = 0;
  int64_t inflight_wait_bytes = 0;
  double inflight_wait_ms = 0.0;
  int64_t cache_misses_claimed = 0;
  int64_t cache_miss_claimed_block_bytes = 0;
  int64_t bypass_blocks = 0;

  int64_t crc_corrupt_detected = 0;
  int64_t crc_repaired_blocks = 0;

  int64_t coalesced_hole_bytes = 0;
  int64_t block_align_extra_bytes = 0;

  int64_t remote_total_gets = 0;
  int64_t remote_total_bytes = 0;
  int64_t remote_failed_gets = 0;
  int64_t remote_footer_gets = 0;
  int64_t remote_footer_bytes = 0;
  int64_t remote_data_gets = 0;
  int64_t remote_data_bytes = 0;

  int64_t remote_slot_waits = 0;
  double max_remote_slot_wait_ms = 0.0;
  int64_t host_read_overrun_count = 0;
  double max_host_read_overrun_ms = 0.0;
  int64_t wakeup_late_count = 0;
  double max_wakeup_overshoot_ms = 0.0;
  int max_observed_backend_inflight = 0;
};

class QueryStatsTracker final : public detail::ReadObserver {
 public:
  QueryStatsTracker() = default;

  void RecordGetSize() override { get_size_calls_.fetch_add(1, std::memory_order_relaxed); }
  void RecordLogicalRead(int64_t nbytes) override {
    logical_read_calls_.fetch_add(1, std::memory_order_relaxed);
    logical_read_bytes_.fetch_add(nbytes, std::memory_order_relaxed);
  }
  void AddBlockLookups(int64_t count) override {
    block_lookups_.fetch_add(count, std::memory_order_relaxed);
  }
  void RecordResidentHit(int64_t served_bytes) override {
    cache_resident_hits_.fetch_add(1, std::memory_order_relaxed);
    cache_resident_hit_bytes_.fetch_add(served_bytes, std::memory_order_relaxed);
  }
  void RecordInflightWait(int64_t served_bytes, double wait_ms) override;
  void RecordInflightWaitFailure(double wait_ms) override;
  void RecordClaimedMiss(int64_t block_bytes, int64_t served_bytes) override {
    cache_misses_claimed_.fetch_add(1, std::memory_order_relaxed);
    cache_miss_claimed_block_bytes_.fetch_add(block_bytes, std::memory_order_relaxed);
    if (block_bytes > served_bytes) {
      block_align_extra_bytes_.fetch_add(block_bytes - served_bytes,
                                         std::memory_order_relaxed);
    }
  }
  void RecordBypassBlock() override { bypass_blocks_.fetch_add(1, std::memory_order_relaxed); }
  void RecordCrcCorruptDetected() override {
    crc_corrupt_detected_.fetch_add(1, std::memory_order_relaxed);
  }
  void RecordCrcRepairedBlock() override {
    crc_repaired_blocks_.fetch_add(1, std::memory_order_relaxed);
  }
  void AddCoalescedHoleBytes(int64_t hole_bytes) override {
    coalesced_hole_bytes_.fetch_add(hole_bytes, std::memory_order_relaxed);
  }
  void RecordRemoteFailedGet() {
    remote_failed_gets_.fetch_add(1, std::memory_order_relaxed);
  }
  void RecordRemoteObservation(const RemoteReadObservation& obs);

  QueryStatsSnapshot Snapshot() const;

 private:
  static void UpdateMaxUs(std::atomic<int64_t>& target_us, double val_ms);

  std::atomic<int64_t> logical_read_calls_{0};
  std::atomic<int64_t> logical_read_bytes_{0};
  std::atomic<int64_t> get_size_calls_{0};

  std::atomic<int64_t> block_lookups_{0};
  std::atomic<int64_t> cache_resident_hits_{0};
  std::atomic<int64_t> cache_resident_hit_bytes_{0};
  std::atomic<int64_t> inflight_wait_hits_{0};
  std::atomic<int64_t> inflight_wait_failures_{0};
  std::atomic<int64_t> inflight_wait_bytes_{0};
  std::atomic<int64_t> inflight_wait_us_{0};
  std::atomic<int64_t> cache_misses_claimed_{0};
  std::atomic<int64_t> cache_miss_claimed_block_bytes_{0};
  std::atomic<int64_t> bypass_blocks_{0};

  std::atomic<int64_t> crc_corrupt_detected_{0};
  std::atomic<int64_t> crc_repaired_blocks_{0};

  std::atomic<int64_t> coalesced_hole_bytes_{0};
  std::atomic<int64_t> block_align_extra_bytes_{0};

  std::atomic<int64_t> remote_total_gets_{0};
  std::atomic<int64_t> remote_total_bytes_{0};
  std::atomic<int64_t> remote_failed_gets_{0};
  std::atomic<int64_t> remote_footer_gets_{0};
  std::atomic<int64_t> remote_footer_bytes_{0};
  std::atomic<int64_t> remote_data_gets_{0};
  std::atomic<int64_t> remote_data_bytes_{0};

  std::atomic<int64_t> remote_slot_waits_{0};
  std::atomic<int64_t> max_remote_slot_wait_us_{0};
  std::atomic<int64_t> host_read_overrun_count_{0};
  std::atomic<int64_t> max_host_read_overrun_us_{0};
  std::atomic<int64_t> wakeup_late_count_{0};
  std::atomic<int64_t> max_wakeup_overshoot_us_{0};
  std::atomic<int> max_observed_backend_inflight_{0};
};

// Internal base for benchmark/test origin handles that record phase & per-query telemetry.
class InstrumentedOriginHandle : public detail::ContextOriginHandle {
 public:
  using detail::ContextOriginHandle::ReadAt;
  using detail::ContextOriginHandle::ReadAtInto;

  virtual arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      bool is_footer_phase,
      QueryStatsTracker* query_stats) = 0;

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset, int64_t length, bool allow_short_read) override {
    return ReadAt(offset, length, allow_short_read, /*is_footer_phase=*/false, nullptr);
  }

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAtWithContext(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      const detail::ReadContext& ctx) override {
    return ReadAt(offset, length, allow_short_read, ctx.is_footer_phase,
                  static_cast<QueryStatsTracker*>(ctx.observer));
  }

  arrow::Result<int64_t> ReadAtInto(
      int64_t offset, int64_t length, bool allow_short_read, void* out,
      bool is_footer_phase, QueryStatsTracker* query_stats);

  arrow::Result<int64_t> ReadAtInto(
      int64_t offset, int64_t length, bool allow_short_read, void* out) override {
    return ReadAtInto(
        offset, length, allow_short_read, out, /*is_footer_phase=*/false, nullptr);
  }

  arrow::Result<int64_t> ReadAtIntoWithContext(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      void* out,
      const detail::ReadContext& ctx) override {
    return ReadAtInto(offset, length, allow_short_read, out, ctx.is_footer_phase,
                      static_cast<QueryStatsTracker*>(ctx.observer));
  }
};

// In-memory versioned object for deterministic fault-injection unit tests.
class MemoryOriginHandle : public InstrumentedOriginHandle {
 public:
  using ReadHook = std::function<arrow::Result<std::shared_ptr<arrow::Buffer>>(
      int64_t offset, int64_t length)>;

  MemoryOriginHandle(std::string ns,
                     std::string object_key,
                     std::string immutable_version,
                     std::shared_ptr<arrow::Buffer> payload);

  const std::string& ns() const override { return ns_; }
  const std::string& object_key() const override { return object_key_; }
  const std::string& immutable_version() const override { return immutable_version_; }
  int64_t file_size() const override { return payload_->size(); }

  void SetReadHook(ReadHook hook);
  void ClearReadHook();
  void SetMissingGenerationError(bool missing) {
    missing_generation_.store(missing, std::memory_order_release);
  }

  int64_t total_reads() const { return total_reads_.load(std::memory_order_acquire); }
  int64_t failed_reads() const { return failed_reads_.load(std::memory_order_acquire); }
  int64_t total_bytes_read() const {
    return total_bytes_read_.load(std::memory_order_acquire);
  }
  std::vector<std::pair<int64_t, int64_t>> SnapshotReadLog() const;
  void ResetCountersForTesting();

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      bool is_footer_phase,
      QueryStatsTracker* query_stats) override;

 private:
  std::string ns_;
  std::string object_key_;
  std::string immutable_version_;
  std::shared_ptr<arrow::Buffer> payload_;

  mutable std::mutex hook_mutex_;
  ReadHook read_hook_;
  std::atomic<bool> missing_generation_{false};

  std::atomic<int64_t> total_reads_{0};
  std::atomic<int64_t> failed_reads_{0};
  std::atomic<int64_t> total_bytes_read_{0};
  mutable std::mutex log_mutex_;
  std::vector<std::pair<int64_t, int64_t>> read_log_;
};

// File-backed immutable versioned object routed through SimulatedNetworkBackend.
// Contract: local_path must refer to an immutable snapshot file whose bytes and size do not mutate.
class SimulatedFileOriginHandle : public InstrumentedOriginHandle {
 public:
  static arrow::Result<std::shared_ptr<SimulatedFileOriginHandle>> Open(
      std::string ns,
      std::string object_key,
      std::string immutable_version,
      const std::string& local_path,
      std::shared_ptr<SimulatedNetworkBackend> backend,
      arrow::MemoryPool* pool = arrow::default_memory_pool());

  const std::string& ns() const override { return ns_; }
  const std::string& object_key() const override { return object_key_; }
  const std::string& immutable_version() const override { return immutable_version_; }
  int64_t file_size() const override { return file_size_; }

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      bool is_footer_phase,
      QueryStatsTracker* query_stats) override;

 private:
  SimulatedFileOriginHandle(std::string ns,
                            std::string object_key,
                            std::string immutable_version,
                            std::shared_ptr<arrow::io::ReadableFile> base_file,
                            int64_t file_size,
                            std::shared_ptr<SimulatedNetworkBackend> backend);

  std::string ns_;
  std::string object_key_;
  std::string immutable_version_;
  std::shared_ptr<arrow::io::ReadableFile> base_file_;
  int64_t file_size_ = 0;
  std::shared_ptr<SimulatedNetworkBackend> backend_;
};

// Object directory mapping (ns, key) to its latest published immutable version handle.
// Rejects rebinding an existing (ns, key, immutable_version) to a different handle.
class VersionedObjectStore {
 public:
  arrow::Status PublishVersion(std::shared_ptr<OriginVersionHandle> handle);

  arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenCurrent(
      const std::string& ns, const std::string& object_key) const;

  arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenVersion(
      const std::string& ns,
      const std::string& object_key,
      const std::string& immutable_version) const;

 private:
  mutable std::mutex mutex_;
  std::unordered_map<ObjectIdKey, std::shared_ptr<OriginVersionHandle>, ObjectIdKeyHash>
      active_by_name_;
  std::unordered_map<ObjectVersionKey,
                     std::shared_ptr<OriginVersionHandle>,
                     ObjectVersionKeyHash>
      by_version_;
};

class BlockCacheTestAccess {
 public:
  static std::shared_ptr<CachedRandomAccessFile> MakeInstrumentedCachedFile(
      std::shared_ptr<OriginVersionHandle> origin,
      std::shared_ptr<VersionedBlockCache> cache,
      std::shared_ptr<QueryStatsTracker> query_stats = nullptr,
      arrow::io::IOContext io_context = arrow::io::default_io_context());
  static std::shared_ptr<DirectVersionedRandomAccessFile> MakeInstrumentedDirectFile(
      std::shared_ptr<OriginVersionHandle> origin,
      std::shared_ptr<QueryStatsTracker> query_stats = nullptr,
      arrow::io::IOContext io_context = arrow::io::default_io_context());
  static void EnterDataPhase(CachedRandomAccessFile& file);
  static void EnterDataPhase(DirectVersionedRandomAccessFile& file);
  static arrow::Result<std::shared_ptr<arrow::Buffer>> ReadRangeWithStats(
      VersionedBlockCache& cache,
      const std::shared_ptr<OriginVersionHandle>& origin,
      int64_t position,
      int64_t nbytes,
      bool allow_short_read,
      bool is_footer_phase,
      QueryStatsTracker* query_stats,
      arrow::MemoryPool* pool = arrow::default_memory_pool());

  static bool CorruptBlockForTesting(VersionedBlockCache& cache, const BlockKey& key,
                                     int64_t byte_offset_in_block, uint8_t xor_mask = 0xFFU);
  static size_t ActiveInflightWaitersForTesting(const VersionedBlockCache& cache);
  static void SetBeforePublishHookForTesting(VersionedBlockCache& cache,
                                             std::function<void(size_t)> hook);
  static void SetAfterSpanPinHookForTesting(VersionedBlockCache& cache,
                                           std::function<void()> hook);
  static bool DebugInspectBlockForTesting(const VersionedBlockCache& cache,
                                          const BlockKey& key, bool* in_small, bool* in_main,
                                          bool* in_ghost, int* freq);
  static std::vector<BlockKey> DebugQueueOrderForTesting(const VersionedBlockCache& cache,
                                                         const std::string& which);
  static bool HasExpectedCrc(const VersionedBlockCache& cache, const BlockKey& key);
};

}  // namespace prc
