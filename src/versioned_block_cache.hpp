#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "arrow/buffer.h"
#include "arrow/io/file.h"
#include "arrow/io/interfaces.h"
#include "arrow/result.h"
#include "arrow/status.h"
#include "simulated_file.hpp"

namespace prc {

// Computes standard Castagnoli CRC32C (runtime-checked SSE4.2 on x64, software fallback).
bool HasHardwareSse42() noexcept;
uint32_t ComputeCrc32c(const uint8_t* data, size_t length);
uint32_t ComputeCrc32cSoftware(const uint8_t* data, size_t length);

enum class EvictionPolicy {
  kLru,
  kS3Fifo,
};

std::string EvictionPolicyToString(EvictionPolicy policy);

// Four-tuple block cache key bound to an immutable object version.
struct BlockKey {
  std::string ns;
  std::string object_key;
  std::string immutable_version;
  int64_t block_offset = 0;

  bool operator==(const BlockKey& other) const = default;
};

struct BlockKeyHash {
  size_t operator()(const BlockKey& k) const noexcept;
};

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

class QueryStatsTracker {
 public:
  QueryStatsTracker() = default;

  void RecordGetSize() { get_size_calls_.fetch_add(1, std::memory_order_relaxed); }
  void RecordLogicalRead(int64_t nbytes) {
    logical_read_calls_.fetch_add(1, std::memory_order_relaxed);
    logical_read_bytes_.fetch_add(nbytes, std::memory_order_relaxed);
  }
  void AddBlockLookups(int64_t count) {
    block_lookups_.fetch_add(count, std::memory_order_relaxed);
  }
  void RecordResidentHit(int64_t served_bytes) {
    cache_resident_hits_.fetch_add(1, std::memory_order_relaxed);
    cache_resident_hit_bytes_.fetch_add(served_bytes, std::memory_order_relaxed);
  }
  void RecordInflightWait(int64_t served_bytes, double wait_ms);
  void RecordInflightWaitFailure(double wait_ms);
  void RecordClaimedMiss(int64_t block_bytes, int64_t served_bytes) {
    cache_misses_claimed_.fetch_add(1, std::memory_order_relaxed);
    cache_miss_claimed_block_bytes_.fetch_add(block_bytes, std::memory_order_relaxed);
    if (block_bytes > served_bytes) {
      block_align_extra_bytes_.fetch_add(block_bytes - served_bytes,
                                         std::memory_order_relaxed);
    }
  }
  void RecordBypassBlock() { bypass_blocks_.fetch_add(1, std::memory_order_relaxed); }
  void RecordCrcCorruptDetected() {
    crc_corrupt_detected_.fetch_add(1, std::memory_order_relaxed);
  }
  void RecordCrcRepairedBlock() {
    crc_repaired_blocks_.fetch_add(1, std::memory_order_relaxed);
  }
  void AddCoalescedHoleBytes(int64_t hole_bytes) {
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

// Immutable handle to one specific object version (pins version + size + backing data).
class OriginVersionHandle {
 public:
  virtual ~OriginVersionHandle() = default;

  virtual const std::string& ns() const = 0;
  virtual const std::string& object_key() const = 0;
  virtual const std::string& immutable_version() const = 0;
  virtual int64_t file_size() const = 0;

  virtual arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      bool is_footer_phase,
      QueryStatsTracker* query_stats) = 0;
};

// In-memory versioned object for deterministic fault-injection unit tests.
class MemoryOriginHandle : public OriginVersionHandle {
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
class SimulatedFileOriginHandle : public OriginVersionHandle {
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

struct BlockCacheConfig {
  int64_t block_size = 1024 * 1024;
  int64_t max_bytes = 16 * 1024 * 1024;
  EvictionPolicy policy = EvictionPolicy::kS3Fifo;

  // Missing-block hole coalescing switch (runs after singleflight claim).
  // When false, only adjacent claimed missing blocks (gap == 0) are fetched together.
  // When true, clean resident gap blocks may be bridged within hole/range/overread budgets.
  bool coalesce_missing_blocks = false;
  int64_t max_coalesce_hole_bytes = 1024 * 1024;
  int64_t max_coalesce_range_bytes = 16 * 1024 * 1024;
  double max_coalesce_overread_ratio = 0.50;
};

struct CacheStatsSnapshot {
  int64_t block_size = 0;
  int64_t max_bytes = 0;
  int64_t small_target_bytes = 0;
  int64_t main_target_bytes = 0;
  size_t max_ghost_entries = 0;
  int64_t used_bytes = 0;
  int64_t pinned_bytes = 0;
  int64_t small_bytes = 0;
  int64_t main_bytes = 0;
  size_t resident_blocks = 0;
  size_t small_blocks = 0;
  size_t main_blocks = 0;
  size_t ghost_entries = 0;
  size_t inflight_entries = 0;
  size_t expected_crc_entries = 0;
  int64_t evictions = 0;
  int64_t promotions_to_main = 0;
  int64_t crc_corrupt_evictions = 0;
  int64_t bypass_count = 0;
};

// Cross-query, version-bound block cache with singleflight, CRC32C self-heal, LRU & S3-FIFO.
class VersionedBlockCache {
 public:
  explicit VersionedBlockCache(BlockCacheConfig config);

  const BlockCacheConfig& config() const { return config_; }

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadRange(
      const std::shared_ptr<OriginVersionHandle>& origin,
      int64_t position,
      int64_t nbytes,
      bool allow_short_read,
      bool is_footer_phase,
      QueryStatsTracker* query_stats);

  // Safe test fault injection: swaps in a copied Buffer with one byte XORed while keeping stored CRC32C.
  bool CorruptBlockForTesting(const BlockKey& key,
                              int64_t byte_offset_in_block,
                              uint8_t xor_mask = 0xFFU);

  // Test-only hooks for deterministic singleflight waiter synchronization & exception cleanup.
  size_t ActiveInflightWaitersForTesting() const {
    return active_inflight_waiters_.load(std::memory_order_acquire);
  }
  void SetBeforePublishHookForTesting(std::function<void(size_t claim_idx)> hook);
  void SetAfterSpanPinHookForTesting(std::function<void()> hook);

  bool ContainsBlock(const BlockKey& key) const;
  bool DebugInspectBlockForTesting(const BlockKey& key,
                                   bool* in_small,
                                   bool* in_main,
                                   bool* in_ghost,
                                   int* freq) const;
  std::vector<BlockKey> DebugQueueOrderForTesting(const std::string& which) const;
  size_t CountResidentBlocksForObject(const std::string& ns,
                                      const std::string& object_key,
                                      const std::string& immutable_version) const;
  CacheStatsSnapshot SnapshotStats() const;

 private:
  struct CacheEntry {
    BlockKey key;
    std::shared_ptr<arrow::Buffer> data;  // Owned independent buffer; immutable once published.
    int64_t size_bytes = 0;               // Immutable once published.
    uint32_t crc32c = 0;                  // Immutable once published.

    int freq = 0;
    int pin_count = 0;
    bool in_small = false;
    std::list<BlockKey>::iterator queue_it;
  };

  struct CacheSlot {
    std::shared_ptr<CacheEntry> entry;  // Non-null when resident; null when in_ghost == true.
    std::list<BlockKey>::iterator ghost_it;
    bool in_ghost = false;
  };

  using MapType = std::unordered_map<BlockKey, CacheSlot, BlockKeyHash>;

  struct InflightEntry {
    BlockKey key;
    int64_t expected_size = 0;
    std::mutex mtx;
    std::condition_variable cv;
    bool done = false;
    bool aborted = false;
    arrow::Status status = arrow::Status::OK();
    std::shared_ptr<arrow::Buffer> buffer;
  };

  struct ClaimSlot {
    int64_t block_idx = 0;
    int64_t block_offset = 0;
    int64_t expected_size = 0;
    bool has_foreign_inflight_before = false;
    std::shared_ptr<InflightEntry> inf;
  };

  void RecordExpectedCrcLocked(const BlockKey& key, uint32_t expected_crc);
  bool LookupExpectedCrcLocked(const BlockKey& key, uint32_t* out_crc) const;

  void InsertBlockLocked(const BlockKey& key,
                         std::shared_ptr<arrow::Buffer> block_buf,
                         uint32_t crc,
                         QueryStatsTracker* query_stats);
  void EvictUntilFitLocked(int64_t need_bytes, int64_t incoming_small_bytes) noexcept;
  bool EvictSOneLocked() noexcept;
  bool EvictMOneLocked() noexcept;
  void RemoveEntryLocked(std::shared_ptr<CacheEntry> entry) noexcept;
  void EraseGhostSlotLocked(MapType::iterator it) noexcept;
  void DemoteSmallToGhostLocked(std::list<BlockKey>::iterator head_it,
                                MapType::iterator map_it) noexcept;

  void ReleaseEntriesPinLocked(std::vector<std::shared_ptr<CacheEntry>>* entries) noexcept;

  arrow::Status CompleteInflightAndInsert(const std::shared_ptr<InflightEntry>& inf,
                                          std::shared_ptr<arrow::Buffer> block_buf,
                                          uint32_t crc,
                                          QueryStatsTracker* query_stats);
  void AbortSingleInflightNoAlloc(InflightEntry* inf) noexcept;
  void AbortClaimRangeNoAlloc(const ClaimSlot* slots, size_t begin, size_t end) noexcept;
  void FailSingleInflightWithStatus(InflightEntry* inf, const arrow::Status& err);
  void FailClaimRangeWithStatus(const ClaimSlot* slots,
                                size_t begin,
                                size_t end,
                                const arrow::Status& err);

  arrow::Result<std::shared_ptr<arrow::Buffer>> RepairCorruptedBlock(
      const std::shared_ptr<CacheEntry>& bad_entry,
      int64_t served_len,
      const std::shared_ptr<OriginVersionHandle>& origin,
      bool is_footer_phase,
      QueryStatsTracker* query_stats);

  BlockCacheConfig config_;
  int64_t small_target_bytes_ = 0;
  int64_t main_target_bytes_ = 0;
  size_t max_ghost_entries_ = 0;

  mutable std::mutex mutex_;
  size_t resident_blocks_ = 0;
  int64_t used_bytes_ = 0;
  int64_t pinned_bytes_ = 0;
  int64_t small_bytes_ = 0;
  int64_t main_bytes_ = 0;

  MapType map_;
  std::list<BlockKey> lru_list_;    // front = MRU, back = LRU
  std::list<BlockKey> small_fifo_;  // front = oldest, back = newest
  std::list<BlockKey> main_fifo_;   // front = oldest, back = newest
  std::list<BlockKey> ghost_fifo_;  // front = oldest, back = newest (slots kept in map_ with entry=null)

  std::unordered_map<BlockKey, std::shared_ptr<InflightEntry>, BlockKeyHash> inflight_map_;

  // Retains first-seen immutable CRC32C per block key for the lifetime of this cache instance
  // (skipped only when max_bytes <= 0 or block_buf->size() > max_bytes; still recorded if bypassed due to pins).
  std::unordered_map<BlockKey, uint32_t, BlockKeyHash> expected_crc_map_;

  std::atomic<size_t> active_inflight_waiters_{0};
  mutable std::mutex test_hook_mutex_;
  std::function<void(size_t)> before_publish_hook_;
  std::function<void()> after_span_pin_hook_;

  int64_t evictions_ = 0;
  int64_t promotions_to_main_ = 0;
  int64_t crc_corrupt_evictions_ = 0;
  int64_t bypass_count_ = 0;
};

// RandomAccessFile backed by VersionedBlockCache and pinned to one OriginVersionHandle.
class CachedRandomAccessFile : public arrow::io::RandomAccessFile {
 public:
  CachedRandomAccessFile(std::shared_ptr<OriginVersionHandle> origin,
                         std::shared_ptr<VersionedBlockCache> cache,
                         std::shared_ptr<QueryStatsTracker> query_stats,
                         arrow::io::IOContext io_context);

  ~CachedRandomAccessFile() override = default;

  const std::string& immutable_version() const { return origin_->immutable_version(); }
  void EnterDataPhase() { is_footer_phase_.store(false, std::memory_order_release); }

  const arrow::io::IOContext& io_context() const override { return io_context_; }
  arrow::Status Close() override;
  bool closed() const override;
  arrow::Result<int64_t> Tell() const override;
  arrow::Status Seek(int64_t position) override;
  arrow::Result<int64_t> GetSize() override;

  arrow::Result<int64_t> Read(int64_t nbytes, void* out) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override;

  arrow::Result<int64_t> ReadAt(int64_t position,
                                int64_t nbytes,
                                bool allow_short_read,
                                void* out) override;
  arrow::Result<int64_t> ReadAt(int64_t position, int64_t nbytes, void* out) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position,
                                                       int64_t nbytes,
                                                       bool allow_short_read) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position,
                                                       int64_t nbytes) override;

 private:
  std::shared_ptr<OriginVersionHandle> origin_;
  std::shared_ptr<VersionedBlockCache> cache_;
  std::shared_ptr<QueryStatsTracker> query_stats_;
  arrow::io::IOContext io_context_;

  mutable std::mutex stream_mutex_;
  int64_t stream_pos_ = 0;
  std::atomic<bool> is_closed_{false};
  std::atomic<bool> is_footer_phase_{true};
};

// No-cache baseline file bound to the exact same OriginVersionHandle and QueryStatsTracker.
class DirectVersionedRandomAccessFile : public arrow::io::RandomAccessFile {
 public:
  DirectVersionedRandomAccessFile(std::shared_ptr<OriginVersionHandle> origin,
                                  std::shared_ptr<QueryStatsTracker> query_stats,
                                  arrow::io::IOContext io_context);

  ~DirectVersionedRandomAccessFile() override = default;

  const std::string& immutable_version() const { return origin_->immutable_version(); }
  void EnterDataPhase() { is_footer_phase_.store(false, std::memory_order_release); }

  const arrow::io::IOContext& io_context() const override { return io_context_; }
  arrow::Status Close() override;
  bool closed() const override;
  arrow::Result<int64_t> Tell() const override;
  arrow::Status Seek(int64_t position) override;
  arrow::Result<int64_t> GetSize() override;

  arrow::Result<int64_t> Read(int64_t nbytes, void* out) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override;

  arrow::Result<int64_t> ReadAt(int64_t position,
                                int64_t nbytes,
                                bool allow_short_read,
                                void* out) override;
  arrow::Result<int64_t> ReadAt(int64_t position, int64_t nbytes, void* out) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position,
                                                       int64_t nbytes,
                                                       bool allow_short_read) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t position,
                                                       int64_t nbytes) override;

 private:
  std::shared_ptr<OriginVersionHandle> origin_;
  std::shared_ptr<QueryStatsTracker> query_stats_;
  arrow::io::IOContext io_context_;

  mutable std::mutex stream_mutex_;
  int64_t stream_pos_ = 0;
  std::atomic<bool> is_closed_{false};
  std::atomic<bool> is_footer_phase_{true};
};

}  // namespace prc
