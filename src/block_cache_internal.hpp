#pragma once

#include "parquet_range_cache/block_cache.hpp"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace prc {

namespace detail {

class ReadObserver {
 public:
  virtual ~ReadObserver() = default;
  virtual void RecordGetSize() = 0;
  virtual void RecordLogicalRead(int64_t nbytes) = 0;
  virtual void AddBlockLookups(int64_t count) = 0;
  virtual void RecordResidentHit(int64_t served_bytes) = 0;
  virtual void RecordInflightWait(int64_t served_bytes, double wait_ms) = 0;
  virtual void RecordInflightWaitFailure(double wait_ms) = 0;
  virtual void RecordClaimedMiss(int64_t block_bytes, int64_t served_bytes) = 0;
  virtual void RecordBypassBlock() = 0;
  virtual void RecordCrcCorruptDetected() = 0;
  virtual void RecordCrcRepairedBlock() = 0;
  virtual void AddCoalescedHoleBytes(int64_t hole_bytes) = 0;
};

struct ReadContext {
  bool is_footer_phase = false;
  ReadObserver* observer = nullptr;
};

struct FileReadState {
  std::shared_ptr<ReadObserver> observer;
  std::atomic<bool> is_footer_phase{true};
};

class ContextOriginHandle : public OriginVersionHandle {
 public:
  using OriginVersionHandle::ReadAt;
  using OriginVersionHandle::ReadAtInto;

  virtual arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAtWithContext(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      const ReadContext& ctx) = 0;

  virtual arrow::Result<int64_t> ReadAtIntoWithContext(
      int64_t offset,
      int64_t length,
      bool allow_short_read,
      void* out,
      const ReadContext& ctx) = 0;
};

std::shared_ptr<arrow::Buffer> FreezeBlockBuffer(std::shared_ptr<arrow::Buffer> owned);

arrow::Result<int64_t> ValidateOriginReadWindow(int64_t offset,
                                                int64_t length,
                                                int64_t fsize,
                                                bool allow_short_read);

arrow::Status ValidateOriginReturnedLength(int64_t got,
                                           int64_t requested,
                                           int64_t max_expected,
                                           bool allow_short_read);

arrow::Status ValidateOriginReturnedBuffer(const std::shared_ptr<arrow::Buffer>& buffer,
                                           int64_t requested,
                                           int64_t max_expected,
                                           bool allow_short_read);

}  // namespace detail

#if defined(PRC_INTERNAL_CACHE_IMPL)

struct VersionedBlockCache::Impl {
  struct CacheEntry {
    BlockKey key;
    std::shared_ptr<arrow::Buffer> data;  // Owned immutable buffer once published.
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
    // When the history is full of pending repairs, keep this slot charged to
    // the resident budget and disallow hits or eviction until repair succeeds.
    std::optional<uint32_t> repair_crc;
  };

  using MapType = std::unordered_map<BlockKey, CacheSlot, BlockKeyHash>;

  struct InflightEntry {
    BlockKey key;
    int64_t expected_size = 0;
    std::optional<uint32_t> expected_crc;  // Guarded by the cache mutex.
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

  struct ExpectedCrc {
    uint32_t value = 0;
    std::list<BlockKey>::iterator order;
    bool awaiting_clean_repair = false;
  };
  using ExpectedCrcMap = std::unordered_map<BlockKey, ExpectedCrc, BlockKeyHash>;

  explicit Impl(BlockCacheConfig config);

  const BlockCacheConfig& config() const noexcept { return config_; }

  arrow::Result<int64_t> ReadRangeImpl(
      const std::shared_ptr<OriginVersionHandle>& origin,
      int64_t position,
      int64_t nbytes,
      bool allow_short_read,
      const detail::ReadContext* read_context,
      uint8_t* out,
      std::shared_ptr<arrow::Buffer>* result,
      arrow::MemoryPool* pool);

  bool ContainsBlock(const BlockKey& key) const;
  size_t CountResidentBlocksForObject(const std::string& ns,
                                      const std::string& object_key,
                                      const std::string& immutable_version) const;
  CacheStatsSnapshot SnapshotStats() const;

  std::optional<uint32_t> LookupExpectedCrcLocked(const BlockKey& key);
  bool AdmitExpectedCrcLocked(ExpectedCrcMap::node_type node,
                              std::list<BlockKey>& staged_order,
                              bool prioritize_repair);

  void InsertBlockLocked(const BlockKey& key,
                         std::shared_ptr<arrow::Buffer> block_buf,
                         uint32_t crc,
                         const detail::ReadContext* read_context);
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
                                          const detail::ReadContext* read_context);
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
      const detail::ReadContext* read_context);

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

  size_t max_expected_crc_entries_ = 0;
  size_t expected_crc_evictions_ = 0;
  std::list<BlockKey> expected_crc_order_;  // Oldest first.
  ExpectedCrcMap expected_crc_map_;

#if defined(PRC_ENABLE_TEST_HOOKS)
  std::atomic<size_t> active_inflight_waiters_{0};
  std::atomic<bool> has_test_hooks_{false};
  mutable std::mutex test_hook_mutex_;
  std::function<void(size_t)> before_publish_hook_;
  std::function<void()> after_span_pin_hook_;
#endif

  int64_t evictions_ = 0;
  int64_t promotions_to_main_ = 0;
  int64_t crc_corrupt_evictions_ = 0;
  int64_t bypass_count_ = 0;
};

namespace detail {

struct ImplAccess {
  static VersionedBlockCache::Impl& ImplOf(VersionedBlockCache& cache) noexcept {
    return *cache.impl_;
  }
  static const VersionedBlockCache::Impl& ImplOf(const VersionedBlockCache& cache) noexcept {
    return *cache.impl_;
  }
  static std::shared_ptr<FileReadState>& ReadStateOf(CachedRandomAccessFile& file) noexcept {
    return file.read_state_;
  }
  static std::shared_ptr<FileReadState>& ReadStateOf(
      DirectVersionedRandomAccessFile& file) noexcept {
    return file.read_state_;
  }
};

}  // namespace detail

#endif  // defined(PRC_INTERNAL_CACHE_IMPL)

}  // namespace prc
