#define PRC_INTERNAL_CACHE_IMPL 1
#include "block_cache_internal.hpp"

#if defined(_M_X64) || defined(__x86_64__)
#include <nmmintrin.h>
#if defined(_MSC_VER)
#include <intrin.h>
#endif
#endif

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>

namespace prc {

namespace {

using SteadyClock = std::chrono::steady_clock;

uint64_t SplitMix64(uint64_t x) noexcept {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

const std::array<uint32_t, 256>& GetCrc32cTable() {
  static const std::array<uint32_t, 256> kTable = []() {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t crc = i;
      for (int bit = 0; bit < 8; ++bit) {
        crc = (crc & 1U) ? ((crc >> 1) ^ 0x82F63B78U) : (crc >> 1);
      }
      t[i] = crc;
    }
    return t;
  }();
  return kTable;
}

bool DetectCpuSse42() noexcept {
#if defined(_M_X64) && defined(_MSC_VER)
  int cpu_info[4] = {0, 0, 0, 0};
  __cpuid(cpu_info, 1);
  return (cpu_info[2] & (1 << 20)) != 0;
#elif defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  return __builtin_cpu_supports("sse4.2") != 0;
#else
  return false;
#endif
}

class ImmutableBlockBuffer final : public arrow::Buffer {
 public:
  explicit ImmutableBlockBuffer(std::shared_ptr<arrow::Buffer> owned)
      : arrow::Buffer(owned->data(), owned->size(), owned->memory_manager(),
                      /*parent=*/nullptr),
        owned_(std::move(owned)) {}

 private:
  std::shared_ptr<arrow::Buffer> owned_;
};

inline detail::ReadObserver* ObserverOf(const detail::ReadContext* ctx) noexcept {
  return ctx != nullptr ? ctx->observer : nullptr;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> InvokeOriginReadAt(
    OriginVersionHandle& origin,
    int64_t offset,
    int64_t length,
    bool allow_short_read,
    const detail::ReadContext* ctx) {
  if (ctx != nullptr) {
    if (auto* inst = dynamic_cast<detail::ContextOriginHandle*>(&origin)) {
      return inst->ReadAtWithContext(offset, length, allow_short_read, *ctx);
    }
  }
  return origin.ReadAt(offset, length, allow_short_read);
}

arrow::Result<int64_t> InvokeOriginReadAtInto(
    OriginVersionHandle& origin,
    int64_t offset,
    int64_t length,
    bool allow_short_read,
    void* out,
    const detail::ReadContext* ctx) {
  if (ctx != nullptr) {
    if (auto* inst = dynamic_cast<detail::ContextOriginHandle*>(&origin)) {
      return inst->ReadAtIntoWithContext(offset, length, allow_short_read, out, *ctx);
    }
  }
  return origin.ReadAtInto(offset, length, allow_short_read, out);
}

void CopyBlockOverlapToCaller(const arrow::Buffer& block_buf,
                              int64_t block_offset,
                              int64_t req_pos,
                              int64_t req_len,
                              uint8_t* caller_out) {
  const int64_t block_end = block_offset + block_buf.size();
  const int64_t copy_left = std::max(req_pos, block_offset);
  const int64_t copy_right = std::min(req_pos + req_len, block_end);
  if (copy_right > copy_left) {
    std::memcpy(caller_out + (copy_left - req_pos),
                block_buf.data() + (copy_left - block_offset),
                static_cast<size_t>(copy_right - copy_left));
  }
}

}  // namespace

namespace detail {

std::shared_ptr<arrow::Buffer> FreezeBlockBuffer(std::shared_ptr<arrow::Buffer> owned) {
  return std::make_shared<ImmutableBlockBuffer>(std::move(owned));
}

arrow::Result<int64_t> ValidateOriginReadWindow(int64_t offset,
                                                int64_t length,
                                                int64_t fsize,
                                                bool allow_short_read) {
  if (offset < 0 || length < 0) {
    return arrow::Status::Invalid("Negative offset or length in origin ReadAt");
  }
  if (fsize < 0) {
    return arrow::Status::Invalid("OriginVersionHandle reported negative file_size");
  }
  const int64_t avail = fsize - std::min(offset, fsize);
  if (!allow_short_read && length > avail) {
    return arrow::Status::IOError("Short read past EOF with allow_short_read=false");
  }
  return std::min(length, avail);
}

arrow::Status ValidateOriginReturnedLength(int64_t got, int64_t requested,
                                           int64_t max_expected, bool allow_short_read) {
  if (got < 0 || got > max_expected) {
    return arrow::Status::IOError("Origin read returned an out-of-bounds byte count");
  }
  if (!allow_short_read && got != requested) {
    return arrow::Status::IOError("Short read from origin ReadAt with allow_short_read=false");
  }
  if (got != max_expected) {
    return arrow::Status::IOError("Short read before EOF from origin ReadAt");
  }
  return arrow::Status::OK();
}

arrow::Status ValidateOriginReturnedBuffer(const std::shared_ptr<arrow::Buffer>& buffer,
                                           int64_t requested,
                                           int64_t max_expected,
                                           bool allow_short_read) {
  if (!buffer) {
    return arrow::Status::IOError("Origin ReadAt returned null buffer");
  }
  ARROW_RETURN_NOT_OK(ValidateOriginReturnedLength(
      buffer->size(), requested, max_expected, allow_short_read));
  if (buffer->size() > 0 && (!buffer->is_cpu() || !buffer->data())) {
    return arrow::Status::IOError("Origin ReadAt returned a buffer without CPU data");
  }
  return arrow::Status::OK();
}

}  // namespace detail

bool HasHardwareSse42() noexcept {
  static const bool kSupported = DetectCpuSse42();
  return kSupported;
}

uint32_t ComputeCrc32cSoftware(const uint8_t* data, size_t length) {
  const auto& table = GetCrc32cTable();
  uint32_t crc = 0xFFFFFFFFU;
  for (size_t i = 0; i < length; ++i) {
    crc = table[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8);
  }
  return crc ^ 0xFFFFFFFFU;
}

#if defined(_M_X64) || defined(__x86_64__)
#if !defined(_MSC_VER)
__attribute__((target("sse4.2")))
#endif
static uint32_t ComputeCrc32cHardware(const uint8_t* data, size_t length) {
  uint64_t crc = 0xFFFFFFFFU;
  size_t i = 0;
  for (; length - i >= 8; i += 8) {
    uint64_t word = 0;
    std::memcpy(&word, data + i, sizeof(word));
    crc = _mm_crc32_u64(crc, word);
  }
  uint32_t crc32 = static_cast<uint32_t>(crc);
  for (; i < length; ++i) {
    crc32 = _mm_crc32_u8(crc32, data[i]);
  }
  return crc32 ^ 0xFFFFFFFFU;
}
#endif

uint32_t ComputeCrc32c(const uint8_t* data, size_t length) {
#if defined(_M_X64) || defined(__x86_64__)
  if (HasHardwareSse42()) {
    return ComputeCrc32cHardware(data, length);
  }
#endif
  return ComputeCrc32cSoftware(data, length);
}

std::string EvictionPolicyToString(EvictionPolicy policy) {
  switch (policy) {
    case EvictionPolicy::kLru:
      return "lru";
    case EvictionPolicy::kS3Fifo:
      return "s3fifo";
  }
  return "unknown";
}

size_t BlockKeyHash::operator()(const BlockKey& k) const noexcept {
  uint64_t h = SplitMix64(std::hash<std::string>{}(k.ns));
  h = SplitMix64(h ^ std::hash<std::string>{}(k.object_key));
  h = SplitMix64(h ^ std::hash<std::string>{}(k.immutable_version));
  h = SplitMix64(h ^ static_cast<uint64_t>(k.block_offset));
  return static_cast<size_t>(h);
}

arrow::Result<int64_t> OriginVersionHandle::ReadAtInto(
    int64_t offset, int64_t length, bool allow_short_read, void* out) {
  ARROW_ASSIGN_OR_RAISE(
      const int64_t max_expected,
      detail::ValidateOriginReadWindow(offset, length, file_size(), allow_short_read));
  if (max_expected == 0) {
    return 0;
  }
  if (out == nullptr) {
    return arrow::Status::Invalid("ReadAt requires an output buffer");
  }
  ARROW_ASSIGN_OR_RAISE(auto buffer, ReadAt(offset, length, allow_short_read));
  ARROW_RETURN_NOT_OK(
      detail::ValidateOriginReturnedBuffer(buffer, length, max_expected, allow_short_read));
  if (buffer->size() > 0) {
    std::memcpy(out, buffer->data(), static_cast<size_t>(buffer->size()));
  }
  return buffer->size();
}

// ---------------- VersionedBlockCache::Impl ----------------

VersionedBlockCache::Impl::Impl(BlockCacheConfig config) : config_(config) {
  if (config_.block_size <= 0) {
    throw std::invalid_argument("BlockCacheConfig::block_size must be > 0");
  }
  if (config_.max_bytes < 0) {
    throw std::invalid_argument("BlockCacheConfig::max_bytes must be >= 0");
  }
  config_.max_coalesce_range_bytes =
      std::max(config_.block_size, config_.max_coalesce_range_bytes);
  config_.max_coalesce_hole_bytes = std::max<int64_t>(0, config_.max_coalesce_hole_bytes);
  config_.max_coalesce_overread_ratio = std::max(0.0, config_.max_coalesce_overread_ratio);

  if (!(config_.min_zero_copy_slice_ratio >= 0.0 &&
        config_.min_zero_copy_slice_ratio <= 1.0)) {
    throw std::invalid_argument("min_zero_copy_slice_ratio must be in [0, 1]");
  }
  if (config_.max_bytes > 0) {
    const auto max_blocks = 1 + static_cast<uint64_t>(
        (config_.max_bytes - 1) / config_.block_size);
    const auto max_size = std::numeric_limits<size_t>::max();
    const size_t derived = max_blocks > max_size / 8
                               ? max_size
                               : std::max<size_t>(512, 8 * static_cast<size_t>(max_blocks));
    max_expected_crc_entries_ =
        config_.max_expected_crc_entries == 0 ? derived : config_.max_expected_crc_entries;
  }

  if (config_.max_bytes <= 0) {
    small_target_bytes_ = 0;
    main_target_bytes_ = 0;
    max_ghost_entries_ = 0;
  } else if (config_.block_size > config_.max_bytes / 2) {
    // Avoid signed overflow in 2 * block_size and avoid lo > hi when block_size > max_bytes / 2.
    small_target_bytes_ = config_.max_bytes;
    main_target_bytes_ = 0;
    max_ghost_entries_ = 1;
  } else {
    const int64_t ten_pct =
        static_cast<int64_t>(std::llround(0.10 * static_cast<double>(config_.max_bytes)));
    small_target_bytes_ = std::clamp<int64_t>(
        ten_pct, config_.block_size, config_.max_bytes - config_.block_size);
    main_target_bytes_ = config_.max_bytes - small_target_bytes_;
    max_ghost_entries_ =
        static_cast<size_t>(((main_target_bytes_ - 1) / config_.block_size) + 1);
  }
}

std::optional<uint32_t> VersionedBlockCache::Impl::LookupExpectedCrcLocked(const BlockKey& key) {
  auto it = expected_crc_map_.find(key);
  if (it == expected_crc_map_.end()) {
    return std::nullopt;
  }
  expected_crc_order_.splice(expected_crc_order_.end(), expected_crc_order_, it->second.order);
  return it->second.value;
}

bool VersionedBlockCache::Impl::AdmitExpectedCrcLocked(ExpectedCrcMap::node_type node,
                                                       std::list<BlockKey>& staged_order,
                                                       bool prioritize_repair) {
  if (max_expected_crc_entries_ == 0 || !node) {
    return false;
  }
  if (expected_crc_map_.size() == max_expected_crc_entries_) {
    auto is_nonresident = [this](const BlockKey& key) {
      auto it = map_.find(key);
      return it == map_.end() || !it->second.entry || it->second.repair_crc.has_value();
    };
    auto is_awaiting_repair = [this](const BlockKey& key) {
      auto it = expected_crc_map_.find(key);
      return it != expected_crc_map_.end() && it->second.awaiting_clean_repair;
    };

    auto victim = std::find_if(
        expected_crc_order_.begin(), expected_crc_order_.end(),
        [&](const BlockKey& k) { return is_nonresident(k) && !is_awaiting_repair(k); });

    if (victim == expected_crc_order_.end()) {
      if (!prioritize_repair && is_nonresident(node.key())) {
        return false;
      }
      victim = std::find_if(
          expected_crc_order_.begin(), expected_crc_order_.end(),
          [&](const BlockKey& k) { return !is_awaiting_repair(k); });
    }

    if (victim == expected_crc_order_.end()) {
      return false;
    }

    expected_crc_map_.erase(*victim);
    expected_crc_order_.erase(victim);
    ++expected_crc_evictions_;
  }
  expected_crc_map_.insert(std::move(node));
  expected_crc_order_.splice(expected_crc_order_.end(), staged_order);
  return true;
}

void VersionedBlockCache::Impl::EraseGhostSlotLocked(MapType::iterator it) noexcept {
  if (it != map_.end() && it->second.in_ghost) {
    ghost_fifo_.erase(it->second.ghost_it);
    map_.erase(it);
  }
}

void VersionedBlockCache::Impl::DemoteSmallToGhostLocked(
    std::list<BlockKey>::iterator head_it,
    MapType::iterator map_it) noexcept {
  if (max_ghost_entries_ == 0) {
    RemoveEntryLocked(map_it->second.entry);
    ++evictions_;
    return;
  }
  // Detach CacheEntry from CacheSlot WITHOUT mutating CacheEntry::data or size_bytes,
  // so concurrent HitSlot readers outside mutex_ continue reading valid immutable data.
  std::shared_ptr<CacheEntry> evicted = std::move(map_it->second.entry);
  if (evicted->pin_count > 0) {
    pinned_bytes_ -= evicted->size_bytes * evicted->pin_count;
    evicted->pin_count = 0;
  }
  small_bytes_ -= evicted->size_bytes;
  used_bytes_ -= evicted->size_bytes;
  --resident_blocks_;

  // Convert map_ slot to Ghost in place and splice existing list node (zero allocation!).
  ghost_fifo_.splice(ghost_fifo_.end(), small_fifo_, head_it);
  map_it->second.in_ghost = true;
  map_it->second.ghost_it = head_it;

  while (ghost_fifo_.size() > max_ghost_entries_ && !ghost_fifo_.empty()) {
    auto oldest_it = ghost_fifo_.begin();
    auto git = map_.find(*oldest_it);
    ghost_fifo_.erase(oldest_it);
    if (git != map_.end() && git->second.in_ghost) {
      map_.erase(git);
    }
  }
  ++evictions_;
}

void VersionedBlockCache::Impl::RemoveEntryLocked(
    std::shared_ptr<CacheEntry> entry) noexcept {
  if (!entry) {
    return;
  }
  if (config_.policy == EvictionPolicy::kLru) {
    lru_list_.erase(entry->queue_it);
  } else {
    if (entry->in_small) {
      small_fifo_.erase(entry->queue_it);
      small_bytes_ -= entry->size_bytes;
    } else {
      main_fifo_.erase(entry->queue_it);
      main_bytes_ -= entry->size_bytes;
    }
  }
  if (entry->pin_count > 0) {
    pinned_bytes_ -= entry->size_bytes * entry->pin_count;
    entry->pin_count = 0;
  }
  used_bytes_ -= entry->size_bytes;
  --resident_blocks_;
  auto it = map_.find(entry->key);
  if (it != map_.end() && !it->second.in_ghost && it->second.entry.get() == entry.get()) {
    map_.erase(it);
  }
}

bool VersionedBlockCache::Impl::EvictMOneLocked() noexcept {
  const size_t max_steps = main_fifo_.size() * 4 + 1;
  for (size_t step = 0; step < max_steps && !main_fifo_.empty(); ++step) {
    auto head_it = main_fifo_.begin();
    auto map_it = map_.find(*head_it);
    if (map_it == map_.end() || map_it->second.in_ghost || !map_it->second.entry) {
      main_fifo_.erase(head_it);
      continue;
    }
    auto entry = map_it->second.entry;
    if (entry->pin_count > 0 || map_it->second.repair_crc) {
      main_fifo_.splice(main_fifo_.end(), main_fifo_, head_it);
      continue;
    }
    if (entry->freq > 0) {
      entry->freq -= 1;
      main_fifo_.splice(main_fifo_.end(), main_fifo_, head_it);
      continue;
    }
    RemoveEntryLocked(std::move(entry));
    ++evictions_;
    return true;
  }
  return false;
}

bool VersionedBlockCache::Impl::EvictSOneLocked() noexcept {
  const size_t n = small_fifo_.size();
  for (size_t step = 0; step < n && !small_fifo_.empty(); ++step) {
    auto head_it = small_fifo_.begin();
    auto map_it = map_.find(*head_it);
    if (map_it == map_.end() || map_it->second.in_ghost || !map_it->second.entry) {
      small_fifo_.erase(head_it);
      continue;
    }
    auto& entry = map_it->second.entry;
    if (entry->pin_count > 0 || map_it->second.repair_crc) {
      small_fifo_.splice(small_fifo_.end(), small_fifo_, head_it);
      continue;
    }
    if (entry->freq >= 2 && main_target_bytes_ > 0) {
      // Promote freq >= 2 to Main, reset freq=0, and evict from Main until main_bytes_ <= M_cap.
      small_bytes_ -= entry->size_bytes;
      entry->in_small = false;
      entry->freq = 0;
      main_fifo_.splice(main_fifo_.end(), small_fifo_, head_it);
      entry->queue_it = head_it;
      main_bytes_ += entry->size_bytes;
      ++promotions_to_main_;
      while (main_bytes_ > main_target_bytes_) {
        if (!EvictMOneLocked()) {
          break;
        }
      }
      return true;
    }
    DemoteSmallToGhostLocked(head_it, map_it);
    return true;
  }
  return false;
}

void VersionedBlockCache::Impl::EvictUntilFitLocked(int64_t need_bytes,
                                                    int64_t incoming_small_bytes) noexcept {
  while (used_bytes_ + need_bytes > config_.max_bytes && resident_blocks_ > 0) {
    if (config_.policy == EvictionPolicy::kLru) {
      bool removed = false;
      for (auto rit = lru_list_.rbegin(); rit != lru_list_.rend(); ++rit) {
        auto it = map_.find(*rit);
        if (it != map_.end() && !it->second.in_ghost && it->second.entry &&
            it->second.entry->pin_count == 0 && !it->second.repair_crc) {
          RemoveEntryLocked(it->second.entry);
          ++evictions_;
          removed = true;
          break;
        }
      }
      if (!removed) {
        break;
      }
      continue;
    }

    const bool prefer_small =
        ((small_bytes_ + incoming_small_bytes > small_target_bytes_) && !small_fifo_.empty()) ||
        main_fifo_.empty();
    bool progressed = prefer_small ? EvictSOneLocked() : EvictMOneLocked();
    if (!progressed) {
      progressed = prefer_small ? EvictMOneLocked() : EvictSOneLocked();
    }
    if (!progressed) {
      break;
    }
  }
}

void VersionedBlockCache::Impl::InsertBlockLocked(const BlockKey& key,
                                                  std::shared_ptr<arrow::Buffer> block_buf,
                                                  uint32_t crc,
                                                  const detail::ReadContext* read_context) {
  detail::ReadObserver* const observer = ObserverOf(read_context);
  const int64_t sz = block_buf->size();
  if (config_.max_bytes <= 0 || sz > config_.max_bytes) {
    ++bypass_count_;
    if (observer != nullptr) {
      observer->RecordBypassBlock();
    }
    return;
  }

  // Pre-allocate CacheEntry (including key copy), list node, and map node handle BEFORE eviction!
  auto entry = std::make_shared<CacheEntry>();
  entry->key = key;
  std::list<BlockKey> staged_node;
  staged_node.push_back(key);
  MapType staged_map;
  staged_map.emplace(key, CacheSlot{entry, {}, false, std::nullopt});
  auto map_nh = staged_map.extract(staged_map.begin());
  map_.reserve(map_.size() + 1);

  // Everything from this point onward (eviction + insertion + queue splice) is zero-allocation!
  bool hit_ghost = false;
  auto existing = map_.find(key);
  if (existing != map_.end()) {
    if (existing->second.in_ghost) {
      hit_ghost = true;
      EraseGhostSlotLocked(existing);
    } else if (existing->second.entry && existing->second.entry->pin_count > 0 &&
               !existing->second.repair_crc) {
      return;
    } else if (existing->second.entry) {
      RemoveEntryLocked(existing->second.entry);
    } else {
      map_.erase(existing);
    }
  }

  const bool insert_to_main =
      (config_.policy == EvictionPolicy::kS3Fifo) && hit_ghost && (main_target_bytes_ > 0);
  const int64_t incoming_small_bytes =
      (config_.policy == EvictionPolicy::kS3Fifo && !insert_to_main) ? sz : 0;

  EvictUntilFitLocked(sz, incoming_small_bytes);
  if (used_bytes_ + sz > config_.max_bytes) {
    ++bypass_count_;
    if (observer != nullptr) {
      observer->RecordBypassBlock();
    }
    return;
  }

  entry->data = std::move(block_buf);
  entry->size_bytes = sz;
  entry->crc32c = crc;
  entry->freq = 0;
  entry->in_small = (config_.policy == EvictionPolicy::kS3Fifo) && !insert_to_main;

  auto node_it = staged_node.begin();
  entry->queue_it = node_it;  // MUST be set BEFORE map_.insert & any EvictMOneLocked() call!

  map_.insert(std::move(map_nh));
  ++resident_blocks_;

  if (config_.policy == EvictionPolicy::kLru) {
    lru_list_.splice(lru_list_.begin(), staged_node, node_it);
    used_bytes_ += sz;
  } else if (insert_to_main) {
    main_fifo_.splice(main_fifo_.end(), staged_node, node_it);
    main_bytes_ += sz;
    used_bytes_ += sz;
    while (main_bytes_ > main_target_bytes_) {
      if (!EvictMOneLocked()) {
        break;
      }
    }
  } else {
    small_fifo_.splice(small_fifo_.end(), staged_node, node_it);
    small_bytes_ += sz;
    used_bytes_ += sz;
  }
}

void VersionedBlockCache::Impl::ReleaseEntriesPinLocked(
    std::vector<std::shared_ptr<CacheEntry>>* entries) noexcept {
  for (auto& e : *entries) {
    if (e && e->pin_count > 0) {
      --e->pin_count;
      pinned_bytes_ -= e->size_bytes;
    }
  }
  entries->clear();
}

arrow::Status VersionedBlockCache::Impl::CompleteInflightAndInsert(
    const std::shared_ptr<InflightEntry>& inf,
    std::shared_ptr<arrow::Buffer> block_buf,
    uint32_t crc,
    const detail::ReadContext* read_context) {
  const bool can_record_crc =
      (max_expected_crc_entries_ > 0 && block_buf->size() <= config_.max_bytes);
  std::list<BlockKey> staged_order;
  ExpectedCrcMap::node_type crc_node;
  if (can_record_crc) {
    staged_order.push_back(inf->key);
    ExpectedCrcMap staged_map;
    staged_map.emplace(inf->key, ExpectedCrc{crc, staged_order.begin(), false});
    crc_node = staged_map.extract(staged_map.begin());
  }

  bool crc_mismatch = false;
  {
    std::lock_guard<std::mutex> lk(mutex_);
    auto remembered_it = expected_crc_map_.find(inf->key);
    const bool has_history = remembered_it != expected_crc_map_.end();
    std::optional<uint32_t> remembered;
    if (has_history) {
      expected_crc_order_.splice(
          expected_crc_order_.end(), expected_crc_order_, remembered_it->second.order);
      remembered = remembered_it->second.value;
    }
    const auto expected = inf->expected_crc ? inf->expected_crc : remembered;
    if (expected && crc != *expected) {
      crc_mismatch = true;
      if (can_record_crc) {
        if (has_history) {
          remembered_it->second.value = *expected;
          remembered_it->second.awaiting_clean_repair = true;
        } else if (crc_node) {
          expected_crc_map_.reserve(expected_crc_map_.size() + 1);
          crc_node.mapped().value = *expected;
          crc_node.mapped().awaiting_clean_repair = true;
          AdmitExpectedCrcLocked(std::move(crc_node), staged_order, /*prioritize_repair=*/true);
        }
      }
    } else {
      if (!has_history && crc_node) {
        expected_crc_map_.reserve(expected_crc_map_.size() + 1);
      }
      InsertBlockLocked(inf->key, block_buf, crc, read_context);
      if (has_history) {
        remembered_it->second.value = crc;
        remembered_it->second.awaiting_clean_repair = false;
      } else if (crc_node) {
        AdmitExpectedCrcLocked(std::move(crc_node), staged_order, /*prioritize_repair=*/false);
      }
    }
    auto it = inflight_map_.find(inf->key);
    if (it != inflight_map_.end() && it->second.get() == inf.get()) {
      inflight_map_.erase(it);
    }
  }
  if (crc_mismatch) {
    arrow::Status err =
        arrow::Status::IOError("Fetched origin block failed expected immutable CRC32C");
    {
      std::lock_guard<std::mutex> ilk(inf->mtx);
      inf->status = err;
      inf->buffer.reset();
      inf->done = true;
    }
    inf->cv.notify_all();
    return err;
  }
  {
    std::lock_guard<std::mutex> ilk(inf->mtx);
    inf->status = arrow::Status::OK();
    inf->buffer = std::move(block_buf);
    inf->done = true;
  }
  inf->cv.notify_all();
  return arrow::Status::OK();
}

void VersionedBlockCache::Impl::AbortSingleInflightNoAlloc(InflightEntry* inf) noexcept {
  if (inf == nullptr) {
    return;
  }
  {
    std::lock_guard<std::mutex> lk(mutex_);
    auto it = inflight_map_.find(inf->key);
    if (it != inflight_map_.end() && it->second.get() == inf) {
      inflight_map_.erase(it);
    }
  }
  {
    std::lock_guard<std::mutex> ilk(inf->mtx);
    if (!inf->done) {
      inf->aborted = true;
      inf->buffer.reset();
      inf->done = true;
    }
  }
  inf->cv.notify_all();
}

void VersionedBlockCache::Impl::AbortClaimRangeNoAlloc(const ClaimSlot* slots,
                                                       size_t begin,
                                                       size_t end) noexcept {
  if (slots == nullptr || begin >= end) {
    return;
  }
  {
    std::lock_guard<std::mutex> lk(mutex_);
    for (size_t i = begin; i < end; ++i) {
      InflightEntry* inf = slots[i].inf.get();
      if (inf == nullptr) continue;
      auto it = inflight_map_.find(inf->key);
      if (it != inflight_map_.end() && it->second.get() == inf) {
        inflight_map_.erase(it);
      }
    }
  }
  for (size_t i = begin; i < end; ++i) {
    InflightEntry* inf = slots[i].inf.get();
    if (inf == nullptr) continue;
    {
      std::lock_guard<std::mutex> ilk(inf->mtx);
      if (!inf->done) {
        inf->aborted = true;
        inf->buffer.reset();
        inf->done = true;
      }
    }
    inf->cv.notify_all();
  }
}

void VersionedBlockCache::Impl::FailSingleInflightWithStatus(InflightEntry* inf,
                                                             const arrow::Status& err) {
  if (inf == nullptr) {
    return;
  }
  {
    std::lock_guard<std::mutex> lk(mutex_);
    auto it = inflight_map_.find(inf->key);
    if (it != inflight_map_.end() && it->second.get() == inf) {
      inflight_map_.erase(it);
    }
  }
  {
    std::lock_guard<std::mutex> ilk(inf->mtx);
    if (!inf->done) {
      inf->status = err;
      inf->buffer.reset();
      inf->done = true;
    }
  }
  inf->cv.notify_all();
}

void VersionedBlockCache::Impl::FailClaimRangeWithStatus(const ClaimSlot* slots,
                                                         size_t begin,
                                                         size_t end,
                                                         const arrow::Status& err) {
  if (slots == nullptr || begin >= end) {
    return;
  }
  {
    std::lock_guard<std::mutex> lk(mutex_);
    for (size_t i = begin; i < end; ++i) {
      InflightEntry* inf = slots[i].inf.get();
      if (inf == nullptr) continue;
      auto it = inflight_map_.find(inf->key);
      if (it != inflight_map_.end() && it->second.get() == inf) {
        inflight_map_.erase(it);
      }
    }
  }
  for (size_t i = begin; i < end; ++i) {
    InflightEntry* inf = slots[i].inf.get();
    if (inf == nullptr) continue;
    {
      std::lock_guard<std::mutex> ilk(inf->mtx);
      if (!inf->done) {
        inf->status = err;
        inf->buffer.reset();
        inf->done = true;
      }
    }
    inf->cv.notify_all();
  }
}

arrow::Result<std::shared_ptr<arrow::Buffer>> VersionedBlockCache::Impl::RepairCorruptedBlock(
    const std::shared_ptr<CacheEntry>& bad_entry,
    int64_t served_len,
    const std::shared_ptr<OriginVersionHandle>& origin,
    const detail::ReadContext* read_context) {
  detail::ReadObserver* const observer = ObserverOf(read_context);
  const BlockKey& key = bad_entry->key;
  const int64_t expected_size = bad_entry->size_bytes;
  const uint32_t expected_crc = bad_entry->crc32c;
  const bool can_record_crc =
      (max_expected_crc_entries_ > 0 && expected_size <= config_.max_bytes);

  // Stage both nodes before changing the resident slot or publishing the repair.
  using InflightMap = std::unordered_map<BlockKey, std::shared_ptr<InflightEntry>, BlockKeyHash>;
  auto staged_inf = std::make_shared<InflightEntry>();
  staged_inf->key = key;
  staged_inf->expected_size = expected_size;
  staged_inf->expected_crc = expected_crc;
  InflightMap staged_inf_map;
  staged_inf_map.emplace(key, staged_inf);
  auto inf_node = staged_inf_map.extract(staged_inf_map.begin());

  std::list<BlockKey> staged_crc_order;
  ExpectedCrcMap::node_type crc_node;
  if (can_record_crc) {
    staged_crc_order.push_back(key);
    ExpectedCrcMap staged_crc_map;
    staged_crc_map.emplace(
        key, ExpectedCrc{expected_crc, staged_crc_order.begin(), /*awaiting_clean_repair=*/true});
    crc_node = staged_crc_map.extract(staged_crc_map.begin());
  }

  auto pin_expected_crc_locked = [&]() noexcept {
    if (!can_record_crc) {
      return false;
    }
    if (auto remembered = expected_crc_map_.find(key); remembered != expected_crc_map_.end()) {
      remembered->second.value = expected_crc;
      remembered->second.awaiting_clean_repair = true;
      expected_crc_order_.splice(expected_crc_order_.end(), expected_crc_order_,
                                 remembered->second.order);
      return true;
    }
    return AdmitExpectedCrcLocked(
        std::move(crc_node), staged_crc_order, /*prioritize_repair=*/true);
  };

  auto reject_resident_locked = [&](MapType::iterator it, bool saved_in_history) noexcept {
    if (!it->second.repair_crc) {
      ++crc_corrupt_evictions_;
      if (observer != nullptr) {
        observer->RecordCrcCorruptDetected();
      }
    }
    if (saved_in_history) {
      RemoveEntryLocked(it->second.entry);
    } else {
      it->second.repair_crc = expected_crc;
    }
  };

  std::shared_ptr<CacheEntry> replacement_hit;
  std::shared_ptr<InflightEntry> repair_inf;
  bool is_repair_owner = false;

  {
    std::lock_guard<std::mutex> lk(mutex_);
    inflight_map_.reserve(inflight_map_.size() + 1);
    if (can_record_crc) {
      expected_crc_map_.reserve(expected_crc_map_.size() + 1);
    }

    auto it = map_.find(key);
    const bool has_resident = it != map_.end() && it->second.entry;
    if (has_resident && !it->second.repair_crc &&
        it->second.entry.get() != bad_entry.get() &&
        it->second.entry->crc32c == expected_crc &&
        it->second.entry->size_bytes == expected_size) {
      replacement_hit = it->second.entry;
      if (config_.policy == EvictionPolicy::kLru) {
        lru_list_.splice(lru_list_.begin(), lru_list_, replacement_hit->queue_it);
      } else {
        replacement_hit->freq = std::min(replacement_hit->freq + 1, 3);
      }
    } else {
      const bool saved_in_history = pin_expected_crc_locked();
      if (has_resident) {
        reject_resident_locked(it, saved_in_history);
      }
      auto inf_it = inflight_map_.find(key);
      if (inf_it != inflight_map_.end()) {
        repair_inf = inf_it->second;
      } else {
        inflight_map_.insert(std::move(inf_node));
        repair_inf = std::move(staged_inf);
        is_repair_owner = true;
      }
      repair_inf->expected_crc = expected_crc;
    }
  }

  if (replacement_hit) {
    const uint32_t crc = ComputeCrc32c(replacement_hit->data->data(),
                                       static_cast<size_t>(replacement_hit->size_bytes));
    if (crc == replacement_hit->crc32c && crc == expected_crc &&
        replacement_hit->size_bytes == expected_size) {
      if (observer != nullptr) {
        observer->RecordResidentHit(served_len);
      }
      return replacement_hit->data;
    }
    {
      std::lock_guard<std::mutex> lk(mutex_);
      if (can_record_crc) {
        expected_crc_map_.reserve(expected_crc_map_.size() + 1);
      }
      const bool saved_in_history = pin_expected_crc_locked();
      auto it = map_.find(key);
      if (it != map_.end() && it->second.entry.get() == replacement_hit.get()) {
        reject_resident_locked(it, saved_in_history);
      }
      if (auto inf = inflight_map_.find(key); inf != inflight_map_.end()) {
        inf->second->expected_crc = expected_crc;
      }
    }
    return arrow::Status::IOError(
        "Concurrent replacement block failed expected immutable CRC32C");
  }

  if (!is_repair_owner) {
    const auto t0 = SteadyClock::now();
    std::unique_lock<std::mutex> ilk(repair_inf->mtx);
#if defined(PRC_ENABLE_TEST_HOOKS)
    struct WaiterCountGuard {
      std::atomic<size_t>* counter;
      ~WaiterCountGuard() { counter->fetch_sub(1, std::memory_order_acq_rel); }
    };
    active_inflight_waiters_.fetch_add(1, std::memory_order_acq_rel);
    {
      WaiterCountGuard wguard{&active_inflight_waiters_};
      repair_inf->cv.wait(ilk, [&]() { return repair_inf->done; });
    }
#else
    repair_inf->cv.wait(ilk, [&]() { return repair_inf->done; });
#endif
    bool waiter_aborted = repair_inf->aborted;
    arrow::Status st = repair_inf->status;
    std::shared_ptr<arrow::Buffer> repaired = repair_inf->buffer;
    ilk.unlock();
    const double wait_ms =
        std::chrono::duration<double, std::milli>(SteadyClock::now() - t0).count();
    if (waiter_aborted) {
      if (observer != nullptr) {
        observer->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Aborted inflight block repair");
    }
    if (!st.ok()) {
      if (observer != nullptr) {
        observer->RecordInflightWaitFailure(wait_ms);
      }
      return st;
    }
    if (!repaired || repaired->size() != expected_size ||
        ComputeCrc32c(repaired->data(), static_cast<size_t>(repaired->size())) != expected_crc) {
      if (observer != nullptr) {
        observer->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Waited block failed expected immutable CRC32C");
    }
    if (observer != nullptr) {
      observer->RecordInflightWait(served_len, wait_ms);
    }
    return repaired;
  }

  bool published = false;
  struct RepairGuard {
    VersionedBlockCache::Impl* self;
    InflightEntry* inf;
    bool* published_flag;
    ~RepairGuard() noexcept {
      if (!*published_flag) {
        self->AbortSingleInflightNoAlloc(inf);
      }
    }
  } guard{this, repair_inf.get(), &published};

  auto fetch_res = InvokeOriginReadAt(
      *origin, key.block_offset, expected_size, /*allow_short_read=*/false, read_context);
  if (!fetch_res.ok()) {
    FailSingleInflightWithStatus(repair_inf.get(), fetch_res.status());
    published = true;
    return fetch_res.status();
  }
  auto raw_buf = std::move(fetch_res).ValueOrDie();
  auto length_status = detail::ValidateOriginReturnedBuffer(
      raw_buf, expected_size, expected_size, /*allow_short_read=*/false);
  if (!length_status.ok()) {
    FailSingleInflightWithStatus(repair_inf.get(), length_status);
    published = true;
    return length_status;
  }

  auto owned_res = arrow::AllocateBuffer(expected_size);
  if (!owned_res.ok()) {
    FailSingleInflightWithStatus(repair_inf.get(), owned_res.status());
    published = true;
    return owned_res.status();
  }
  std::shared_ptr<arrow::Buffer> raw_fresh = std::move(owned_res).ValueOrDie();
  if (expected_size > 0) {
    std::memcpy(
        raw_fresh->mutable_data(), raw_buf->data(), static_cast<size_t>(expected_size));
  }
  std::shared_ptr<arrow::Buffer> fresh_buf = detail::FreezeBlockBuffer(std::move(raw_fresh));

  const uint32_t fresh_crc =
      ComputeCrc32c(fresh_buf->data(), static_cast<size_t>(expected_size));
  if (fresh_crc != expected_crc) {
    auto st = arrow::Status::IOError(
        "Origin block failed expected immutable CRC32C during repair");
    FailSingleInflightWithStatus(repair_inf.get(), st);
    published = true;
    return st;
  }

  ARROW_RETURN_NOT_OK(
      CompleteInflightAndInsert(repair_inf, fresh_buf, fresh_crc, read_context));
  published = true;
  if (observer != nullptr) {
    observer->RecordClaimedMiss(expected_size, served_len);
    observer->RecordCrcRepairedBlock();
  }
  return fresh_buf;
}

arrow::Result<int64_t> VersionedBlockCache::Impl::ReadRangeImpl(
    const std::shared_ptr<OriginVersionHandle>& origin,
    int64_t position, int64_t nbytes, bool allow_short_read,
    const detail::ReadContext* read_context, uint8_t* out,
    std::shared_ptr<arrow::Buffer>* result, arrow::MemoryPool* pool) {
  detail::ReadObserver* const observer = ObserverOf(read_context);
  if (!origin) {
    return arrow::Status::Invalid("ReadRange requires a version handle");
  }
  if (observer != nullptr) {
    observer->RecordLogicalRead(nbytes);
  }
  if (position < 0 || nbytes < 0) {
    return arrow::Status::Invalid("Negative position or nbytes in ReadRange");
  }

  const int64_t file_size = origin->file_size();
  if (file_size < 0) {
    return arrow::Status::Invalid("OriginVersionHandle reported negative file_size");
  }
  if (position >= file_size) {
    if (nbytes == 0 || allow_short_read) {
      return 0;
    }
    return arrow::Status::IOError("ReadRange past EOF with allow_short_read=false");
  }

  const int64_t avail = file_size - position;
  if (!allow_short_read && nbytes > avail) {
    return arrow::Status::IOError("Short read encountered with allow_short_read=false");
  }
  const int64_t to_read = std::min(nbytes, avail);
  if (to_read == 0) {
    return 0;
  }
  if (!result && !out) {
    return arrow::Status::Invalid("ReadRange requires an output buffer");
  }

  const int64_t first_block = position / config_.block_size;
  const int64_t last_block = (position + to_read - 1) / config_.block_size;
  const int64_t single_block_size =
      std::min(config_.block_size, file_size - first_block * config_.block_size);
  const bool slice = result && config_.enable_single_block_zero_copy_slice &&
                     first_block == last_block &&
                     static_cast<double>(to_read) >=
                         config_.min_zero_copy_slice_ratio *
                             static_cast<double>(single_block_size);
  if (observer != nullptr) {
    observer->AddBlockLookups(last_block - first_block + 1);
  }

  struct HitSlot {
    int64_t block_idx = 0;
    int64_t block_offset = 0;
    int64_t served_len = 0;
    bool crc_verified_clean = false;
    std::shared_ptr<CacheEntry> entry;
    std::shared_ptr<arrow::Buffer> resolved;
  };
  struct WaitSlot {
    int64_t block_offset = 0;
    int64_t served_len = 0;
    std::shared_ptr<InflightEntry> inf;
    std::shared_ptr<arrow::Buffer> resolved;
  };

  std::vector<HitSlot> hits;
  std::vector<WaitSlot> waits;
  std::vector<ClaimSlot> claims;
  std::vector<int64_t> claim_served_lens;
  std::vector<std::shared_ptr<arrow::Buffer>> claim_buffers;

  const size_t span_blocks = static_cast<size_t>(last_block - first_block + 1);
  hits.reserve(span_blocks);
  waits.reserve(span_blocks);
  claims.reserve(span_blocks);
  claim_served_lens.reserve(span_blocks);
  claim_buffers.reserve(span_blocks);

  // Zero-allocation RAII guard installed BEFORE entering classification lock.
  size_t published_idx = 0;
  struct ClaimGuard {
    VersionedBlockCache::Impl* self;
    const std::vector<ClaimSlot>* claims_ptr;
    size_t* published_ptr;
    ~ClaimGuard() noexcept {
      if (*published_ptr < claims_ptr->size()) {
        self->AbortClaimRangeNoAlloc(
            claims_ptr->data(), *published_ptr, claims_ptr->size());
      }
    }
  } claim_guard{this, &claims, &published_idx};

  // Step 1: Classify blocks under short lock (never wait or do I/O under mutex_).
  {
    std::lock_guard<std::mutex> lk(mutex_);
    bool saw_foreign_inflight = false;
    for (int64_t b = first_block; b <= last_block; ++b) {
      const int64_t b_off = b * config_.block_size;
      const int64_t b_size = std::min(config_.block_size, file_size - b_off);
      const int64_t copy_left = std::max(position, b_off);
      const int64_t copy_right = std::min(position + to_read, b_off + b_size);
      const int64_t served_len = copy_right - copy_left;

      BlockKey key{origin->ns(), origin->object_key(), origin->immutable_version(), b_off};
      auto hit_it = map_.find(key);
      const auto repair_crc =
          hit_it != map_.end() ? hit_it->second.repair_crc : std::nullopt;
      if (hit_it != map_.end() && hit_it->second.entry && !repair_crc) {
        (void)LookupExpectedCrcLocked(key);
        auto entry = hit_it->second.entry;
        if (config_.policy == EvictionPolicy::kLru) {
          lru_list_.splice(lru_list_.begin(), lru_list_, entry->queue_it);
        } else {
          entry->freq = std::min(entry->freq + 1, 3);
        }
        hits.push_back(HitSlot{b, b_off, served_len, false, std::move(entry), nullptr});
        continue;
      }

      auto inf_it = inflight_map_.find(key);
      if (inf_it != inflight_map_.end()) {
        saw_foreign_inflight = true;
        waits.push_back(WaitSlot{b_off, served_len, inf_it->second, nullptr});
        continue;
      }

      auto inf = std::make_shared<InflightEntry>();
      inf->key = std::move(key);
      inf->expected_size = b_size;
      inf->expected_crc = repair_crc ? repair_crc : LookupExpectedCrcLocked(inf->key);
      // Push into pre-reserved claims BEFORE publishing into inflight_map_.
      claims.push_back(ClaimSlot{b, b_off, b_size, saw_foreign_inflight, inf});
      claim_served_lens.push_back(served_len);
      claim_buffers.emplace_back();
      try {
        inflight_map_[inf->key] = inf;
      } catch (...) {
        claims.pop_back();
        claim_served_lens.pop_back();
        claim_buffers.pop_back();
        throw;
      }
      saw_foreign_inflight = false;
    }
  }

  // Step 2: Fetch and publish ALL blocks claimed by this thread BEFORE waiting on others.
  if (!claims.empty()) {
    // If hole coalescing is enabled, pre-verify CRC32C on gap hits so corrupt blocks are never bridged.
    std::unordered_map<int64_t, size_t> clean_hit_by_block_idx;
    if (config_.coalesce_missing_blocks && claims.size() > 1 && !hits.empty()) {
      clean_hit_by_block_idx.reserve(hits.size());
      const int64_t min_cb = claims.front().block_idx;
      const int64_t max_cb = claims.back().block_idx;
      for (size_t hi = 0; hi < hits.size(); ++hi) {
        auto& h = hits[hi];
        if (h.block_idx > min_cb && h.block_idx < max_cb) {
          const uint32_t crc =
              ComputeCrc32c(h.entry->data->data(), static_cast<size_t>(h.entry->size_bytes));
          if (crc == h.entry->crc32c) {
            h.crc_verified_clean = true;
            clean_hit_by_block_idx.emplace(h.block_idx, hi);
          }
        }
      }
    }

    struct FetchSpan {
      int64_t offset = 0;
      int64_t length = 0;
      int64_t claimed_bytes = 0;
      int64_t hole_bytes = 0;
      size_t begin_idx = 0;
      size_t end_idx = 0;
      std::vector<std::shared_ptr<CacheEntry>> pinned_gap_entries;
    };

    std::vector<FetchSpan> spans;
    spans.reserve(claims.size());
    FetchSpan cur;

    struct SpanPinsCleanup {
      VersionedBlockCache::Impl* self;
      std::vector<FetchSpan>* spans_ptr;
      FetchSpan* cur_ptr;
      ~SpanPinsCleanup() noexcept {
        bool any = !cur_ptr->pinned_gap_entries.empty();
        if (!any) {
          for (const auto& sp : *spans_ptr) {
            if (!sp.pinned_gap_entries.empty()) {
              any = true;
              break;
            }
          }
        }
        if (any) {
          std::lock_guard<std::mutex> lk(self->mutex_);
          self->ReleaseEntriesPinLocked(&cur_ptr->pinned_gap_entries);
          for (auto& sp : *spans_ptr) {
            self->ReleaseEntriesPinLocked(&sp.pinned_gap_entries);
          }
        }
      }
    } span_pins_cleanup{this, &spans, &cur};

    cur.offset = claims[0].block_offset;
    cur.length = claims[0].expected_size;
    cur.claimed_bytes = claims[0].expected_size;
    cur.hole_bytes = 0;
    cur.begin_idx = 0;
    cur.end_idx = 1;

    for (size_t i = 1; i < claims.size(); ++i) {
      const auto& c = claims[i];
      const int64_t prev_b = claims[i - 1].block_idx;
      const int64_t cur_end = cur.offset + cur.length;
      const int64_t gap = c.block_offset - cur_end;
      const int64_t cand_len = (c.block_offset + c.expected_size) - cur.offset;
      const int64_t cand_claimed = cur.claimed_bytes + c.expected_size;
      const int64_t cand_holes = cur.hole_bytes + gap;

      bool can_merge = false;
      if (gap == 0) {
        can_merge = (cand_len <= config_.max_coalesce_range_bytes);
      } else if (config_.coalesce_missing_blocks && !c.has_foreign_inflight_before &&
                 gap <= config_.max_coalesce_hole_bytes &&
                 cand_len <= config_.max_coalesce_range_bytes &&
                 static_cast<double>(cand_holes) <=
                     config_.max_coalesce_overread_ratio * static_cast<double>(cand_claimed)) {
        // Reserve cur.pinned_gap_entries BEFORE locking & incrementing pin_count (no throw after pin).
        const size_t gap_cnt = static_cast<size_t>(c.block_idx - prev_b - 1);
        cur.pinned_gap_entries.reserve(cur.pinned_gap_entries.size() + gap_cnt);
        std::vector<std::shared_ptr<CacheEntry>> newly_pinned;
        newly_pinned.reserve(gap_cnt);

        std::lock_guard<std::mutex> lk(mutex_);
        bool all_resident_clean = true;
        int64_t pin_add_bytes = 0;
        for (int64_t gb = prev_b + 1; gb < c.block_idx; ++gb) {
          auto ch_it = clean_hit_by_block_idx.find(gb);
          if (ch_it == clean_hit_by_block_idx.end()) {
            all_resident_clean = false;
            break;
          }
          const auto& cand_entry = hits[ch_it->second].entry;
          auto map_it = map_.find(cand_entry->key);
          if (map_it == map_.end() || map_it->second.in_ghost ||
              map_it->second.entry.get() != cand_entry.get() ||
              map_it->second.repair_crc ||
              inflight_map_.find(cand_entry->key) != inflight_map_.end()) {
            all_resident_clean = false;
            break;
          }
          pin_add_bytes += cand_entry->size_bytes;
          newly_pinned.push_back(cand_entry);
        }
        if (all_resident_clean &&
            (config_.max_bytes <= 0 ||
             pinned_bytes_ + pin_add_bytes + c.expected_size <= config_.max_bytes)) {
          for (auto& pe : newly_pinned) {
            ++pe->pin_count;
            pinned_bytes_ += pe->size_bytes;
            cur.pinned_gap_entries.push_back(std::move(pe));  // capacity pre-reserved: noexcept!
          }
          can_merge = true;
        }
      }

      if (can_merge) {
        cur.length = cand_len;
        cur.claimed_bytes = cand_claimed;
        cur.hole_bytes = cand_holes;
        cur.end_idx = i + 1;
      } else {
        spans.push_back(std::move(cur));
        cur = FetchSpan{};
        cur.offset = c.block_offset;
        cur.length = c.expected_size;
        cur.claimed_bytes = c.expected_size;
        cur.hole_bytes = 0;
        cur.begin_idx = i;
        cur.end_idx = i + 1;
      }
    }
    spans.push_back(std::move(cur));

#if defined(PRC_ENABLE_TEST_HOOKS)
    std::function<void()> after_pin_hook;
    std::function<void(size_t)> before_pub_hook;
    if (has_test_hooks_.load(std::memory_order_acquire)) {
      std::lock_guard<std::mutex> hlk(test_hook_mutex_);
      after_pin_hook = after_span_pin_hook_;
      before_pub_hook = before_publish_hook_;
    }
    if (after_pin_hook) {
      after_pin_hook();
    }
#endif

    auto fail_remaining_with = [&](const arrow::Status& st) -> arrow::Status {
      FailClaimRangeWithStatus(claims.data(), published_idx, claims.size(), st);
      published_idx = claims.size();
      return st;
    };

    for (auto& sp : spans) {
      auto res = InvokeOriginReadAt(
          *origin, sp.offset, sp.length, /*allow_short_read=*/false, read_context);
      if (!sp.pinned_gap_entries.empty()) {
        std::lock_guard<std::mutex> lk(mutex_);
        ReleaseEntriesPinLocked(&sp.pinned_gap_entries);
      }
      if (!res.ok()) {
        return fail_remaining_with(res.status());
      }
      auto span_buf = std::move(res).ValueOrDie();
      auto st = detail::ValidateOriginReturnedBuffer(
          span_buf, sp.length, sp.length, /*allow_short_read=*/false);
      if (!st.ok()) {
        return fail_remaining_with(st);
      }
      if (sp.hole_bytes > 0 && observer != nullptr) {
        observer->AddCoalescedHoleBytes(sp.hole_bytes);
      }

      for (size_t idx = sp.begin_idx; idx < sp.end_idx; ++idx) {
#if defined(PRC_ENABLE_TEST_HOOKS)
        if (before_pub_hook) {
          before_pub_hook(idx);
        }
#endif
        const auto& c = claims[idx];
        auto alloc_res = arrow::AllocateBuffer(c.expected_size);
        if (!alloc_res.ok()) {
          return fail_remaining_with(alloc_res.status());
        }
        std::shared_ptr<arrow::Buffer> raw_block = std::move(alloc_res).ValueOrDie();
        if (c.expected_size > 0) {
          std::memcpy(raw_block->mutable_data(),
                      span_buf->data() + (c.block_offset - sp.offset),
                      static_cast<size_t>(c.expected_size));
        }
        std::shared_ptr<arrow::Buffer> block_buf = detail::FreezeBlockBuffer(std::move(raw_block));
        const uint32_t crc =
            ComputeCrc32c(block_buf->data(), static_cast<size_t>(c.expected_size));

        // Verify expected_crc AND insert atomically under the same mutex_ in CompleteInflightAndInsert.
        auto pub_st =
            CompleteInflightAndInsert(c.inf, block_buf, crc, read_context);
        published_idx = idx + 1;
        if (!pub_st.ok()) {
          return fail_remaining_with(pub_st);
        }
        claim_buffers[idx] = std::move(block_buf);
        if (observer != nullptr) {
          observer->RecordClaimedMiss(c.expected_size, claim_served_lens[idx]);
        }
      }
    }
  }

  // Step 3: Wait on foreign inflight blocks (deadlock-free since our claims are published).
  for (auto& w : waits) {
    const auto t0 = SteadyClock::now();
    std::unique_lock<std::mutex> ilk(w.inf->mtx);
#if defined(PRC_ENABLE_TEST_HOOKS)
    struct WaiterCountGuard {
      std::atomic<size_t>* counter;
      ~WaiterCountGuard() { counter->fetch_sub(1, std::memory_order_acq_rel); }
    };
    active_inflight_waiters_.fetch_add(1, std::memory_order_acq_rel);
    {
      WaiterCountGuard wguard{&active_inflight_waiters_};
      w.inf->cv.wait(ilk, [&]() { return w.inf->done; });
    }
#else
    w.inf->cv.wait(ilk, [&]() { return w.inf->done; });
#endif
    bool waiter_aborted = w.inf->aborted;
    arrow::Status st = w.inf->status;
    std::shared_ptr<arrow::Buffer> block_buf = w.inf->buffer;
    ilk.unlock();
    const double wait_ms =
        std::chrono::duration<double, std::milli>(SteadyClock::now() - t0).count();
    if (waiter_aborted) {
      if (observer != nullptr) {
        observer->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Aborted inflight block fetch");
    }
    if (!st.ok()) {
      if (observer != nullptr) {
        observer->RecordInflightWaitFailure(wait_ms);
      }
      return st;
    }
    if (!block_buf || block_buf->size() != w.inf->expected_size) {
      if (observer != nullptr) {
        observer->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Waited inflight block has unexpected size");
    }
    if (observer != nullptr) {
      observer->RecordInflightWait(w.served_len, wait_ms);
    }
    w.resolved = std::move(block_buf);
  }

  // Step 4: Verify CRC32C on resident hits outside mutex_ (self-heal on corruption).
  for (auto& h : hits) {
    const bool crc_ok =
        h.crc_verified_clean ||
        (ComputeCrc32c(h.entry->data->data(), static_cast<size_t>(h.entry->size_bytes)) ==
         h.entry->crc32c);
    if (crc_ok) {
      if (observer != nullptr) {
        observer->RecordResidentHit(h.served_len);
      }
      h.resolved = h.entry->data;
    } else {
      ARROW_ASSIGN_OR_RAISE(
          h.resolved,
          RepairCorruptedBlock(h.entry, h.served_len, origin, read_context));
    }
  }

  // Step 5: Commit resolved blocks to caller buffer or output Buffer only after all blocks succeed.
  if (slice) {
    const std::shared_ptr<arrow::Buffer>* single_buf = nullptr;
    int64_t single_off = 0;
    if (!claim_buffers.empty()) {
      single_buf = &claim_buffers[0];
      single_off = claims[0].block_offset;
    } else if (!waits.empty()) {
      single_buf = &waits[0].resolved;
      single_off = waits[0].block_offset;
    } else {
      single_buf = &hits[0].resolved;
      single_off = hits[0].block_offset;
    }
    *result = arrow::SliceBuffer(*single_buf, position - single_off, to_read);
    return to_read;
  }

  if (result) {
    ARROW_ASSIGN_OR_RAISE(auto buffer, arrow::AllocateBuffer(to_read, pool));
    out = buffer->mutable_data();
    *result = std::move(buffer);
  }
  for (size_t i = 0; i < claims.size(); ++i) {
    CopyBlockOverlapToCaller(*claim_buffers[i], claims[i].block_offset, position, to_read, out);
  }
  for (const auto& w : waits) {
    CopyBlockOverlapToCaller(*w.resolved, w.block_offset, position, to_read, out);
  }
  for (const auto& h : hits) {
    CopyBlockOverlapToCaller(*h.resolved, h.block_offset, position, to_read, out);
  }

  return to_read;
}

bool VersionedBlockCache::Impl::ContainsBlock(const BlockKey& key) const {
  std::lock_guard<std::mutex> lk(mutex_);
  auto it = map_.find(key);
  return it != map_.end() && it->second.entry && !it->second.repair_crc;
}

size_t VersionedBlockCache::Impl::CountResidentBlocksForObject(
    const std::string& ns,
    const std::string& object_key,
    const std::string& immutable_version) const {
  std::lock_guard<std::mutex> lk(mutex_);
  size_t cnt = 0;
  for (const auto& [k, slot] : map_) {
    if (slot.entry && !slot.repair_crc && k.ns == ns && k.object_key == object_key &&
        k.immutable_version == immutable_version) {
      ++cnt;
    }
  }
  return cnt;
}

CacheStatsSnapshot VersionedBlockCache::Impl::SnapshotStats() const {
  std::lock_guard<std::mutex> lk(mutex_);
  CacheStatsSnapshot s;
  s.block_size = config_.block_size;
  s.max_bytes = config_.max_bytes;
  s.small_target_bytes = small_target_bytes_;
  s.main_target_bytes = main_target_bytes_;
  s.max_ghost_entries = max_ghost_entries_;
  s.used_bytes = used_bytes_;
  s.pinned_bytes = pinned_bytes_;
  s.small_bytes = small_bytes_;
  s.main_bytes = main_bytes_;
  s.resident_blocks = resident_blocks_;
  s.small_blocks = small_fifo_.size();
  s.main_blocks = main_fifo_.size();
  s.ghost_entries = ghost_fifo_.size();
  s.inflight_entries = inflight_map_.size();
  s.expected_crc_entries = expected_crc_map_.size();
  s.max_expected_crc_entries = max_expected_crc_entries_;
  s.expected_crc_evictions = expected_crc_evictions_;
  s.evictions = evictions_;
  s.promotions_to_main = promotions_to_main_;
  s.crc_corrupt_evictions = crc_corrupt_evictions_;
  s.bypass_count = bypass_count_;
  return s;
}

// ---------------- VersionedBlockCache ----------------

VersionedBlockCache::VersionedBlockCache(BlockCacheConfig config)
    : impl_(std::make_unique<Impl>(config)) {}

VersionedBlockCache::~VersionedBlockCache() = default;

const BlockCacheConfig& VersionedBlockCache::config() const { return impl_->config(); }

arrow::Result<std::shared_ptr<arrow::Buffer>> VersionedBlockCache::ReadRange(
    const std::shared_ptr<OriginVersionHandle>& origin,
    int64_t position, int64_t nbytes, bool allow_short_read,
    arrow::MemoryPool* pool) {
  std::shared_ptr<arrow::Buffer> result;
  ARROW_ASSIGN_OR_RAISE(auto bytes_read, impl_->ReadRangeImpl(
      origin, position, nbytes, allow_short_read, nullptr, nullptr, &result, pool));
  if (bytes_read == 0) {
    return arrow::AllocateBuffer(0, pool);
  }
  return result;
}

arrow::Result<int64_t> VersionedBlockCache::ReadRangeInto(
    const std::shared_ptr<OriginVersionHandle>& origin,
    int64_t position, int64_t nbytes, bool allow_short_read, void* out) {
  return impl_->ReadRangeImpl(origin, position, nbytes, allow_short_read,
                              nullptr, static_cast<uint8_t*>(out), nullptr, nullptr);
}

bool VersionedBlockCache::ContainsBlock(const BlockKey& key) const {
  return impl_->ContainsBlock(key);
}

size_t VersionedBlockCache::CountResidentBlocksForObject(
    const std::string& ns,
    const std::string& object_key,
    const std::string& immutable_version) const {
  return impl_->CountResidentBlocksForObject(ns, object_key, immutable_version);
}

CacheStatsSnapshot VersionedBlockCache::SnapshotStats() const {
  return impl_->SnapshotStats();
}

// ---------------- CachedRandomAccessFile ----------------

CachedRandomAccessFile::CachedRandomAccessFile(std::shared_ptr<OriginVersionHandle> origin,
                                               std::shared_ptr<VersionedBlockCache> cache,
                                               arrow::io::IOContext io_context)
    : origin_(std::move(origin)),
      cache_(std::move(cache)),
      io_context_(std::move(io_context)) {
  if (!origin_ || !cache_) {
    throw std::invalid_argument("CachedRandomAccessFile requires non-null origin and cache");
  }
}

CachedRandomAccessFile::~CachedRandomAccessFile() = default;

arrow::Status CachedRandomAccessFile::Close() {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  is_closed_.store(true, std::memory_order_release);
  return arrow::Status::OK();
}

bool CachedRandomAccessFile::closed() const {
  return is_closed_.load(std::memory_order_acquire);
}

arrow::Result<int64_t> CachedRandomAccessFile::Tell() const {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Tell on closed CachedRandomAccessFile");
  }
  return stream_pos_;
}

arrow::Status CachedRandomAccessFile::Seek(int64_t position) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Seek on closed CachedRandomAccessFile");
  }
  if (position < 0) {
    return arrow::Status::Invalid("Negative seek position");
  }
  stream_pos_ = position;
  return arrow::Status::OK();
}

arrow::Result<int64_t> CachedRandomAccessFile::GetSize() {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("GetSize on closed CachedRandomAccessFile");
  }
  if (read_state_ && read_state_->observer) {
    read_state_->observer->RecordGetSize();
  }
  return origin_->file_size();
}

arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>>
CachedRandomAccessFile::ReadMetadata() {
  if (closed()) {
    return arrow::Status::Invalid("ReadMetadata on closed file");
  }
  return origin_->ReadMetadata();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> CachedRandomAccessFile::Read(int64_t nbytes) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Read on closed CachedRandomAccessFile");
  }
  detail::ReadContext ctx;
  const detail::ReadContext* ctx_ptr = nullptr;
  if (read_state_) {
    ctx.is_footer_phase = read_state_->is_footer_phase.load(std::memory_order_acquire);
    ctx.observer = read_state_->observer.get();
    ctx_ptr = &ctx;
  }
  std::shared_ptr<arrow::Buffer> buf;
  ARROW_ASSIGN_OR_RAISE(
      auto bytes_read,
      detail::ImplAccess::ImplOf(*cache_).ReadRangeImpl(
          origin_, stream_pos_, nbytes, /*allow_short_read=*/true, ctx_ptr, nullptr, &buf,
          io_context_.pool()));
  if (bytes_read == 0) {
    ARROW_ASSIGN_OR_RAISE(buf, arrow::AllocateBuffer(0, io_context_.pool()));
  }
  stream_pos_ += buf->size();
  return buf;
}

arrow::Result<int64_t> CachedRandomAccessFile::Read(int64_t nbytes, void* out) {
  std::lock_guard lock(stream_mutex_);
  ARROW_ASSIGN_OR_RAISE(auto bytes_read, ReadAt(stream_pos_, nbytes, out));
  stream_pos_ += bytes_read;
  return bytes_read;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed CachedRandomAccessFile");
  }
  detail::ReadContext ctx;
  const detail::ReadContext* ctx_ptr = nullptr;
  if (read_state_) {
    ctx.is_footer_phase = read_state_->is_footer_phase.load(std::memory_order_acquire);
    ctx.observer = read_state_->observer.get();
    ctx_ptr = &ctx;
  }
  std::shared_ptr<arrow::Buffer> buf;
  ARROW_ASSIGN_OR_RAISE(
      auto bytes_read,
      detail::ImplAccess::ImplOf(*cache_).ReadRangeImpl(
          origin_, position, nbytes, allow_short_read, ctx_ptr, nullptr, &buf,
          io_context_.pool()));
  if (bytes_read == 0) {
    return arrow::AllocateBuffer(0, io_context_.pool());
  }
  return buf;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true);
}

arrow::Result<int64_t> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read, void* out) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed CachedRandomAccessFile");
  }
  detail::ReadContext ctx;
  const detail::ReadContext* ctx_ptr = nullptr;
  if (read_state_) {
    ctx.is_footer_phase = read_state_->is_footer_phase.load(std::memory_order_acquire);
    ctx.observer = read_state_->observer.get();
    ctx_ptr = &ctx;
  }
  return detail::ImplAccess::ImplOf(*cache_).ReadRangeImpl(
      origin_, position, nbytes, allow_short_read, ctx_ptr, static_cast<uint8_t*>(out),
      nullptr, nullptr);
}

arrow::Result<int64_t> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, void* out) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true, out);
}

// ---------------- DirectVersionedRandomAccessFile ----------------

DirectVersionedRandomAccessFile::DirectVersionedRandomAccessFile(
    std::shared_ptr<OriginVersionHandle> origin,
    arrow::io::IOContext io_context)
    : origin_(std::move(origin)),
      io_context_(std::move(io_context)) {
  if (!origin_) {
    throw std::invalid_argument("DirectVersionedRandomAccessFile requires non-null origin");
  }
}

DirectVersionedRandomAccessFile::~DirectVersionedRandomAccessFile() = default;

arrow::Status DirectVersionedRandomAccessFile::Close() {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  is_closed_.store(true, std::memory_order_release);
  return arrow::Status::OK();
}

bool DirectVersionedRandomAccessFile::closed() const {
  return is_closed_.load(std::memory_order_acquire);
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::Tell() const {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Tell on closed DirectVersionedRandomAccessFile");
  }
  return stream_pos_;
}

arrow::Status DirectVersionedRandomAccessFile::Seek(int64_t position) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Seek on closed DirectVersionedRandomAccessFile");
  }
  if (position < 0) {
    return arrow::Status::Invalid("Negative seek position");
  }
  stream_pos_ = position;
  return arrow::Status::OK();
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::GetSize() {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("GetSize on closed DirectVersionedRandomAccessFile");
  }
  if (read_state_ && read_state_->observer) {
    read_state_->observer->RecordGetSize();
  }
  return origin_->file_size();
}

arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>>
DirectVersionedRandomAccessFile::ReadMetadata() {
  if (closed()) {
    return arrow::Status::Invalid("ReadMetadata on closed file");
  }
  return origin_->ReadMetadata();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> DirectVersionedRandomAccessFile::Read(
    int64_t nbytes) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Read on closed DirectVersionedRandomAccessFile");
  }
  ARROW_ASSIGN_OR_RAISE(auto buf, ReadAt(stream_pos_, nbytes, /*allow_short_read=*/true));
  stream_pos_ += buf->size();
  return buf;
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::Read(int64_t nbytes, void* out) {
  std::lock_guard lock(stream_mutex_);
  ARROW_ASSIGN_OR_RAISE(auto bytes_read, ReadAt(stream_pos_, nbytes, out));
  stream_pos_ += bytes_read;
  return bytes_read;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed DirectVersionedRandomAccessFile");
  }
  detail::ReadContext ctx;
  const detail::ReadContext* ctx_ptr = nullptr;
  if (read_state_) {
    ctx.is_footer_phase = read_state_->is_footer_phase.load(std::memory_order_acquire);
    ctx.observer = read_state_->observer.get();
    ctx_ptr = &ctx;
    if (ctx.observer != nullptr) {
      ctx.observer->RecordLogicalRead(nbytes);
    }
  }
  ARROW_ASSIGN_OR_RAISE(
      const int64_t max_expected,
      detail::ValidateOriginReadWindow(position, nbytes, origin_->file_size(), allow_short_read));
  if (max_expected == 0) {
    return arrow::AllocateBuffer(0, io_context_.pool());
  }
  ARROW_ASSIGN_OR_RAISE(
      auto buf, InvokeOriginReadAt(*origin_, position, nbytes, allow_short_read, ctx_ptr));
  ARROW_RETURN_NOT_OK(
      detail::ValidateOriginReturnedBuffer(buf, nbytes, max_expected, allow_short_read));
  return buf;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true);
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read, void* out) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed DirectVersionedRandomAccessFile");
  }
  detail::ReadContext ctx;
  const detail::ReadContext* ctx_ptr = nullptr;
  if (read_state_) {
    ctx.is_footer_phase = read_state_->is_footer_phase.load(std::memory_order_acquire);
    ctx.observer = read_state_->observer.get();
    ctx_ptr = &ctx;
    if (ctx.observer != nullptr) {
      ctx.observer->RecordLogicalRead(nbytes);
    }
  }
  ARROW_ASSIGN_OR_RAISE(
      const int64_t max_expected,
      detail::ValidateOriginReadWindow(position, nbytes, origin_->file_size(), allow_short_read));
  if (max_expected == 0) {
    return 0;
  }
  if (!out) {
    return arrow::Status::Invalid("ReadAt requires an output buffer");
  }
  ARROW_ASSIGN_OR_RAISE(
      const int64_t bytes_read,
      InvokeOriginReadAtInto(*origin_, position, max_expected, allow_short_read, out, ctx_ptr));
  ARROW_RETURN_NOT_OK(
      detail::ValidateOriginReturnedLength(bytes_read, nbytes, max_expected, allow_short_read));
  return bytes_read;
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, void* out) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true, out);
}

arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> OpenVersionedRandomAccessFile(
    std::shared_ptr<OriginVersionHandle> origin,
    std::shared_ptr<VersionedBlockCache> cache,
    CacheOpenOptions options,
    arrow::io::IOContext io_context) {
  if (!origin) {
    return arrow::Status::Invalid("A version handle is required");
  }
  if (options.bypass_cache) {
    return std::make_shared<DirectVersionedRandomAccessFile>(
        std::move(origin), std::move(io_context));
  }
  if (!cache) {
    return arrow::Status::Invalid("A cache is required unless bypass is enabled");
  }
  return std::make_shared<CachedRandomAccessFile>(
      std::move(origin), std::move(cache), std::move(io_context));
}

}  // namespace prc
