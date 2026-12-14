#include "versioned_block_cache.hpp"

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

uint32_t ComputeCrc32c(const uint8_t* data, size_t length) {
#if defined(_M_X64) || defined(__x86_64__)
  if (HasHardwareSse42()) {
    uint64_t crc = 0xFFFFFFFFU;
    size_t i = 0;
    for (; i + 8 <= length; i += 8) {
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

size_t ObjectIdKeyHash::operator()(const ObjectIdKey& k) const noexcept {
  uint64_t h = SplitMix64(std::hash<std::string>{}(k.ns));
  h = SplitMix64(h ^ std::hash<std::string>{}(k.object_key));
  return static_cast<size_t>(h);
}

size_t ObjectVersionKeyHash::operator()(const ObjectVersionKey& k) const noexcept {
  uint64_t h = SplitMix64(std::hash<std::string>{}(k.ns));
  h = SplitMix64(h ^ std::hash<std::string>{}(k.object_key));
  h = SplitMix64(h ^ std::hash<std::string>{}(k.immutable_version));
  return static_cast<size_t>(h);
}

void QueryStatsTracker::UpdateMaxUs(std::atomic<int64_t>& target_us, double val_ms) {
  const int64_t us = static_cast<int64_t>(std::llround(std::max(0.0, val_ms) * 1000.0));
  int64_t prev = target_us.load(std::memory_order_relaxed);
  while (us > prev &&
         !target_us.compare_exchange_weak(prev, us, std::memory_order_relaxed)) {
  }
}

void QueryStatsTracker::RecordInflightWait(int64_t served_bytes, double wait_ms) {
  inflight_wait_hits_.fetch_add(1, std::memory_order_relaxed);
  inflight_wait_bytes_.fetch_add(served_bytes, std::memory_order_relaxed);
  const int64_t add_us =
      static_cast<int64_t>(std::llround(std::max(0.0, wait_ms) * 1000.0));
  inflight_wait_us_.fetch_add(add_us, std::memory_order_relaxed);
}

void QueryStatsTracker::RecordInflightWaitFailure(double wait_ms) {
  inflight_wait_failures_.fetch_add(1, std::memory_order_relaxed);
  const int64_t add_us =
      static_cast<int64_t>(std::llround(std::max(0.0, wait_ms) * 1000.0));
  inflight_wait_us_.fetch_add(add_us, std::memory_order_relaxed);
}

void QueryStatsTracker::RecordRemoteObservation(const RemoteReadObservation& obs) {
  remote_total_gets_.fetch_add(1, std::memory_order_relaxed);
  remote_total_bytes_.fetch_add(obs.actual_bytes, std::memory_order_relaxed);
  if (obs.is_footer_phase) {
    remote_footer_gets_.fetch_add(1, std::memory_order_relaxed);
    remote_footer_bytes_.fetch_add(obs.actual_bytes, std::memory_order_relaxed);
  } else {
    remote_data_gets_.fetch_add(1, std::memory_order_relaxed);
    remote_data_bytes_.fetch_add(obs.actual_bytes, std::memory_order_relaxed);
  }
  if (obs.slot_wait_ms > 0.0) {
    remote_slot_waits_.fetch_add(1, std::memory_order_relaxed);
    UpdateMaxUs(max_remote_slot_wait_us_, obs.slot_wait_ms);
  }
  if (obs.host_read_overrun) {
    host_read_overrun_count_.fetch_add(1, std::memory_order_relaxed);
    UpdateMaxUs(max_host_read_overrun_us_, obs.host_read_overrun_ms);
  }
  if (obs.wakeup_late_increments > 0) {
    wakeup_late_count_.fetch_add(obs.wakeup_late_increments, std::memory_order_relaxed);
  }
  UpdateMaxUs(max_wakeup_overshoot_us_, obs.max_wakeup_overshoot_ms);

  int prev_inf = max_observed_backend_inflight_.load(std::memory_order_relaxed);
  while (obs.inflight_at_entry > prev_inf &&
         !max_observed_backend_inflight_.compare_exchange_weak(
             prev_inf, obs.inflight_at_entry, std::memory_order_relaxed)) {
  }
}

QueryStatsSnapshot QueryStatsTracker::Snapshot() const {
  QueryStatsSnapshot s;
  s.logical_read_calls = logical_read_calls_.load(std::memory_order_relaxed);
  s.logical_read_bytes = logical_read_bytes_.load(std::memory_order_relaxed);
  s.get_size_calls = get_size_calls_.load(std::memory_order_relaxed);

  s.block_lookups = block_lookups_.load(std::memory_order_relaxed);
  s.cache_resident_hits = cache_resident_hits_.load(std::memory_order_relaxed);
  s.cache_resident_hit_bytes = cache_resident_hit_bytes_.load(std::memory_order_relaxed);
  s.inflight_wait_hits = inflight_wait_hits_.load(std::memory_order_relaxed);
  s.inflight_wait_failures = inflight_wait_failures_.load(std::memory_order_relaxed);
  s.inflight_wait_bytes = inflight_wait_bytes_.load(std::memory_order_relaxed);
  s.inflight_wait_ms =
      static_cast<double>(inflight_wait_us_.load(std::memory_order_relaxed)) / 1000.0;
  s.cache_misses_claimed = cache_misses_claimed_.load(std::memory_order_relaxed);
  s.cache_miss_claimed_block_bytes =
      cache_miss_claimed_block_bytes_.load(std::memory_order_relaxed);
  s.bypass_blocks = bypass_blocks_.load(std::memory_order_relaxed);

  s.crc_corrupt_detected = crc_corrupt_detected_.load(std::memory_order_relaxed);
  s.crc_repaired_blocks = crc_repaired_blocks_.load(std::memory_order_relaxed);

  s.coalesced_hole_bytes = coalesced_hole_bytes_.load(std::memory_order_relaxed);
  s.block_align_extra_bytes = block_align_extra_bytes_.load(std::memory_order_relaxed);

  s.remote_total_gets = remote_total_gets_.load(std::memory_order_relaxed);
  s.remote_total_bytes = remote_total_bytes_.load(std::memory_order_relaxed);
  s.remote_failed_gets = remote_failed_gets_.load(std::memory_order_relaxed);
  s.remote_footer_gets = remote_footer_gets_.load(std::memory_order_relaxed);
  s.remote_footer_bytes = remote_footer_bytes_.load(std::memory_order_relaxed);
  s.remote_data_gets = remote_data_gets_.load(std::memory_order_relaxed);
  s.remote_data_bytes = remote_data_bytes_.load(std::memory_order_relaxed);

  s.remote_slot_waits = remote_slot_waits_.load(std::memory_order_relaxed);
  s.max_remote_slot_wait_ms =
      static_cast<double>(max_remote_slot_wait_us_.load(std::memory_order_relaxed)) / 1000.0;
  s.host_read_overrun_count = host_read_overrun_count_.load(std::memory_order_relaxed);
  s.max_host_read_overrun_ms =
      static_cast<double>(max_host_read_overrun_us_.load(std::memory_order_relaxed)) / 1000.0;
  s.wakeup_late_count = wakeup_late_count_.load(std::memory_order_relaxed);
  s.max_wakeup_overshoot_ms =
      static_cast<double>(max_wakeup_overshoot_us_.load(std::memory_order_relaxed)) / 1000.0;
  s.max_observed_backend_inflight =
      max_observed_backend_inflight_.load(std::memory_order_relaxed);
  return s;
}

MemoryOriginHandle::MemoryOriginHandle(std::string ns,
                                       std::string object_key,
                                       std::string immutable_version,
                                       std::shared_ptr<arrow::Buffer> payload)
    : ns_(std::move(ns)),
      object_key_(std::move(object_key)),
      immutable_version_(std::move(immutable_version)),
      payload_(std::move(payload)) {
  if (!payload_) {
    throw std::invalid_argument("MemoryOriginHandle payload cannot be null");
  }
}

void MemoryOriginHandle::SetReadHook(ReadHook hook) {
  std::lock_guard<std::mutex> lk(hook_mutex_);
  read_hook_ = std::move(hook);
}

void MemoryOriginHandle::ClearReadHook() {
  std::lock_guard<std::mutex> lk(hook_mutex_);
  read_hook_ = nullptr;
}

std::vector<std::pair<int64_t, int64_t>> MemoryOriginHandle::SnapshotReadLog() const {
  std::lock_guard<std::mutex> lk(log_mutex_);
  return read_log_;
}

void MemoryOriginHandle::ResetCountersForTesting() {
  total_reads_.store(0, std::memory_order_release);
  failed_reads_.store(0, std::memory_order_release);
  total_bytes_read_.store(0, std::memory_order_release);
  std::lock_guard<std::mutex> lk(log_mutex_);
  read_log_.clear();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> MemoryOriginHandle::ReadAt(
    int64_t offset,
    int64_t length,
    bool allow_short_read,
    bool is_footer_phase,
    QueryStatsTracker* query_stats) {
  if (offset < 0 || length < 0) {
    return arrow::Status::Invalid("Negative offset or length in MemoryOriginHandle::ReadAt");
  }
  if (length == 0) {
    return arrow::AllocateBuffer(0);
  }
  if (missing_generation_.load(std::memory_order_acquire)) {
    failed_reads_.fetch_add(1, std::memory_order_acq_rel);
    if (query_stats != nullptr) {
      query_stats->RecordRemoteFailedGet();
    }
    return arrow::Status::KeyError("Object generation not found: ", immutable_version_);
  }

  total_reads_.fetch_add(1, std::memory_order_acq_rel);
  {
    std::lock_guard<std::mutex> lk(log_mutex_);
    read_log_.emplace_back(offset, length);
  }

  ReadHook hook_copy;
  {
    std::lock_guard<std::mutex> lk(hook_mutex_);
    hook_copy = read_hook_;
  }
  if (hook_copy) {
    auto hook_res = hook_copy(offset, length);
    if (!hook_res.ok()) {
      failed_reads_.fetch_add(1, std::memory_order_acq_rel);
      if (query_stats != nullptr) {
        query_stats->RecordRemoteFailedGet();
      }
      return hook_res.status();
    }
    auto hooked_buf = std::move(hook_res).ValueOrDie();
    if (!allow_short_read && hooked_buf->size() < length) {
      failed_reads_.fetch_add(1, std::memory_order_acq_rel);
      if (query_stats != nullptr) {
        query_stats->RecordRemoteFailedGet();
      }
      return arrow::Status::IOError("Short read from MemoryOriginHandle hook");
    }
    total_bytes_read_.fetch_add(hooked_buf->size(), std::memory_order_acq_rel);
    if (query_stats != nullptr) {
      RemoteReadObservation obs;
      obs.is_footer_phase = is_footer_phase;
      obs.requested_bytes = length;
      obs.actual_bytes = hooked_buf->size();
      obs.inflight_at_entry = 1;
      query_stats->RecordRemoteObservation(obs);
    }
    return hooked_buf;
  }

  const int64_t fsize = payload_->size();
  const int64_t avail = std::max<int64_t>(0, fsize - offset);
  if (!allow_short_read && length > avail) {
    failed_reads_.fetch_add(1, std::memory_order_acq_rel);
    if (query_stats != nullptr) {
      query_stats->RecordRemoteFailedGet();
    }
    return arrow::Status::IOError("Short read on MemoryOriginHandle with allow_short_read=false");
  }
  const int64_t actual = std::min(length, avail);
  ARROW_ASSIGN_OR_RAISE(auto out, arrow::AllocateBuffer(actual));
  if (actual > 0) {
    std::memcpy(out->mutable_data(), payload_->data() + offset, static_cast<size_t>(actual));
  }
  total_bytes_read_.fetch_add(actual, std::memory_order_acq_rel);

  if (query_stats != nullptr) {
    RemoteReadObservation obs;
    obs.is_footer_phase = is_footer_phase;
    obs.requested_bytes = length;
    obs.actual_bytes = actual;
    obs.inflight_at_entry = 1;
    query_stats->RecordRemoteObservation(obs);
  }
  return out;
}

SimulatedFileOriginHandle::SimulatedFileOriginHandle(
    std::string ns,
    std::string object_key,
    std::string immutable_version,
    std::shared_ptr<arrow::io::ReadableFile> base_file,
    int64_t file_size,
    std::shared_ptr<SimulatedNetworkBackend> backend)
    : ns_(std::move(ns)),
      object_key_(std::move(object_key)),
      immutable_version_(std::move(immutable_version)),
      base_file_(std::move(base_file)),
      file_size_(file_size),
      backend_(std::move(backend)) {}

arrow::Result<std::shared_ptr<SimulatedFileOriginHandle>> SimulatedFileOriginHandle::Open(
    std::string ns,
    std::string object_key,
    std::string immutable_version,
    const std::string& local_path,
    std::shared_ptr<SimulatedNetworkBackend> backend,
    arrow::MemoryPool* pool) {
  if (!backend) {
    return arrow::Status::Invalid("SimulatedFileOriginHandle requires non-null backend");
  }
  ARROW_ASSIGN_OR_RAISE(auto base, arrow::io::ReadableFile::Open(local_path, pool));
  ARROW_ASSIGN_OR_RAISE(int64_t fsize, base->GetSize());
  return std::shared_ptr<SimulatedFileOriginHandle>(new SimulatedFileOriginHandle(
      std::move(ns),
      std::move(object_key),
      std::move(immutable_version),
      std::move(base),
      fsize,
      std::move(backend)));
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SimulatedFileOriginHandle::ReadAt(
    int64_t offset,
    int64_t length,
    bool allow_short_read,
    bool is_footer_phase,
    QueryStatsTracker* query_stats) {
  if (offset < 0 || length < 0) {
    return arrow::Status::Invalid("Negative offset or length in SimulatedFileOriginHandle::ReadAt");
  }
  if (length == 0) {
    return arrow::AllocateBuffer(0);
  }
  RemoteReadObservation obs;
  auto res = backend_->ExecuteReadAt(
      base_file_, offset, length, allow_short_read, is_footer_phase, &obs);
  if (!res.ok()) {
    if (query_stats != nullptr) {
      query_stats->RecordRemoteFailedGet();
    }
    return res.status();
  }
  if (query_stats != nullptr) {
    query_stats->RecordRemoteObservation(obs);
  }
  return res;
}

arrow::Status VersionedObjectStore::PublishVersion(
    std::shared_ptr<OriginVersionHandle> handle) {
  if (!handle) {
    return arrow::Status::Invalid("PublishVersion requires non-null handle");
  }
  ObjectVersionKey vkey{handle->ns(), handle->object_key(), handle->immutable_version()};
  ObjectIdKey okey{handle->ns(), handle->object_key()};

  std::lock_guard<std::mutex> lk(mutex_);
  auto vit = by_version_.find(vkey);
  if (vit != by_version_.end() && vit->second.get() != handle.get()) {
    return arrow::Status::AlreadyExists(
        "Immutable object version already bound to another handle: ",
        handle->ns(),
        "/",
        handle->object_key(),
        "@",
        handle->immutable_version());
  }
  if (vit == by_version_.end()) {
    by_version_.emplace(std::move(vkey), handle);
  }
  active_by_name_[std::move(okey)] = std::move(handle);
  return arrow::Status::OK();
}

arrow::Result<std::shared_ptr<OriginVersionHandle>> VersionedObjectStore::OpenCurrent(
    const std::string& ns, const std::string& object_key) const {
  std::lock_guard<std::mutex> lk(mutex_);
  const auto it = active_by_name_.find(ObjectIdKey{ns, object_key});
  if (it == active_by_name_.end()) {
    return arrow::Status::KeyError("Object not found: ", ns, "/", object_key);
  }
  return it->second;
}

arrow::Result<std::shared_ptr<OriginVersionHandle>> VersionedObjectStore::OpenVersion(
    const std::string& ns,
    const std::string& object_key,
    const std::string& immutable_version) const {
  std::lock_guard<std::mutex> lk(mutex_);
  const auto it = by_version_.find(ObjectVersionKey{ns, object_key, immutable_version});
  if (it == by_version_.end()) {
    return arrow::Status::KeyError(
        "Object version not found: ", ns, "/", object_key, "@", immutable_version);
  }
  return it->second;
}

VersionedBlockCache::VersionedBlockCache(BlockCacheConfig config) : config_(config) {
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

void VersionedBlockCache::SetBeforePublishHookForTesting(
    std::function<void(size_t claim_idx)> hook) {
  std::lock_guard<std::mutex> lk(test_hook_mutex_);
  before_publish_hook_ = std::move(hook);
}

void VersionedBlockCache::SetAfterSpanPinHookForTesting(std::function<void()> hook) {
  std::lock_guard<std::mutex> lk(test_hook_mutex_);
  after_span_pin_hook_ = std::move(hook);
}

void VersionedBlockCache::RecordExpectedCrcLocked(const BlockKey& key,
                                                  uint32_t expected_crc) {
  // Never overwrite an already-recorded immutable expected CRC; throws on OOM before eviction.
  expected_crc_map_.try_emplace(key, expected_crc);
}

bool VersionedBlockCache::LookupExpectedCrcLocked(const BlockKey& key,
                                                  uint32_t* out_crc) const {
  auto it = expected_crc_map_.find(key);
  if (it == expected_crc_map_.end()) {
    return false;
  }
  *out_crc = it->second;
  return true;
}

void VersionedBlockCache::EraseGhostSlotLocked(MapType::iterator it) noexcept {
  if (it != map_.end() && it->second.in_ghost) {
    ghost_fifo_.erase(it->second.ghost_it);
    map_.erase(it);
  }
}

void VersionedBlockCache::DemoteSmallToGhostLocked(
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

void VersionedBlockCache::RemoveEntryLocked(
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

bool VersionedBlockCache::EvictMOneLocked() noexcept {
  const size_t max_steps = main_fifo_.size() * 4 + 1;
  for (size_t step = 0; step < max_steps && !main_fifo_.empty(); ++step) {
    auto head_it = main_fifo_.begin();
    auto map_it = map_.find(*head_it);
    if (map_it == map_.end() || map_it->second.in_ghost || !map_it->second.entry) {
      main_fifo_.erase(head_it);
      continue;
    }
    auto entry = map_it->second.entry;
    if (entry->pin_count > 0) {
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

bool VersionedBlockCache::EvictSOneLocked() noexcept {
  const size_t n = small_fifo_.size();
  for (size_t step = 0; step < n && !small_fifo_.empty(); ++step) {
    auto head_it = small_fifo_.begin();
    auto map_it = map_.find(*head_it);
    if (map_it == map_.end() || map_it->second.in_ghost || !map_it->second.entry) {
      small_fifo_.erase(head_it);
      continue;
    }
    auto& entry = map_it->second.entry;
    if (entry->pin_count > 0) {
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

void VersionedBlockCache::EvictUntilFitLocked(int64_t need_bytes,
                                              int64_t incoming_small_bytes) noexcept {
  while (used_bytes_ + need_bytes > config_.max_bytes && resident_blocks_ > 0) {
    if (config_.policy == EvictionPolicy::kLru) {
      bool removed = false;
      for (auto rit = lru_list_.rbegin(); rit != lru_list_.rend(); ++rit) {
        auto it = map_.find(*rit);
        if (it != map_.end() && !it->second.in_ghost && it->second.entry &&
            it->second.entry->pin_count == 0) {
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

void VersionedBlockCache::InsertBlockLocked(const BlockKey& key,
                                            std::shared_ptr<arrow::Buffer> block_buf,
                                            uint32_t crc,
                                            QueryStatsTracker* query_stats) {
  const int64_t sz = block_buf->size();
  if (config_.max_bytes <= 0 || sz > config_.max_bytes) {
    ++bypass_count_;
    if (query_stats != nullptr) {
      query_stats->RecordBypassBlock();
    }
    return;
  }

  // Pre-allocate CacheEntry (including key copy), list node, and map node handle BEFORE eviction!
  auto entry = std::make_shared<CacheEntry>();
  entry->key = key;
  std::list<BlockKey> staged_node;
  staged_node.push_back(key);
  MapType staged_map;
  staged_map.emplace(key, CacheSlot{entry, {}, false});
  auto map_nh = staged_map.extract(staged_map.begin());
  map_.reserve(map_.size() + 1);

  // Everything from this point onward (eviction + insertion + queue splice) is zero-allocation!
  bool hit_ghost = false;
  auto existing = map_.find(key);
  if (existing != map_.end()) {
    if (existing->second.in_ghost) {
      hit_ghost = true;
      EraseGhostSlotLocked(existing);
    } else if (existing->second.entry && existing->second.entry->pin_count > 0) {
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
    if (query_stats != nullptr) {
      query_stats->RecordBypassBlock();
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

void VersionedBlockCache::ReleaseEntriesPinLocked(
    std::vector<std::shared_ptr<CacheEntry>>* entries) noexcept {
  for (auto& e : *entries) {
    if (e && e->pin_count > 0) {
      --e->pin_count;
      pinned_bytes_ -= e->size_bytes;
    }
  }
  entries->clear();
}

arrow::Status VersionedBlockCache::CompleteInflightAndInsert(
    const std::shared_ptr<InflightEntry>& inf,
    std::shared_ptr<arrow::Buffer> block_buf,
    uint32_t crc,
    QueryStatsTracker* query_stats) {
  bool crc_mismatch = false;
  {
    std::lock_guard<std::mutex> lk(mutex_);
    // Record immutable CRC32C on first clean cacheable fetch; reject any later fetch that disagrees!
    if (config_.max_bytes > 0 && block_buf->size() <= config_.max_bytes) {
      RecordExpectedCrcLocked(inf->key, crc);
    }
    uint32_t expected_crc = 0;
    if (LookupExpectedCrcLocked(inf->key, &expected_crc) && crc != expected_crc) {
      crc_mismatch = true;
    } else {
      InsertBlockLocked(inf->key, block_buf, crc, query_stats);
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

void VersionedBlockCache::AbortSingleInflightNoAlloc(InflightEntry* inf) noexcept {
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

void VersionedBlockCache::AbortClaimRangeNoAlloc(const ClaimSlot* slots,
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

void VersionedBlockCache::FailSingleInflightWithStatus(InflightEntry* inf,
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

void VersionedBlockCache::FailClaimRangeWithStatus(const ClaimSlot* slots,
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

arrow::Result<std::shared_ptr<arrow::Buffer>> VersionedBlockCache::RepairCorruptedBlock(
    const std::shared_ptr<CacheEntry>& bad_entry,
    int64_t served_len,
    const std::shared_ptr<OriginVersionHandle>& origin,
    bool is_footer_phase,
    QueryStatsTracker* query_stats) {
  const BlockKey& key = bad_entry->key;
  const int64_t expected_size = bad_entry->size_bytes;
  uint32_t expected_crc = bad_entry->crc32c;

  std::shared_ptr<CacheEntry> replacement_hit;
  std::shared_ptr<InflightEntry> repair_inf;
  bool is_repair_owner = false;

  {
    std::lock_guard<std::mutex> lk(mutex_);
    // Persist original immutable CRC32C so all concurrent & retry paths verify against it.
    RecordExpectedCrcLocked(key, expected_crc);
    (void)LookupExpectedCrcLocked(key, &expected_crc);

    auto it = map_.find(key);
    if (it != map_.end() && !it->second.in_ghost &&
        it->second.entry.get() == bad_entry.get()) {
      RemoveEntryLocked(it->second.entry);
      ++crc_corrupt_evictions_;
      if (query_stats != nullptr) {
        query_stats->RecordCrcCorruptDetected();
      }
    } else if (it != map_.end() && !it->second.in_ghost && it->second.entry) {
      if (it->second.entry->crc32c != expected_crc ||
          it->second.entry->size_bytes != expected_size) {
        // Immediately evict mismatched replacement under mutex_ so no reader can ever hit it.
        RemoveEntryLocked(it->second.entry);
        ++crc_corrupt_evictions_;
      } else {
        replacement_hit = it->second.entry;
        if (config_.policy == EvictionPolicy::kLru) {
          lru_list_.splice(lru_list_.begin(), lru_list_, replacement_hit->queue_it);
        } else {
          replacement_hit->freq = std::min(replacement_hit->freq + 1, 3);
        }
      }
    }

    if (!replacement_hit) {
      auto inf_it = inflight_map_.find(key);
      if (inf_it != inflight_map_.end()) {
        repair_inf = inf_it->second;
      } else {
        auto staged_inf = std::make_shared<InflightEntry>();
        staged_inf->key = key;
        staged_inf->expected_size = expected_size;
        inflight_map_[key] = staged_inf;
        repair_inf = std::move(staged_inf);
        is_repair_owner = true;
      }
    }
  }

  if (replacement_hit) {
    const uint32_t crc = ComputeCrc32c(replacement_hit->data->data(),
                                       static_cast<size_t>(replacement_hit->size_bytes));
    if (crc == replacement_hit->crc32c && crc == expected_crc &&
        replacement_hit->size_bytes == expected_size) {
      if (query_stats != nullptr) {
        query_stats->RecordResidentHit(served_len);
      }
      return replacement_hit->data;
    }
    {
      std::lock_guard<std::mutex> lk(mutex_);
      auto it = map_.find(key);
      if (it != map_.end() && !it->second.in_ghost &&
          it->second.entry.get() == replacement_hit.get()) {
        RemoveEntryLocked(it->second.entry);
        ++crc_corrupt_evictions_;
      }
    }
    return arrow::Status::IOError(
        "Concurrent replacement block failed expected immutable CRC32C");
  }

  if (!is_repair_owner) {
    const auto t0 = SteadyClock::now();
    std::unique_lock<std::mutex> ilk(repair_inf->mtx);
    struct WaiterCountGuard {
      std::atomic<size_t>* counter;
      ~WaiterCountGuard() { counter->fetch_sub(1, std::memory_order_acq_rel); }
    };
    active_inflight_waiters_.fetch_add(1, std::memory_order_acq_rel);
    {
      WaiterCountGuard wguard{&active_inflight_waiters_};
      repair_inf->cv.wait(ilk, [&]() { return repair_inf->done; });
    }
    bool waiter_aborted = repair_inf->aborted;
    arrow::Status st = repair_inf->status;
    std::shared_ptr<arrow::Buffer> repaired = repair_inf->buffer;
    ilk.unlock();
    const double wait_ms =
        std::chrono::duration<double, std::milli>(SteadyClock::now() - t0).count();
    if (waiter_aborted) {
      if (query_stats != nullptr) {
        query_stats->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Aborted inflight block repair");
    }
    if (!st.ok()) {
      if (query_stats != nullptr) {
        query_stats->RecordInflightWaitFailure(wait_ms);
      }
      return st;
    }
    if (!repaired || repaired->size() != expected_size ||
        ComputeCrc32c(repaired->data(), static_cast<size_t>(repaired->size())) != expected_crc) {
      if (query_stats != nullptr) {
        query_stats->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Waited block failed expected immutable CRC32C");
    }
    if (query_stats != nullptr) {
      query_stats->RecordInflightWait(served_len, wait_ms);
    }
    return repaired;
  }

  bool published = false;
  struct RepairGuard {
    VersionedBlockCache* self;
    InflightEntry* inf;
    bool* published_flag;
    ~RepairGuard() noexcept {
      if (!*published_flag) {
        self->AbortSingleInflightNoAlloc(inf);
      }
    }
  } guard{this, repair_inf.get(), &published};

  auto fetch_res = origin->ReadAt(
      key.block_offset, expected_size, /*allow_short_read=*/false, is_footer_phase, query_stats);
  if (!fetch_res.ok()) {
    FailSingleInflightWithStatus(repair_inf.get(), fetch_res.status());
    published = true;
    return fetch_res.status();
  }
  auto raw_buf = std::move(fetch_res).ValueOrDie();
  if (raw_buf->size() != expected_size) {
    auto st = arrow::Status::IOError("Short read during CRC32C block repair");
    FailSingleInflightWithStatus(repair_inf.get(), st);
    published = true;
    return st;
  }

  auto owned_res = arrow::AllocateBuffer(expected_size);
  if (!owned_res.ok()) {
    FailSingleInflightWithStatus(repair_inf.get(), owned_res.status());
    published = true;
    return owned_res.status();
  }
  std::shared_ptr<arrow::Buffer> fresh_buf = std::move(owned_res).ValueOrDie();
  if (expected_size > 0) {
    std::memcpy(
        fresh_buf->mutable_data(), raw_buf->data(), static_cast<size_t>(expected_size));
  }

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
      CompleteInflightAndInsert(repair_inf, fresh_buf, fresh_crc, query_stats));
  published = true;
  if (query_stats != nullptr) {
    query_stats->RecordClaimedMiss(expected_size, served_len);
    query_stats->RecordCrcRepairedBlock();
  }
  return fresh_buf;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> VersionedBlockCache::ReadRange(
    const std::shared_ptr<OriginVersionHandle>& origin,
    int64_t position,
    int64_t nbytes,
    bool allow_short_read,
    bool is_footer_phase,
    QueryStatsTracker* query_stats) {
  if (query_stats != nullptr) {
    query_stats->RecordLogicalRead(nbytes);
  }
  if (position < 0 || nbytes < 0) {
    return arrow::Status::Invalid("Negative position or nbytes in ReadRange");
  }

  const int64_t file_size = origin->file_size();
  if (position >= file_size) {
    if (nbytes == 0 || allow_short_read) {
      return arrow::AllocateBuffer(0);
    }
    return arrow::Status::IOError("ReadRange past EOF with allow_short_read=false");
  }

  const int64_t avail = file_size - position;
  if (!allow_short_read && nbytes > avail) {
    return arrow::Status::IOError("Short read encountered with allow_short_read=false");
  }
  const int64_t to_read = std::min(nbytes, avail);
  if (to_read == 0) {
    return arrow::AllocateBuffer(0);
  }

  ARROW_ASSIGN_OR_RAISE(auto out_buf, arrow::AllocateBuffer(to_read));
  uint8_t* out_ptr = out_buf->mutable_data();

  const int64_t first_block = position / config_.block_size;
  const int64_t last_block = (position + to_read - 1) / config_.block_size;
  if (query_stats != nullptr) {
    query_stats->AddBlockLookups(last_block - first_block + 1);
  }

  struct HitSlot {
    int64_t block_idx = 0;
    int64_t block_offset = 0;
    int64_t served_len = 0;
    bool crc_verified_clean = false;
    std::shared_ptr<CacheEntry> entry;
  };
  struct WaitSlot {
    int64_t block_offset = 0;
    int64_t served_len = 0;
    std::shared_ptr<InflightEntry> inf;
  };

  std::vector<HitSlot> hits;
  std::vector<WaitSlot> waits;
  std::vector<ClaimSlot> claims;
  std::vector<int64_t> claim_served_lens;

  const size_t span_blocks = static_cast<size_t>(last_block - first_block + 1);
  hits.reserve(span_blocks);
  waits.reserve(span_blocks);
  claims.reserve(span_blocks);
  claim_served_lens.reserve(span_blocks);

  // Zero-allocation RAII guard installed BEFORE entering classification lock.
  size_t published_idx = 0;
  struct ClaimGuard {
    VersionedBlockCache* self;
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
      if (hit_it != map_.end() && !hit_it->second.in_ghost && hit_it->second.entry) {
        auto entry = hit_it->second.entry;
        if (config_.policy == EvictionPolicy::kLru) {
          lru_list_.splice(lru_list_.begin(), lru_list_, entry->queue_it);
        } else {
          entry->freq = std::min(entry->freq + 1, 3);
        }
        hits.push_back(HitSlot{b, b_off, served_len, false, std::move(entry)});
        continue;
      }

      auto inf_it = inflight_map_.find(key);
      if (inf_it != inflight_map_.end()) {
        saw_foreign_inflight = true;
        waits.push_back(WaitSlot{b_off, served_len, inf_it->second});
        continue;
      }

      auto inf = std::make_shared<InflightEntry>();
      inf->key = std::move(key);
      inf->expected_size = b_size;
      // Push into pre-reserved claims BEFORE publishing into inflight_map_.
      claims.push_back(ClaimSlot{b, b_off, b_size, saw_foreign_inflight, inf});
      claim_served_lens.push_back(served_len);
      try {
        inflight_map_[inf->key] = inf;
      } catch (...) {
        claims.pop_back();
        claim_served_lens.pop_back();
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
      VersionedBlockCache* self;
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

    std::function<void()> after_pin_hook;
    std::function<void(size_t)> before_pub_hook;
    {
      std::lock_guard<std::mutex> hlk(test_hook_mutex_);
      after_pin_hook = after_span_pin_hook_;
      before_pub_hook = before_publish_hook_;
    }
    if (after_pin_hook) {
      after_pin_hook();
    }

    auto fail_remaining_with = [&](const arrow::Status& st) -> arrow::Status {
      FailClaimRangeWithStatus(claims.data(), published_idx, claims.size(), st);
      published_idx = claims.size();
      return st;
    };

    for (auto& sp : spans) {
      auto res = origin->ReadAt(
          sp.offset, sp.length, /*allow_short_read=*/false, is_footer_phase, query_stats);
      if (!sp.pinned_gap_entries.empty()) {
        std::lock_guard<std::mutex> lk(mutex_);
        ReleaseEntriesPinLocked(&sp.pinned_gap_entries);
      }
      if (!res.ok()) {
        return fail_remaining_with(res.status());
      }
      auto span_buf = std::move(res).ValueOrDie();
      if (span_buf->size() < sp.length) {
        return fail_remaining_with(
            arrow::Status::IOError("Short read from origin during block fetch"));
      }
      if (sp.hole_bytes > 0 && query_stats != nullptr) {
        query_stats->AddCoalescedHoleBytes(sp.hole_bytes);
      }

      for (size_t idx = sp.begin_idx; idx < sp.end_idx; ++idx) {
        if (before_pub_hook) {
          before_pub_hook(idx);
        }
        const auto& c = claims[idx];
        auto alloc_res = arrow::AllocateBuffer(c.expected_size);
        if (!alloc_res.ok()) {
          return fail_remaining_with(alloc_res.status());
        }
        std::shared_ptr<arrow::Buffer> block_buf = std::move(alloc_res).ValueOrDie();
        if (c.expected_size > 0) {
          std::memcpy(block_buf->mutable_data(),
                      span_buf->data() + (c.block_offset - sp.offset),
                      static_cast<size_t>(c.expected_size));
        }
        const uint32_t crc =
            ComputeCrc32c(block_buf->data(), static_cast<size_t>(c.expected_size));

        // Verify expected_crc AND insert atomically under the same mutex_ in CompleteInflightAndInsert.
        auto pub_st =
            CompleteInflightAndInsert(c.inf, block_buf, crc, query_stats);
        published_idx = idx + 1;
        if (!pub_st.ok()) {
          return fail_remaining_with(pub_st);
        }
        CopyBlockOverlapToCaller(*block_buf, c.block_offset, position, to_read, out_ptr);
        if (query_stats != nullptr) {
          query_stats->RecordClaimedMiss(c.expected_size, claim_served_lens[idx]);
        }
      }
    }
  }

  // Step 3: Wait on foreign inflight blocks (deadlock-free since our claims are published).
  for (const auto& w : waits) {
    const auto t0 = SteadyClock::now();
    std::unique_lock<std::mutex> ilk(w.inf->mtx);
    struct WaiterCountGuard {
      std::atomic<size_t>* counter;
      ~WaiterCountGuard() { counter->fetch_sub(1, std::memory_order_acq_rel); }
    };
    active_inflight_waiters_.fetch_add(1, std::memory_order_acq_rel);
    {
      WaiterCountGuard wguard{&active_inflight_waiters_};
      w.inf->cv.wait(ilk, [&]() { return w.inf->done; });
    }
    bool waiter_aborted = w.inf->aborted;
    arrow::Status st = w.inf->status;
    std::shared_ptr<arrow::Buffer> block_buf = w.inf->buffer;
    ilk.unlock();
    const double wait_ms =
        std::chrono::duration<double, std::milli>(SteadyClock::now() - t0).count();
    if (waiter_aborted) {
      if (query_stats != nullptr) {
        query_stats->RecordInflightWaitFailure(wait_ms);
      }
      return arrow::Status::IOError("Aborted inflight block fetch");
    }
    if (!st.ok()) {
      if (query_stats != nullptr) {
        query_stats->RecordInflightWaitFailure(wait_ms);
      }
      return st;
    }
    if (query_stats != nullptr) {
      query_stats->RecordInflightWait(w.served_len, wait_ms);
    }
    CopyBlockOverlapToCaller(*block_buf, w.block_offset, position, to_read, out_ptr);
  }

  // Step 4: Verify CRC32C on resident hits outside mutex_ (self-heal on corruption).
  for (const auto& h : hits) {
    const bool crc_ok =
        h.crc_verified_clean ||
        (ComputeCrc32c(h.entry->data->data(), static_cast<size_t>(h.entry->size_bytes)) ==
         h.entry->crc32c);
    if (crc_ok) {
      if (query_stats != nullptr) {
        query_stats->RecordResidentHit(h.served_len);
      }
      CopyBlockOverlapToCaller(*h.entry->data, h.block_offset, position, to_read, out_ptr);
    } else {
      ARROW_ASSIGN_OR_RAISE(
          auto repaired_buf,
          RepairCorruptedBlock(h.entry, h.served_len, origin, is_footer_phase, query_stats));
      CopyBlockOverlapToCaller(*repaired_buf, h.block_offset, position, to_read, out_ptr);
    }
  }

  return out_buf;
}

bool VersionedBlockCache::CorruptBlockForTesting(const BlockKey& key,
                                                 int64_t byte_offset_in_block,
                                                 uint8_t xor_mask) {
  if (xor_mask == 0U) {
    return false;
  }
  std::lock_guard<std::mutex> lk(mutex_);
  auto it = map_.find(key);
  if (it == map_.end() || it->second.in_ghost || !it->second.entry) {
    return false;
  }
  const auto& old_entry = it->second.entry;
  if (old_entry->pin_count > 0 || byte_offset_in_block < 0 ||
      byte_offset_in_block >= old_entry->size_bytes) {
    return false;
  }

  auto copy_res = arrow::AllocateBuffer(old_entry->size_bytes);
  if (!copy_res.ok()) {
    return false;
  }
  std::shared_ptr<arrow::Buffer> bad_buf = std::move(copy_res).ValueOrDie();
  std::memcpy(bad_buf->mutable_data(),
              old_entry->data->data(),
              static_cast<size_t>(old_entry->size_bytes));
  bad_buf->mutable_data()[byte_offset_in_block] ^= xor_mask;

  auto bad_entry = std::make_shared<CacheEntry>(*old_entry);
  bad_entry->data = std::move(bad_buf);
  it->second.entry = std::move(bad_entry);
  return true;
}

bool VersionedBlockCache::ContainsBlock(const BlockKey& key) const {
  std::lock_guard<std::mutex> lk(mutex_);
  auto it = map_.find(key);
  return it != map_.end() && !it->second.in_ghost && it->second.entry != nullptr;
}

bool VersionedBlockCache::DebugInspectBlockForTesting(const BlockKey& key,
                                                      bool* in_small,
                                                      bool* in_main,
                                                      bool* in_ghost,
                                                      int* freq) const {
  std::lock_guard<std::mutex> lk(mutex_);
  auto it = map_.find(key);
  if (it == map_.end()) {
    return false;
  }
  if (it->second.in_ghost) {
    if (in_small) *in_small = false;
    if (in_main) *in_main = false;
    if (in_ghost) *in_ghost = true;
    if (freq) *freq = 0;
    return true;
  }
  const auto& e = it->second.entry;
  if (!e) {
    return false;
  }
  const bool is_s3 = (config_.policy == EvictionPolicy::kS3Fifo);
  if (in_small) *in_small = is_s3 && e->in_small;
  if (in_main) *in_main = is_s3 && !e->in_small;
  if (in_ghost) *in_ghost = false;
  if (freq) *freq = e->freq;
  return true;
}

std::vector<BlockKey> VersionedBlockCache::DebugQueueOrderForTesting(
    const std::string& which) const {
  std::lock_guard<std::mutex> lk(mutex_);
  const std::list<BlockKey>* lst = nullptr;
  if (which == "small") {
    lst = &small_fifo_;
  } else if (which == "main") {
    lst = &main_fifo_;
  } else if (which == "ghost") {
    lst = &ghost_fifo_;
  } else {
    lst = &lru_list_;
  }
  return std::vector<BlockKey>(lst->begin(), lst->end());
}

size_t VersionedBlockCache::CountResidentBlocksForObject(
    const std::string& ns,
    const std::string& object_key,
    const std::string& immutable_version) const {
  std::lock_guard<std::mutex> lk(mutex_);
  size_t cnt = 0;
  for (const auto& [k, slot] : map_) {
    if (!slot.in_ghost && slot.entry && k.ns == ns && k.object_key == object_key &&
        k.immutable_version == immutable_version) {
      ++cnt;
    }
  }
  return cnt;
}

CacheStatsSnapshot VersionedBlockCache::SnapshotStats() const {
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
  s.evictions = evictions_;
  s.promotions_to_main = promotions_to_main_;
  s.crc_corrupt_evictions = crc_corrupt_evictions_;
  s.bypass_count = bypass_count_;
  return s;
}

// ---------------- CachedRandomAccessFile ----------------

CachedRandomAccessFile::CachedRandomAccessFile(std::shared_ptr<OriginVersionHandle> origin,
                                               std::shared_ptr<VersionedBlockCache> cache,
                                               std::shared_ptr<QueryStatsTracker> query_stats,
                                               arrow::io::IOContext io_context)
    : origin_(std::move(origin)),
      cache_(std::move(cache)),
      query_stats_(std::move(query_stats)),
      io_context_(std::move(io_context)) {
  if (!origin_ || !cache_) {
    throw std::invalid_argument("CachedRandomAccessFile requires non-null origin and cache");
  }
}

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
  if (query_stats_) {
    query_stats_->RecordGetSize();
  }
  return origin_->file_size();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> CachedRandomAccessFile::Read(int64_t nbytes) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Read on closed CachedRandomAccessFile");
  }
  const bool footer_phase = is_footer_phase_.load(std::memory_order_acquire);
  ARROW_ASSIGN_OR_RAISE(
      auto buf,
      cache_->ReadRange(
          origin_, stream_pos_, nbytes, /*allow_short_read=*/true, footer_phase, query_stats_.get()));
  stream_pos_ += buf->size();
  return buf;
}

arrow::Result<int64_t> CachedRandomAccessFile::Read(int64_t nbytes, void* out) {
  ARROW_ASSIGN_OR_RAISE(auto buf, Read(nbytes));
  if (buf->size() > 0) {
    std::memcpy(out, buf->data(), static_cast<size_t>(buf->size()));
  }
  return buf->size();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed CachedRandomAccessFile");
  }
  const bool footer_phase = is_footer_phase_.load(std::memory_order_acquire);
  return cache_->ReadRange(
      origin_, position, nbytes, allow_short_read, footer_phase, query_stats_.get());
}

arrow::Result<std::shared_ptr<arrow::Buffer>> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true);
}

arrow::Result<int64_t> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read, void* out) {
  ARROW_ASSIGN_OR_RAISE(auto buf, ReadAt(position, nbytes, allow_short_read));
  if (buf->size() > 0) {
    std::memcpy(out, buf->data(), static_cast<size_t>(buf->size()));
  }
  return buf->size();
}

arrow::Result<int64_t> CachedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, void* out) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true, out);
}

// ---------------- DirectVersionedRandomAccessFile ----------------

DirectVersionedRandomAccessFile::DirectVersionedRandomAccessFile(
    std::shared_ptr<OriginVersionHandle> origin,
    std::shared_ptr<QueryStatsTracker> query_stats,
    arrow::io::IOContext io_context)
    : origin_(std::move(origin)),
      query_stats_(std::move(query_stats)),
      io_context_(std::move(io_context)) {
  if (!origin_) {
    throw std::invalid_argument("DirectVersionedRandomAccessFile requires non-null origin");
  }
}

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
  if (query_stats_) {
    query_stats_->RecordGetSize();
  }
  return origin_->file_size();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> DirectVersionedRandomAccessFile::Read(
    int64_t nbytes) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Read on closed DirectVersionedRandomAccessFile");
  }
  if (query_stats_) {
    query_stats_->RecordLogicalRead(nbytes);
  }
  const bool footer_phase = is_footer_phase_.load(std::memory_order_acquire);
  ARROW_ASSIGN_OR_RAISE(
      auto buf,
      origin_->ReadAt(
          stream_pos_, nbytes, /*allow_short_read=*/true, footer_phase, query_stats_.get()));
  stream_pos_ += buf->size();
  return buf;
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::Read(int64_t nbytes, void* out) {
  ARROW_ASSIGN_OR_RAISE(auto buf, Read(nbytes));
  if (buf->size() > 0) {
    std::memcpy(out, buf->data(), static_cast<size_t>(buf->size()));
  }
  return buf->size();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed DirectVersionedRandomAccessFile");
  }
  if (query_stats_) {
    query_stats_->RecordLogicalRead(nbytes);
  }
  const bool footer_phase = is_footer_phase_.load(std::memory_order_acquire);
  return origin_->ReadAt(position, nbytes, allow_short_read, footer_phase, query_stats_.get());
}

arrow::Result<std::shared_ptr<arrow::Buffer>> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true);
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read, void* out) {
  ARROW_ASSIGN_OR_RAISE(auto buf, ReadAt(position, nbytes, allow_short_read));
  if (buf->size() > 0) {
    std::memcpy(out, buf->data(), static_cast<size_t>(buf->size()));
  }
  return buf->size();
}

arrow::Result<int64_t> DirectVersionedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, void* out) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true, out);
}

}  // namespace prc
