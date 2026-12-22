#define PRC_INTERNAL_CACHE_IMPL 1
#include "versioned_block_cache.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <stdexcept>
#include <utility>

namespace prc {

namespace {

uint64_t SplitMix64(uint64_t x) noexcept {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

}  // namespace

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

arrow::Result<int64_t> InstrumentedOriginHandle::ReadAtInto(
    int64_t offset, int64_t length, bool allow_short_read, void* out,
    bool is_footer_phase, QueryStatsTracker* query_stats) {
  ARROW_ASSIGN_OR_RAISE(
      const int64_t max_expected,
      detail::ValidateOriginReadWindow(offset, length, file_size(), allow_short_read));
  if (max_expected == 0) {
    return 0;
  }
  if (out == nullptr) {
    return arrow::Status::Invalid("ReadAt requires an output buffer");
  }
  ARROW_ASSIGN_OR_RAISE(
      auto buffer, ReadAt(offset, length, allow_short_read, is_footer_phase, query_stats));
  ARROW_RETURN_NOT_OK(
      detail::ValidateOriginReturnedBuffer(buffer, length, max_expected, allow_short_read));
  if (buffer->size() > 0) {
    std::memcpy(out, buffer->data(), static_cast<size_t>(buffer->size()));
  }
  return buffer->size();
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
    const int64_t fsize = payload_->size();
    const int64_t max_expected = std::min(length, fsize - std::min(offset, fsize));
    auto hook_res = hook_copy(offset, length);
    if (!hook_res.ok()) {
      failed_reads_.fetch_add(1, std::memory_order_acq_rel);
      if (query_stats != nullptr) {
        query_stats->RecordRemoteFailedGet();
      }
      return hook_res.status();
    }
    auto hooked_buf = std::move(hook_res).ValueOrDie();
    auto check_st =
        detail::ValidateOriginReturnedBuffer(hooked_buf, length, max_expected, allow_short_read);
    if (!check_st.ok()) {
      failed_reads_.fetch_add(1, std::memory_order_acq_rel);
      if (query_stats != nullptr) {
        query_stats->RecordRemoteFailedGet();
      }
      return check_st;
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

size_t BlockCacheTestAccess::ActiveInflightWaitersForTesting(const VersionedBlockCache& cache) {
#if defined(PRC_ENABLE_TEST_HOOKS)
  return detail::ImplAccess::ImplOf(cache).active_inflight_waiters_.load(
      std::memory_order_acquire);
#else
  static_cast<void>(cache);
  return 0;
#endif
}

void BlockCacheTestAccess::SetBeforePublishHookForTesting(
    VersionedBlockCache& cache, std::function<void(size_t)> hook) {
#if defined(PRC_ENABLE_TEST_HOOKS)
  auto& impl = detail::ImplAccess::ImplOf(cache);
  std::lock_guard lock(impl.test_hook_mutex_);
  impl.before_publish_hook_ = std::move(hook);
  impl.has_test_hooks_.store(
      static_cast<bool>(impl.before_publish_hook_) || static_cast<bool>(impl.after_span_pin_hook_),
      std::memory_order_release);
#else
  static_cast<void>(cache);
  static_cast<void>(hook);
#endif
}

void BlockCacheTestAccess::SetAfterSpanPinHookForTesting(
    VersionedBlockCache& cache, std::function<void()> hook) {
#if defined(PRC_ENABLE_TEST_HOOKS)
  auto& impl = detail::ImplAccess::ImplOf(cache);
  std::lock_guard lock(impl.test_hook_mutex_);
  impl.after_span_pin_hook_ = std::move(hook);
  impl.has_test_hooks_.store(
      static_cast<bool>(impl.before_publish_hook_) || static_cast<bool>(impl.after_span_pin_hook_),
      std::memory_order_release);
#else
  static_cast<void>(cache);
  static_cast<void>(hook);
#endif
}

bool BlockCacheTestAccess::CorruptBlockForTesting(VersionedBlockCache& cache,
                                                  const BlockKey& key,
                                                  int64_t byte_offset_in_block,
                                                  uint8_t xor_mask) {
  if (xor_mask == 0U) {
    return false;
  }
  auto& impl = detail::ImplAccess::ImplOf(cache);
  std::lock_guard<std::mutex> lk(impl.mutex_);
  auto it = impl.map_.find(key);
  if (it == impl.map_.end() || !it->second.entry || it->second.repair_crc) {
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

  using ImplType = std::remove_reference_t<decltype(impl)>;
  auto bad_entry = std::make_shared<ImplType::CacheEntry>(*old_entry);
  bad_entry->data = detail::FreezeBlockBuffer(std::move(bad_buf));
  it->second.entry = std::move(bad_entry);
  return true;
}

bool BlockCacheTestAccess::DebugInspectBlockForTesting(const VersionedBlockCache& cache,
                                                       const BlockKey& key,
                                                       bool* in_small,
                                                       bool* in_main,
                                                       bool* in_ghost,
                                                       int* freq) {
  const auto& impl = detail::ImplAccess::ImplOf(cache);
  std::lock_guard<std::mutex> lk(impl.mutex_);
  auto it = impl.map_.find(key);
  if (it == impl.map_.end()) {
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
  if (!e || it->second.repair_crc) {
    return false;
  }
  const bool is_s3 = (impl.config_.policy == EvictionPolicy::kS3Fifo);
  if (in_small) *in_small = is_s3 && e->in_small;
  if (in_main) *in_main = is_s3 && !e->in_small;
  if (in_ghost) *in_ghost = false;
  if (freq) *freq = e->freq;
  return true;
}

std::vector<BlockKey> BlockCacheTestAccess::DebugQueueOrderForTesting(
    const VersionedBlockCache& cache, const std::string& which) {
  const auto& impl = detail::ImplAccess::ImplOf(cache);
  std::lock_guard<std::mutex> lk(impl.mutex_);
  const std::list<BlockKey>* lst = nullptr;
  if (which == "small") {
    lst = &impl.small_fifo_;
  } else if (which == "main") {
    lst = &impl.main_fifo_;
  } else if (which == "ghost") {
    lst = &impl.ghost_fifo_;
  } else {
    lst = &impl.lru_list_;
  }
  return std::vector<BlockKey>(lst->begin(), lst->end());
}

bool BlockCacheTestAccess::HasExpectedCrc(const VersionedBlockCache& cache, const BlockKey& key) {
  const auto& impl = detail::ImplAccess::ImplOf(cache);
  std::lock_guard lock(impl.mutex_);
  return impl.expected_crc_map_.contains(key);
}

std::shared_ptr<CachedRandomAccessFile> BlockCacheTestAccess::MakeInstrumentedCachedFile(
    std::shared_ptr<OriginVersionHandle> origin,
    std::shared_ptr<VersionedBlockCache> cache,
    std::shared_ptr<QueryStatsTracker> query_stats,
    arrow::io::IOContext io_context) {
  auto file = std::make_shared<CachedRandomAccessFile>(
      std::move(origin), std::move(cache), std::move(io_context));
  auto state = std::make_shared<detail::FileReadState>();
  state->observer = std::move(query_stats);
  detail::ImplAccess::ReadStateOf(*file) = std::move(state);
  return file;
}

std::shared_ptr<DirectVersionedRandomAccessFile> BlockCacheTestAccess::MakeInstrumentedDirectFile(
    std::shared_ptr<OriginVersionHandle> origin,
    std::shared_ptr<QueryStatsTracker> query_stats,
    arrow::io::IOContext io_context) {
  auto file = std::make_shared<DirectVersionedRandomAccessFile>(
      std::move(origin), std::move(io_context));
  auto state = std::make_shared<detail::FileReadState>();
  state->observer = std::move(query_stats);
  detail::ImplAccess::ReadStateOf(*file) = std::move(state);
  return file;
}

void BlockCacheTestAccess::EnterDataPhase(CachedRandomAccessFile& file) {
  auto& state = detail::ImplAccess::ReadStateOf(file);
  if (state) {
    state->is_footer_phase.store(false, std::memory_order_release);
  }
}

void BlockCacheTestAccess::EnterDataPhase(DirectVersionedRandomAccessFile& file) {
  auto& state = detail::ImplAccess::ReadStateOf(file);
  if (state) {
    state->is_footer_phase.store(false, std::memory_order_release);
  }
}

arrow::Result<std::shared_ptr<arrow::Buffer>> BlockCacheTestAccess::ReadRangeWithStats(
    VersionedBlockCache& cache,
    const std::shared_ptr<OriginVersionHandle>& origin,
    int64_t position,
    int64_t nbytes,
    bool allow_short_read,
    bool is_footer_phase,
    QueryStatsTracker* query_stats,
    arrow::MemoryPool* pool) {
  detail::ReadContext ctx{is_footer_phase, query_stats};
  std::shared_ptr<arrow::Buffer> result;
  ARROW_ASSIGN_OR_RAISE(
      auto bytes_read,
      detail::ImplAccess::ImplOf(cache).ReadRangeImpl(
          origin, position, nbytes, allow_short_read, &ctx, nullptr, &result, pool));
  if (bytes_read == 0) {
    return arrow::AllocateBuffer(0, pool);
  }
  return result;
}

}  // namespace prc
