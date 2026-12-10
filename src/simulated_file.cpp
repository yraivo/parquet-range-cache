#include "simulated_file.hpp"

#ifdef _WIN32
#include <windows.h>
#include <immintrin.h>
#endif

#include <algorithm>
#include <cmath>
#include <cstring>
#include <stdexcept>
#include <thread>
#include <utility>

namespace prc {

namespace {

using SteadyClock = std::chrono::steady_clock;

#ifdef _WIN32
class ThreadLocalHighResTimer {
 public:
  ThreadLocalHighResTimer() {
    handle_ = CreateWaitableTimerExW(
        nullptr, nullptr, CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, TIMER_ALL_ACCESS);
    if (handle_ == nullptr) {
      handle_ = CreateWaitableTimerW(nullptr, TRUE, nullptr);
    }
  }

  ~ThreadLocalHighResTimer() {
    if (handle_ != nullptr) {
      CloseHandle(handle_);
    }
  }

  HANDLE handle() const { return handle_; }

 private:
  HANDLE handle_ = nullptr;
};
#endif

}  // namespace

double PreciseSleepUntil(SteadyClock::time_point target) {
  auto now = SteadyClock::now();
  if (now >= target) {
    return 0.0;
  }

#ifdef _WIN32
  static thread_local ThreadLocalHighResTimer tls_timer;
  constexpr auto kSpinMargin = std::chrono::microseconds(600);
  if ((target - now) > kSpinMargin) {
    bool waited_on_timer = false;
    if (tls_timer.handle() != nullptr) {
      auto sleep_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                          (target - now) - std::chrono::microseconds(450))
                          .count();
      if (sleep_ns > 0) {
        LARGE_INTEGER due_time;
        due_time.QuadPart = -static_cast<LONGLONG>(std::max<int64_t>(1, sleep_ns / 100));
        if (SetWaitableTimer(tls_timer.handle(), &due_time, 0, nullptr, nullptr, FALSE)) {
          WaitForSingleObject(tls_timer.handle(), INFINITE);
          waited_on_timer = true;
        }
      }
    }
    if (!waited_on_timer) {
      std::this_thread::sleep_until(target - std::chrono::milliseconds(1));
    }
  }
  while (SteadyClock::now() < target) {
    _mm_pause();
  }
#else
  std::this_thread::sleep_until(target);
#endif

  const auto end = SteadyClock::now();
  if (end <= target) {
    return 0.0;
  }
  return std::chrono::duration<double, std::milli>(end - target).count();
}

double PreciseSleepForMs(double duration_ms) {
  if (duration_ms <= 0.0) {
    return 0.0;
  }
  const auto ns = static_cast<int64_t>(std::llround(duration_ms * 1'000'000.0));
  return PreciseSleepUntil(SteadyClock::now() + std::chrono::nanoseconds(ns));
}

std::string BandwidthScopeToString(BandwidthScope scope) {
  switch (scope) {
    case BandwidthScope::kZeroInjection:
      return "local_zero_injection";
    case BandwidthScope::kPerConnection:
      return "simulated_per_connection";
    case BandwidthScope::kGlobalShared:
      return "simulated_global_shared";
  }
  return "unknown";
}

SimulatedNetworkBackend::SimulatedNetworkBackend(SimulatedNetworkConfig config)
    : config_(config) {
  if (config_.max_concurrent_requests < 1) {
    config_.max_concurrent_requests = 1;
  }
}

void SimulatedNetworkBackend::ResetMetrics() {
  std::scoped_lock lk(slot_mutex_, shared_link_mutex_, trace_mutex_);
  if (active_slots_ != 0) {
    throw std::logic_error("ResetMetrics called while backend requests are still active");
  }
  total_requests_.store(0, std::memory_order_relaxed);
  total_bytes_.store(0, std::memory_order_relaxed);
  failed_requests_.store(0, std::memory_order_relaxed);
  footer_requests_.store(0, std::memory_order_relaxed);
  footer_bytes_.store(0, std::memory_order_relaxed);
  data_requests_.store(0, std::memory_order_relaxed);
  data_bytes_.store(0, std::memory_order_relaxed);
  get_size_calls_.store(0, std::memory_order_relaxed);
  zero_byte_calls_.store(0, std::memory_order_relaxed);
  slot_wait_count_.store(0, std::memory_order_relaxed);
  max_slot_wait_us_.store(0, std::memory_order_relaxed);
  host_read_overrun_count_.store(0, std::memory_order_relaxed);
  max_host_read_overrun_us_.store(0, std::memory_order_relaxed);
  wakeup_late_count_.store(0, std::memory_order_relaxed);
  max_wakeup_overshoot_us_.store(0, std::memory_order_relaxed);
  max_observed_inflight_.store(0, std::memory_order_relaxed);
  trace_seq_.store(0, std::memory_order_relaxed);
  next_link_free_time_ = SteadyClock::time_point{};
  shared_link_seq_ = 0;
  trace_events_.clear();
}

BackendMetricsSnapshot SimulatedNetworkBackend::SnapshotMetrics() const {
  BackendMetricsSnapshot snap;
  snap.total_requests = total_requests_.load(std::memory_order_relaxed);
  snap.total_bytes = total_bytes_.load(std::memory_order_relaxed);
  snap.failed_requests = failed_requests_.load(std::memory_order_relaxed);
  snap.footer_requests = footer_requests_.load(std::memory_order_relaxed);
  snap.footer_bytes = footer_bytes_.load(std::memory_order_relaxed);
  snap.data_requests = data_requests_.load(std::memory_order_relaxed);
  snap.data_bytes = data_bytes_.load(std::memory_order_relaxed);
  snap.get_size_calls = get_size_calls_.load(std::memory_order_relaxed);
  snap.zero_byte_calls = zero_byte_calls_.load(std::memory_order_relaxed);
  snap.slot_wait_count = slot_wait_count_.load(std::memory_order_relaxed);
  snap.max_slot_wait_ms =
      static_cast<double>(max_slot_wait_us_.load(std::memory_order_relaxed)) / 1000.0;
  snap.host_read_overrun_count = host_read_overrun_count_.load(std::memory_order_relaxed);
  snap.max_host_read_overrun_ms =
      static_cast<double>(max_host_read_overrun_us_.load(std::memory_order_relaxed)) / 1000.0;
  snap.wakeup_late_count = wakeup_late_count_.load(std::memory_order_relaxed);
  snap.max_wakeup_overshoot_ms =
      static_cast<double>(max_wakeup_overshoot_us_.load(std::memory_order_relaxed)) / 1000.0;
  snap.max_observed_inflight = max_observed_inflight_.load(std::memory_order_relaxed);
  return snap;
}

void SimulatedNetworkBackend::SetTraceEnabled(bool enabled) {
  trace_enabled_.store(enabled, std::memory_order_release);
}

std::vector<ReadTraceEvent> SimulatedNetworkBackend::ConsumeTraceEvents() {
  std::lock_guard<std::mutex> lk(trace_mutex_);
  std::vector<ReadTraceEvent> out = std::move(trace_events_);
  trace_events_.clear();
  return out;
}

void SimulatedNetworkBackend::UpdateMaxDoubleAtomic(std::atomic<int64_t>& target_micros,
                                                    double val_ms) {
  const int64_t us = static_cast<int64_t>(std::llround(std::max(0.0, val_ms) * 1000.0));
  int64_t prev = target_micros.load(std::memory_order_relaxed);
  while (us > prev &&
         !target_micros.compare_exchange_weak(prev, us, std::memory_order_relaxed)) {
  }
}

double SimulatedNetworkBackend::AcquireSlotAndMeasureWaitMs() {
  std::unique_lock<std::mutex> lk(slot_mutex_);
  if (active_slots_ < config_.max_concurrent_requests) {
    ++active_slots_;
    return 0.0;
  }
  const auto t_wait_start = SteadyClock::now();
  slot_wait_count_.fetch_add(1, std::memory_order_relaxed);
  slot_cv_.wait(lk, [this]() { return active_slots_ < config_.max_concurrent_requests; });
  ++active_slots_;
  const double wait_ms =
      std::chrono::duration<double, std::milli>(SteadyClock::now() - t_wait_start).count();
  UpdateMaxDoubleAtomic(max_slot_wait_us_, wait_ms);
  return wait_ms;
}

void SimulatedNetworkBackend::ReleaseSlot() {
  {
    std::lock_guard<std::mutex> lk(slot_mutex_);
    --active_slots_;
  }
  slot_cv_.notify_one();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SimulatedNetworkBackend::ExecuteReadAt(
    const std::shared_ptr<arrow::io::ReadableFile>& base_file,
    int64_t position,
    int64_t nbytes,
    bool allow_short_read,
    bool is_footer_phase,
    RemoteReadObservation* out_obs) {
  if (position < 0 || nbytes < 0) {
    return arrow::Status::Invalid("Negative position or nbytes in ExecuteReadAt");
  }
  if (nbytes == 0) {
    zero_byte_calls_.fetch_add(1, std::memory_order_relaxed);
    return arrow::AllocateBuffer(0);
  }

  const double slot_wait_ms = AcquireSlotAndMeasureWaitMs();
  const int inflight_now = current_inflight_.fetch_add(1, std::memory_order_relaxed) + 1;
  int prev_max = max_observed_inflight_.load(std::memory_order_relaxed);
  while (inflight_now > prev_max &&
         !max_observed_inflight_.compare_exchange_weak(
             prev_max, inflight_now, std::memory_order_relaxed)) {
  }

  struct Cleanup {
    SimulatedNetworkBackend* self;
    ~Cleanup() {
      self->current_inflight_.fetch_sub(1, std::memory_order_relaxed);
      self->ReleaseSlot();
    }
  } cleanup{this};

  const auto t_conn_start = SteadyClock::now();

  auto read_res = base_file->ReadAt(position, nbytes);
  if (!read_res.ok()) {
    failed_requests_.fetch_add(1, std::memory_order_relaxed);
    return read_res.status();
  }
  auto buf = std::move(read_res).ValueOrDie();
  const auto t_after_host_read = SteadyClock::now();
  const double host_read_ms =
      std::chrono::duration<double, std::milli>(t_after_host_read - t_conn_start).count();

  const int64_t actual_bytes = buf->size();
  if (!allow_short_read && actual_bytes < nbytes) {
    failed_requests_.fetch_add(1, std::memory_order_relaxed);
    return arrow::Status::IOError("Short read encountered with allow_short_read=false");
  }

  bool local_host_overrun = false;
  double local_host_overrun_ms = 0.0;
  int64_t local_wakeup_late = 0;
  double local_max_overshoot_ms = 0.0;

  int64_t link_seq = -1;
  if (config_.scope != BandwidthScope::kZeroInjection) {
    const double ttfb_ns = std::max(0.0, config_.target_ttfb_ms) * 1'000'000.0;
    const double bytes_per_sec =
        std::max(1.0, config_.target_bandwidth_mib_s) * 1024.0 * 1024.0;
    const double transfer_ns = (static_cast<double>(actual_bytes) / bytes_per_sec) * 1e9;
    const auto min_net_budget =
        std::chrono::nanoseconds(static_cast<int64_t>(std::llround(ttfb_ns + transfer_ns)));

    if ((t_after_host_read - t_conn_start) > min_net_budget) {
      host_read_overrun_count_.fetch_add(1, std::memory_order_relaxed);
      const double overrun_ms = std::chrono::duration<double, std::milli>(
                                    (t_after_host_read - t_conn_start) - min_net_budget)
                                    .count();
      UpdateMaxDoubleAtomic(max_host_read_overrun_us_, overrun_ms);
      local_host_overrun = true;
      local_host_overrun_ms = overrun_ms;
    }

    auto record_wakeup_overshoot = [&](double overshoot_ms) {
      if (overshoot_ms > 2.0) {
        wakeup_late_count_.fetch_add(1, std::memory_order_relaxed);
        ++local_wakeup_late;
      }
      UpdateMaxDoubleAtomic(max_wakeup_overshoot_us_, overshoot_ms);
      local_max_overshoot_ms = std::max(local_max_overshoot_ms, overshoot_ms);
    };

    SteadyClock::time_point t_target = t_conn_start;
    if (config_.scope == BandwidthScope::kPerConnection) {
      t_target = t_conn_start + min_net_budget;
    } else if (config_.scope == BandwidthScope::kGlobalShared) {
      // Wait out TTFB first, then acquire the shared link in actual TTFB-ready order
      // and reserve whole-request serial transmission time on the shared link.
      const auto t_after_ttfb =
          t_conn_start +
          std::chrono::nanoseconds(static_cast<int64_t>(std::llround(ttfb_ns)));
      if (SteadyClock::now() < t_after_ttfb) {
        record_wakeup_overshoot(PreciseSleepUntil(t_after_ttfb));
      }
      const auto tx_dur =
          std::chrono::nanoseconds(static_cast<int64_t>(std::llround(transfer_ns)));
      {
        std::lock_guard<std::mutex> lk(shared_link_mutex_);
        link_seq = shared_link_seq_++;
        const auto tx_start = std::max(SteadyClock::now(), next_link_free_time_);
        next_link_free_time_ = tx_start + tx_dur;
        t_target = next_link_free_time_;
      }
    }

    if (SteadyClock::now() < t_target) {
      record_wakeup_overshoot(PreciseSleepUntil(t_target));
    }
  }

  const double service_ms =
      std::chrono::duration<double, std::milli>(SteadyClock::now() - t_conn_start).count();

  if (out_obs != nullptr) {
    out_obs->is_footer_phase = is_footer_phase;
    out_obs->requested_bytes = nbytes;
    out_obs->actual_bytes = actual_bytes;
    out_obs->inflight_at_entry = inflight_now;
    out_obs->slot_wait_ms = slot_wait_ms;
    out_obs->service_ms = service_ms;
    out_obs->host_read_overrun = local_host_overrun;
    out_obs->host_read_overrun_ms = local_host_overrun_ms;
    out_obs->wakeup_late_increments = local_wakeup_late;
    out_obs->max_wakeup_overshoot_ms = local_max_overshoot_ms;
  }

  total_requests_.fetch_add(1, std::memory_order_relaxed);
  total_bytes_.fetch_add(actual_bytes, std::memory_order_relaxed);
  if (is_footer_phase) {
    footer_requests_.fetch_add(1, std::memory_order_relaxed);
    footer_bytes_.fetch_add(actual_bytes, std::memory_order_relaxed);
  } else {
    data_requests_.fetch_add(1, std::memory_order_relaxed);
    data_bytes_.fetch_add(actual_bytes, std::memory_order_relaxed);
  }

  if (trace_enabled_.load(std::memory_order_acquire)) {
    ReadTraceEvent ev;
    ev.seq = trace_seq_.fetch_add(1, std::memory_order_relaxed);
    ev.link_reservation_seq = link_seq;
    ev.is_footer_phase = is_footer_phase;
    ev.offset = position;
    ev.requested_bytes = nbytes;
    ev.actual_bytes = actual_bytes;
    ev.inflight_at_entry = inflight_now;
    ev.slot_wait_ms = slot_wait_ms;
    ev.host_read_ms = host_read_ms;
    ev.service_ms = service_ms;
    std::lock_guard<std::mutex> lk(trace_mutex_);
    trace_events_.push_back(ev);
  }

  return buf;
}

SimulatedRandomAccessFile::SimulatedRandomAccessFile(
    std::shared_ptr<arrow::io::ReadableFile> base_file,
    int64_t file_size,
    std::shared_ptr<SimulatedNetworkBackend> backend,
    arrow::io::IOContext io_context)
    : base_file_(std::move(base_file)),
      file_size_(file_size),
      backend_(std::move(backend)),
      io_context_(std::move(io_context)) {}

arrow::Result<std::shared_ptr<SimulatedRandomAccessFile>> SimulatedRandomAccessFile::Open(
    const std::string& local_path,
    std::shared_ptr<SimulatedNetworkBackend> backend,
    arrow::io::IOContext io_context) {
  ARROW_ASSIGN_OR_RAISE(auto base, arrow::io::ReadableFile::Open(local_path, io_context.pool()));
  ARROW_ASSIGN_OR_RAISE(int64_t fsize, base->GetSize());
  return std::shared_ptr<SimulatedRandomAccessFile>(new SimulatedRandomAccessFile(
      std::move(base), fsize, std::move(backend), std::move(io_context)));
}

arrow::Status SimulatedRandomAccessFile::Close() {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::OK();
  }
  is_closed_.store(true, std::memory_order_release);
  return base_file_->Close();
}

bool SimulatedRandomAccessFile::closed() const {
  return is_closed_.load(std::memory_order_acquire);
}

arrow::Result<int64_t> SimulatedRandomAccessFile::Tell() const {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Operation on closed SimulatedRandomAccessFile");
  }
  return stream_pos_;
}

arrow::Status SimulatedRandomAccessFile::Seek(int64_t position) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Operation on closed SimulatedRandomAccessFile");
  }
  if (position < 0) {
    return arrow::Status::Invalid("Negative seek position");
  }
  stream_pos_ = position;
  return arrow::Status::OK();
}

arrow::Result<int64_t> SimulatedRandomAccessFile::GetSize() {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("GetSize on closed SimulatedRandomAccessFile");
  }
  backend_->RecordGetSizeCall();
  return file_size_;
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SimulatedRandomAccessFile::Read(int64_t nbytes) {
  std::lock_guard<std::mutex> lk(stream_mutex_);
  if (is_closed_.load(std::memory_order_relaxed)) {
    return arrow::Status::Invalid("Read on closed SimulatedRandomAccessFile");
  }
  const bool footer_phase = is_footer_phase_.load(std::memory_order_acquire);
  ARROW_ASSIGN_OR_RAISE(
      auto buf,
      backend_->ExecuteReadAt(
          base_file_, stream_pos_, nbytes, /*allow_short_read=*/true, footer_phase));
  stream_pos_ += buf->size();
  return buf;
}

arrow::Result<int64_t> SimulatedRandomAccessFile::Read(int64_t nbytes, void* out) {
  ARROW_ASSIGN_OR_RAISE(auto buf, Read(nbytes));
  if (buf->size() > 0) {
    std::memcpy(out, buf->data(), static_cast<size_t>(buf->size()));
  }
  return buf->size();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SimulatedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read) {
  if (is_closed_.load(std::memory_order_acquire)) {
    return arrow::Status::Invalid("ReadAt on closed SimulatedRandomAccessFile");
  }
  const bool footer_phase = is_footer_phase_.load(std::memory_order_acquire);
  return backend_->ExecuteReadAt(base_file_, position, nbytes, allow_short_read, footer_phase);
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SimulatedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true);
}

arrow::Result<int64_t> SimulatedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, bool allow_short_read, void* out) {
  ARROW_ASSIGN_OR_RAISE(auto buf, ReadAt(position, nbytes, allow_short_read));
  if (buf->size() > 0) {
    std::memcpy(out, buf->data(), static_cast<size_t>(buf->size()));
  }
  return buf->size();
}

arrow::Result<int64_t> SimulatedRandomAccessFile::ReadAt(
    int64_t position, int64_t nbytes, void* out) {
  return ReadAt(position, nbytes, /*allow_short_read=*/true, out);
}

}  // namespace prc
