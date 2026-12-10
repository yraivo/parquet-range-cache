#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "arrow/buffer.h"
#include "arrow/io/file.h"
#include "arrow/io/interfaces.h"
#include "arrow/result.h"
#include "arrow/status.h"

namespace prc {

enum class BandwidthScope {
  kZeroInjection,
  kPerConnection,
  kGlobalShared,
};

std::string BandwidthScopeToString(BandwidthScope scope);

// High-resolution waitable timer + spin-tail sleep helper (returns overshoot in ms).
double PreciseSleepUntil(std::chrono::steady_clock::time_point target);
double PreciseSleepForMs(double duration_ms);

struct SimulatedNetworkConfig {
  BandwidthScope scope = BandwidthScope::kZeroInjection;
  double target_ttfb_ms = 0.0;
  double target_bandwidth_mib_s = 0.0;
  int max_concurrent_requests = 8;
};

struct ReadTraceEvent {
  int64_t seq = 0;
  int64_t link_reservation_seq = -1;
  bool is_footer_phase = false;
  int64_t offset = 0;
  int64_t requested_bytes = 0;
  int64_t actual_bytes = 0;
  int inflight_at_entry = 0;
  double slot_wait_ms = 0.0;
  double host_read_ms = 0.0;
  double service_ms = 0.0;
};

struct RemoteReadObservation {
  bool is_footer_phase = false;
  int64_t requested_bytes = 0;
  int64_t actual_bytes = 0;
  int inflight_at_entry = 0;
  double slot_wait_ms = 0.0;
  double service_ms = 0.0;
  bool host_read_overrun = false;
  double host_read_overrun_ms = 0.0;
  int64_t wakeup_late_increments = 0;
  double max_wakeup_overshoot_ms = 0.0;
};

struct BackendMetricsSnapshot {
  int64_t total_requests = 0;
  int64_t total_bytes = 0;
  int64_t failed_requests = 0;
  int64_t footer_requests = 0;
  int64_t footer_bytes = 0;
  int64_t data_requests = 0;
  int64_t data_bytes = 0;
  int64_t get_size_calls = 0;
  int64_t zero_byte_calls = 0;
  int64_t slot_wait_count = 0;
  double max_slot_wait_ms = 0.0;
  int64_t host_read_overrun_count = 0;
  double max_host_read_overrun_ms = 0.0;
  int64_t wakeup_late_count = 0;
  double max_wakeup_overshoot_ms = 0.0;
  int max_observed_inflight = 0;
};

class SimulatedNetworkBackend {
 public:
  explicit SimulatedNetworkBackend(SimulatedNetworkConfig config);

  const SimulatedNetworkConfig& config() const { return config_; }

  void ResetMetrics();
  BackendMetricsSnapshot SnapshotMetrics() const;

  void SetTraceEnabled(bool enabled);
  std::vector<ReadTraceEvent> ConsumeTraceEvents();

  arrow::Result<std::shared_ptr<arrow::Buffer>> ExecuteReadAt(
      const std::shared_ptr<arrow::io::ReadableFile>& base_file,
      int64_t position,
      int64_t nbytes,
      bool allow_short_read,
      bool is_footer_phase,
      RemoteReadObservation* out_obs = nullptr);

  void RecordGetSizeCall() {
    get_size_calls_.fetch_add(1, std::memory_order_relaxed);
  }

 private:
  double AcquireSlotAndMeasureWaitMs();
  void ReleaseSlot();
  void UpdateMaxDoubleAtomic(std::atomic<int64_t>& target_micros, double val_ms);

  SimulatedNetworkConfig config_;

  mutable std::mutex slot_mutex_;
  std::condition_variable slot_cv_;
  int active_slots_ = 0;

  std::mutex shared_link_mutex_;
  std::chrono::steady_clock::time_point next_link_free_time_{};
  int64_t shared_link_seq_ = 0;

  std::atomic<int> current_inflight_{0};
  std::atomic<int> max_observed_inflight_{0};

  std::atomic<int64_t> total_requests_{0};
  std::atomic<int64_t> total_bytes_{0};
  std::atomic<int64_t> failed_requests_{0};
  std::atomic<int64_t> footer_requests_{0};
  std::atomic<int64_t> footer_bytes_{0};
  std::atomic<int64_t> data_requests_{0};
  std::atomic<int64_t> data_bytes_{0};
  std::atomic<int64_t> get_size_calls_{0};
  std::atomic<int64_t> zero_byte_calls_{0};
  std::atomic<int64_t> slot_wait_count_{0};
  std::atomic<int64_t> max_slot_wait_us_{0};
  std::atomic<int64_t> host_read_overrun_count_{0};
  std::atomic<int64_t> max_host_read_overrun_us_{0};
  std::atomic<int64_t> wakeup_late_count_{0};
  std::atomic<int64_t> max_wakeup_overshoot_us_{0};

  std::atomic<bool> trace_enabled_{false};
  std::atomic<int64_t> trace_seq_{0};
  std::mutex trace_mutex_;
  std::vector<ReadTraceEvent> trace_events_;
};

class SimulatedRandomAccessFile : public arrow::io::RandomAccessFile {
 public:
  static arrow::Result<std::shared_ptr<SimulatedRandomAccessFile>> Open(
      const std::string& local_path,
      std::shared_ptr<SimulatedNetworkBackend> backend,
      arrow::io::IOContext io_context);

  ~SimulatedRandomAccessFile() override = default;

  void EnterDataPhase() {
    is_footer_phase_.store(false, std::memory_order_release);
  }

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
  SimulatedRandomAccessFile(std::shared_ptr<arrow::io::ReadableFile> base_file,
                            int64_t file_size,
                            std::shared_ptr<SimulatedNetworkBackend> backend,
                            arrow::io::IOContext io_context);

  std::shared_ptr<arrow::io::ReadableFile> base_file_;
  int64_t file_size_ = 0;
  std::shared_ptr<SimulatedNetworkBackend> backend_;
  arrow::io::IOContext io_context_;

  mutable std::mutex stream_mutex_;
  int64_t stream_pos_ = 0;
  std::atomic<bool> is_closed_{false};
  std::atomic<bool> is_footer_phase_{true};
};

}  // namespace prc
