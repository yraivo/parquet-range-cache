#pragma once

#include "parquet_range_cache/block_cache.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <mutex>
#include <utility>

#include "arrow/filesystem/filesystem.h"
#include "arrow/util/key_value_metadata.h"

namespace prc {

class ArrowFileOrigin final : public OriginVersionHandle {
 public:
  ArrowFileOrigin(std::string ns, std::string path, std::string version, int64_t size,
                  std::shared_ptr<arrow::io::RandomAccessFile> file,
                  bool init_closed_once = false)
      : ns_(std::move(ns)),
        path_(std::move(path)),
        version_(std::move(version)),
        size_(size),
        file_(std::move(file)),
        init_closed_once_(init_closed_once) {}

  const std::string& ns() const override { return ns_; }
  const std::string& object_key() const override { return path_; }
  const std::string& immutable_version() const override { return version_; }
  int64_t file_size() const override { return size_; }

  arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>> ReadMetadata() override {
    return file_->ReadMetadata();
  }

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset, int64_t length, bool allow_short_read) override {
    ARROW_ASSIGN_OR_RAISE(auto to_read, ReadLength(offset, length, allow_short_read));
    if (to_read == 0) {
      return std::make_shared<arrow::Buffer>(nullptr, 0);
    }
    ARROW_RETURN_NOT_OK(EnsureClosedInitialized());
    ARROW_ASSIGN_OR_RAISE(auto buffer, file_->ReadAt(offset, to_read));
    if (!buffer) {
      return arrow::Status::IOError("Underlying RandomAccessFile returned null buffer");
    }
    ARROW_RETURN_NOT_OK(CheckLength(buffer->size(), to_read, allow_short_read));
    if (buffer->size() > 0 && (!buffer->is_cpu() || !buffer->data())) {
      return arrow::Status::IOError("Underlying RandomAccessFile returned a buffer without CPU data");
    }
    return buffer;
  }

  arrow::Result<int64_t> ReadAtInto(
      int64_t offset, int64_t length, bool allow_short_read, void* out) override {
    ARROW_ASSIGN_OR_RAISE(auto to_read, ReadLength(offset, length, allow_short_read));
    if (to_read == 0) {
      return 0;
    }
    if (!out) {
      return arrow::Status::Invalid("ReadAt requires an output buffer");
    }
    ARROW_RETURN_NOT_OK(EnsureClosedInitialized());
    ARROW_ASSIGN_OR_RAISE(auto bytes_read, file_->ReadAt(offset, to_read, out));
    ARROW_RETURN_NOT_OK(CheckLength(bytes_read, to_read, allow_short_read));
    return bytes_read;
  }

 private:
  arrow::Status EnsureClosedInitialized() {
    if (init_closed_once_ && !closed_initialized_.load(std::memory_order_acquire)) {
      std::lock_guard<std::mutex> lk(init_mutex_);
      if (!closed_initialized_.load(std::memory_order_relaxed)) {
        if (file_->closed()) {
          return arrow::Status::IOError(
              "Underlying RandomAccessFile reported closed during stream initialization");
        }
        closed_initialized_.store(true, std::memory_order_release);
      }
    }
    return arrow::Status::OK();
  }

  arrow::Result<int64_t> ReadLength(int64_t offset, int64_t length,
                                    bool allow_short_read) const {
    if (offset < 0 || length < 0) {
      return arrow::Status::Invalid("Negative position or length");
    }
    if (size_ < 0) {
      return arrow::Status::Invalid("Negative file size");
    }
    const int64_t available = size_ - std::min(offset, size_);
    if (!allow_short_read && available < length) {
      return arrow::Status::IOError("Short read from version handle");
    }
    return std::min(length, available);
  }

  static arrow::Status CheckLength(int64_t actual, int64_t expected_max, bool allow_short_read) {
    if (actual < 0 || actual > expected_max) {
      return arrow::Status::IOError("Origin read returned out-of-bounds byte count");
    }
    if (actual != expected_max) {
      return arrow::Status::IOError(
          allow_short_read ? "Short read before EOF from version handle"
                           : "Short read from version handle");
    }
    return arrow::Status::OK();
  }

  std::string ns_;
  std::string path_;
  std::string version_;
  int64_t size_;
  std::shared_ptr<arrow::io::RandomAccessFile> file_;
  bool init_closed_once_;
  std::atomic<bool> closed_initialized_{false};
  std::mutex init_mutex_;
};

inline bool IsGcsBackedFileSystem(arrow::fs::FileSystem& filesystem) {
  auto* leaf = &filesystem;
  while (auto* subtree = dynamic_cast<arrow::fs::SubTreeFileSystem*>(leaf)) {
    leaf = subtree->base_fs().get();
  }
  return leaf && leaf->type_name() == "gcs";
}

struct GcsOpenTimings {
  double open_ms = 0.0;
  double metadata_ms = 0.0;
  double size_ms = 0.0;
};

inline arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenGcsBackedOrigin(
    arrow::fs::FileSystem& opener_fs, const std::string& path, std::string cache_namespace,
    GcsOpenTimings* timings = nullptr) {
  using Clock = std::chrono::steady_clock;
  auto elapsed = [](Clock::time_point start) {
    return std::chrono::duration<double, std::milli>(Clock::now() - start).count();
  };

  auto start = Clock::now();
  ARROW_ASSIGN_OR_RAISE(auto handle, opener_fs.OpenInputFile(path));
  if (!handle) {
    return arrow::Status::Invalid("GCS file opener returned a null RandomAccessFile");
  }
  const double open_ms = elapsed(start);

  start = Clock::now();
  ARROW_ASSIGN_OR_RAISE(auto metadata, handle->ReadMetadata());
  const double metadata_ms = elapsed(start);
  if (!metadata) {
    return arrow::Status::Invalid("GCS file handle has no metadata");
  }
  ARROW_ASSIGN_OR_RAISE(auto bucket, metadata->Get("bucket"));
  ARROW_ASSIGN_OR_RAISE(auto name, metadata->Get("name"));
  if (bucket.empty() || bucket.find('/') != std::string::npos || name.empty()) {
    return arrow::Status::Invalid("GCS file handle has no valid object name");
  }
  ARROW_ASSIGN_OR_RAISE(auto generation, metadata->Get("generation"));
  if (generation.empty() || generation == "0" ||
      !std::all_of(generation.begin(), generation.end(), [](char c) {
        return c >= '0' && c <= '9';
      })) {
    return arrow::Status::Invalid("GCS file handle has no valid generation");
  }

  start = Clock::now();
  ARROW_ASSIGN_OR_RAISE(auto size, handle->GetSize());
  const double size_ms = elapsed(start);
  if (timings) {
    *timings = GcsOpenTimings{open_ms, metadata_ms, size_ms};
  }
  if (size < 0) {
    return arrow::Status::Invalid("GCS file handle has a negative size");
  }

  // Unpatched Arrow 26.0.1 (#38854) lazily opens a sequential stream on the first closed()
  // call inside ReadAt(); serialize until closed() succeeds once, then keep Range ReadAt parallel.
  return std::make_shared<ArrowFileOrigin>(std::move(cache_namespace), bucket + "/" + name,
                                          std::move(generation), size, std::move(handle),
                                          /*init_closed_once=*/true);
}

}  // namespace prc
