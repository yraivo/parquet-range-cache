#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "arrow/filesystem/localfs.h"
#include "parquet_range_cache/block_cache.hpp"
#include "parquet_range_cache/caching_file_system.hpp"

namespace {

// Minimal custom OriginVersionHandle that pins an immutable version string and
// counts actual origin reads so we can verify cross-reader reuse and bypass_cache.
class CountingLocalOrigin final : public prc::OriginVersionHandle {
 public:
  CountingLocalOrigin(std::string ns,
                      std::string object_key,
                      std::string version,
                      int64_t size,
                      std::shared_ptr<arrow::io::RandomAccessFile> file,
                      std::shared_ptr<std::atomic<int64_t>> read_calls,
                      std::shared_ptr<std::atomic<int64_t>> read_bytes)
      : ns_(std::move(ns)),
        object_key_(std::move(object_key)),
        version_(std::move(version)),
        size_(size),
        file_(std::move(file)),
        read_calls_(std::move(read_calls)),
        read_bytes_(std::move(read_bytes)) {}

  const std::string& ns() const override { return ns_; }
  const std::string& object_key() const override { return object_key_; }
  const std::string& immutable_version() const override { return version_; }
  int64_t file_size() const override { return size_; }

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset, int64_t length, bool allow_short_read) override {
    if (offset < 0 || length < 0) {
      return arrow::Status::Invalid("Negative offset or length");
    }
    const int64_t avail = size_ - std::min(offset, size_);
    if (!allow_short_read && avail < length) {
      return arrow::Status::IOError("Short read from origin");
    }
    const int64_t to_read = std::min(length, avail);
    ARROW_ASSIGN_OR_RAISE(auto buf, file_->ReadAt(offset, to_read));
    if (buf->size() != to_read) {
      return arrow::Status::IOError("Unexpected short read");
    }
    read_calls_->fetch_add(1, std::memory_order_relaxed);
    read_bytes_->fetch_add(buf->size(), std::memory_order_relaxed);
    return buf;
  }

 private:
  std::string ns_;
  std::string object_key_;
  std::string version_;
  int64_t size_;
  std::shared_ptr<arrow::io::RandomAccessFile> file_;
  std::shared_ptr<std::atomic<int64_t>> read_calls_;
  std::shared_ptr<std::atomic<int64_t>> read_bytes_;
};

arrow::Status RunDemo() {
  namespace fs = std::filesystem;
  const fs::path temp_path =
      fs::temp_directory_path() / "prc_minimal_consumer_sample.bin";

  constexpr int64_t kBlockSize = 64 * 1024;
  constexpr int64_t kFileSize = 4 * kBlockSize;  // 256 KiB
  std::vector<uint8_t> payload(static_cast<size_t>(kFileSize));
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<uint8_t>((i * 31u + 17u) & 0xFFu);
  }

  {
    std::ofstream ofs(temp_path, std::ios::binary | std::ios::trunc);
    ofs.write(reinterpret_cast<const char*>(payload.data()),
              static_cast<std::streamsize>(payload.size()));
    if (!ofs) {
      return arrow::Status::IOError("Failed to write sample file");
    }
  }

  struct FileGuard {
    fs::path path;
    ~FileGuard() {
      std::error_code ec;
      fs::remove(path, ec);
    }
  } guard{temp_path};

  auto local_fs = std::make_shared<arrow::fs::LocalFileSystem>();
  prc::BlockCacheConfig cfg;
  cfg.block_size = kBlockSize;
  cfg.max_bytes = 2 * kBlockSize;  // 128 KiB budget
  cfg.policy = prc::EvictionPolicy::kS3Fifo;
  auto cache = std::make_shared<prc::VersionedBlockCache>(cfg);

  auto origin_calls = std::make_shared<std::atomic<int64_t>>(0);
  auto origin_bytes = std::make_shared<std::atomic<int64_t>>(0);

  auto opener = [&](const std::string& path)
      -> arrow::Result<std::shared_ptr<prc::OriginVersionHandle>> {
    ARROW_ASSIGN_OR_RAISE(auto raw, local_fs->OpenInputFile(path));
    ARROW_ASSIGN_OR_RAISE(int64_t sz, raw->GetSize());
    return std::make_shared<CountingLocalOrigin>(
        "demo", path, "v1", sz, std::move(raw), origin_calls, origin_bytes);
  };

  prc::CachingFileSystem caching_fs(local_fs, cache, prc::CacheOpenOptions{}, opener);
  const std::string path_str = temp_path.string();

  // 1) First reader warms block 0 (64 KiB) via the cache.
  constexpr int64_t kWarmOffset = 1024;
  constexpr int64_t kWarmLen = 4096;
  {
    ARROW_ASSIGN_OR_RAISE(auto reader1, caching_fs.OpenInputFile(path_str));
    std::vector<uint8_t> out(kWarmLen);
    ARROW_ASSIGN_OR_RAISE(int64_t n, reader1->ReadAt(kWarmOffset, kWarmLen, out.data()));
    if (n != kWarmLen || std::memcmp(out.data(), payload.data() + kWarmOffset, kWarmLen) != 0) {
      return arrow::Status::Invalid("Reader 1 data mismatch");
    }
    ARROW_RETURN_NOT_OK(reader1->Close());
  }
  if (origin_calls->load() != 1 || origin_bytes->load() != kBlockSize) {
    return arrow::Status::Invalid("Expected 1 block-aligned origin fetch on cold read");
  }

  // 2) Second independent reader hits the same cached block with 0 origin reads.
  {
    ARROW_ASSIGN_OR_RAISE(auto reader2, caching_fs.OpenInputFile(path_str));
    std::vector<uint8_t> out(kWarmLen);
    ARROW_ASSIGN_OR_RAISE(int64_t n, reader2->ReadAt(kWarmOffset, kWarmLen, out.data()));
    if (n != kWarmLen || std::memcmp(out.data(), payload.data() + kWarmOffset, kWarmLen) != 0) {
      return arrow::Status::Invalid("Reader 2 data mismatch");
    }
    ARROW_RETURN_NOT_OK(reader2->Close());
  }
  if (origin_calls->load() != 1) {
    return arrow::Status::Invalid("Expected 0 origin fetches on cross-reader cache hit");
  }

  // 3) One-shot cold scan opens with bypass_cache=true: reads exact 100 bytes across
  //    a block boundary without block-alignment amplification or polluting the cache.
  constexpr int64_t kBypassOffset = 2 * kBlockSize - 40;
  constexpr int64_t kBypassLen = 100;
  {
    ARROW_ASSIGN_OR_RAISE(
        auto bypass_reader,
        caching_fs.OpenInputFile(path_str, prc::CacheOpenOptions{.bypass_cache = true}));
    ARROW_ASSIGN_OR_RAISE(auto buf, bypass_reader->ReadAt(kBypassOffset, kBypassLen));
    if (buf->size() != kBypassLen ||
        std::memcmp(buf->data(), payload.data() + kBypassOffset, kBypassLen) != 0) {
      return arrow::Status::Invalid("Bypass reader data mismatch");
    }
    ARROW_RETURN_NOT_OK(bypass_reader->Close());
  }

  const auto stats = cache->SnapshotStats();
  if (origin_calls->load() != 2 || origin_bytes->load() != kBlockSize + kBypassLen) {
    return arrow::Status::Invalid("Expected exact byte fetch on bypass_cache=true");
  }
  if (stats.resident_blocks != 1) {
    return arrow::Status::Invalid("Expected bypass_cache read to leave resident blocks untouched");
  }

  std::cout << "[minimal_consumer] PASS: cross-reader hit (origin_calls=1), "
            << "bypass_cache exact read (" << kBypassLen << " B, resident_blocks="
            << stats.resident_blocks << ")\n";
  return arrow::Status::OK();
}

}  // namespace

int main() {
  arrow::Status st = RunDemo();
  if (!st.ok()) {
    std::cerr << "[minimal_consumer] FAIL: " << st.ToString() << "\n";
    return 1;
  }
  return 0;
}
