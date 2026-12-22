#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>

#include "arrow/buffer.h"
#include "arrow/io/interfaces.h"
#include "arrow/result.h"
#include "arrow/status.h"

namespace prc {

namespace detail {
struct FileReadState;
struct ImplAccess;
}  // namespace detail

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

// Immutable handle to one specific object version (pins version + size + backing data).
class OriginVersionHandle {
 public:
  virtual ~OriginVersionHandle() = default;

  virtual const std::string& ns() const = 0;
  virtual const std::string& object_key() const = 0;
  virtual const std::string& immutable_version() const = 0;
  virtual int64_t file_size() const = 0;

  // A successful read returns min(length, bytes available) bytes (short reads
  // occur only at EOF) and fails when allow_short_read is false and length exceeds EOF.
  virtual arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(
      int64_t offset, int64_t length, bool allow_short_read) = 0;

  virtual arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>> ReadMetadata() {
    return std::shared_ptr<const arrow::KeyValueMetadata>{};
  }

  // Implementations may write up to length bytes to out, including on failure.
  virtual arrow::Result<int64_t> ReadAtInto(
      int64_t offset, int64_t length, bool allow_short_read, void* out);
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

  size_t max_expected_crc_entries = 0;  // Derive a bound from max_bytes when zero.
  bool enable_single_block_zero_copy_slice = false;
  double min_zero_copy_slice_ratio = 0.50;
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
  size_t max_expected_crc_entries = 0;
  size_t expected_crc_evictions = 0;
};

// Cross-query, version-bound block cache with singleflight, CRC32C self-heal, LRU & S3-FIFO.
class VersionedBlockCache {
 public:
  explicit VersionedBlockCache(BlockCacheConfig config);
  ~VersionedBlockCache();

  VersionedBlockCache(const VersionedBlockCache&) = delete;
  VersionedBlockCache& operator=(const VersionedBlockCache&) = delete;

  const BlockCacheConfig& config() const;

  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadRange(
      const std::shared_ptr<OriginVersionHandle>& origin,
      int64_t position,
      int64_t nbytes,
      bool allow_short_read = false,
      arrow::MemoryPool* pool = arrow::default_memory_pool());

  // Copies to out after all requested blocks are available and verified.
  arrow::Result<int64_t> ReadRangeInto(
      const std::shared_ptr<OriginVersionHandle>& origin,
      int64_t position,
      int64_t nbytes,
      bool allow_short_read,
      void* out);

  bool ContainsBlock(const BlockKey& key) const;
  size_t CountResidentBlocksForObject(const std::string& ns,
                                      const std::string& object_key,
                                      const std::string& immutable_version) const;
  CacheStatsSnapshot SnapshotStats() const;

 private:
  friend struct detail::ImplAccess;
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// RandomAccessFile backed by VersionedBlockCache and pinned to one OriginVersionHandle.
class CachedRandomAccessFile : public arrow::io::RandomAccessFile {
 public:
  CachedRandomAccessFile(std::shared_ptr<OriginVersionHandle> origin,
                         std::shared_ptr<VersionedBlockCache> cache,
                         arrow::io::IOContext io_context = arrow::io::default_io_context());

  ~CachedRandomAccessFile() override;

  const std::string& immutable_version() const { return origin_->immutable_version(); }

  const arrow::io::IOContext& io_context() const override { return io_context_; }
  arrow::Status Close() override;
  bool closed() const override;
  arrow::Result<int64_t> Tell() const override;
  arrow::Status Seek(int64_t position) override;
  arrow::Result<int64_t> GetSize() override;
  arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>> ReadMetadata() override;

  arrow::Result<int64_t> Read(int64_t nbytes, void* out) override;
  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override;

  // Copies to out after all requested blocks are available and verified.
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
  friend struct detail::ImplAccess;

  std::shared_ptr<OriginVersionHandle> origin_;
  std::shared_ptr<VersionedBlockCache> cache_;
  std::shared_ptr<detail::FileReadState> read_state_;
  arrow::io::IOContext io_context_;

  mutable std::mutex stream_mutex_;
  int64_t stream_pos_ = 0;
  std::atomic<bool> is_closed_{false};
};

// Cache-bypassing RandomAccessFile bound to the exact same OriginVersionHandle.
class DirectVersionedRandomAccessFile : public arrow::io::RandomAccessFile {
 public:
  explicit DirectVersionedRandomAccessFile(
      std::shared_ptr<OriginVersionHandle> origin,
      arrow::io::IOContext io_context = arrow::io::default_io_context());

  ~DirectVersionedRandomAccessFile() override;

  const std::string& immutable_version() const { return origin_->immutable_version(); }

  const arrow::io::IOContext& io_context() const override { return io_context_; }
  arrow::Status Close() override;
  bool closed() const override;
  arrow::Result<int64_t> Tell() const override;
  arrow::Status Seek(int64_t position) override;
  arrow::Result<int64_t> GetSize() override;
  arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>> ReadMetadata() override;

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
  friend struct detail::ImplAccess;

  std::shared_ptr<OriginVersionHandle> origin_;
  std::shared_ptr<detail::FileReadState> read_state_;
  arrow::io::IOContext io_context_;

  mutable std::mutex stream_mutex_;
  int64_t stream_pos_ = 0;
  std::atomic<bool> is_closed_{false};
};

struct CacheOpenOptions {
  bool bypass_cache = false;
};

arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> OpenVersionedRandomAccessFile(
    std::shared_ptr<OriginVersionHandle> origin,
    std::shared_ptr<VersionedBlockCache> cache,
    CacheOpenOptions options = {},
    arrow::io::IOContext io_context = arrow::io::default_io_context());

}  // namespace prc
