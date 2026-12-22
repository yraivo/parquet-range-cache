#include "parquet_range_cache/gcs_versioned_handle.hpp"

#include <iostream>

#if PRC_HAS_GCS
#include <cerrno>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <string>

#include "arrow/util/io_util.h"
#include "arrow_file_origin.hpp"

namespace {

using Clock = std::chrono::steady_clock;
constexpr int64_t kBlock = 1024 * 1024;
constexpr int64_t kSize = 4 * kBlock;

void LogStep(const char* step, Clock::time_point start, const arrow::Status& status,
             int64_t bytes = 0) {
  std::cout << step << " status=" << status.CodeAsString()
            << " bytes=" << bytes << " ms="
            << std::chrono::duration<double, std::milli>(Clock::now() - start).count() << '\n';
}

std::string MakePayload(uint8_t version) {
  std::string payload(kSize, '\0');
  for (int64_t i = 0; i < kSize; ++i) {
    const auto block = i / kBlock;
    const auto offset = i % kBlock;
    payload[static_cast<size_t>(i)] =
        static_cast<char>((version + 37 * block + 13 * offset + (offset >> 8)) & 255);
  }
  return payload;
}

arrow::Status Write(arrow::fs::GcsFileSystem& fs, const std::string& path,
                    const std::string& payload) {
  ARROW_ASSIGN_OR_RAISE(auto stream, fs.OpenOutputStream(path, nullptr));
  RETURN_NOT_OK(stream->Write(payload.data(), static_cast<int64_t>(payload.size())));
  return stream->Close();
}

arrow::Result<std::shared_ptr<prc::OriginVersionHandle>> Open(
    arrow::fs::GcsFileSystem& fs, const std::string& path, const char* label) {
  prc::GcsOpenTimings timings;
  auto start = Clock::now();
  auto origin = prc::OpenGcsBackedOrigin(fs, path, "gcs-race", &timings);
  LogStep(label, start, origin.status(), origin.ok() ? (*origin)->file_size() : 0);
  if (origin.ok()) {
    std::cout << label << " generation=" << (*origin)->immutable_version()
              << " OpenInputFile_ms=" << timings.open_ms
              << " ReadMetadata_ms=" << timings.metadata_ms
              << " GetSize_ms=" << timings.size_ms << '\n';
  }
  return origin;
}

bool Matches(const arrow::Buffer& buffer, const std::string& payload,
             int64_t offset, int64_t length) {
  return buffer.size() == length &&
         std::memcmp(buffer.data(), payload.data() + offset, static_cast<size_t>(length)) == 0;
}

arrow::Status Verify(arrow::fs::GcsFileSystem& fs, const std::string& path) {
  const auto a = MakePayload(0x19);
  const auto b = MakePayload(0xA7);
  auto cache = std::make_shared<prc::VersionedBlockCache>(
      prc::BlockCacheConfig{kBlock, 8 * kBlock, prc::EvictionPolicy::kLru});

  auto start = Clock::now();
  auto status = Write(fs, path, a);
  LogStep("write_A", start, status, status.ok() ? kSize : 0);
  RETURN_NOT_OK(status);

  ARROW_ASSIGN_OR_RAISE(auto old_origin, Open(fs, path, "open_A"));
  if (old_origin->file_size() != kSize) {
    return arrow::Status::Invalid("Unexpected size for A");
  }
  ARROW_ASSIGN_OR_RAISE(auto old_reader, prc::OpenVersionedRandomAccessFile(old_origin, cache));
  start = Clock::now();
  auto warm = old_reader->ReadAt(0, kBlock, false);
  LogStep("warm_A_block_0", start, warm.status(), warm.ok() ? (*warm)->size() : 0);
  ARROW_ASSIGN_OR_RAISE(auto warm_block, std::move(warm));
  if (!Matches(*warm_block, a, 0, kBlock) || cache->SnapshotStats().resident_blocks != 1) {
    return arrow::Status::Invalid("Warm read did not cache exactly A block 0");
  }
  std::cout << "warm_A block_0_matches=true resident_blocks=1\n";

  start = Clock::now();
  status = Write(fs, path, b);
  LogStep("overwrite_B", start, status, status.ok() ? kSize : 0);
  RETURN_NOT_OK(status);

  start = Clock::now();
  auto old_hot = old_reader->ReadAt(0, kBlock, false);
  LogStep("old_A_cached_block_0", start, old_hot.status(), old_hot.ok() ? (*old_hot)->size() : 0);
  ARROW_ASSIGN_OR_RAISE(auto hot_block, std::move(old_hot));
  if (!Matches(*hot_block, a, 0, kBlock)) {
    return arrow::Status::Invalid("Old cached block differs from A");
  }

  start = Clock::now();
  auto old_cold = old_reader->ReadAt(kBlock, 3 * kBlock, false);
  LogStep("old_A_uncached_blocks_1_to_3", start, old_cold.status(),
          old_cold.ok() ? (*old_cold)->size() : 0);
  if (old_cold.ok()) {
    if (!Matches(**old_cold, a, kBlock, 3 * kBlock)) {
      return arrow::Status::Invalid("Old uncached bytes differ from A");
    }
    std::cout << "old_A_uncached requested_bytes=" << 3 * kBlock << " exact_match=true\n";
  } else {
    const int err = arrow::internal::ErrnoFromStatus(old_cold.status());
    std::cout << "old_A_uncached requested_bytes=" << 3 * kBlock
              << " errno=" << err << " generation_not_found=" << (err == ENOENT) << '\n';
    if (err != ENOENT) {
      return old_cold.status();
    }
  }

  ARROW_ASSIGN_OR_RAISE(auto new_origin, Open(fs, path, "open_B"));
  if (new_origin->file_size() != kSize ||
      new_origin->immutable_version() == old_origin->immutable_version()) {
    return arrow::Status::Invalid("Unexpected size or generation for B");
  }
  ARROW_ASSIGN_OR_RAISE(auto new_reader, prc::OpenVersionedRandomAccessFile(new_origin, cache));
  start = Clock::now();
  auto new_all = new_reader->ReadAt(0, kSize, false);
  LogStep("new_B_blocks_0_to_3", start, new_all.status(), new_all.ok() ? (*new_all)->size() : 0);
  ARROW_ASSIGN_OR_RAISE(auto new_bytes, std::move(new_all));
  if (!Matches(*new_bytes, b, 0, kSize)) {
    return arrow::Status::Invalid("New bytes differ from B");
  }
  std::cout << "verify old_cached_matches=true new_exact_match=true generations_distinct=true"
            << " resident_blocks=" << cache->SnapshotStats().resident_blocks << '\n';
  return arrow::Status::OK();
}

}  // namespace
#endif

int main() {
#if PRC_HAS_GCS
  std::cout << std::unitbuf << std::fixed << std::setprecision(3) << std::boolalpha;
  std::string path;
  std::string token;
  if (!std::getline(std::cin, path) || !std::getline(std::cin, token) || token.empty()) {
    std::cout << "verify status=MissingInput\n";
    return 1;
  }
  try {
    auto options = arrow::fs::GcsOptions::FromAccessToken(
        token, std::chrono::system_clock::now() + std::chrono::minutes(50));
    options.retry_limit_seconds = 10.0;
    auto fs = arrow::fs::GcsFileSystem::Make(options);
    if (!fs.ok()) {
      std::cout << "verify status=" << fs.status().CodeAsString() << '\n';
      return 1;
    }
    auto status = Verify(**fs, path);
    std::cout << "verify status=" << status.CodeAsString() << '\n';
    return status.ok() ? 0 : 1;
  } catch (...) {
    std::cout << "verify status=UnhandledException\n";
    return 1;
  }
#else
  std::cout << "verify status=ArrowGcsUnavailable\n";
  return 1;
#endif
}
