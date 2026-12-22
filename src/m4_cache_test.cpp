#include "parquet_range_cache/block_cache.hpp"
#include "parquet_range_cache/caching_file_system.hpp"

#include <array>
#include <cstring>
#include <future>
#include <latch>
#include <map>
#include <optional>
#include <string_view>

#include <gtest/gtest.h>

#include "arrow/array/builder_primitive.h"
#include "arrow/filesystem/mockfs.h"
#include "arrow/memory_pool.h"
#include "arrow/table.h"
#include "arrow/util/key_value_metadata.h"
#include "arrow_file_origin.hpp"
#include "cache_test_cases.hpp"
#include "parquet_range_cache/gcs_versioned_handle.hpp"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "versioned_block_cache.hpp"

namespace prc::test {
namespace {

constexpr int64_t kBlock = 1024 * 1024;

TEST(Singleflight, EightOverlappingReadersAndFailureRecovery) {
  EXPECT_NO_THROW(Test1_OverlappingSingleflightAndErrorRecovery());
}

TEST(VersionedReads, OverwriteAndReaderCloseIsolation) {
  EXPECT_NO_THROW(Test2_MidQueryObjectVersionSwapIsolation());
}

TEST(Integrity, SingleBitRepairAndBadOriginDuringEviction) {
  EXPECT_NO_THROW(Test3_SingleByteFlipCrc32cDetectionAndVersionPinnedRepair());
}

TEST(Integrity, CrcHistoryPrefersNonresidentThenOldestResident) {
  constexpr int64_t kSmallBlock = 1024;
  BlockCacheConfig config{kSmallBlock, 2 * kSmallBlock + kSmallBlock / 2,
                          EvictionPolicy::kLru};
  config.max_expected_crc_entries = 3;
  VersionedBlockCache cache(config);
  auto origin = std::make_shared<MemoryOriginHandle>(
      "test", "object", "v1",
      arrow::Buffer::FromString(std::string(3 * kSmallBlock + kSmallBlock / 2, 'a')));
  auto key = [](int64_t block) { return BlockKey{"test", "object", "v1", block * kSmallBlock}; };
  auto read = [&](int64_t block) {
    ASSERT_TRUE(cache.ReadRange(origin, block * kSmallBlock, 1, false).ok());
    EXPECT_LE(cache.SnapshotStats().expected_crc_entries, 3);
  };

  read(0);
  read(1);
  read(2);
  ASSERT_FALSE(cache.ContainsBlock(key(0)));
  // Refresh the nonresident checksum without putting the block back in the cache.
  origin->SetReadHook([](int64_t, int64_t length) {
    return arrow::Buffer::FromString(std::string(static_cast<size_t>(length), 'b'));
  });
  EXPECT_TRUE(cache.ReadRange(origin, 0, 1, false).status().IsIOError());
  origin->ClearReadHook();
  read(3);  // The half-block fits without evicting either full block; block 0 is awaiting repair!
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, key(0)));
  EXPECT_FALSE(BlockCacheTestAccess::HasExpectedCrc(cache, key(1)));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, key(2)));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, key(3)));
  EXPECT_EQ(cache.SnapshotStats().expected_crc_entries, 3);
  EXPECT_EQ(cache.SnapshotStats().max_expected_crc_entries, 3);
  EXPECT_EQ(cache.SnapshotStats().expected_crc_evictions, 1);

  // Once block 0 heals cleanly, its history slot is normal nonresident again after eviction,
  // and nonresident entries are evicted ahead of resident blocks.
  ASSERT_TRUE(cache.ReadRange(origin, 0, 1, false).ok());
  read(1);
  read(2);
  ASSERT_FALSE(cache.ContainsBlock(key(0)));
  read(3);
  EXPECT_FALSE(BlockCacheTestAccess::HasExpectedCrc(cache, key(0)));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, key(1)));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, key(2)));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, key(3)));

  config.max_bytes = 4 * kSmallBlock;
  config.max_expected_crc_entries = 1;
  VersionedBlockCache resident_cache(config);
  ASSERT_TRUE(resident_cache.ReadRange(origin, 0, 2 * kSmallBlock, false).ok());
  EXPECT_TRUE(resident_cache.ContainsBlock(key(0)));
  EXPECT_FALSE(BlockCacheTestAccess::HasExpectedCrc(resident_cache, key(0)));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(resident_cache, key(1)));
  EXPECT_EQ(resident_cache.SnapshotStats().expected_crc_entries, 1);
  EXPECT_EQ(resident_cache.SnapshotStats().expected_crc_evictions, 1);

  // When resident space cannot fit an incoming cacheable block because a large resident block
  // is pinned (leaving only tail slack), the incoming block bypasses map_ (stays nonresident)
  // and skips history admission without incrementing expected_crc_evictions.
  BlockCacheConfig pinned_cfg{kSmallBlock, kSmallBlock + 16, EvictionPolicy::kLru, true,
                              kSmallBlock, 4 * kSmallBlock, 1.0};
  pinned_cfg.max_expected_crc_entries = 1;
  VersionedBlockCache pinned_cache(pinned_cfg);
  auto tail_spanned = std::make_shared<MemoryOriginHandle>(
      "test", "pinned_obj", "v1",
      arrow::Buffer::FromString(std::string(2 * kSmallBlock + 16, 'p')));
  ASSERT_TRUE(pinned_cache.ReadRange(tail_spanned, kSmallBlock, kSmallBlock, false).ok());
  EXPECT_EQ(pinned_cache.SnapshotStats().expected_crc_evictions, 0);
  bool run_hook_once = true;
  BlockCacheTestAccess::SetAfterSpanPinHookForTesting(pinned_cache, [&]() {
    if (!std::exchange(run_hook_once, false)) {
      return;
    }
    auto other = std::make_shared<MemoryOriginHandle>(
        "test", "other_obj", "v1", arrow::Buffer::FromString(std::string(kSmallBlock, 'q')));
    EXPECT_TRUE(pinned_cache.ReadRange(other, 0, kSmallBlock, false).ok());
    EXPECT_EQ(pinned_cache.SnapshotStats().bypass_count, 1);
    EXPECT_EQ(pinned_cache.SnapshotStats().expected_crc_evictions, 0);
  });
  ASSERT_TRUE(pinned_cache.ReadRange(tail_spanned, 0, 2 * kSmallBlock + 16, false).ok());
  BlockCacheTestAccess::SetAfterSpanPinHookForTesting(pinned_cache, nullptr);
  EXPECT_FALSE(run_hook_once);

  config.max_bytes = 0;
  VersionedBlockCache disabled(config);
  ASSERT_TRUE(disabled.ReadRange(origin, 0, 1, false).ok());
  EXPECT_EQ(disabled.SnapshotStats().max_expected_crc_entries, 0);
  EXPECT_EQ(disabled.SnapshotStats().expected_crc_entries, 0);
  EXPECT_EQ(disabled.SnapshotStats().expected_crc_evictions, 0);
}

TEST(Integrity, EvictedHistoryFailedRepairPreservesOriginalChecksum) {
  BlockCacheConfig config{2, 6, EvictionPolicy::kLru};
  config.max_expected_crc_entries = 1;
  VersionedBlockCache cache(config);

  auto payload = arrow::Buffer::FromString("aabbccddeeff");
  auto origin = std::make_shared<MemoryOriginHandle>("test", "evicted_hist", "v1", payload);
  const BlockKey b0{"test", "evicted_hist", "v1", 0};
  const BlockKey b1{"test", "evicted_hist", "v1", 2};

  ASSERT_EQ(cache.ReadRange(origin, 0, 2, false).ValueOrDie()->ToString(), "aa");
  ASSERT_EQ(cache.ReadRange(origin, 2, 2, false).ValueOrDie()->ToString(), "bb");
  ASSERT_TRUE(cache.ContainsBlock(b0));
  ASSERT_TRUE(cache.ContainsBlock(b1));
  ASSERT_FALSE(BlockCacheTestAccess::HasExpectedCrc(cache, b0));
  ASSERT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, b1));

  ASSERT_TRUE(BlockCacheTestAccess::CorruptBlockForTesting(cache, b0, 0, 0x01U));
  origin->SetReadHook([&](int64_t offset, int64_t length) {
    if (offset < 4) {
      return arrow::Buffer::FromString(std::string(static_cast<size_t>(length), 'z'));
    }
    return arrow::SliceBuffer(payload, offset, length);
  });

  // 1st read detects corruption on resident b0, force-restores b0's expected_crc, and fails repair.
  EXPECT_TRUE(cache.ReadRange(origin, 0, 2, false).status().IsIOError());
  EXPECT_FALSE(cache.ContainsBlock(b0));
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, b0));

  // 2nd immediate read (ordinary miss while origin still returns "zz") MUST also fail IOError!
  EXPECT_TRUE(cache.ReadRange(origin, 0, 2, false).status().IsIOError());
  EXPECT_FALSE(cache.ContainsBlock(b0));

  // Reading another healthy block must not evict b0's awaiting-repair checksum either.
  ASSERT_EQ(cache.ReadRange(origin, 4, 2, false).ValueOrDie()->ToString(), "cc");
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, b0));
  EXPECT_TRUE(cache.ReadRange(origin, 0, 2, false).status().IsIOError());

  // With the sole history slot occupied by b0, b1 must retain its original checksum
  // through a failed repair and resident eviction pressure.
  ASSERT_TRUE(BlockCacheTestAccess::CorruptBlockForTesting(cache, b1, 0, 0x01U));
  EXPECT_TRUE(cache.ReadRange(origin, 2, 2, false).status().IsIOError());
  EXPECT_FALSE(cache.ContainsBlock(b1));
  for (int64_t offset : {6, 8, 10}) {
    ASSERT_TRUE(cache.ReadRange(origin, offset, 2, false).ok());
  }
  EXPECT_TRUE(BlockCacheTestAccess::HasExpectedCrc(cache, b0));
  EXPECT_EQ(cache.SnapshotStats().expected_crc_entries, 1);
  EXPECT_TRUE(cache.ReadRange(origin, 2, 2, false).status().IsIOError());
  EXPECT_TRUE(cache.ReadRange(origin, 0, 2, false).status().IsIOError());

  origin->ClearReadHook();
  auto healed_second = cache.ReadRange(origin, 2, 2, false);
  ASSERT_TRUE(healed_second.ok()) << healed_second.status();
  EXPECT_EQ((*healed_second)->ToString(), "bb");
  EXPECT_TRUE(cache.ContainsBlock(b1));
  auto healed = cache.ReadRange(origin, 0, 2, false);
  ASSERT_TRUE(healed.ok()) << healed.status();
  EXPECT_EQ((*healed)->ToString(), "aa");
  EXPECT_TRUE(cache.ContainsBlock(b0));
}

TEST(Integrity, RepairRestoresOriginalChecksumAfterACompetingMiss) {
  constexpr int64_t kSmallBlock = 1024;
  BlockCacheConfig config{kSmallBlock, 3 * kSmallBlock, EvictionPolicy::kLru};
  config.max_expected_crc_entries = 2;
  VersionedBlockCache cache(config);
  auto payload = arrow::Buffer::FromString(std::string(5 * kSmallBlock, 'a'));
  auto origin = std::make_shared<MemoryOriginHandle>("test", "object", "v1", payload);
  const BlockKey first{"test", "object", "v1", 0};
  ASSERT_TRUE(cache.ReadRange(origin, 0, kSmallBlock, false).ok());
  ASSERT_TRUE(BlockCacheTestAccess::CorruptBlockForTesting(cache, first, 0, 1));

  std::latch claimed_second(1);
  std::latch release_second(1);
  origin->SetReadHook([&](int64_t offset, int64_t length) -> std::shared_ptr<arrow::Buffer> {
    if (offset == kSmallBlock) {
      claimed_second.count_down();
      release_second.wait();
    }
    if (offset == 0) {
      return arrow::Buffer::FromString(std::string(static_cast<size_t>(length), 'b'));
    }
    return arrow::SliceBuffer(payload, offset, length);
  });
  auto repair = std::async(std::launch::async, [&] {
    return cache.ReadRange(origin, 0, 2 * kSmallBlock, false).status();
  });
  claimed_second.wait();
  for (int64_t block : {2, 3, 4}) {
    EXPECT_TRUE(cache.ReadRange(origin, block * kSmallBlock, 1, false).ok());
  }
  EXPECT_FALSE(BlockCacheTestAccess::HasExpectedCrc(cache, first));
  EXPECT_TRUE(cache.ReadRange(origin, 0, 1, false).ok());
  release_second.count_down();
  EXPECT_TRUE(repair.get().IsIOError());
  EXPECT_FALSE(cache.ContainsBlock(first));
  EXPECT_TRUE(cache.ReadRange(origin, 0, 1, false).status().IsIOError());
  origin->ClearReadHook();
  auto restored = cache.ReadRange(origin, 0, 1, false);
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ((*restored)->ToString(), "a");
}

TEST(ReadBuffers, PreservesExactOriginErrorsAndRejectsShortOrOversizedBlocks) {
  auto origin = std::make_shared<MemoryOriginHandle>(
      "test", "object", "v1", arrow::Buffer::FromString("abcd"));
  auto cache = std::make_shared<VersionedBlockCache>(BlockCacheConfig{2, 4});
  CachedRandomAccessFile file(origin, cache);
  std::array<char, 8> guarded{'?', '?', '?', '?', '!', '!', '!', '!'};
  const std::array<char, 8> untouched = guarded;

  auto error = arrow::Status::Cancelled("origin read cancelled");
  origin->SetReadHook([&](int64_t, int64_t) -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    return error;
  });
  EXPECT_EQ(file.ReadAt(0, 4, false, guarded.data()).status(), error);
  EXPECT_EQ(guarded, untouched);

  // Short read & oversized buffer from MemoryOriginHandle hook are both rejected without clobbering.
  origin->SetReadHook([](int64_t, int64_t) { return arrow::Buffer::FromString("a"); });
  EXPECT_TRUE(file.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_EQ(guarded, untouched);
  origin->SetReadHook([](int64_t, int64_t) { return arrow::Buffer::FromString("abcdef"); });
  EXPECT_TRUE(file.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_EQ(guarded, untouched);
  EXPECT_EQ(cache->SnapshotStats().inflight_entries, 0);

  // Partial multi-block failure (block 0 succeeds, block 1 fails; warm block 0 + failing block 1;
  // and warm block 0 + unrepairable corrupt block 1) leaves caller output buffer untouched.
  BlockCacheConfig split_cfg{2, 4};
  split_cfg.max_coalesce_range_bytes = 2;  // Force separate per-block origin fetches.
  auto split_cache = std::make_shared<VersionedBlockCache>(split_cfg);
  CachedRandomAccessFile split_file(origin, split_cache);
  origin->SetReadHook([](int64_t offset, int64_t length) -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    if (offset == 0) {
      return arrow::Buffer::FromString(std::string(static_cast<size_t>(length), 'x'));
    }
    return arrow::Status::IOError("second block failed");
  });
  EXPECT_TRUE(split_file.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_EQ(guarded, untouched);
  EXPECT_TRUE(split_cache->ContainsBlock({"test", "object", "v1", 0}));
  // Second call classifies warm block 0 as HitSlot and fails claimed block 1 -> still untouched!
  EXPECT_TRUE(split_file.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_EQ(guarded, untouched);

  // Custom OriginVersionHandle returning oversized or short Buffer via ReadAtInto / bypass path
  // must never overflow caller buffer or silently accept short reads when allow_short_read == false.
  class BuggyOriginHandle final : public OriginVersionHandle {
   public:
    explicit BuggyOriginHandle(std::string response,
                               std::optional<int64_t> reported_count = std::nullopt)
        : response_(std::move(response)), reported_count_(reported_count) {}
    const std::string& ns() const override { return ns_; }
    const std::string& object_key() const override { return key_; }
    const std::string& immutable_version() const override { return ver_; }
    int64_t file_size() const override { return 4; }
    arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t, int64_t, bool) override {
      return arrow::Buffer::FromString(response_);
    }
    arrow::Result<int64_t> ReadAtInto(
        int64_t offset, int64_t length, bool allow_short_read, void* out) override {
      if (!reported_count_) {
        return OriginVersionHandle::ReadAtInto(offset, length, allow_short_read, out);
      }
      last_length = length;
      return *reported_count_;
    }

    int64_t last_length = 0;

   private:
    std::string ns_ = "buggy";
    std::string key_ = "obj";
    std::string ver_ = "v1";
    std::string response_;
    std::optional<int64_t> reported_count_;
  };

  auto oversized_origin = std::make_shared<BuggyOriginHandle>("01234567");
  DirectVersionedRandomAccessFile direct_oversized(oversized_origin);
  CachedRandomAccessFile cached_oversized(oversized_origin, cache);
  EXPECT_TRUE(direct_oversized.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_TRUE(direct_oversized.ReadAt(0, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(direct_oversized.ReadAt(0, 4, false).status().IsIOError());
  EXPECT_TRUE(cached_oversized.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_EQ(guarded, untouched);

  auto past_eof = std::make_shared<BuggyOriginHandle>("0123");
  DirectVersionedRandomAccessFile direct_past_eof(past_eof);
  EXPECT_TRUE(past_eof->ReadAtInto(2, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(direct_past_eof.ReadAt(2, 4, true).status().IsIOError());
  origin->SetReadHook([](int64_t, int64_t) { return arrow::Buffer::FromString("0123"); });
  OriginVersionHandle& memory_origin = *origin;
  EXPECT_TRUE(memory_origin.ReadAt(2, 4, true).status().IsIOError());
  EXPECT_TRUE(memory_origin.ReadAtInto(2, 4, true, guarded.data()).status().IsIOError());

  for (int64_t count : {-1, 1, 5}) {
    auto bogus_count = std::make_shared<BuggyOriginHandle>("", count);
    DirectVersionedRandomAccessFile direct_count(bogus_count);
    EXPECT_TRUE(direct_count.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  }
  auto oversized_tail = std::make_shared<BuggyOriginHandle>("", 3);
  DirectVersionedRandomAccessFile direct_tail(oversized_tail);
  EXPECT_TRUE(direct_tail.ReadAt(2, 4, true, guarded.data()).status().IsIOError());
  EXPECT_EQ(oversized_tail->last_length, 2);
  EXPECT_EQ(guarded, untouched);

  auto short_origin = std::make_shared<BuggyOriginHandle>("01");
  DirectVersionedRandomAccessFile direct_short(short_origin);
  EXPECT_TRUE(direct_short.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_TRUE(direct_short.ReadAt(0, 4, false).status().IsIOError());
  EXPECT_TRUE(direct_short.ReadAt(0, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(direct_short.ReadAt(0, 4, true).status().IsIOError());
  EXPECT_EQ(guarded, untouched);
  ASSERT_EQ(direct_short.ReadAt(2, 4, true, guarded.data()).ValueOrDie(), 2);
  EXPECT_EQ(std::string_view(guarded.data(), 8), "01??" "!!!!");
  ASSERT_EQ(direct_short.ReadAt(2, 4, true).ValueOrDie()->ToString(), "01");

  // Clean recovery on original cached file.
  auto fresh_cache = std::make_shared<VersionedBlockCache>(BlockCacheConfig{2, 4});
  origin->ClearReadHook();
  CachedRandomAccessFile clean_file(origin, fresh_cache);
  std::array<char, 4> out{};
  ASSERT_EQ(clean_file.ReadAt(0, out.size(), out.data()).ValueOrDie(), 4);
  EXPECT_EQ(std::string_view(out.data(), out.size()), "abcd");
  ASSERT_TRUE(BlockCacheTestAccess::CorruptBlockForTesting(
      *fresh_cache, {"test", "object", "v1", 2}, 0, 1));
  origin->SetReadHook([](int64_t, int64_t) { return arrow::Buffer::FromString("zz"); });
  guarded = untouched;
  EXPECT_TRUE(clean_file.ReadAt(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_EQ(guarded, untouched);
}

TEST(ReadBuffers, HotCallerBufferUsesNoArrowAllocations) {
  auto pool = arrow::default_memory_pool();
  arrow::ProxyMemoryPool reader_pool(pool);
  auto origin = std::make_shared<MemoryOriginHandle>(
      "test", "object", "v1", arrow::Buffer::FromString(std::string(2 * kBlock, 'r')));
  auto cache = std::make_shared<VersionedBlockCache>(BlockCacheConfig{kBlock, 2 * kBlock});
  CachedRandomAccessFile file(origin, cache, arrow::io::IOContext(&reader_pool));
  ASSERT_TRUE(file.ReadAt(0, 2 * kBlock).ok());
  EXPECT_EQ(reader_pool.num_allocations(), 1);
  const auto before = pool->num_allocations();
  std::array<char, 64> out{};
  EXPECT_EQ(file.ReadAt(kBlock - 32, out.size(), out.data()).ValueOrDie(), out.size());
  EXPECT_EQ(file.Read(out.size(), out.data()).ValueOrDie(), out.size());
  EXPECT_EQ(file.Tell().ValueOrDie(), out.size());
  EXPECT_EQ(std::string_view(out.data(), out.size()), std::string(64, 'r'));
  EXPECT_EQ(pool->num_allocations(), before);
  EXPECT_EQ(reader_pool.num_allocations(), 1);
  EXPECT_TRUE(file.ReadAt(0, 1, static_cast<void*>(nullptr)).status().IsInvalid());
  EXPECT_EQ(file.ReadAt(2 * kBlock, 1, static_cast<void*>(nullptr)).ValueOrDie(), 0);
}

TEST(ReadBuffers, SliceThresholdAndParentLifetime) {
  auto origin = std::make_shared<MemoryOriginHandle>(
      "test", "object", "v1", arrow::Buffer::FromString(std::string(2 * kBlock, 's')));
  BlockCacheConfig config{kBlock, kBlock};
  auto copy_cache = std::make_shared<VersionedBlockCache>(config);
  CachedRandomAccessFile copy_reader(origin, copy_cache);
  EXPECT_FALSE(copy_reader.ReadAt(0, kBlock).ValueOrDie()->parent());

  config.enable_single_block_zero_copy_slice = true;
  auto cache = std::make_shared<VersionedBlockCache>(config);
  CachedRandomAccessFile file(origin, cache);
  auto slice = file.ReadAt(64, kBlock / 2).ValueOrDie();
  ASSERT_NE(slice->parent(), nullptr);
  EXPECT_EQ(slice->data(), slice->parent()->data() + 64);
  EXPECT_FALSE(slice->is_mutable());
  EXPECT_FALSE(slice->parent()->is_mutable());
  EXPECT_EQ(slice->parent()->parent(), nullptr);
  EXPECT_FALSE(arrow::Buffer::GetWriter(slice->parent()).ok());
#ifdef NDEBUG
  // Arrow debug builds (#ifndef NDEBUG) abort inside CheckMutable() when mutable_data()
  // is called on an immutable Buffer; Release builds return nullptr.
  EXPECT_EQ(slice->mutable_data(), nullptr);
  EXPECT_EQ(slice->parent()->mutable_data(), nullptr);
#endif
  EXPECT_FALSE(file.ReadAt(64, 64).ValueOrDie()->parent());
  EXPECT_FALSE(file.ReadAt(kBlock / 2, kBlock).ValueOrDie()->parent());
  EXPECT_FALSE(cache->ContainsBlock({"test", "object", "v1", 0}));
  EXPECT_EQ(slice->ToString(), std::string(kBlock / 2, 's'));

  // Repaired blocks must also wrap their backing buffer as immutable on parent().
  ASSERT_TRUE(file.ReadAt(0, kBlock).ok());
  ASSERT_TRUE(BlockCacheTestAccess::CorruptBlockForTesting(*cache, {"test", "object", "v1", 0}, 0, 1));
  auto repaired_slice = file.ReadAt(0, kBlock / 2).ValueOrDie();
  ASSERT_NE(repaired_slice->parent(), nullptr);
  EXPECT_FALSE(repaired_slice->parent()->is_mutable());
  EXPECT_EQ(repaired_slice->parent()->parent(), nullptr);
#ifdef NDEBUG
  EXPECT_EQ(repaired_slice->parent()->mutable_data(), nullptr);
#endif

  // A short tail block (256 KiB when block_size is 1 MiB) uses its actual block length for ratio checks.
  auto tail_origin = std::make_shared<MemoryOriginHandle>(
      "test", "tail_object", "v1", arrow::Buffer::FromString(std::string(kBlock + 256 * 1024, 't')));
  CachedRandomAccessFile tail_file(tail_origin, cache);
  auto tail_slice = tail_file.ReadAt(kBlock, 128 * 1024).ValueOrDie();
  ASSERT_NE(tail_slice->parent(), nullptr);
  EXPECT_FALSE(tail_slice->parent()->is_mutable());
  EXPECT_FALSE(tail_file.ReadAt(kBlock, 64 * 1024).ValueOrDie()->parent());
}

class FakeLazyStreamRandomAccessFile final : public arrow::io::RandomAccessFile {
 public:
  explicit FakeLazyStreamRandomAccessFile(int fail_closed_times = 0,
                                          std::string generation = "1001",
                                          char fill_byte = 'p',
                                          int64_t size = 2 * kBlock,
                                          std::string object_path = "bucket/object")
      : fail_closed_remaining_(fail_closed_times),
        generation_(std::move(generation)),
        fill_byte_(fill_byte),
        size_(size),
        object_path_(std::move(object_path)) {}

  arrow::Status Close() override { return arrow::Status::OK(); }
  bool closed() const override {
    const int cur = concurrent_closed_.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (cur > 1) {
      racy_closed_init_.store(true, std::memory_order_release);
    }
    closed_calls_.fetch_add(1, std::memory_order_acq_rel);
    int rem = fail_closed_remaining_.load(std::memory_order_acquire);
    bool report_closed = false;
    while (rem > 0) {
      if (fail_closed_remaining_.compare_exchange_weak(
              rem, rem - 1, std::memory_order_acq_rel)) {
        report_closed = true;
        break;
      }
    }
    concurrent_closed_.fetch_sub(1, std::memory_order_acq_rel);
    return report_closed;
  }
  arrow::Result<int64_t> Tell() const override { return 0; }
  arrow::Status Seek(int64_t) override { return arrow::Status::OK(); }
  arrow::Result<int64_t> GetSize() override { return size_; }
  arrow::Result<std::shared_ptr<const arrow::KeyValueMetadata>> ReadMetadata() override {
    const auto bucket_end = object_path_.find('/');
    return arrow::KeyValueMetadata::Make({"generation", "bucket", "name"},
        {generation_, object_path_.substr(0, bucket_end), object_path_.substr(bucket_end + 1)});
  }
  arrow::Result<int64_t> Read(int64_t, void*) override { return 0; }
  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t) override {
    return arrow::AllocateBuffer(0);
  }
  arrow::Result<int64_t> ReadAt(int64_t, int64_t nbytes, void* out) override {
    forwarded_reads_.fetch_add(1, std::memory_order_acq_rel);
    if (reported_size_) {
      return *reported_size_;
    }
    if (require_parallel_entry_.load(std::memory_order_acquire)) {
      both_in_read_at_.arrive_and_wait();
    }
    std::memset(out, fill_byte_, static_cast<size_t>(nbytes));
    return nbytes;
  }
  arrow::Result<std::shared_ptr<arrow::Buffer>> ReadAt(int64_t, int64_t nbytes) override {
    forwarded_reads_.fetch_add(1, std::memory_order_acq_rel);
    if (reported_size_) {
      nbytes = *reported_size_;
    }
    if (require_parallel_entry_.load(std::memory_order_acquire)) {
      both_in_read_at_.arrive_and_wait();
    }
    return arrow::Buffer::FromString(std::string(static_cast<size_t>(nbytes), fill_byte_));
  }

  void EnableParallelReadBarrier() {
    require_parallel_entry_.store(true, std::memory_order_release);
  }
  void SetReportedSize(int64_t size) { reported_size_ = size; }
  int closed_calls() const { return closed_calls_.load(std::memory_order_acquire); }
  int forwarded_reads() const { return forwarded_reads_.load(std::memory_order_acquire); }
  bool racy_closed_init() const { return racy_closed_init_.load(std::memory_order_acquire); }

 private:
  mutable std::atomic<int> fail_closed_remaining_;
  std::string generation_;
  char fill_byte_;
  int64_t size_;
  std::string object_path_;
  std::optional<int64_t> reported_size_;
  mutable std::atomic<int> closed_calls_{0};
  mutable std::atomic<int> forwarded_reads_{0};
  mutable std::atomic<int> concurrent_closed_{0};
  mutable std::atomic<bool> racy_closed_init_{false};
  std::atomic<bool> require_parallel_entry_{false};
  std::latch both_in_read_at_{2};
};

TEST(VersionedReads, OneTimeClosedInitRetriesOnFailureThenAllowsParallelRangeReads) {
  auto raw = std::make_shared<FakeLazyStreamRandomAccessFile>(/*fail_closed_times=*/2);
  auto origin = std::make_shared<ArrowFileOrigin>(
      "gcs", "bucket/obj.parquet", "1001", 2 * kBlock, raw, /*init_closed_once=*/true);

  // First two concurrent reads encounter closed() == true (failed stream init):
  // neither may set closed_initialized_ or enter raw->ReadAt()!
  auto fail1 = std::async(std::launch::async, [&] {
    return origin->ReadAt(0, kBlock, false);
  });
  auto fail2 = std::async(std::launch::async, [&] {
    std::string buf(static_cast<size_t>(kBlock), '\0');
    return origin->ReadAtInto(kBlock, kBlock, false, buf.data());
  });
  EXPECT_TRUE(fail1.get().status().IsIOError());
  EXPECT_TRUE(fail2.get().status().IsIOError());
  EXPECT_EQ(raw->closed_calls(), 2);
  EXPECT_EQ(raw->forwarded_reads(), 0);
  EXPECT_FALSE(raw->racy_closed_init());

  // Subsequent retry succeeds on closed() == false once, then runs both Range ReadAt in parallel.
  raw->EnableParallelReadBarrier();
  auto ok1 = std::async(std::launch::async, [&] {
    return origin->ReadAt(0, kBlock, false);
  });
  auto ok2 = std::async(std::launch::async, [&] {
    std::string buf(static_cast<size_t>(kBlock), '\0');
    return origin->ReadAtInto(kBlock, kBlock, false, buf.data());
  });
  ASSERT_TRUE(ok1.get().ok());
  ASSERT_EQ(ok2.get().ValueOrDie(), kBlock);
  EXPECT_EQ(raw->closed_calls(), 3);
  EXPECT_EQ(raw->forwarded_reads(), 2);
  EXPECT_FALSE(raw->racy_closed_init());

  auto broken = std::make_shared<FakeLazyStreamRandomAccessFile>(0, "1002", 'q', 8);
  ArrowFileOrigin broken_origin("gcs", "bucket/broken.parquet", "1002", 8, broken, true);
  const std::string untouched = "????" "!!!!";
  auto guarded = untouched;
  broken->SetReportedSize(-1);
  EXPECT_TRUE(broken_origin.ReadAtInto(0, 4, true, guarded.data()).status().IsIOError());
  broken->SetReportedSize(5);
  EXPECT_TRUE(broken_origin.ReadAtInto(0, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAt(0, 4, true).status().IsIOError());
  broken->SetReportedSize(3);
  EXPECT_TRUE(broken_origin.ReadAtInto(6, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAt(6, 4, true).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAtInto(0, 4, false, guarded.data()).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAt(0, 4, false).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAtInto(0, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAt(0, 4, true).status().IsIOError());
  broken->SetReportedSize(1);
  EXPECT_TRUE(broken_origin.ReadAtInto(6, 4, true, guarded.data()).status().IsIOError());
  EXPECT_TRUE(broken_origin.ReadAt(6, 4, true).status().IsIOError());
  EXPECT_EQ(guarded, untouched);
}

TEST(Filesystem, SubTreeGcsBindsSingleHandleGenerationAndGuardsClosedInit) {
  class FakeGcsFileSystem final : public arrow::fs::FileSystem {
   public:
    std::string type_name() const override { return "gcs"; }
    bool Equals(const FileSystem& other) const override { return this == &other; }

    void PutObject(const std::string& path, std::string generation, char fill_byte,
                   int fail_closed_times = 0) {
      std::lock_guard<std::mutex> lk(mu_);
      objects_[path] = ObjectSpec{std::move(generation), fill_byte, fail_closed_times};
    }

    arrow::Result<arrow::fs::FileInfo> GetFileInfo(const std::string&) override {
      get_info_calls_.fetch_add(1, std::memory_order_acq_rel);
      return arrow::Status::NotImplemented("GetFileInfo should not be called by OpenOrigin");
    }
    arrow::Result<arrow::fs::FileInfoVector> GetFileInfo(
        const arrow::fs::FileSelector&) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status CreateDir(const std::string&, bool) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status DeleteDir(const std::string&) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status DeleteDirContents(const std::string&, bool) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status DeleteRootDirContents() override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status DeleteFile(const std::string&) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status Move(const std::string&, const std::string&) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Status CopyFile(const std::string&, const std::string&) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Result<std::shared_ptr<arrow::io::InputStream>> OpenInputStream(
        const std::string& path) override {
      return OpenInputFile(path);
    }
    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> OpenInputFile(
        const std::string& path) override {
      open_calls_.fetch_add(1, std::memory_order_acq_rel);
      std::lock_guard<std::mutex> lk(mu_);
      auto it = objects_.find(path);
      if (it == objects_.end()) {
        return arrow::Status::IOError("Not found: ", path);
      }
      auto handle = std::make_shared<FakeLazyStreamRandomAccessFile>(
          it->second.fail_closed_times, it->second.generation, it->second.fill_byte,
          2 * kBlock, path);
      last_handle_ = handle;
      return handle;
    }
    arrow::Result<std::shared_ptr<arrow::io::OutputStream>> OpenOutputStream(
        const std::string&, const std::shared_ptr<const arrow::KeyValueMetadata>&) override {
      return arrow::Status::NotImplemented("unused");
    }
    arrow::Result<std::shared_ptr<arrow::io::OutputStream>> OpenAppendStream(
        const std::string&, const std::shared_ptr<const arrow::KeyValueMetadata>&) override {
      return arrow::Status::NotImplemented("unused");
    }

    int open_calls() const { return open_calls_.load(std::memory_order_acquire); }
    int get_info_calls() const { return get_info_calls_.load(std::memory_order_acquire); }
    std::shared_ptr<FakeLazyStreamRandomAccessFile> last_handle() const {
      std::lock_guard<std::mutex> lk(mu_);
      return last_handle_;
    }

   private:
    struct ObjectSpec {
      std::string generation;
      char fill_byte = 'a';
      int fail_closed_times = 0;
    };
    mutable std::mutex mu_;
    std::map<std::string, ObjectSpec> objects_;
    std::shared_ptr<FakeLazyStreamRandomAccessFile> last_handle_;
    std::atomic<int> open_calls_{0};
    std::atomic<int> get_info_calls_{0};
  };

  auto fake_gcs = std::make_shared<FakeGcsFileSystem>();
  fake_gcs->PutObject("bucket/prefix/dir/t.parquet", "1001", 'a', /*fail_closed_times=*/1);
  auto subtree = std::make_shared<arrow::fs::SubTreeFileSystem>("bucket/prefix", fake_gcs);
  auto nested_subtree = std::make_shared<arrow::fs::SubTreeFileSystem>("dir", subtree);
  auto cache = std::make_shared<VersionedBlockCache>(BlockCacheConfig{kBlock, 4 * kBlock});
  CachingFileSystem caching_fs(nested_subtree, cache);

  auto reader_a1 = caching_fs.OpenInputFile("t.parquet").ValueOrDie();
  EXPECT_EQ(fake_gcs->open_calls(), 1);
  EXPECT_EQ(fake_gcs->get_info_calls(), 0);
  auto handle_a1 = fake_gcs->last_handle();
  ASSERT_NE(handle_a1, nullptr);

  // First ReadAt fails because closed() returns true once; retry initializes and runs in parallel.
  EXPECT_TRUE(reader_a1->ReadAt(0, 16, false).status().IsIOError());
  EXPECT_EQ(handle_a1->forwarded_reads(), 0);
  handle_a1->EnableParallelReadBarrier();
  auto r1 = std::async(std::launch::async, [&] { return reader_a1->ReadAt(0, kBlock, false); });
  auto r2 = std::async(std::launch::async, [&] { return reader_a1->ReadAt(kBlock, kBlock, false); });
  EXPECT_EQ(r1.get().ValueOrDie()->ToString(), std::string(kBlock, 'a'));
  EXPECT_EQ(r2.get().ValueOrDie()->ToString(), std::string(kBlock, 'a'));
  EXPECT_FALSE(handle_a1->racy_closed_init());

  // Re-opening same generation shares the cached blocks (0 forwarded reads on handle_a2!).
  fake_gcs->PutObject("bucket/prefix/dir/t.parquet", "1001", 'a', /*fail_closed_times=*/0);
  auto reader_a2 = caching_fs.OpenInputFile("t.parquet").ValueOrDie();
  auto handle_a2 = fake_gcs->last_handle();
  EXPECT_EQ(reader_a2->ReadAt(0, 64, false).ValueOrDie()->ToString(), std::string(64, 'a'));
  EXPECT_EQ(handle_a2->forwarded_reads(), 0);

  // Overwriting with generation 2002 isolates cache entries while reader_a1 stays pinned to 1001.
  fake_gcs->PutObject("bucket/prefix/dir/t.parquet", "2002", 'b', /*fail_closed_times=*/0);
  auto reader_b = caching_fs.OpenInputFile("t.parquet").ValueOrDie();
  EXPECT_EQ(reader_b->ReadAt(0, 64, false).ValueOrDie()->ToString(), std::string(64, 'b'));
  EXPECT_EQ(reader_a1->ReadAt(0, 64, false).ValueOrDie()->ToString(), std::string(64, 'a'));

#if PRC_HAS_GCS
  auto origin_b = OpenGcsVersionedHandle(*nested_subtree, "t.parquet", "test-subtree");
  ASSERT_TRUE(origin_b.ok()) << origin_b.status();
  EXPECT_EQ((*origin_b)->immutable_version(), "2002");
  EXPECT_EQ((*origin_b)->object_key(), "bucket/prefix/dir/t.parquet");
  EXPECT_EQ(cache->ReadRange(*origin_b, 0, 1).ValueOrDie()->ToString(), "b");

  // An identical relative path and generation can refer to another object.
  arrow::fs::SubTreeFileSystem other_subtree("bucket/other", fake_gcs);
  fake_gcs->PutObject("bucket/other/t.parquet", "2002", 'c');
  auto other_origin = OpenGcsVersionedHandle(other_subtree, "t.parquet", "test-subtree");
  ASSERT_TRUE(other_origin.ok()) << other_origin.status();
  EXPECT_EQ((*other_origin)->object_key(), "bucket/other/t.parquet");
  EXPECT_EQ(cache->ReadRange(*other_origin, 0, 1).ValueOrDie()->ToString(), "c");

  EXPECT_EQ(fake_gcs->open_calls(), 5);
  EXPECT_EQ(fake_gcs->get_info_calls(), 0);
#endif
}

TEST(Filesystem, ColdScanReadsExactBytesAndLeavesHotBlock) {
  auto base = std::make_shared<arrow::fs::internal::MockFileSystem>(arrow::fs::TimePoint{});
  auto hot = std::make_shared<MemoryOriginHandle>(
      "test", "hot", "v1", arrow::Buffer::FromString(std::string(kBlock, 'h')));
  auto cold = std::make_shared<MemoryOriginHandle>(
      "test", "cold", "v1", arrow::Buffer::FromString(std::string(2 * kBlock, 'c')));
  auto cache = std::make_shared<VersionedBlockCache>(BlockCacheConfig{kBlock, kBlock});
  auto open = [&](const std::string& path) -> arrow::Result<std::shared_ptr<OriginVersionHandle>> {
    return path == "hot" ? hot : cold;
  };
  CachingFileSystem fs(base, cache, {}, open);
  auto warm = fs.OpenInputFile("hot").ValueOrDie();
  EXPECT_EQ(warm->ReadAt(0, 64).ValueOrDie()->ToString(), std::string(64, 'h'));
  auto cold_reader = fs.OpenInputFile("cold", {.bypass_cache = true}).ValueOrDie();
  EXPECT_EQ(cold_reader->ReadAt(kBlock - 32, 64).ValueOrDie()->ToString(), std::string(64, 'c'));
  EXPECT_EQ(cold->total_reads(), 1);
  EXPECT_EQ(cold->total_bytes_read(), 64);
  EXPECT_EQ(cache->SnapshotStats().resident_blocks, 1);
  EXPECT_EQ(cache->SnapshotStats().evictions, 0);
  EXPECT_TRUE(cache->ContainsBlock({"test", "hot", "v1", 0}));

  CachingFileSystem bypass_default(base, cache, {.bypass_cache = true}, open);
  auto stream = bypass_default.OpenInputStream("cold").ValueOrDie();
  std::array<char, 32> bytes{};
  EXPECT_EQ(stream->Read(bytes.size(), bytes.data()).ValueOrDie(), bytes.size());
  EXPECT_EQ(cold->total_bytes_read(), 96);
  EXPECT_EQ(cache->SnapshotStats().expected_crc_entries, 1);
}

TEST(Filesystem, BytesAndParquetRoundTrip) {
  auto base = std::make_shared<arrow::fs::internal::MockFileSystem>(arrow::fs::TimePoint{});
  auto cache = std::make_shared<VersionedBlockCache>(BlockCacheConfig{256, 4096});
  auto fs = std::make_shared<CachingFileSystem>(base, cache);
  auto output = fs->OpenOutputStream("bytes").ValueOrDie();
  ASSERT_TRUE(output->Write("abc", 3).ok());
  ASSERT_TRUE(output->Close().ok());
  auto info = fs->GetFileInfo("bytes").ValueOrDie();
  auto first = fs->OpenInputFile(info).ValueOrDie();
  EXPECT_EQ(first->Read(3).ValueOrDie()->ToString(), "abc");
  output = fs->OpenOutputStream("bytes").ValueOrDie();
  ASSERT_TRUE(output->Write("xyz", 3).ok());
  ASSERT_TRUE(output->Close().ok());
  auto second = fs->OpenInputFileAsync("bytes").result().ValueOrDie();
  EXPECT_EQ(second->Read(3).ValueOrDie()->ToString(), "xyz");
  EXPECT_EQ(first->ReadAt(0, 3).ValueOrDie()->ToString(), "abc");

  arrow::Int64Builder values;
  ASSERT_TRUE(values.AppendValues({1, 2, 3}).ok());
  auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int64())}),
                                   {values.Finish().ValueOrDie()});
  auto parquet = fs->OpenOutputStream("test.parquet").ValueOrDie();
  ASSERT_TRUE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), parquet, 2).ok());
  ASSERT_TRUE(parquet->Close().ok());
  auto input = fs->OpenInputFile("test.parquet").ValueOrDie();
  auto reader = parquet::arrow::OpenFile(input, arrow::default_memory_pool()).ValueOrDie();
  EXPECT_TRUE(reader->ReadTable().ValueOrDie()->Equals(*table));
}

}  // namespace
}  // namespace prc::test
