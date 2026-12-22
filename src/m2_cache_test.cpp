#include "versioned_block_cache.hpp"

#include <atomic>
#include <barrier>
#include <chrono>
#include <cstring>
#include <iostream>
#include <latch>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "arrow/array/array_primitive.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/io/caching.h"
#include "arrow/io/memory.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/type.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "parquet/file_reader.h"
#include "parquet/properties.h"

namespace prc::test {
namespace {

void RequireTrue(bool cond, const std::string& msg) {
  if (!cond) {
    throw std::runtime_error("TEST ASSERTION FAILED: " + msg);
  }
}

void WaitUntilActiveWaiters(const prc::VersionedBlockCache& cache,
                            size_t expected_min,
                            double timeout_ms = 5000.0) {
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::milliseconds(static_cast<int64_t>(timeout_ms));
  while (prc::BlockCacheTestAccess::ActiveInflightWaitersForTesting(cache) < expected_min) {
    if (std::chrono::steady_clock::now() >= deadline) {
      throw std::runtime_error(
          "Timed out waiting for ActiveInflightWaitersForTesting() >= " +
          std::to_string(expected_min) + " (got " +
          std::to_string(prc::BlockCacheTestAccess::ActiveInflightWaitersForTesting(cache)) + ")");
    }
    std::this_thread::sleep_for(std::chrono::microseconds(250));
  }
}

std::shared_ptr<arrow::Buffer> MakeDeterministicPayload(int64_t size, uint64_t seed) {
  auto buf = arrow::AllocateBuffer(size).ValueOrDie();
  uint8_t* p = buf->mutable_data();
  uint64_t x = seed ^ 0x9e3779b97f4a7c15ULL;
  for (int64_t i = 0; i < size; ++i) {
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    p[i] = static_cast<uint8_t>((x * 0x2545F4914F6CDD1DULL) >> 56);
  }
  return std::move(buf);
}

void VerifySliceMatchesOracle(const arrow::Buffer& actual,
                              const arrow::Buffer& oracle,
                              int64_t offset,
                              int64_t length,
                              const std::string& label) {
  RequireTrue(actual.size() == length,
              label + ": length mismatch got=" + std::to_string(actual.size()) +
                  " expected=" + std::to_string(length));
  RequireTrue(
      std::memcmp(actual.data(), oracle.data() + offset, static_cast<size_t>(length)) == 0,
      label + ": byte-for-byte mismatch at offset=" + std::to_string(offset));
}

std::shared_ptr<arrow::Buffer> BuildInMemoryParquetFile(int num_row_groups,
                                                        int rows_per_rg,
                                                        int64_t base_value) {
  auto out_stream = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = arrow::schema({
      arrow::field("id", arrow::int64()),
      arrow::field("val", arrow::int64()),
      arrow::field("tag", arrow::utf8()),
  });

  arrow::Int64Builder id_b;
  arrow::Int64Builder val_b;
  arrow::StringBuilder tag_b;

  const int total_rows = num_row_groups * rows_per_rg;
  uint64_t rng = static_cast<uint64_t>(base_value) ^ 0x9e3779b97f4a7c15ULL;
  for (int i = 0; i < total_rows; ++i) {
    rng ^= rng >> 12;
    rng ^= rng << 25;
    rng ^= rng >> 27;
    const uint64_t noise = rng * 0x2545F4914F6CDD1DULL;
    RequireTrue(id_b.Append(i).ok(), "id Append");
    RequireTrue(val_b.Append(base_value + static_cast<int64_t>(i) * 3).ok(), "val Append");
    RequireTrue(
        tag_b.Append("row_" + std::to_string(base_value) + "_" + std::to_string(noise)).ok(),
        "tag Append");
  }

  auto table = arrow::Table::Make(schema,
                                  {
                                      id_b.Finish().ValueOrDie(),
                                      val_b.Finish().ValueOrDie(),
                                      tag_b.Finish().ValueOrDie(),
                                  });

  auto writer_props = parquet::WriterProperties::Builder()
                          .compression(arrow::Compression::ZSTD)
                          ->enable_statistics()
                          ->build();
  auto st = parquet::arrow::WriteTable(
      *table, arrow::default_memory_pool(), out_stream, rows_per_rg, writer_props);
  RequireTrue(st.ok(), "WriteTable failed: " + st.ToString());
  return out_stream->Finish().ValueOrDie();
}

int64_t SumValColumnFromReader(parquet::arrow::FileReader& reader,
                               const std::vector<int>& rgs,
                               int64_t* out_rows) {
  auto rb_reader = reader.GetRecordBatchReader(rgs, {0, 1}).ValueOrDie();
  int64_t sum_val = 0;
  int64_t rows = 0;
  std::shared_ptr<arrow::RecordBatch> batch;
  while (true) {
    RequireTrue(rb_reader->ReadNext(&batch).ok(), "ReadNext failed");
    if (!batch) break;
    const auto& val_arr = static_cast<const arrow::Int64Array&>(*batch->column(1));
    rows += batch->num_rows();
    for (int64_t i = 0; i < batch->num_rows(); ++i) {
      sum_val += val_arr.Value(i);
    }
  }
  rb_reader.reset();
  *out_rows = rows;
  return sum_val;
}

}  // namespace

// Fault Injection #1: Overlapping non-identical concurrent singleflight, short-read failure,
// and mid-publish exception cleanup (verifies waiters never hang).
void Test1_OverlappingSingleflightAndErrorRecovery() {
  constexpr int64_t kBlock = 64 * 1024;
  constexpr int64_t kFileSize = 7 * kBlock + 19377;  // 7 full blocks + 1 short EOF tail block
  auto oracle = MakeDeterministicPayload(kFileSize, 0x1001ULL);

  // Part 1A: 8 concurrent readers with overlapping but distinct unaligned & multi-block ranges.
  auto origin = std::make_shared<prc::MemoryOriginHandle>("ns1", "obj_sf", "gen_1", oracle);
  std::atomic<int> per_block_origin_fetches[8]{};
  for (auto& a : per_block_origin_fetches) a.store(0);

  std::latch first_fetch_entered(1);
  std::latch allow_origin_finish(1);

  origin->SetReadHook([&](int64_t offset, int64_t length)
                          -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    const int64_t first_b = offset / kBlock;
    const int64_t last_b = (offset + length - 1) / kBlock;
    for (int64_t b = first_b; b <= last_b; ++b) {
      per_block_origin_fetches[b].fetch_add(1, std::memory_order_acq_rel);
    }
    if (offset == kBlock) {
      first_fetch_entered.count_down();
      allow_origin_finish.wait();
    } else {
      prc::PreciseSleepForMs(6.0);
    }
    auto out = arrow::AllocateBuffer(length).ValueOrDie();
    std::memcpy(out->mutable_data(), oracle->data() + offset, static_cast<size_t>(length));
    return out;
  });

  prc::BlockCacheConfig cfg;
  cfg.block_size = kBlock;
  cfg.max_bytes = 16 * kBlock;
  cfg.policy = prc::EvictionPolicy::kS3Fifo;
  cfg.coalesce_missing_blocks = false;
  auto cache = std::make_shared<prc::VersionedBlockCache>(cfg);

  struct RangeTask {
    int64_t offset;
    int64_t length;
  };
  const std::vector<RangeTask> tasks = {
      {kBlock, 3 * kBlock},                  // blocks [1, 2, 3] (leader on blocks 1..3)
      {kBlock + 777, 2 * kBlock},            // overlaps [1, 2, 3] (pure waiter on T0)
      {2 * kBlock + 13, 3 * kBlock},         // overlaps [2, 3, 4, 5]
      {0, 2 * kBlock + 500},                 // overlaps [0, 1, 2] (claims 0 while waiting on 1,2)
      {3 * kBlock - 1024, 2 * kBlock + 99},  // overlaps [2, 3, 4]
      {4 * kBlock, kFileSize - 4 * kBlock},  // overlaps [4, 5, 6, 7(EOF tail)]
      {5 * kBlock + 333, 2 * kBlock},        // overlaps [5, 6, 7(EOF tail)]
      {1234, kFileSize - 1234},              // full-span unaligned across [0..7]
  };

  std::vector<std::shared_ptr<prc::QueryStatsTracker>> stats(tasks.size());
  std::vector<std::shared_ptr<arrow::Buffer>> results(tasks.size());
  std::vector<std::thread> workers;

  stats[0] = std::make_shared<prc::QueryStatsTracker>();
  workers.emplace_back([&, idx = size_t{0}]() {
    auto f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
        origin, cache, stats[idx], arrow::io::default_io_context());
    prc::BlockCacheTestAccess::EnterDataPhase(*f);
    results[idx] = f->ReadAt(tasks[idx].offset, tasks[idx].length, /*allow_short_read=*/false)
                        .ValueOrDie();
  });

  first_fetch_entered.wait();

  std::barrier start_followers(static_cast<std::ptrdiff_t>(tasks.size()));
  for (size_t i = 1; i < tasks.size(); ++i) {
    stats[i] = std::make_shared<prc::QueryStatsTracker>();
    workers.emplace_back([&, idx = i]() {
      auto f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
          origin, cache, stats[idx], arrow::io::default_io_context());
      prc::BlockCacheTestAccess::EnterDataPhase(*f);
      start_followers.arrive_and_wait();
      results[idx] = f->ReadAt(tasks[idx].offset, tasks[idx].length, /*allow_short_read=*/false)
                          .ValueOrDie();
    });
  }
  start_followers.arrive_and_wait();
  // Deterministically wait until at least T1 (pure waiter on [1,2,3]) is inside cv.wait!
  WaitUntilActiveWaiters(*cache, 1);
  allow_origin_finish.count_down();

  for (auto& t : workers) t.join();

  int64_t total_wait_hits = 0;
  int64_t total_wait_failures = 0;
  int64_t sum_query_gets = 0;
  int64_t sum_query_remote_bytes = 0;
  for (size_t i = 0; i < tasks.size(); ++i) {
    VerifySliceMatchesOracle(
        *results[i], *oracle, tasks[i].offset, tasks[i].length, "T1_overlap_" + std::to_string(i));
    const auto st = stats[i]->Snapshot();
    total_wait_hits += st.inflight_wait_hits;
    total_wait_failures += st.inflight_wait_failures;
    sum_query_gets += st.remote_total_gets;
    sum_query_remote_bytes += st.remote_total_bytes;
  }

  for (int b = 0; b < 8; ++b) {
    RequireTrue(per_block_origin_fetches[b].load() == 1,
                "Block " + std::to_string(b) + " fetched " +
                    std::to_string(per_block_origin_fetches[b].load()) + " times (expected 1)");
  }
  RequireTrue(total_wait_hits > 0 && total_wait_failures == 0,
              "Expected positive singleflight wait hits and 0 wait failures");
  RequireTrue(sum_query_gets == origin->total_reads(), "Per-query GET sum must match origin reads");
  RequireTrue(sum_query_remote_bytes == kFileSize,
              "Total fetched bytes across all 8 blocks must equal exact file size");
  RequireTrue(cache->SnapshotStats().inflight_entries == 0, "Inflight map must be empty");

  // Part 1B: Short-read failure during singleflight with deterministic waiter barrier.
  origin->ResetCountersForTesting();
  auto err_cache = std::make_shared<prc::VersionedBlockCache>(cfg);
  std::latch err_entered(1);
  std::latch err_release(1);
  origin->SetReadHook([&](int64_t, int64_t length) -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    err_entered.count_down();
    err_release.wait();
    return arrow::AllocateBuffer(length / 2).ValueOrDie();
  });

  auto leader_stats = std::make_shared<prc::QueryStatsTracker>();
  arrow::Status leader_st;
  std::thread leader([&]() {
    auto f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
        origin, err_cache, leader_stats, arrow::io::default_io_context());
    leader_st = f->ReadAt(0, 2 * kBlock, /*allow_short_read=*/false).status();
  });
  err_entered.wait();

  std::vector<std::shared_ptr<prc::QueryStatsTracker>> follower_stats(3);
  std::vector<arrow::Status> follower_sts(3);
  std::vector<std::thread> err_waiters;
  for (int w = 0; w < 3; ++w) {
    follower_stats[w] = std::make_shared<prc::QueryStatsTracker>();
    err_waiters.emplace_back([&, w]() {
      auto f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
          origin, err_cache, follower_stats[w], arrow::io::default_io_context());
      follower_sts[w] = f->ReadAt(w * (kBlock / 2), kBlock, /*allow_short_read=*/false).status();
    });
  }
  // Deterministically confirm all 3 followers are blocked on singleflight BEFORE releasing error!
  WaitUntilActiveWaiters(*err_cache, 3);
  err_release.count_down();
  leader.join();
  for (auto& t : err_waiters) t.join();

  RequireTrue(leader_st.IsIOError(), "Leader must fail with IOError on short read");
  RequireTrue(origin->total_reads() == 1 && origin->failed_reads() == 1,
              "Only the leader should have called origin once (got " +
                  std::to_string(origin->total_reads()) + ")");
  RequireTrue(leader_stats->Snapshot().remote_failed_gets == 1 &&
                  leader_stats->Snapshot().remote_total_gets == 0,
              "Leader must record 1 failed GET and 0 succeeded GETs");
  for (int w = 0; w < 3; ++w) {
    RequireTrue(follower_sts[w].IsIOError(), "Follower must receive IOError from leader");
    const auto fs = follower_stats[w]->Snapshot();
    RequireTrue(fs.inflight_wait_hits == 0 && fs.inflight_wait_bytes == 0 &&
                    fs.inflight_wait_failures == 1,
                "Failed waiter must record 0 wait hits/bytes and 1 wait failure");
  }
  RequireTrue(err_cache->SnapshotStats().inflight_entries == 0 &&
                  err_cache->SnapshotStats().resident_blocks == 0,
              "Failed fetch must leave 0 inflight and 0 resident blocks");

  // Retry after clearing error hook -> succeeds byte-for-byte.
  origin->ClearReadHook();
  origin->ResetCountersForTesting();
  prc::CachedRandomAccessFile retry_f(origin, err_cache, arrow::io::default_io_context());
  auto retry_buf = retry_f.ReadAt(0, 2 * kBlock, /*allow_short_read=*/false).ValueOrDie();
  VerifySliceMatchesOracle(*retry_buf, *oracle, 0, 2 * kBlock, "T1_retry_after_error");

  // Part 1C: Exception thrown mid-publish (after block 0 published, before block 1 published)
  // wakes follower waiting on block 1 instead of hanging forever.
  auto exc_cache = std::make_shared<prc::VersionedBlockCache>(cfg);
  std::latch exc_origin_entered(1);
  std::latch exc_origin_release(1);
  origin->SetReadHook([&](int64_t offset, int64_t length)
                          -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    exc_origin_entered.count_down();
    exc_origin_release.wait();
    auto out = arrow::AllocateBuffer(length).ValueOrDie();
    std::memcpy(out->mutable_data(), oracle->data() + offset, static_cast<size_t>(length));
    return out;
  });
  prc::BlockCacheTestAccess::SetBeforePublishHookForTesting(*exc_cache, [](size_t claim_idx) {
    if (claim_idx == 1) {
      throw std::runtime_error("injected mid-publish exception on block 1");
    }
  });

  bool leader_caught_exception = false;
  std::thread exc_leader([&]() {
    prc::CachedRandomAccessFile f(origin, exc_cache, arrow::io::default_io_context());
    try {
      (void)f.ReadAt(0, 2 * kBlock, /*allow_short_read=*/false);
    } catch (const std::runtime_error&) {
      leader_caught_exception = true;
    }
  });
  exc_origin_entered.wait();

  arrow::Status block1_waiter_st;
  std::thread block1_waiter([&]() {
    prc::CachedRandomAccessFile f(origin, exc_cache, arrow::io::default_io_context());
    block1_waiter_st = f.ReadAt(kBlock, kBlock, /*allow_short_read=*/false).status();
  });
  WaitUntilActiveWaiters(*exc_cache, 1);
  exc_origin_release.count_down();
  exc_leader.join();
  block1_waiter.join();

  RequireTrue(leader_caught_exception, "Leader must propagate injected mid-publish exception");
  RequireTrue(block1_waiter_st.IsIOError(),
              "Follower on block 1 must wake with IOError when leader throws mid-publish");
  RequireTrue(exc_cache->SnapshotStats().inflight_entries == 0,
              "ClaimGuard must clear all remaining inflight entries on exception");
  prc::BlockCacheTestAccess::SetBeforePublishHookForTesting(*exc_cache, nullptr);
  origin->ClearReadHook();
  auto post_exc = exc_cache->ReadRange(origin, 0, 2 * kBlock, false).ValueOrDie();
  VerifySliceMatchesOracle(*post_exc, *oracle, 0, 2 * kBlock, "T1_post_exception_recovery");

  std::cout << "[PASS] Fault Injection #1: Overlapping concurrent singleflight (each block fetched 1x, "
            << "wait_hits=" << total_wait_hits
            << ") + deterministic short-read & mid-publish exception recovery.\n";
}

// Fault Injection #2: Mid-query object version swap, duplicate version-id rejection,
// delimiter-collision structured keys, and per-Reader Close() isolation.
void Test2_MidQueryObjectVersionSwapIsolation() {
  auto pq_v1 = BuildInMemoryParquetFile(/*num_row_groups=*/4, /*rows_per_rg=*/4096, /*base=*/100);
  auto pq_v2 = BuildInMemoryParquetFile(/*num_row_groups=*/6, /*rows_per_rg=*/4096, /*base=*/900000);
  RequireTrue(pq_v1->size() > 128 * 1024 && pq_v1->size() != pq_v2->size(),
              "v1 and v2 Parquet sizes must exceed 128 KiB and differ");

  auto h_v1 = std::make_shared<prc::MemoryOriginHandle>("lake", "trips.parquet", "gen_v1", pq_v1);
  auto h_v2 = std::make_shared<prc::MemoryOriginHandle>("lake", "trips.parquet", "gen_v2", pq_v2);

  prc::VersionedObjectStore store;
  RequireTrue(store.PublishVersion(h_v1).ok(), "Initial PublishVersion(v1) must succeed");
  // Idempotent re-publish of the exact same handle is OK, but a different handle for gen_v1 MUST fail!
  RequireTrue(store.PublishVersion(h_v1).ok(), "Idempotent PublishVersion(h_v1) must succeed");
  auto forged_v1 =
      std::make_shared<prc::MemoryOriginHandle>("lake", "trips.parquet", "gen_v1", pq_v2);
  auto dup_st = store.PublishVersion(forged_v1);
  RequireTrue(dup_st.IsAlreadyExists(),
              "Rebinding same immutable_version to another handle must return AlreadyExists");

  // Verify structured keys prevent delimiter collisions like ("a", "b#1:c") vs ("a#5:b", "c").
  auto col_a = MakeDeterministicPayload(4096, 0xA1ULL);
  auto col_b = MakeDeterministicPayload(8192, 0xB2ULL);
  RequireTrue(store
                  .PublishVersion(std::make_shared<prc::MemoryOriginHandle>(
                      "ns_col", "a", "b#1:c", col_a))
                  .ok(),
              "Publish collision key A");
  RequireTrue(store
                  .PublishVersion(std::make_shared<prc::MemoryOriginHandle>(
                      "ns_col", "a#5:b", "c", col_b))
                  .ok(),
              "Publish collision key B");
  RequireTrue(store.OpenVersion("ns_col", "a", "b#1:c").ValueOrDie()->file_size() == 4096 &&
                  store.OpenVersion("ns_col", "a#5:b", "c").ValueOrDie()->file_size() == 8192,
              "Structured ObjectVersionKey must never collide on '#' or ':' delimiters");

  prc::BlockCacheConfig cfg;
  cfg.block_size = 16 * 1024;
  cfg.max_bytes = 4 * 1024 * 1024;
  cfg.policy = prc::EvictionPolicy::kS3Fifo;
  auto shared_cache = std::make_shared<prc::VersionedBlockCache>(cfg);

  // Step 1: Query 1 opens "lake/trips.parquet" (pins gen_v1 + v1 size) and reads ONLY the Footer.
  auto q1_stats = std::make_shared<prc::QueryStatsTracker>();
  auto q1_origin = store.OpenCurrent("lake", "trips.parquet").ValueOrDie();
  RequireTrue(q1_origin->immutable_version() == "gen_v1", "Q1 must bind gen_v1");

  auto q1_file = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
      q1_origin, shared_cache, q1_stats, arrow::io::default_io_context());
  auto q1_raw = parquet::ParquetFileReader::Open(q1_file);
  auto q1_reader = parquet::arrow::FileReader::Make(
                       arrow::default_memory_pool(), std::move(q1_raw))
                       .ValueOrDie();
  prc::BlockCacheTestAccess::EnterDataPhase(*q1_file);

  RequireTrue(!shared_cache->ContainsBlock({"lake", "trips.parquet", "gen_v1", 0}),
              "gen_v1 block 0 must still be cold before v2 publish");

  // Step 2: Publish gen_v2 under the SAME key and warm gen_v2 into the SAME shared cache.
  RequireTrue(store.PublishVersion(h_v2).ok(), "PublishVersion(v2) must succeed");
  auto q2_stats = std::make_shared<prc::QueryStatsTracker>();
  auto q2_origin = store.OpenCurrent("lake", "trips.parquet").ValueOrDie();
  RequireTrue(q2_origin->immutable_version() == "gen_v2", "Q2 must bind gen_v2");

  auto q2_file = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
      q2_origin, shared_cache, q2_stats, arrow::io::default_io_context());
  auto q2_raw = parquet::ParquetFileReader::Open(q2_file);
  parquet::ArrowReaderProperties props(true);
  props.set_pre_buffer(true);
  props.set_cache_options(arrow::io::CacheOptions::Defaults());
  auto q2_reader = parquet::arrow::FileReader::Make(
                       arrow::default_memory_pool(), std::move(q2_raw), props)
                       .ValueOrDie();
  prc::BlockCacheTestAccess::EnterDataPhase(*q2_file);

  int64_t q2_rows = 0;
  const int64_t q2_sum = SumValColumnFromReader(*q2_reader, {0, 1, 2, 3, 4, 5}, &q2_rows);
  RequireTrue(q2_file->GetSize().ValueOrDie() == pq_v2->size(), "Q2 size must match v2");
  RequireTrue(shared_cache->ContainsBlock({"lake", "trips.parquet", "gen_v2", 0}),
              "gen_v2 block 0 must now reside in shared cache");

  // Step 3: In-flight Query 1 reads its Row Groups — fetches missing gen_v1 blocks cleanly.
  RequireTrue(q1_file->GetSize().ValueOrDie() == pq_v1->size(),
              "In-flight Q1 GetSize() must remain pinned to v1");
  int64_t q1_rows = 0;
  const int64_t q1_sum = SumValColumnFromReader(*q1_reader, {0, 1, 2, 3}, &q1_rows);

  const int64_t n1 = 4 * 4096;
  const int64_t expected_sum1 = n1 * 100 + 3 * (n1 * (n1 - 1) / 2);
  const int64_t n2 = 6 * 4096;
  const int64_t expected_sum2 = n2 * 900000 + 3 * (n2 * (n2 - 1) / 2);

  RequireTrue(q1_rows == n1 && q1_sum == expected_sum1, "In-flight v1 query corrupted by v2!");
  RequireTrue(q2_rows == n2 && q2_sum == expected_sum2, "New v2 query sum mismatch!");

  auto full_v1 = q1_file->ReadAt(0, pq_v1->size(), /*allow_short_read=*/false).ValueOrDie();
  auto full_v2 = q2_file->ReadAt(0, pq_v2->size(), /*allow_short_read=*/false).ValueOrDie();
  VerifySliceMatchesOracle(*full_v1, *pq_v1, 0, pq_v1->size(), "T2_full_v1_bytes");
  VerifySliceMatchesOracle(*full_v2, *pq_v2, 0, pq_v2->size(), "T2_full_v2_bytes");

  // Step 4: Verify per-Reader Close() only closes that Reader, not sibling Readers on same handle.
  prc::CachedRandomAccessFile sib_c1(q1_origin, shared_cache, arrow::io::default_io_context());
  prc::CachedRandomAccessFile sib_c2(q1_origin, shared_cache, arrow::io::default_io_context());
  prc::DirectVersionedRandomAccessFile sib_d1(q1_origin, arrow::io::default_io_context());
  prc::DirectVersionedRandomAccessFile sib_d2(q1_origin, arrow::io::default_io_context());
  RequireTrue(sib_c1.Close().ok() && sib_d1.Close().ok(), "Close() must succeed");
  RequireTrue(sib_c1.ReadAt(0, 64, false).status().IsInvalid() &&
                  sib_c1.GetSize().status().IsInvalid() &&
                  sib_d1.ReadAt(0, 64, false).status().IsInvalid() &&
                  sib_d1.GetSize().status().IsInvalid(),
              "Closed Reader must reject ReadAt/GetSize with Invalid");
  VerifySliceMatchesOracle(
      *sib_c2.ReadAt(0, 1024, false).ValueOrDie(), *pq_v1, 0, 1024, "T2_sibling_cached_after_close");
  VerifySliceMatchesOracle(
      *sib_d2.ReadAt(0, 1024, false).ValueOrDie(), *pq_v1, 0, 1024, "T2_sibling_direct_after_close");

  // Step 5: Deleted generation returns explicit KeyError and records failed GET.
  auto exp_stats = std::make_shared<prc::QueryStatsTracker>();
  h_v1->SetMissingGenerationError(true);
  auto expired_f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
      h_v1,
      std::make_shared<prc::VersionedBlockCache>(cfg),
      exp_stats,
      arrow::io::default_io_context());
  auto exp_res = expired_f->ReadAt(0, 1024, /*allow_short_read=*/false);
  RequireTrue(!exp_res.ok() && exp_res.status().IsKeyError() &&
                  exp_stats->Snapshot().remote_failed_gets == 1,
              "Deleted generation must fail explicitly with KeyError and record failed GET");

  std::cout << "[PASS] Fault Injection #2: Mid-query version swap, immutable version identity, "
            << "collision-free keys, and Reader Close() isolation verified.\n";
}

// Fault Injection #3: Single-bit block corruption detected via CRC32C, deterministic concurrent
// repair waiting, and rejection of corrupted origin repair/miss responses against expected CRC32C.
void Test3_SingleByteFlipCrc32cDetectionAndVersionPinnedRepair() {
  const char kVec[] = "123456789";
  const uint32_t hw_vec = prc::ComputeCrc32c(reinterpret_cast<const uint8_t*>(kVec), 9);
  const uint32_t sw_vec = prc::ComputeCrc32cSoftware(reinterpret_cast<const uint8_t*>(kVec), 9);
  RequireTrue(hw_vec == 0xE3069283U && sw_vec == 0xE3069283U,
              "CRC32C standard vector mismatch");

  constexpr int64_t kBlock = 64 * 1024;
  constexpr int64_t kV1Size = 3 * kBlock + 7777;
  auto oracle_v1 = MakeDeterministicPayload(kV1Size, 0x3003ULL);
  auto oracle_v2 = MakeDeterministicPayload(kV1Size + kBlock, 0x9999ULL);

  for (int off = 0; off < 17; ++off) {
    const size_t len = static_cast<size_t>(1029 + off * 37);
    RequireTrue(prc::ComputeCrc32c(oracle_v1->data() + off, len) ==
                    prc::ComputeCrc32cSoftware(oracle_v1->data() + off, len),
                "Hardware vs software CRC32C mismatch");
  }

  auto h_v1 = std::make_shared<prc::MemoryOriginHandle>("ns3", "data.bin", "v1", oracle_v1);
  auto h_v2 = std::make_shared<prc::MemoryOriginHandle>("ns3", "data.bin", "v2", oracle_v2);
  prc::VersionedObjectStore store;
  RequireTrue(store.PublishVersion(h_v1).ok(), "Publish v1");

  prc::BlockCacheConfig cfg;
  cfg.block_size = kBlock;
  cfg.max_bytes = 8 * kBlock;
  cfg.policy = prc::EvictionPolicy::kLru;
  auto cache = std::make_shared<prc::VersionedBlockCache>(cfg);

  auto v1_open = store.OpenCurrent("ns3", "data.bin").ValueOrDie();
  {
    prc::CachedRandomAccessFile warm_f(v1_open, cache, arrow::io::default_io_context());
    auto warm_buf = warm_f.ReadAt(0, kV1Size, /*allow_short_read=*/false).ValueOrDie();
    VerifySliceMatchesOracle(*warm_buf, *oracle_v1, 0, kV1Size, "T3_warm_v1");
  }
  RequireTrue(store.PublishVersion(h_v2).ok(), "Publish v2");
  h_v1->ResetCountersForTesting();

  // Part 3A: Flip 1 bit in full block #1 and 1 bit in short tail block #3, and hold repair fetch
  // until follower threads deterministically enqueue on the repair InflightEntry!
  RequireTrue(prc::BlockCacheTestAccess::CorruptBlockForTesting(*cache, {"ns3", "data.bin", "v1", kBlock}, 12345, 0x01U),
              "Failed to inject 1-bit flip in block 1");
  RequireTrue(prc::BlockCacheTestAccess::CorruptBlockForTesting(*cache, {"ns3", "data.bin", "v1", 3 * kBlock}, 7776, 0x80U),
              "Failed to inject 1-bit flip in short tail block 3");

  std::atomic<bool> hold_first_repair{true};
  std::latch repair_entered(1);
  std::latch repair_release(1);
  h_v1->SetReadHook([&](int64_t offset, int64_t length)
                        -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    if (offset == kBlock && hold_first_repair.exchange(false, std::memory_order_acq_rel)) {
      repair_entered.count_down();
      repair_release.wait();
    }
    auto out = arrow::AllocateBuffer(length).ValueOrDie();
    std::memcpy(out->mutable_data(), oracle_v1->data() + offset, static_cast<size_t>(length));
    return out;
  });

  constexpr int kThreads = 8;
  std::vector<std::shared_ptr<arrow::Buffer>> outs(kThreads);
  std::vector<std::shared_ptr<prc::QueryStatsTracker>> qstats(kThreads);
  std::vector<std::thread> threads;

  // Thread 0 starts repair on block #1 and pauses at repair_entered.
  qstats[0] = std::make_shared<prc::QueryStatsTracker>();
  threads.emplace_back([&]() {
    auto f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
        v1_open, cache, qstats[0], arrow::io::default_io_context());
    prc::BlockCacheTestAccess::EnterDataPhase(*f);
    const int64_t off = kBlock + 256;  // partial slice inside block #1!
    outs[0] = f->ReadAt(off, kV1Size - off, /*allow_short_read=*/false).ValueOrDie();
  });
  repair_entered.wait();

  for (int t = 1; t < kThreads; ++t) {
    qstats[t] = std::make_shared<prc::QueryStatsTracker>();
    threads.emplace_back([&, t]() {
      auto f = prc::BlockCacheTestAccess::MakeInstrumentedCachedFile(
          v1_open, cache, qstats[t], arrow::io::default_io_context());
      prc::BlockCacheTestAccess::EnterDataPhase(*f);
      const int64_t off = (t % 2 == 0) ? (kBlock - 512) : (kBlock + 256);
      outs[t] = f->ReadAt(off, kV1Size - off, /*allow_short_read=*/false).ValueOrDie();
    });
  }
  // Confirm all 7 follower threads are actively waiting on block #1 repair singleflight!
  WaitUntilActiveWaiters(*cache, kThreads - 1);
  repair_release.count_down();
  for (auto& th : threads) th.join();
  h_v1->ClearReadHook();

  int64_t sum_corrupt = 0;
  int64_t sum_repaired = 0;
  int64_t sum_wait_hits = 0;
  for (int t = 0; t < kThreads; ++t) {
    const int64_t off = (t == 0 || t % 2 != 0) ? (kBlock + 256) : (kBlock - 512);
    const int64_t len = kV1Size - off;
    VerifySliceMatchesOracle(*outs[t], *oracle_v1, off, len, "T3_repaired_" + std::to_string(t));
    auto s = qstats[t]->Snapshot();
    sum_corrupt += s.crc_corrupt_detected;
    sum_repaired += s.crc_repaired_blocks;
    sum_wait_hits += s.inflight_wait_hits;
    if (t == 1) {
      // Thread 1 read from kBlock + 256 -> served_len on block #1 is exactly (kBlock - 256) = 65280 B
      // (plus 7777 B if block #3 was also still inflight; strictly never 65536 B!).
      const int64_t b1_served = kBlock - 256;
      RequireTrue(s.inflight_wait_bytes == b1_served ||
                      s.inflight_wait_bytes == (b1_served + 7777),
                  "Repair waiter bytes must equal exact served_len (65280 or 73057), got " +
                      std::to_string(s.inflight_wait_bytes));
    }
  }

  const auto cstats = cache->SnapshotStats();
  RequireTrue(cstats.crc_corrupt_evictions == 2, "Expected 2 corrupted block evictions");
  RequireTrue(sum_corrupt == 2 && sum_repaired == 2 && sum_wait_hits >= 7,
              "Expected 2 repairs and >= 7 repair singleflight wait hits");
  RequireTrue(h_v1->total_reads() == 2 && h_v2->total_reads() == 0,
              "Repair must read v1 origin twice and v2 zero times");

  // Part 3B: Origin returning same-length corrupted bytes MUST fail expected immutable CRC32C
  // on BOTH RepairCorruptedBlock AND subsequent normal ReadRange cache-miss retries!
  RequireTrue(prc::BlockCacheTestAccess::CorruptBlockForTesting(*cache, {"ns3", "data.bin", "v1", 0}, 77, 0x04U),
              "Inject corruption in block 0");
  h_v1->SetReadHook([&](int64_t offset, int64_t length)
                        -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    auto bad_origin = arrow::AllocateBuffer(length).ValueOrDie();
    std::memcpy(
        bad_origin->mutable_data(), oracle_v1->data() + offset, static_cast<size_t>(length));
    bad_origin->mutable_data()[19] ^= 0x20U;  // Same length, wrong CRC32C!
    return bad_origin;
  });

  prc::CachedRandomAccessFile bad_rep_f(v1_open, cache, arrow::io::default_io_context());
  auto bad_rep_st = bad_rep_f.ReadAt(0, kBlock, /*allow_short_read=*/false).status();
  RequireTrue(bad_rep_st.IsIOError(),
              "Repair must reject same-length origin response whose CRC32C != expected_crc");
  RequireTrue(!cache->ContainsBlock({"ns3", "data.bin", "v1", 0}),
              "Rejected repair block must not reside in cache");

  // Block 0 is now evicted; a normal cache-miss ReadAt while origin is STILL bad must ALSO fail!
  auto bad_miss_st = bad_rep_f.ReadAt(0, kBlock, /*allow_short_read=*/false).status();
  RequireTrue(bad_miss_st.IsIOError(),
              "Subsequent normal miss must preserve and enforce expected immutable CRC32C");

  // Restore clean origin -> next retry succeeds cleanly and re-admits block 0!
  h_v1->ClearReadHook();
  auto clean_retry = bad_rep_f.ReadAt(0, kV1Size, /*allow_short_read=*/false).ValueOrDie();
  VerifySliceMatchesOracle(*clean_retry, *oracle_v1, 0, kV1Size, "T3_clean_retry_after_bad_origin");
  RequireTrue(cache->ContainsBlock({"ns3", "data.bin", "v1", 0}),
              "Clean retry must re-admit block 0");

  // Part 3C: Interleaved eviction + concurrent normal miss about to publish bad bytes while
  // another thread holding the old bad_entry enters RepairCorruptedBlock — atomic check+insert
  // under mutex_ rejects the bad block for BOTH the normal miss and the repair waiter!
  prc::BlockCacheConfig race_cfg{kBlock, 2 * kBlock, prc::EvictionPolicy::kLru, false};
  race_cfg.max_expected_crc_entries = 1;
  auto race_cache = std::make_shared<prc::VersionedBlockCache>(race_cfg);
  (void)race_cache->ReadRange(v1_open, 0, kBlock, false).ValueOrDie();
  RequireTrue(prc::BlockCacheTestAccess::CorruptBlockForTesting(*race_cache, {"ns3", "data.bin", "v1", 0}, 11, 0x08U),
              "Corrupt block 0 in race_cache");

  std::latch trep_classified(1);
  std::latch allow_trep_enter_repair(1);
  std::latch tmiss_before_publish(1);
  std::latch allow_tmiss_publish(1);
  std::atomic<int> b0_hook_calls{0};
  std::atomic<bool> gate_tmiss_publish{false};

  h_v1->SetReadHook([&](int64_t offset, int64_t length)
                        -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    if (offset == kBlock) {
      trep_classified.count_down();
      allow_trep_enter_repair.wait();
    } else if (offset == 0) {
      b0_hook_calls.fetch_add(1, std::memory_order_acq_rel);
      auto bad_buf = arrow::AllocateBuffer(length).ValueOrDie();
      std::memcpy(bad_buf->mutable_data(), oracle_v1->data(), static_cast<size_t>(length));
      bad_buf->mutable_data()[5] ^= 0x40U;
      return bad_buf;
    }
    auto out = arrow::AllocateBuffer(length).ValueOrDie();
    std::memcpy(out->mutable_data(), oracle_v1->data() + offset, static_cast<size_t>(length));
    return out;
  });

  prc::BlockCacheTestAccess::SetBeforePublishHookForTesting(*race_cache, [&](size_t) {
    if (gate_tmiss_publish.exchange(false, std::memory_order_acq_rel)) {
      tmiss_before_publish.count_down();
      allow_tmiss_publish.wait();
    }
  });

  arrow::Status t_rep_st;
  std::thread t_rep([&]() {
    // Step 1 hits corrupted block 0 & claims block 1; pauses inside ReadHook(offset == kBlock).
    t_rep_st = race_cache->ReadRange(v1_open, 0, 2 * kBlock, false).status();
  });
  trep_classified.wait();

  // Evict corrupted block 0 from the 2-block LRU by reading blocks 2 and 3.
  (void)race_cache->ReadRange(v1_open, 2 * kBlock, kBlock, false).ValueOrDie();
  (void)race_cache->ReadRange(v1_open, 3 * kBlock, 7777, false).ValueOrDie();
  RequireTrue(!race_cache->ContainsBlock({"ns3", "data.bin", "v1", 0}),
              "Corrupted block 0 must be evicted before normal miss starts");
  RequireTrue(!prc::BlockCacheTestAccess::HasExpectedCrc(*race_cache, {"ns3", "data.bin", "v1", 0}),
              "CRC history for block 0 must be evicted before the repair joins");

  // Launch normal miss on block 0; pause it right before CompleteInflightAndInsert!
  gate_tmiss_publish.store(true, std::memory_order_release);
  arrow::Status t_miss_st;
  std::thread t_miss([&]() {
    t_miss_st = race_cache->ReadRange(v1_open, 0, kBlock, false).status();
  });
  tmiss_before_publish.wait();

  // Now let t_rep finish block 1 and enter RepairCorruptedBlock(bad_entry): it records
  // expected_crc and waits on t_miss's InflightEntry!
  allow_trep_enter_repair.count_down();
  WaitUntilActiveWaiters(*race_cache, 1);

  // Release t_miss into CompleteInflightAndInsert -> atomic CRC check rejects bad_buf!
  allow_tmiss_publish.count_down();
  t_rep.join();
  t_miss.join();
  prc::BlockCacheTestAccess::SetBeforePublishHookForTesting(*race_cache, nullptr);
  h_v1->ClearReadHook();

  RequireTrue(t_rep_st.IsIOError() && t_miss_st.IsIOError(),
              "Both normal miss and concurrent repair must reject bad bytes under atomic CRC check");
  RequireTrue(!race_cache->ContainsBlock({"ns3", "data.bin", "v1", 0}),
              "Bad block 0 must NOT be admitted into cache");
  auto post_race_clean =
      race_cache->ReadRange(v1_open, 0, kBlock, false).ValueOrDie();
  VerifySliceMatchesOracle(*post_race_clean, *oracle_v1, 0, kBlock, "T3_post_race_clean");

  std::cout << "[PASS] Fault Injection #3: Single-bit CRC32C corruption, 8-thread deterministic "
            << "repair waiting, and bad-origin expected-CRC enforcement passed.\n";
}

// Invariant #4: Small-capacity edge cases, S3-FIFO (freq >= 2) vs LRU scan resistance,
// and missing-block hole coalescing boundaries (including concurrent gap-pin protection).
void Test4_S3FifoScanResistanceAndCoalescingSwitch() {
  constexpr int64_t kBlock = 64 * 1024;

  // Part 4A: Edge capacities (0, 0.5x, 1x, 1.5x, 2x block_size) + huge block_size (2^62)
  // overflow guard for BOTH LRU and S3-FIFO.
  auto edge_data = MakeDeterministicPayload(2 * kBlock + 1024, 0x7777ULL);
  auto edge_origin = std::make_shared<prc::MemoryOriginHandle>("ns4", "edge", "v1", edge_data);
  for (auto pol : {prc::EvictionPolicy::kLru, prc::EvictionPolicy::kS3Fifo}) {
    for (int64_t cap :
         {int64_t{0}, kBlock / 2, kBlock, kBlock + kBlock / 2, 2 * kBlock}) {
      prc::BlockCacheConfig ecfg{kBlock, cap, pol, false};
      prc::VersionedBlockCache ec(ecfg);
      auto r = ec.ReadRange(edge_origin, 0, edge_data->size(), false).ValueOrDie();
      VerifySliceMatchesOracle(*r, *edge_data, 0, edge_data->size(), "T4_edge_cap");
      RequireTrue(ec.SnapshotStats().used_bytes <= cap,
                  "Used bytes exceeded cap=" + std::to_string(cap));
    }
    constexpr int64_t kHugeBlock = (int64_t{1} << 62);
    constexpr int64_t kCap16MiB = 16 * 1024 * 1024;
    prc::BlockCacheConfig huge_cfg{kHugeBlock, kCap16MiB, pol, false};
    prc::VersionedBlockCache huge_cache(huge_cfg);
    const auto huge_snap = huge_cache.SnapshotStats();
    RequireTrue(huge_snap.small_target_bytes == kCap16MiB &&
                    huge_snap.main_target_bytes == 0 &&
                    huge_snap.max_ghost_entries == 1,
                "Huge block_size (2^62) must take small-capacity branch without overflow");
    auto hr =
        huge_cache.ReadRange(edge_origin, 0, edge_data->size(), false).ValueOrDie();
    VerifySliceMatchesOracle(*hr, *edge_data, 0, edge_data->size(), "T4_huge_block_size");
  }

  // Part 4B: Equal 10-block (640 KiB) S3-FIFO vs LRU scan resistance & Main cap enforcement.
  constexpr int64_t kHotBlocks = 8;
  constexpr int64_t kScanBlocks = 24;
  auto hot_data = MakeDeterministicPayload(kHotBlocks * kBlock + 4096, 0x4004ULL);
  auto scan_data = MakeDeterministicPayload(kScanBlocks * kBlock, 0x5005ULL);

  auto hot_origin = std::make_shared<prc::MemoryOriginHandle>("ns4", "hot", "v1", hot_data);
  auto scan_origin = std::make_shared<prc::MemoryOriginHandle>("ns4", "scan", "v1", scan_data);

  // Verify S3-FIFO:
  // (1) Ghost -> Main insertion when Small is empty (used_bytes + sz <= max_bytes) and ALL
  //     3 existing Main entries have freq > 0 (forces post-insert EvictMOneLocked to rotate all
  //     3 old entries and evict the newly inserted Ghost block itself via entry->queue_it!);
  // (2) Small -> Main promotion when Main's oldest entries are TWO short tail blocks (4 KiB + 8 KiB)
  //     so single eviction would leave Main at 200 KiB > 192 KiB M_cap (requires while loop!).
  {
    prc::BlockCacheConfig gcfg{kBlock, 4 * kBlock, prc::EvictionPolicy::kS3Fifo, false};
    prc::VersionedBlockCache gc(gcfg);  // S_cap = 64 KiB (1B), M_cap = 192 KiB (3B), Ghost_cap = 3

    // Warm blocks 1, 2, 3 to freq=2 in Small (192 KiB), plus block 0 once (freq=0 -> 256 KiB).
    for (int pass = 0; pass < 3; ++pass) {
      (void)gc.ReadRange(scan_origin, 1 * kBlock, kBlock, false).ValueOrDie();
      (void)gc.ReadRange(scan_origin, 2 * kBlock, kBlock, false).ValueOrDie();
      (void)gc.ReadRange(scan_origin, 3 * kBlock, kBlock, false).ValueOrDie();
    }
    (void)gc.ReadRange(scan_origin, 0, kBlock, false).ValueOrDie();

    // Read block 4 once: promotes 1, 2, 3 -> Main (192 KiB) and evicts 0 -> Ghost; Small = [4].
    (void)gc.ReadRange(scan_origin, 4 * kBlock, kBlock, false).ValueOrDie();
    // Hit 1, 2, 3 in Main so ALL 3 Main entries have freq = 1 (> 0)!
    (void)gc.ReadRange(scan_origin, 1 * kBlock, kBlock, false).ValueOrDie();
    (void)gc.ReadRange(scan_origin, 2 * kBlock, kBlock, false).ValueOrDie();
    (void)gc.ReadRange(scan_origin, 3 * kBlock, kBlock, false).ValueOrDie();

    // Evict block 4 from Small via corruption + missing-gen error so Small=0 B, Main=192 KiB, Ghost=[0]!
    RequireTrue(prc::BlockCacheTestAccess::CorruptBlockForTesting(gc, {"ns4", "scan", "v1", 4 * kBlock}, 0, 0x01U),
                "Corrupt Small block 4");
    scan_origin->SetMissingGenerationError(true);
    RequireTrue(!gc.ReadRange(scan_origin, 4 * kBlock, kBlock, false).ok(),
                "Evict corrupted Small block 4");
    scan_origin->SetMissingGenerationError(false);

    const auto pre_g = gc.SnapshotStats();
    const prc::BlockKey kB0{"ns4", "scan", "v1", 0};
    const prc::BlockKey kB1{"ns4", "scan", "v1", 1 * kBlock};
    const prc::BlockKey kB2{"ns4", "scan", "v1", 2 * kBlock};
    const prc::BlockKey kB3{"ns4", "scan", "v1", 3 * kBlock};
    bool in_s = false, in_m = false, in_gh = false;
    int fq = -1;
    RequireTrue(pre_g.small_blocks == 0 && pre_g.main_blocks == 3 && pre_g.ghost_entries == 1 &&
                    pre_g.used_bytes == 3 * kBlock,
                "Precondition counts for Ghost->Main post-insert rotation failed");
    RequireTrue(prc::BlockCacheTestAccess::DebugQueueOrderForTesting(gc, "main") == std::vector<prc::BlockKey>{kB1, kB2, kB3} &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(gc, "ghost") == std::vector<prc::BlockKey>{kB0},
                "Precondition queue order for Ghost->Main failed");
    for (const auto& mk : {kB1, kB2, kB3}) {
      RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(gc, mk, &in_s, &in_m, &in_gh, &fq) &&
                      in_m && fq == 1,
                  "All 3 Main blocks must have freq=1 before Ghost hit");
    }

    // Re-read block 0: hits Ghost -> inserts into Main (256 KiB <= max_bytes, > 192 KiB M_cap!),
    // rotates [1,2,3] (freq 1->0), and evicts block 0 itself via entry->queue_it!
    auto g_hit = gc.ReadRange(scan_origin, 0, kBlock, false).ValueOrDie();
    VerifySliceMatchesOracle(*g_hit, *scan_data, 0, kBlock, "T4_ghost_to_main_freq_rotate");
    const auto post_g = gc.SnapshotStats();
    RequireTrue(post_g.ghost_entries == 0 && post_g.main_bytes == 3 * kBlock &&
                    post_g.used_bytes == 3 * kBlock &&
                    !gc.ContainsBlock(kB0) &&
                    !prc::BlockCacheTestAccess::DebugInspectBlockForTesting(gc, kB0, nullptr, nullptr, nullptr, nullptr) &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(gc, "main") ==
                        std::vector<prc::BlockKey>{kB1, kB2, kB3},
                "Ghost -> Main rotation must keep [B1,B2,B3] and evict newly inserted B0!");
    for (const auto& mk : {kB1, kB2, kB3}) {
      RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(gc, mk, &in_s, &in_m, &in_gh, &fq) &&
                      in_m && fq == 0,
                  "Rotated Main blocks [B1,B2,B3] must have decremented freq to 0");
    }

    // Subtest (2): Two short tail blocks (4 KiB + 8 KiB) + three 64 KiB blocks (total 204 KiB <= 256 KiB)
    // all reach freq=2 in Small; reading one 56 KiB tail block triggers promotions to Main (204 KiB > 192 KiB)
    // where a single EvictMOneLocked() would only drop 4 KiB (leaving Main at 200 KiB > 192 KiB)!
    auto tail8_data = MakeDeterministicPayload(8192, 0x8008ULL);
    auto tail8_origin = std::make_shared<prc::MemoryOriginHandle>("ns4", "tail8", "v1", tail8_data);

    const prc::BlockKey kTail4{"ns4", "hot", "v1", 8 * kBlock};
    const prc::BlockKey kTail8{"ns4", "tail8", "v1", 0};
    const prc::BlockKey kH0{"ns4", "hot", "v1", 0};
    const prc::BlockKey kH1{"ns4", "hot", "v1", kBlock};
    const prc::BlockKey kH2{"ns4", "hot", "v1", 2 * kBlock};

    prc::VersionedBlockCache tail_mc(gcfg);  // S_cap = 64 KiB, M_cap = 192 KiB
    for (int pass = 0; pass < 3; ++pass) {
      (void)tail_mc.ReadRange(hot_origin, 8 * kBlock, 4096, false).ValueOrDie();
      (void)tail_mc.ReadRange(tail8_origin, 0, 8192, false).ValueOrDie();
      (void)tail_mc.ReadRange(hot_origin, 0, kBlock, false).ValueOrDie();
      (void)tail_mc.ReadRange(hot_origin, kBlock, kBlock, false).ValueOrDie();
      (void)tail_mc.ReadRange(hot_origin, 2 * kBlock, kBlock, false).ValueOrDie();
    }
    RequireTrue(tail_mc.SnapshotStats().small_blocks == 5 &&
                    tail_mc.SnapshotStats().used_bytes == (4096 + 8192 + 3 * kBlock) &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(tail_mc, "small") ==
                        std::vector<prc::BlockKey>{kTail4, kTail8, kH0, kH1, kH2},
                "All 5 items (204 KiB) must start in Small in exact FIFO order");
    for (const auto& sk : {kTail4, kTail8, kH0, kH1, kH2}) {
      RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(tail_mc, sk, &in_s, &in_m, &in_gh, &fq) &&
                      in_s && fq == 2,
                  "All 5 Small items must have freq=2 before promotion trigger");
    }

    auto tail56_data = MakeDeterministicPayload(56 * 1024, 0x5656ULL);
    auto tail56_origin =
        std::make_shared<prc::MemoryOriginHandle>("ns4", "tail56", "v1", tail56_data);
    const prc::BlockKey kTail56{"ns4", "tail56", "v1", 0};
    (void)tail_mc.ReadRange(tail56_origin, 0, 56 * 1024, false).ValueOrDie();
    const auto post_tail = tail_mc.SnapshotStats();
    RequireTrue(post_tail.promotions_to_main == 5 && post_tail.evictions == 2 &&
                    post_tail.main_bytes == 3 * kBlock &&
                    !tail_mc.ContainsBlock(kTail4) && !tail_mc.ContainsBlock(kTail8) &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(tail_mc, "main") ==
                        std::vector<prc::BlockKey>{kH0, kH1, kH2} &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(tail_mc, "small") ==
                        std::vector<prc::BlockKey>{kTail56},
                "EvictSOneLocked while-loop must evict both short tails [kTail4,kTail8] and keep [kH0,kH1,kH2] in Main");
    for (const auto& mk : {kH0, kH1, kH2}) {
      RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(tail_mc, mk, &in_s, &in_m, &in_gh, &fq) &&
                      in_m && fq == 0,
                  "Promoted Main blocks [kH0,kH1,kH2] must have freq reset to 0");
    }

    // Subtest (3): Ghost FIFO overflow + verified Ghost->Main re-hits with long keys (> SSO buffer)
    // to verify zero dangling-key UB during EraseGhostSlotLocked / DemoteSmallToGhostLocked!
    const std::string kLongNs = "namespace_exceeding_sso_buffer_capacity_0123456789";
    const std::string kLongObj = "object_key_exceeding_sso_buffer_capacity_abcdefghijklmnopqrstuvwxyz";
    const std::string kLongVer = "immutable_generation_exceeding_sso_buffer_capacity_9876543210";
    auto long_key = [&](int64_t blk) {
      return prc::BlockKey{kLongNs, kLongObj, kLongVer, blk * kBlock};
    };
    auto long_origin =
        std::make_shared<prc::MemoryOriginHandle>(kLongNs, kLongObj, kLongVer, scan_data);
    prc::VersionedBlockCache long_gc(gcfg);  // max=4B, S_cap=1B, M_cap=3B, Ghost_cap=3
    // Read blocks 0..7: Small holds [4,5,6,7], Ghost overflows [0,1,2,3] -> trims 0, keeps [1,2,3].
    for (int b = 0; b < 8; ++b) {
      (void)long_gc.ReadRange(long_origin, b * kBlock, kBlock, false).ValueOrDie();
    }
    RequireTrue(!prc::BlockCacheTestAccess::DebugInspectBlockForTesting(long_gc, long_key(0), nullptr, nullptr, nullptr, nullptr) &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "small") ==
                        std::vector<prc::BlockKey>{long_key(4), long_key(5), long_key(6), long_key(7)} &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "ghost") ==
                        std::vector<prc::BlockKey>{long_key(1), long_key(2), long_key(3)},
                "Long-key Ghost overflow must trim block 0 and retain [1,2,3] in Ghost");

    // Re-read block 2 while confirmed in Ghost -> must promote to Main and demote block 4 to Ghost!
    RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(long_gc, long_key(2), &in_s, &in_m, &in_gh, &fq) &&
                    in_gh && !in_s && !in_m,
                "Long-key block 2 must sit in Ghost before re-read");
    auto gr2 =
        long_gc.ReadRange(long_origin, 2 * kBlock, kBlock, false).ValueOrDie();
    VerifySliceMatchesOracle(*gr2, *scan_data, 2 * kBlock, kBlock, "T4_long_ghost_rehit_2");
    RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(long_gc, long_key(2), &in_s, &in_m, &in_gh, &fq) &&
                    in_m && !in_gh && fq == 0 &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "main") ==
                        std::vector<prc::BlockKey>{long_key(2)} &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "small") ==
                        std::vector<prc::BlockKey>{long_key(5), long_key(6), long_key(7)} &&
                    prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "ghost") ==
                        std::vector<prc::BlockKey>{long_key(1), long_key(3), long_key(4)} &&
                    long_gc.SnapshotStats().main_bytes == kBlock &&
                    long_gc.SnapshotStats().small_bytes == 3 * kBlock &&
                    long_gc.SnapshotStats().used_bytes == 4 * kBlock,
                "Long-key Ghost re-read on block 2 must insert into Main with exact queues & bytes");

    // Re-read blocks 1 and 3 from Ghost -> Main fills to [2,1,3] (3*kBlock), Small=[7], Ghost=[4,5,6].
    for (int gb : {1, 3}) {
      RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(long_gc, long_key(gb), &in_s, &in_m, &in_gh, &fq) &&
                      in_gh && !in_s && !in_m,
                  "Long-key target block must sit in Ghost before re-read");
      auto gr =
          long_gc.ReadRange(long_origin, gb * kBlock, kBlock, false).ValueOrDie();
      VerifySliceMatchesOracle(*gr, *scan_data, gb * kBlock, kBlock, "T4_long_ghost_rehit");
    }
    RequireTrue(prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "main") ==
                    std::vector<prc::BlockKey>{long_key(2), long_key(1), long_key(3)} &&
                prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "small") ==
                    std::vector<prc::BlockKey>{long_key(7)} &&
                prc::BlockCacheTestAccess::DebugQueueOrderForTesting(long_gc, "ghost") ==
                    std::vector<prc::BlockKey>{long_key(4), long_key(5), long_key(6)} &&
                long_gc.SnapshotStats().main_bytes == 3 * kBlock &&
                long_gc.SnapshotStats().small_bytes == kBlock &&
                long_gc.SnapshotStats().used_bytes == 4 * kBlock,
                "Repeated long-key Ghost re-hits must populate Main=[2,1,3] and Ghost=[4,5,6]");

    // Subtest (4): Deterministic interleaving where T_reader holds HitSlot(block 0) outside mutex_
    // while another thread demotes block 0 from Small -> Ghost (and trims it out of Ghost),
    // followed by 8-thread concurrent S3-FIFO Small->Ghost->Main churn.
    prc::VersionedBlockCache det_s3(gcfg);
    (void)det_s3.ReadRange(long_origin, 0, kBlock, false).ValueOrDie();
    RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(det_s3, long_key(0), &in_s, &in_m, &in_gh, &fq) &&
                    in_s && fq == 0,
                "Block 0 must start in Small with freq=0");

    std::latch reader_holding_hitslot(1);
    std::latch release_reader_step4(1);
    std::atomic<bool> pause_block1_once{true};
    long_origin->SetReadHook([&](int64_t offset, int64_t length)
                                 -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
      if (offset == kBlock && pause_block1_once.exchange(false, std::memory_order_acq_rel)) {
        reader_holding_hitslot.count_down();
        release_reader_step4.wait();
      }
      auto out = arrow::AllocateBuffer(length).ValueOrDie();
      std::memcpy(out->mutable_data(), scan_data->data() + offset, static_cast<size_t>(length));
      return out;
    });

    prc::QueryStatsTracker det_reader_stats;
    std::shared_ptr<arrow::Buffer> det_reader_out;
    std::thread t_det_reader([&]() {
      // Step 1 hits block 0 (freq 0 -> 1, still < 2!) and claims block 1; Step 2 pauses on block 1.
      det_reader_out = prc::BlockCacheTestAccess::ReadRangeWithStats(
                           det_s3, long_origin, 0, 2 * kBlock, false, false, &det_reader_stats)
                           .ValueOrDie();
    });
    reader_holding_hitslot.wait();

    // Stream blocks 2, 3, 4, 5: block 5 forces Small -> Ghost demotion of block 0 (freq=1 < 2)!
    for (int b = 2; b <= 5; ++b) {
      (void)det_s3.ReadRange(long_origin, b * kBlock, kBlock, false).ValueOrDie();
    }
    RequireTrue(prc::BlockCacheTestAccess::DebugInspectBlockForTesting(det_s3, long_key(0), &in_s, &in_m, &in_gh, &fq) &&
                    in_gh && !in_s && !in_m,
                "Block 0 must be demoted into Ghost while T_reader still holds its HitSlot");

    // Stream blocks 6, 7, 8 so block 0 is also trimmed out of Ghost while T_reader still holds HitSlot!
    for (int b = 6; b <= 8; ++b) {
      (void)det_s3.ReadRange(long_origin, b * kBlock, kBlock, false).ValueOrDie();
    }
    RequireTrue(!prc::BlockCacheTestAccess::DebugInspectBlockForTesting(det_s3, long_key(0), nullptr, nullptr, nullptr, nullptr),
                "Block 0 must be trimmed from Ghost while T_reader still holds its HitSlot");

    release_reader_step4.count_down();
    t_det_reader.join();
    long_origin->ClearReadHook();

    VerifySliceMatchesOracle(
        *det_reader_out, *scan_data, 0, 2 * kBlock, "T4_det_hitslot_after_ghost_demote");
    RequireTrue(det_reader_stats.Snapshot().cache_resident_hits == 1 &&
                    det_reader_stats.Snapshot().cache_resident_hit_bytes == kBlock &&
                    det_reader_stats.Snapshot().cache_misses_claimed == 1,
                "T_reader must complete resident hit verification on immutable CacheEntry::data");

    prc::VersionedBlockCache race_s3(gcfg);
    std::latch churn_start(8);
    std::atomic<int64_t> total_churn_hits{0};
    std::vector<std::thread> churn_threads;
    for (int t = 0; t < 8; ++t) {
      churn_threads.emplace_back([&, t]() {
        prc::QueryStatsTracker qs;
        churn_start.arrive_and_wait();
        for (int iter = 0; iter < 400; ++iter) {
          // 50% hot subset (blocks 0..2) + 50% cold sweep so resident hits & Ghost promotions co-occur!
          const int64_t b = (iter % 2 == 0) ? ((iter + t) % 3) : (3 + ((iter * 5 + t * 3) % 18));
          const int64_t off = b * kBlock + (iter % 7) * 512;
          const int64_t len = 2 * kBlock - (iter % 5) * 256;
          auto out = prc::BlockCacheTestAccess::ReadRangeWithStats(
                         race_s3, long_origin, off, len, false, false, &qs)
                         .ValueOrDie();
          VerifySliceMatchesOracle(*out, *scan_data, off, len, "T4_concurrent_s3_churn");
        }
        total_churn_hits.fetch_add(qs.Snapshot().cache_resident_hits, std::memory_order_acq_rel);
      });
    }
    for (auto& th : churn_threads) th.join();
    const auto churn_snap = race_s3.SnapshotStats();
    RequireTrue(churn_snap.used_bytes <= gcfg.max_bytes &&
                    churn_snap.main_bytes <= churn_snap.main_target_bytes &&
                    churn_snap.ghost_entries <= churn_snap.max_ghost_entries &&
                    churn_snap.evictions > 0 && churn_snap.promotions_to_main > 0 &&
                    total_churn_hits.load() > 0,
                "Concurrent S3-FIFO Small->Ghost->Main churn violated invariants");
  }

  prc::BlockCacheConfig lru_cfg{kBlock, 10 * kBlock, prc::EvictionPolicy::kLru, false};
  prc::BlockCacheConfig s3_cfg{kBlock, 10 * kBlock, prc::EvictionPolicy::kS3Fifo, false};
  auto lru_cache = std::make_shared<prc::VersionedBlockCache>(lru_cfg);
  auto s3_cache = std::make_shared<prc::VersionedBlockCache>(s3_cfg);

  for (auto* c : {lru_cache.get(), s3_cache.get()}) {
    for (int pass = 0; pass < 3; ++pass) {
      auto r = c->ReadRange(hot_origin, 0, hot_data->size(), false).ValueOrDie();
      VerifySliceMatchesOracle(*r, *hot_data, 0, hot_data->size(), "T4_hot_warm");
    }
    RequireTrue(c->SnapshotStats().used_bytes == hot_data->size(),
                "Exact tail-block byte accounting mismatch");

    for (int b = 0; b < kScanBlocks; ++b) {
      auto r = c->ReadRange(scan_origin, b * kBlock, kBlock, false).ValueOrDie();
      VerifySliceMatchesOracle(*r, *scan_data, b * kBlock, kBlock, "T4_scan");
      const auto snap = c->SnapshotStats();
      RequireTrue(snap.used_bytes <= 10 * kBlock, "Cache exceeded max_bytes!");
      if (c == s3_cache.get()) {
        RequireTrue(snap.main_bytes <= snap.main_target_bytes,
                    "S3-FIFO Main queue exceeded main_target_bytes");
      }
    }
  }

  RequireTrue(lru_cache->CountResidentBlocksForObject("ns4", "hot", "v1") == 0,
              "LRU should retain 0 hot blocks after 2.4x cold scan");
  RequireTrue(s3_cache->CountResidentBlocksForObject("ns4", "hot", "v1") == 9,
              "S3-FIFO should retain all 9 hot blocks (8 full + 1 tail) in Main");
  RequireTrue(lru_cache->SnapshotStats().expected_crc_entries == 33 &&
                  s3_cache->SnapshotStats().expected_crc_entries == 33,
              "expected_crc_entries must track all 33 distinct cacheable blocks seen");
  {
    prc::VersionedBlockCache zero_cap_cache(
        prc::BlockCacheConfig{kBlock, 0, prc::EvictionPolicy::kS3Fifo, false});
    (void)zero_cap_cache.ReadRange(hot_origin, 0, kBlock, false).ValueOrDie();
    RequireTrue(zero_cap_cache.SnapshotStats().expected_crc_entries == 0,
                "Disabled cache (max_bytes=0) must skip expected_crc_map_ registration");
  }

  // Part 4C: Hole coalescing OFF vs ON, overread budget rejection, foreign-inflight boundary,
  // and concurrent eviction-pressure gap pinning!
  prc::BlockCacheConfig coal_off{kBlock, 4 * kBlock, prc::EvictionPolicy::kLru, false};
  prc::BlockCacheConfig coal_on{
      kBlock, 4 * kBlock, prc::EvictionPolicy::kLru, true, kBlock, 4 * kBlock, 0.60};
  prc::BlockCacheConfig coal_tight_budget{
      kBlock, 4 * kBlock, prc::EvictionPolicy::kLru, true, kBlock, 4 * kBlock, 0.25};
  auto c_off = std::make_shared<prc::VersionedBlockCache>(coal_off);
  auto c_on = std::make_shared<prc::VersionedBlockCache>(coal_on);
  auto c_tight = std::make_shared<prc::VersionedBlockCache>(coal_tight_budget);

  (void)c_off->ReadRange(scan_origin, kBlock, kBlock, false).ValueOrDie();
  (void)c_on->ReadRange(scan_origin, kBlock, kBlock, false).ValueOrDie();
  (void)c_tight->ReadRange(scan_origin, kBlock, kBlock, false).ValueOrDie();

  prc::QueryStatsTracker st_off;
  auto b_off = prc::BlockCacheTestAccess::ReadRangeWithStats(
                   *c_off, scan_origin, 0, 3 * kBlock, false, false, &st_off)
                   .ValueOrDie();
  VerifySliceMatchesOracle(*b_off, *scan_data, 0, 3 * kBlock, "T4_coal_off");
  RequireTrue(st_off.Snapshot().remote_total_gets == 2 &&
                  st_off.Snapshot().coalesced_hole_bytes == 0,
              "Coalesce OFF must issue 2 GETs with 0 hole bytes");

  prc::QueryStatsTracker st_tight;
  auto b_tight = prc::BlockCacheTestAccess::ReadRangeWithStats(
                     *c_tight, scan_origin, 0, 3 * kBlock, false, false, &st_tight)
                     .ValueOrDie();
  VerifySliceMatchesOracle(*b_tight, *scan_data, 0, 3 * kBlock, "T4_coal_tight");
  RequireTrue(st_tight.Snapshot().remote_total_gets == 2 &&
                  st_tight.Snapshot().coalesced_hole_bytes == 0,
              "Coalesce ON exceeding overread ratio (0.50 > 0.25) must split into 2 GETs");

  // Concurrent eviction pressure while c_on bridges pinned block #1:
  // After c_on pins gap block #1, stream 6 cold blocks from another object into the 4-block LRU!
  // Pinned block #1 MUST remain resident during the coalesced fetch (never evicted & re-claimed).
  std::atomic<bool> trigger_pressure_once{true};
  prc::BlockCacheTestAccess::SetAfterSpanPinHookForTesting(*c_on, [&]() {
    if (trigger_pressure_once.exchange(false, std::memory_order_acq_rel)) {
      for (int eb = 0; eb < 6; ++eb) {
        (void)c_on->ReadRange(hot_origin, eb * kBlock, kBlock, false).ValueOrDie();
      }
      RequireTrue(c_on->ContainsBlock({"ns4", "scan", "v1", kBlock}),
                  "Pinned gap block #1 must NOT be evicted during coalesced ReadAt!");
    }
  });
  prc::QueryStatsTracker st_on;
  auto b_on = prc::BlockCacheTestAccess::ReadRangeWithStats(
                  *c_on, scan_origin, 0, 3 * kBlock, false, false, &st_on)
                  .ValueOrDie();
  prc::BlockCacheTestAccess::SetAfterSpanPinHookForTesting(*c_on, nullptr);
  VerifySliceMatchesOracle(*b_on, *scan_data, 0, 3 * kBlock, "T4_coal_on_pinned");
  RequireTrue(st_on.Snapshot().remote_total_gets == 1 &&
                  st_on.Snapshot().coalesced_hole_bytes == kBlock &&
                  c_on->SnapshotStats().pinned_bytes == 0,
              "Coalesce ON must merge into 1 GET and release all gap pins cleanly");

  // Foreign inflight gap block: T_mid claims block #1 and holds it in flight -> T_span reading
  // [0, 3*kBlock) with coalesce_missing_blocks=true MUST NOT bridge across block #1!
  auto c_foreign = std::make_shared<prc::VersionedBlockCache>(coal_on);
  std::latch mid_entered(1);
  std::latch mid_release(1);
  scan_origin->ResetCountersForTesting();
  scan_origin->SetReadHook([&](int64_t offset, int64_t length)
                               -> arrow::Result<std::shared_ptr<arrow::Buffer>> {
    if (offset == kBlock && length == kBlock) {
      mid_entered.count_down();
      mid_release.wait();
    }
    auto out = arrow::AllocateBuffer(length).ValueOrDie();
    std::memcpy(out->mutable_data(), scan_data->data() + offset, static_cast<size_t>(length));
    return out;
  });

  std::thread t_mid([&]() {
    auto r = c_foreign->ReadRange(scan_origin, kBlock, kBlock, false).ValueOrDie();
    VerifySliceMatchesOracle(*r, *scan_data, kBlock, kBlock, "T4_foreign_mid");
  });
  mid_entered.wait();

  prc::QueryStatsTracker st_foreign;
  std::thread t_span([&]() {
    auto r = prc::BlockCacheTestAccess::ReadRangeWithStats(
                 *c_foreign, scan_origin, 0, 3 * kBlock, false, false, &st_foreign)
                 .ValueOrDie();
    VerifySliceMatchesOracle(*r, *scan_data, 0, 3 * kBlock, "T4_foreign_span");
  });
  WaitUntilActiveWaiters(*c_foreign, 1);
  mid_release.count_down();
  t_mid.join();
  t_span.join();
  scan_origin->ClearReadHook();

  RequireTrue(st_foreign.Snapshot().remote_total_gets == 2 &&
                  st_foreign.Snapshot().coalesced_hole_bytes == 0 &&
                  st_foreign.Snapshot().inflight_wait_hits == 1 &&
                  scan_origin->total_reads() == 3,
              "Foreign inflight gap block must act as hard boundary (no duplicate middle fetch)");

  std::cout << "[PASS] Invariant #4: Edge capacities, S3-FIFO Main cap & scan resistance (9/9 vs 0/9), "
            << "and pinned/foreign-inflight hole-coalescing boundaries passed.\n";
}

}  // namespace prc::test
