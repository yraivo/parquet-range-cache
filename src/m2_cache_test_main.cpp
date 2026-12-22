#include "cache_test_cases.hpp"
#include "arrow/memory_pool.h"
#include "parquet_range_cache/block_cache.hpp"

#include <exception>
#include <iostream>

int main() {
  using namespace prc::test;
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;
  try {
    std::cout << "=== Running M2 Versioned Block Cache Fault-Injection & Invariant Tests ===\n";
    std::cout << "[INFO] cpu_sse42=" << (prc::HasHardwareSse42() ? "true" : "false") << "\n";
    std::cout << "[INFO] arrow_memory_pool=" << arrow::default_memory_pool()->backend_name()
              << "\n";
    std::cout << "[RUN] Test1...\n";
    Test1_OverlappingSingleflightAndErrorRecovery();
    std::cout << "[RUN] Test2...\n";
    Test2_MidQueryObjectVersionSwapIsolation();
    std::cout << "[RUN] Test3...\n";
    Test3_SingleByteFlipCrc32cDetectionAndVersionPinnedRepair();
    std::cout << "[RUN] Test4...\n";
    Test4_S3FifoScanResistanceAndCoalescingSwitch();
    std::cout << "ALL M2 UNIT & FAULT-INJECTION TESTS PASSED.\n";
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "[FAIL] " << ex.what() << "\n";
    return 1;
  }
}
