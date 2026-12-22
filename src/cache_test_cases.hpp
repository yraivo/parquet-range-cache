#pragma once

namespace prc::test {

void Test1_OverlappingSingleflightAndErrorRecovery();
void Test2_MidQueryObjectVersionSwapIsolation();
void Test3_SingleByteFlipCrc32cDetectionAndVersionPinnedRepair();
void Test4_S3FifoScanResistanceAndCoalescingSwitch();

}  // namespace prc::test
