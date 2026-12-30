# Minimal Consumer Example

Demonstrates consuming `parquet-range-cache` from an external CMake project using only the public headers under `include/parquet_range_cache/` (with `PRC_ENABLE_TEST_HOOKS=OFF`, `PRC_BUILD_M4_TESTS=OFF`, and `PRC_BUILD_GCS_VERIFY=OFF`).

The example verifies two core paths through `prc::CachingFileSystem`:
1. **Cross-reader cache reuse**: Reader 1 warms a `64 KiB` block; Reader 2 reads the same range with `0` origin calls.
2. **One-shot cold-scan bypass**: Opening with `prc::CacheOpenOptions{.bypass_cache = true}` fetches an exact `100 B` cross-block range without block-alignment amplification or polluting resident blocks.

## Build and Run (Linux with unpacked `pyarrow` wheel)

```bash
cmake -S examples/minimal_consumer -B build/minimal-consumer -G Ninja \
  -DPYARROW_UNPACK_DIR=/path/to/unpacked-pyarrow-wheel
cmake --build build/minimal-consumer --parallel
./build/minimal-consumer/minimal_consumer
```

## Build and Run (Windows MSVC)

```powershell
cmake -S examples/minimal_consumer -B build/minimal-consumer -G Ninja `
  -DCMAKE_BUILD_TYPE=Release `
  -DPYARROW_UNPACK_DIR=third_party/pyarrow-26.0.1-cp311-win_amd64
cmake --build build/minimal-consumer --parallel
```
