# `parquet-range-cache`：面向对象存储的 Parquet 跨查询版本块缓存（C++20）

[![CI](https://github.com/yraivo/parquet-range-cache/actions/workflows/ci.yml/badge.svg)](https://github.com/yraivo/parquet-range-cache/actions/workflows/ci.yml)

基于 Apache Arrow C++ 实现的**进程内、跨 Reader 共享的对象版本块缓存**，针对对象存储（如 S3 / GCS）高首字节延迟（TTFB）场景下**“高频窄列点查与一次性全表冷扫描并存”**的读路径痛点，系统评估单查询预读、跨查询块复用、抗扫描淘汰策略（S3-FIFO vs LRU）与缺块跨洞合并的真实盈亏边界。

---

## 一、 为什么要做这个组件？

Apache Arrow C++ 自带的 `PreBuffer`（含 `CacheOptions::MakeFromNetworkMetrics`）解决了**单次 `ParquetFileReader` 内部**把相邻列块合并成并发大请求的问题，但存在两道硬边界：

1. **Reader 关闭即失忆**：预读缓冲区绑在单个 `FileReader` 实例上，查询跑完立刻释放；同一张热表紧接着查第 2 遍、第 10 遍时，依然要每次吃满对象存储几十毫秒的首字节延迟。
2. **传统 LRU 怕大扫描**：加上跨查询块缓存后，后台只要跑过一轮超出缓存容量的一次性分区冷扫描，传统 `LRU` 里的热点列块就会被全部洗空，热点查询瞬间跌回冷读速度。

本项目在 `arrow::io::RandomAccessFile` 通用接口层实现了一个轻量、正确性可验证的跨查询版本块缓存（首版聚焦进程内共享，进程重启允许冷启动），并用同一套可复现基准把**哪里真快了、哪里打平、哪里反而倒贴**全部测出明账。

---

## 二、核心设计

- **版本绑定**。缓存键是 `(ns, object_key, immutable_version, block_offset)`。GCS 从同一个打开句柄读取完整对象名、`generation` 和长度，后续回源继续使用该句柄。嵌套 `SubTreeFileSystem` 按完整对象名区分同名相对路径。Reader 的 `Close()` 只关闭该 Reader。
- **单飞回源**。读请求先认领缺块，发布自己负责的块后再等他人的在途块。异常守卫会清理未发布的认领并唤醒等待者。
- **直写与切片**。缓存读在所有块校验通过后直接写入调用方缓冲区。热命中无需分配 Arrow 输出缓冲区。单块切片默认关闭，开启后按实际块长使用 `50%` 的默认阈值，可在 `[0, 1]` 调整。切片的父块为只读 `arrow::Buffer`。
- **CRC32C 修复**。检出驻留坏块时先保存原校验值，再允许摘除坏块。历史表的空间全被待修项占用时，坏块槽位留在驻留预算中，禁止命中和淘汰。重读继续比对原校验值，直到从源端取得正确字节。
- **淘汰与绕过**。LRU 和 S3-FIFO 共享按实际字节计费的驻留预算。读缺块时可以合并相邻的回源区间。已知的一次性冷扫可用 `CacheOpenOptions{.bypass_cache = true}` 读精确区间。

---

## 三、 核心实测结果与诚实盈亏边界

M1–M3 基准基于公开 NYC TLC 2024-01 黄车 Parquet 数据集（官方 `3` 大块原表 `47.65 MiB` + 同源 `ZSTD` `46` 小块带统计索引样本 `51.68 MiB`），在经独立吞吐与排队校准的 `8` 并发槽模拟慢网（每连接 `35 ms TTFB + 128 MiB/s` 及全局共享 `256 MiB/s`）与本地零注入后端上实测，每条查询校验行数、精确聚合值与行多重集哈希，且与后端流量计数器 `100%` 对账：

1. **Arrow 原生预读基线（`M1`）**：`LazyDefaults()` 因默认 `lazy = true, prefetch_limit = 0` 退化为单并发串行读（原表 `Q1` `705.60 ms`），仅改为急切并发 `Defaults()` 即降至 **`184.78 ms`**；`MakeFromNetworkMetrics(35, 128)`（空洞阈值放大至 `4.48 MiB`）在 46 小块表上把数据 GET 从 `183` 压成 `2`（含 Footer 为 `185 -> 4`），耗时从 `905.17 ms` 降至 **`493.97 ms`（下降 `45.4%`，快 `1.83x`）**，但在 3 大块原表上因多读 `38%`（`Q1`）至 `51%`（`Q2`）无关列字节，分别反慢至 `234.37 ms` 与 `297.37 ms`。
2. **跨查询复用与抗扫描污染（`M2` / `M3`，`16 MiB` 驻留块数据预算）**：
   - **剥离单查询块缓存开销**：窄列热点查询 `Q2`（`13` 块 = `12.68 MiB`）无缓存直读为 `188.65 ms`（`26.0` GET），每查询新建 `16 MiB` S3-FIFO 块缓存降至 `175.48 ms`（`12.0` GET，本查询启用新块缓存后查询墙钟减少 `13.17 ms`），而跨查询共享块缓存降至 **`18.06 ms`（LRU）/ `18.40 ms`（S3-FIFO，`0.0` GET，同策略复用快 `9.5x`、较直读快 `10.3x–10.4x`）**。
   - **并发与周期冷扫冲刷**：后台连扫 `6` 个冷分区（去重块量 `195.88 MiB`，`16 MiB` 组后台实际回源 `196.53–199.77 MiB`）期间，`LRU` 热查询中位数跌至 `175.72 ms` 且扫完瞬间热块剩 `0/13`（恢复首轮需 `175.72 ms`）；等预算 `S3-FIFO` 全程保住 `13/13` 热块，扫中 **`17.81 ms`**、扫后首轮 **`17.67 ms`**（**均快 `9.9x`**）；周期单分区冷扫穿插下 `S3-FIFO` **`18.33–18.38 ms`** 对比 `LRU` `175.60–175.92 ms`（**快 `9.6x`**）。
3. **预算上下界、跨洞合并两面性与负收益边界（`M3`）**：
   - **预算双端边界（`12 / 16 / 32 / 48 MiB`）**：压到 `< 热集` 的 `12 MiB` 时两套策略均缺页失速（`S3-FIFO` `54.44 ms`、`LRU` `99.19 ms`）；`32 MiB` 下 `S3-FIFO` 扫中与恢复首轮仍分别快 `8.9x` 与 `9.8x`；放宽到装得下“热集 + 单轮冷扫”的 `48 MiB` 时，周期单分区扫描（`18.49 vs 17.59 ms`）与并发扫前段（`17.64 vs 18.31 ms`）打平，但 6 分区长扫结束后 `48 MiB` `LRU` 热块仍归零，恢复首轮 `S3-FIFO` 仍快 **`9.5x`**（`18.42 vs 175.73 ms`）。
   - **上层预读窗口 × 底层跨洞合并**：上层用 `Defaults (8 KiB)` 小窗口时请求过碎，底层补洞恒为 `0 B`；上层开 `4.48 MiB` 宽窗口时，若前序查询留下分散 `2–3 MiB` 缓存岛（`Q3 -> Q1`），开 `4 MiB` 补洞（重读 `14 MiB`）把回源 GET 从 `8.0` 压到 `2.0`，在 `MakeFromNetworkMetrics` 与固定 `32 MiB` 上限控制组分别净赚 **`81.27 ms`**（`516.04 -> 434.77 ms`）与 **`60.75 ms`**（`422.91 -> 362.16 ms`）；但若缓存聚成 `7 MiB` 连续大岛（`Q2 -> Q1`）却强开 `8 MiB` 补洞（重读 `9 MiB`），反比关补洞慢 **`24.15 ms`**（`411.33 -> 435.48 ms`），在 `256 MiB/s` 共享带宽下开补洞同样倒贴。
   - **一次性冷扫与本地零延迟边界**：纯一次性冷扫下，`1 MiB` 块缓存因块对齐多读 `+47.8%` 字节，比无缓存直读（`187.20 ms`）慢 `10.1–14.0 ms`；本地微基准测得 `memcpy` `7.00 GiB/s`、硬件 `SSE4.2 CRC32C` `10.15 GiB/s`（热 `Q2` 累计 `31` 次块命中串行折算约 `3.6 ms`），预热宿主页缓存后零注入直读 `16.63 ms` 略快于缓存热命中 `17.35–17.49 ms`，数据已在宿主页缓存中时无需再垫应用态块缓存。
   - **长扫内存与有界元数据（`M3` / `M4`）**：`M3` 独立子进程连扫 `64` 个不同分区后，驻留块数据严格锁在 `16.00 MiB`，无上界时历史校验表 `expected_crc_entries` 涨至 `2,112` 项（整进程 Private 峰值 `168.60 MiB` vs 重复单键组 `153.18 MiB`、无缓存基线 `117.93 MiB`）；`M4` 为 `expected_crc_map_` 补齐默认上界（`16 MiB` / `1 MiB` 块下封顶 `512` 项）与非驻留优先淘汰。
4. **M4 验收**
   - Ubuntu 24.04 x86_64 上用 Clang 18.1.3 分别从空目录构建。CTest 中 ASan+UBSan（含泄漏检测）用时 `1.12 s`，TSan 用时 `5.65 s`。两次 CTest 均通过 `2/2`，覆盖 M2 四组用例和 M4 的 13 项 GoogleTest。使用 Arrow `system` 内存池时，所列测试未报告内存错误、泄漏或数据竞争。wheel 中的 Arrow/Parquet 动态库为预编译库。[ASan+UBSan 日志](results/m4/m4_linux_asan_ubsan.txt#L149) · [TSan 日志](results/m4/m4_linux_tsan.txt#L149)
   - `us-central1` 将 4 MiB 的 generation `1796628664363103` 覆盖为等长的 `1796628664833723`。旧句柄读热块逐字节匹配 A（`0.312 ms`），读未缓存的 3 MiB 返回 `IOError/ENOENT`（`27.927 ms`）。新句柄的 4 MiB 全量匹配 B（`187.105 ms`）。删除返回 `HTTP 204`，复查当前对象返回 `HTTP 404`，剩余可读版本为 0。[GCS 日志](results/m4/m4_gcs_generation_race.txt#L7-L21)
   - Windows Release CTest 通过 `2/2`（`0.34 s`），M1 probe 和 M2 独立回归也通过。[Windows 日志](results/m4/m4_windows_regression.txt#L157)

---

## 四、 目录结构与一键复跑

### 环境要求
- **Windows**：Windows 10/11 x64，`Visual Studio 2022 Build Tools`（MSVC C++20）、`CMake >= 3.24`、`Ninja`、`Python >= 3.8`
- **Linux**：Ubuntu 24.04 x86_64（或兼容发行版），`Clang >= 17` / `GCC >= 12`、`CMake >= 3.24`、`Ninja`、解压后的 `pyarrow-26.0.1` Linux wheel（或系统已安装的 Arrow/Parquet C++ 包）

### 快速复跑命令

Windows PowerShell：

```powershell
# 1. 复跑 M1–M3 基准（分别输出至 results/m1/、results/m2/、results/m3/）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_m1.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_m2.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_m3.ps1

# 2. 构建并运行 CTest（含 M2 四组故障单测 + M4 十三项 GoogleTest）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/build.ps1
ctest --test-dir build/win-x64-release --output-on-failure -V
```

Linux（独立目录跑通 `ASan+UBSan` 与 `TSan`）：

```bash
wheel_dir=third_party/linux-pyarrow
bash scripts/run_m4_linux.sh asan-ubsan "$wheel_dir"
bash scripts/run_m4_linux.sh tsan "$wheel_dir"
```

导出干净公开仓库（支持平铺复制或重建 `M1 -> M2 -> M3 -> M4` 四阶段提交）：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/export_public_repo.ps1 -DestDir ./export-check -InitGitCommits
```

### 核心文件导航
- **对外组件头文件**：[`include/parquet_range_cache/block_cache.hpp`](include/parquet_range_cache/block_cache.hpp) · [`include/parquet_range_cache/caching_file_system.hpp`](include/parquet_range_cache/caching_file_system.hpp) · [`include/parquet_range_cache/gcs_versioned_handle.hpp`](include/parquet_range_cache/gcs_versioned_handle.hpp)
- **核心实现与适配器**：[`src/versioned_block_cache.cpp`](src/versioned_block_cache.cpp) · [`src/block_cache_internal.hpp`](src/block_cache_internal.hpp) · [`src/caching_file_system.cpp`](src/caching_file_system.cpp) · [`src/gcs_versioned_handle.cpp`](src/gcs_versioned_handle.cpp) · [`src/arrow_file_origin.hpp`](src/arrow_file_origin.hpp) · [`src/simulated_file.cpp`](src/simulated_file.cpp)
- **单测、GCS 验证与基准入口**：[`src/m2_cache_test.cpp`](src/m2_cache_test.cpp) · [`src/m4_cache_test.cpp`](src/m4_cache_test.cpp) · [`src/cache_test_support.cpp`](src/cache_test_support.cpp) · [`src/m4_gcs_race_verify.cpp`](src/m4_gcs_race_verify.cpp) · [`src/probe_main.cpp`](src/probe_main.cpp) · [`src/m1_bench_main.cpp`](src/m1_bench_main.cpp) · [`src/m2_bench_main.cpp`](src/m2_bench_main.cpp) · [`src/m3_bench_main.cpp`](src/m3_bench_main.cpp)
- **构建与自动化脚本**：[`CMakeLists.txt`](CMakeLists.txt) · [`scripts/setup_m1_inputs.py`](scripts/setup_m1_inputs.py) · [`scripts/build.ps1`](scripts/build.ps1) · [`scripts/run_m1.ps1`](scripts/run_m1.ps1) · [`scripts/run_m2.ps1`](scripts/run_m2.ps1) · [`scripts/run_m3.ps1`](scripts/run_m3.ps1) · [`scripts/run_m4_linux.sh`](scripts/run_m4_linux.sh) · [`scripts/run_m4_gcs.py`](scripts/run_m4_gcs.py) · [`scripts/export_public_repo.ps1`](scripts/export_public_repo.ps1)
- **实验台账、面试技术包与归档结果**：[`RUNLOG.md`](RUNLOG.md) · [`STUDY_PACK.md`](STUDY_PACK.md) · [`results/m1/`](results/m1/) · [`results/m2/`](results/m2/) · [`results/m3/`](results/m3/) · [`results/m4/`](results/m4/)
