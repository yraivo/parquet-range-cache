# `parquet-range-cache`：面向对象存储的 Parquet 跨查询版本块缓存（C++20）

基于 Apache Arrow C++ 实现的**进程内、跨 Reader 共享的对象版本块缓存**，针对对象存储（如 S3 / GCS）高首字节延迟（TTFB）场景下**“高频窄列点查与一次性全表冷扫描并存”**的读路径痛点，系统评估单查询预读、跨查询块复用、抗扫描淘汰策略（S3-FIFO vs LRU）与缺块跨洞合并的真实盈亏边界。

---

## 一、 为什么要做这个组件？

Apache Arrow C++ 自带的 `PreBuffer`（含 `CacheOptions::MakeFromNetworkMetrics`）解决了**单次 `ParquetFileReader` 内部**把相邻列块合并成并发大请求的问题，但存在两道硬边界：

1. **Reader 关闭即失忆**：预读缓冲区绑在单个 `FileReader` 实例上，查询跑完立刻释放；同一张热表紧接着查第 2 遍、第 10 遍时，依然要每次吃满对象存储几十毫秒的首字节延迟。
2. **传统 LRU 怕大扫描**：加上跨查询块缓存后，后台只要跑过一轮超出缓存容量的一次性分区冷扫描，传统 `LRU` 里的热点列块就会被全部洗空，热点查询瞬间跌回冷读速度。

本项目在 `arrow::io::RandomAccessFile` 通用接口层实现了一个轻量、正确性可验证的跨查询版本块缓存（首版聚焦进程内共享，进程重启允许冷启动），并用同一套可复现基准把**哪里真快了、哪里打平、哪里反而倒贴**全部测出明账。

---

## 二、 核心设计与正确性保证

- **版本锁死防串读（`VersionedObjectStore` + `OriginVersionHandle`）**：打开文件时一次性绑定 `(namespace, object_key, immutable_version, file_size)`；查询中途即使同名对象发布了新版本，或同代其他 Reader 调用 `Close()`，在途查询仍严格读取打开时那一代的数据块。
- **无环单飞并发合并（Singleflight）**：缓存键为 `(ns, object_key, immutable_version, block_offset)`（默认 `1 MiB` 固定块，文件末尾短块按实际字节计费）。多线程重叠读取时，`ReadRange` 在进入分类锁前挂好零分配异常守卫，**先把本线程认领的全部缺块回源发布并唤醒别人，最后再去等待他人的在途块**，从锁顺序上消除互等死锁。
- **只读块载荷与零分配 `Small -> Ghost` 切换**：块数据发布后只读不变；`InsertBlockLocked` 在淘汰前预分配好链表节点与哈希槽句柄，`CacheSlot` 将幽灵槽标记与 `CacheEntry::data` 解耦，淘汰全程零堆分配且不干扰锁外并发读。
- **`CRC32C` 静默坏块自愈**：首次回源发布未超容量上限的块时登记不可变原 `CRC32C`（运行时自动识别硬件 `SSE4.2` 指令或回退软件表），后续每次命中必重算；检出比特翻转后自动剔除坏块并按原版本单飞重拉修复，若源端返回同长错 `CRC32C` 数据则原子拦截报错。
- **按字节配额的 `S3-FIFO` 与可选跨洞合并开关**：在相等**驻留块数据预算**下对比 `LRU` 与 `S3-FIFO`（`Small` 目标 `10%`、`Main` 上限 `90%`、`Ghost` 仅记无数据键，驱逐检查到 `Small` 队首且 `freq >= 2` 时晋升 `Main`）；支持在单飞认领后按单洞上限与累计多读比合并相邻缺块（跨洞期间自动钉住干净命中块防并发淘汰）。

---

## 三、 核心实测结果与诚实盈亏边界

全部实验基于公开 NYC TLC 2024-01 黄车 Parquet 数据集（官方 `3` 大块原表 `47.65 MiB` + 同源 `ZSTD` `46` 小块带统计索引样本 `51.68 MiB`），在经独立吞吐与排队校准的 `8` 并发槽模拟慢网（每连接 `35 ms TTFB + 128 MiB/s` 及全局共享 `256 MiB/s`）与本地零注入后端上实测，每条查询校验行数、精确聚合值与行多重集哈希，且与后端流量计数器 `100%` 对账：

1. **Arrow 原生预读基线（`M1`）**：`LazyDefaults()` 因默认 `lazy = true, prefetch_limit = 0` 退化为单并发串行读（原表 `Q1` `705.60 ms`），仅改为急切并发 `Defaults()` 即降至 **`184.78 ms`**；`MakeFromNetworkMetrics(35, 128)`（空洞阈值放大至 `4.48 MiB`）在 46 小块表上把数据 GET 从 `183` 压成 `2`（含 Footer 为 `185 -> 4`），耗时从 `905.17 ms` 降至 **`493.97 ms`（下降 `45.4%`，快 `1.83x`）**，但在 3 大块原表上因多读 `38%`（`Q1`）至 `51%`（`Q2`）无关列字节，分别反慢至 `234.37 ms` 与 `297.37 ms`。
2. **跨查询复用与抗扫描污染（`M2` / `M3`，`16 MiB` 驻留块数据预算）**：
   - **剥离单查询块缓存开销**：窄列热点查询 `Q2`（`13` 块 = `12.68 MiB`）无缓存直读为 `188.65 ms`（`26.0` GET），每查询新建 `16 MiB` S3-FIFO 块缓存降至 `175.48 ms`（`12.0` GET，本查询启用新块缓存后查询墙钟减少 `13.17 ms`），而跨查询共享块缓存降至 **`18.06 ms`（LRU）/ `18.40 ms`（S3-FIFO，`0.0` GET，同策略复用快 `9.5x`、较直读快 `10.3x–10.4x`）**。
   - **并发与周期冷扫冲刷**：后台连扫 `6` 个冷分区（去重块量 `195.88 MiB`，`16 MiB` 组后台实际回源 `196.53–199.77 MiB`）期间，`LRU` 热查询中位数跌至 `175.72 ms` 且扫完瞬间热块剩 `0/13`（恢复首轮需 `175.72 ms`）；等预算 `S3-FIFO` 全程保住 `13/13` 热块，扫中 **`17.81 ms`**、扫后首轮 **`17.67 ms`**（**均快 `9.9x`**）；周期单分区冷扫穿插下 `S3-FIFO` **`18.33–18.38 ms`** 对比 `LRU` `175.60–175.92 ms`（**快 `9.6x`**）。
3. **预算上下界、跨洞合并两面性与负收益边界（`M3`）**：
   - **预算双端边界（`12 / 16 / 32 / 48 MiB`）**：压到 `< 热集` 的 `12 MiB` 时两套策略均缺页失速（`S3-FIFO` `54.44 ms`、`LRU` `99.19 ms`）；`32 MiB` 下 `S3-FIFO` 扫中与恢复首轮仍分别快 `8.9x` 与 `9.8x`；放宽到装得下“热集 + 单轮冷扫”的 `48 MiB` 时，周期单分区扫描（`18.49 vs 17.59 ms`）与并发扫前段（`17.64 vs 18.31 ms`）打平，但 6 分区长扫结束后 `48 MiB` `LRU` 热块仍归零，恢复首轮 `S3-FIFO` 仍快 **`9.5x`**（`18.42 vs 175.73 ms`）。
   - **上层预读窗口 × 底层跨洞合并**：上层用 `Defaults (8 KiB)` 小窗口时请求过碎，底层补洞恒为 `0 B`；上层开 `4.48 MiB` 宽窗口时，若前序查询留下分散 `2–3 MiB` 缓存岛（`Q3 -> Q1`），开 `4 MiB` 补洞（重读 `14 MiB`）把回源 GET 从 `8.0` 压到 `2.0`，在 `MakeFromNetworkMetrics` 与固定 `32 MiB` 上限控制组分别净赚 **`81.27 ms`**（`516.04 -> 434.77 ms`）与 **`60.75 ms`**（`422.91 -> 362.16 ms`）；但若缓存聚成 `7 MiB` 连续大岛（`Q2 -> Q1`）却强开 `8 MiB` 补洞（重读 `9 MiB`），反比关补洞慢 **`24.15 ms`**（`411.33 -> 435.48 ms`），在 `256 MiB/s` 共享带宽下开补洞同样倒贴。
   - **一次性冷扫与本地零延迟边界**：纯一次性冷扫下，`1 MiB` 块缓存因块对齐多读 `+47.8%` 字节，比无缓存直读（`187.20 ms`）慢 `10.1–14.0 ms`；本地微基准测得 `memcpy` `7.00 GiB/s`、硬件 `SSE4.2 CRC32C` `10.15 GiB/s`（热 `Q2` 累计 `31` 次块命中串行折算约 `3.6 ms`），预热宿主页缓存后零注入直读 `16.63 ms` 略快于缓存热命中 `17.35–17.49 ms`，数据已在宿主页缓存中时无需再垫应用态块缓存。
   - **长扫内存实测**：独立子进程连扫 `64` 个不同分区后，驻留块数据严格锁在 `16.00 MiB`，历史块校验表 `expected_crc_entries` 记 `2,112` 项，整进程 Private 峰值 `168.60 MiB`（对比重复扫单键组 `153.18 MiB`、无缓存 Arrow 基线 `117.93 MiB`）。

---

## 四、 目录结构与一键复跑

### 环境要求
- Windows 10/11 x64，`Visual Studio 2022 Build Tools`（MSVC C++20 工作负载）、`CMake >= 3.24`、`Ninja`
- `Python >= 3.8`（仅用标准库下载并校验固定 SHA-256 的公开 NYC TLC Parquet 样本与 `pyarrow-26.0.1` 官方轮子内预编译 C++ 库，运行时零 Python 依赖）

### 快速复跑命令

在仓库根目录下打开 PowerShell 执行：

```powershell
# 1. 复跑 M1：原生 C++20 探针、慢网模拟器校准与 Arrow 原生预读基线（输出至 results/m1/）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_m1.ps1

# 2. 复跑 M2：四组故障注入/边界单测与 16 MiB 跨查询缓存主对照（输出至 results/m2/）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_m2.ps1

# 3. 复跑 M3：子进程内存探测、三项分离消融与本地零延迟 CPU 快检（输出至 results/m3/）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/run_m3.ps1
```

### 核心文件导航
- **核心实现与模拟后端**：[`src/versioned_block_cache.hpp`](src/versioned_block_cache.hpp) · [`src/versioned_block_cache.cpp`](src/versioned_block_cache.cpp) · [`src/simulated_file.hpp`](src/simulated_file.hpp) · [`src/simulated_file.cpp`](src/simulated_file.cpp)
- **单测与三阶段基准入口**：[`src/m2_cache_test.cpp`](src/m2_cache_test.cpp) · [`src/probe_main.cpp`](src/probe_main.cpp) · [`src/m1_bench_main.cpp`](src/m1_bench_main.cpp) · [`src/m2_bench_main.cpp`](src/m2_bench_main.cpp) · [`src/m3_bench_main.cpp`](src/m3_bench_main.cpp)
- **构建与自动化脚本**：[`CMakeLists.txt`](CMakeLists.txt) · [`scripts/setup_m1_inputs.py`](scripts/setup_m1_inputs.py) · [`scripts/build.ps1`](scripts/build.ps1) · [`scripts/run_m1.ps1`](scripts/run_m1.ps1) · [`scripts/run_m2.ps1`](scripts/run_m2.ps1) · [`scripts/run_m3.ps1`](scripts/run_m3.ps1) · [`scripts/export_public_repo.ps1`](scripts/export_public_repo.ps1)
- **完整实验台账与技术走查包**：[`RUNLOG.md`](RUNLOG.md) · [`STUDY_PACK.md`](STUDY_PACK.md)
- **归档 CSV 与运行日志**：[`results/m1/`](results/m1/) · [`results/m2/`](results/m2/) · [`results/m3/`](results/m3/)
