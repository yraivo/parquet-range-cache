# `parquet-range-cache` 面试闭卷技术包（Study Pack）

> 本文索引读路径、实验数据和常见面试问题。M4 的验收环境是 Windows 本机和 Linux VM。

---

## 一、 一句话讲清我们在存储栈的哪一层

1. **Arrow 原生 `PreBuffer` 在哪一层**：在**单个 `ParquetFileReader` 内部**（上游 `caching.cc` / `file_reader.cc`）。它能把同一次查询的相邻列区间合起来并发预读，但 Reader 一关内存就释放，跨查询零复用；且默认 `LazyDefaults()` 是 `lazy = true, prefetch_limit = 0`，在慢网上会串行卡成 `1` 路并发。
2. **Doris BE `FileCache` 在哪一层**：在引擎专属的 `CachedRemoteFileReader` 里，结合上层扫描算子传下来的 TTL / 冷热提示做分队列磁盘块缓存与 `HoleFillPlanner` 补洞。
3. **我们 `parquet-range-cache` 在哪一层**：直接实现标准的 `arrow::io::RandomAccessFile`（[`CachedRandomAccessFile`](include/parquet_range_cache/block_cache.hpp#L153)），垫在 Arrow `ParquetFileReader` 底下、对象存储句柄上面。**不改上层 Parquet 解析器一行代码**，靠进程内共享的 `VersionedBlockCache` 实现跨查询、跨 Reader 按不可变对象版本复用 `1 MiB` 数据块，并用按字节配额的 `S3-FIFO` 挡住一次性大扫描冲刷。

---

## 二、一次 `ReadAt` 怎样取块

缓存的两个 `ReadAt` 重载都进入 `VersionedBlockCache::Impl::ReadRangeImpl`。[缓存直写入口](src/versioned_block_cache.cpp#L1726) · [`ReadRangeImpl`](src/versioned_block_cache.cpp#L1046)

1. 校验读区间并预留本次请求的块槽位。栈上的 `ClaimGuard` 负责异常时释放单飞认领。[前置检查和守卫](src/versioned_block_cache.cpp#L1046-L1138)
2. 在短锁内把块分成驻留命中、他人在途和本线程认领。命中保留 `shared_ptr<CacheEntry>`，待修槽位按带原 CRC 的缺块处理。[分类](src/versioned_block_cache.cpp#L1140)
3. 先回源并发布自己的缺块。相邻缺块可以合并。跨洞合并先检查洞块 CRC 和预算，再临时 pin。缓存与绕过读都要求回包字节数恰好等于 `min(length, avail)`（仅在触及 EOF 且允许短读时按 EOF 截断）。拆分后的每块封装为只读缓冲区。[跨洞 pin 及清理](src/versioned_block_cache.cpp#L1229) · [`CompleteInflightAndInsert`](src/versioned_block_cache.cpp#L619)
4. 等待他人发布的块，再在锁外校验驻留命中的 CRC。发现坏块时按原句柄单飞修复。[等待和命中校验](src/versioned_block_cache.cpp#L1409-L1472) · [`RepairCorruptedBlock`](src/versioned_block_cache.cpp#L809)
5. 所有块就绪后逐块拷贝到 `out` 或新分配的结果缓冲区。符合阈值的可选单块切片共享只读父块。[写回](src/versioned_block_cache.cpp#L1474)

## 三、核心数据结构

| 类型 | 作用 |
|---|---|
| [`BlockKey`](include/parquet_range_cache/block_cache.hpp#L35) | 逐字段比较命名空间、对象键、不可变版本和块偏移。 |
| [`CacheEntry` / `CacheSlot`](src/block_cache_internal.hpp#L89-L110) | 块引用保活载荷。Ghost 槽只留键。暂时存不进历史表的待修槽保留原 CRC，仍计驻留字节。 |
| [`InflightEntry`](src/block_cache_internal.hpp#L112) | 同一块的读者用该项的锁和条件变量等回包。 |
| [`expected_crc_map_`](src/block_cache_internal.hpp#L219) | 保存有界的 CRC 历史。满时优先淘汰非驻留的普通项，待修项保留到成功校验。 |
| [S3-FIFO](src/versioned_block_cache.cpp#L452-L520) | 按字节计费。Small 队首块达到频次阈值后晋升 Main，其余退到 Ghost。 |

## 四、实验结果

1. **Arrow 原生预读基线（`M1`：为什么默认慢、什么时候合并亏）**
   - `35 ms TTFB + 128 MiB/s`、`8` 并发槽下，官方 3 大块原表（`47.65 MiB`）跑 `Q1`：`LazyDefaults`（`lazy=true` 串行）**`705.60 ms`** -> 改 `Defaults`（`lazy=false` 8 路并发）**`184.78 ms`** -> `MakeFromNetworkMetrics`（多读 `38%` 无关列）反慢至 **`234.37 ms`**；但在 46 小块重写表（`51.68 MiB`）上，`MakeFromNetworkMetrics` 把 `183` 次数据 GET 压成 `2` 次（含 Footer 为 `185 -> 4` 次），耗时从 **`905.17 ms` 降到 `493.97 ms`（下降 `45.4%`，快 `1.83x`）**（[`m1_baselines.csv`](results/m1/m1_baselines.csv)）。
2. **跨查询复用净收益 vs 单查询块合并（`M3` 消融 ①）**
   - 窄列点查 `Q2`（逻辑读 `5.13 MiB`，涉及 `13` 个 `1 MiB` 块 = `12.68 MiB`）：无缓存直读 **`188.65 ms`**（`26.0` GET）-> 每查询新建 `16 MiB` S3-FIFO 块缓存 **`175.48 ms`**（`12.0` GET，本查询启用新块缓存后查询墙钟减少 `13.17 ms`）-> **跨查询共享 `16 MiB` 缓存 `18.06 ms`（LRU）/ `18.40 ms`（S3-FIFO，`0.0` GET，同策略复用快 `9.5x`、较直读快 `10.3x–10.4x`）**（[`m3_ablation_reuse.csv` 第 2–5 行](results/m3/m3_ablation_reuse.csv#L2-L5)）。
3. **大扫描抗污染与预算双端边界（`M2` & `M3` 消融 ②）**
   - **`16 / 32 MiB` 甜点区**：后台连扫 `6` 个冷分区（去重块量 `195.88 MiB`，`16 MiB` 组实际回源 `196.53–199.77 MiB`）期间，`16 MiB` `LRU` 跌至 **`175.72 ms`**，扫完瞬间热块剩 **`0/13`**，恢复首轮需 **`175.72 ms`**；等预算 `S3-FIFO` 全程保住 **`13/13`** 热块，扫中 **`17.81 ms`**、恢复首轮 **`17.67 ms`**（**均快 `9.9x`**），`32 MiB` 下扫中与恢复首轮也分别快 **`8.9x`** 和 **`9.8x`**；周期单分区冷扫下 `16 MiB` `S3-FIFO` **`18.38 ms`** vs `LRU` **`175.60 ms`**（快 **`9.6x`**）。
   - **双端失效/追平边界**：压到 `< 热集` 的 **`12 MiB`** 时两套都缺页失速（`S3-FIFO` `54.44 ms`、`LRU` `99.19 ms`）；放到 **`48 MiB`**（`>= 热集 + 单轮冷扫 45.33 MiB`）时，周期单分区扫描（`LRU` `18.49 ms` vs `S3-FIFO` `17.59 ms`）与并发扫前段（`17.64 vs 18.31 ms`）打平，但 6 分区长扫结束后 `48 MiB` `LRU` 热块归零，**首轮恢复 `S3-FIFO` 仍快 `9.5x`**（`18.42 vs 175.73 ms`，见 [`m3_ablation_budgets.csv` 第 2–33 行](results/m3/m3_ablation_budgets.csv#L2-L33)）。
4. **跨洞合并双向边界、一次性冷扫负收益与内存/CPU 底账（`M3` 消融 ③ & 内存/零延迟）**
   - **跨洞合并两面性**（`64 MiB` 预算，上层 `MakeFromNetworkMetrics` `4.48 MiB` 宽窗口）：`Q3` 留下 6 段 `2–3 MiB` 分散缓存岛（合计 `14 MiB`）时，开 `4 MiB` 补洞把 GET 从 `8.0` 压到 `2.0`，耗时从 `516.04 ms` 降到 **`434.77 ms`（净赚 `81.27 ms`；固定 `32 MiB` 上限控制组同样净赚 `60.75 ms`）**；`Q2` 留下 `7 MiB` 连续大岛时，强开 `8 MiB` 补洞重读 `9 MiB`，从 `411.33 ms` 慢到 **`435.48 ms`（比关补洞倒贴 `24.15 ms`，比 `4 MiB` 档多读 `7 MiB` 多花 `23.32 ms`）**（见 [`m3_ablation_coalesce.csv` 第 6–9 行](results/m3/m3_ablation_coalesce.csv#L6-L9)、[`第 18–22 行`](results/m3/m3_ablation_coalesce.csv#L18-L22)）。
   - **纯冷扫负收益与 CPU / 内存底账**：纯一次性冷扫 `Q1` 无缓存 **`187.20 ms`** 赢过块缓存（`197.30–201.17 ms`，因 `1 MiB` 块对齐多读 `+47.8%`）；本地微基准 `memcpy` **`7.00 GiB/s`**、`SSE4.2 CRC32C` **`10.15 GiB/s`**；独立子进程连扫 64 个新分区后驻留块锁死 `16.00 MiB`，`expected_crc_entries = 2,112`，整进程 Private 峰值 `168.60 MiB`（对比重复单键 `153.18 MiB`、无缓存 `117.93 MiB`，见 [`m3_memory_overhead.csv`](results/m3/m3_memory_overhead.csv)、[`m3_zero_latency_cpu.csv`](results/m3/m3_zero_latency_cpu.csv)）。
5. **M4 组件验收**。Linux ASan+UBSan（含泄漏检测）用时 `1.12 s`，TSan 用时 `5.65 s`，各通过 CTest `2/2`。Windows Release 通过 `2/2`（`0.34 s`）。每套均执行 M2 四组用例及 13 项 GoogleTest。Linux 所列测试在 `system` 内存池下未报告内存错误、泄漏或竞争。[ASan+UBSan 日志](results/m4/m4_linux_asan_ubsan.txt#L149) · [TSan 日志](results/m4/m4_linux_tsan.txt#L149) · [Windows 日志](results/m4/m4_windows_regression.txt#L157)

---

## 五、 面试官最可能追问的 8 道连环拷问

### Q1：交错的多块读取怎样避免互等？

把所有认领的块先回源并发布，再等待其他线程。失败时，状态传给该块的等待者。异常路径由 `ClaimGuard` 清理在途槽。[认领与回源](src/versioned_block_cache.cpp#L1140-L1407) · [M2 Test1](src/m2_cache_test.cpp#L150)

### Q2：锁外读时，淘汰线程怎样处理该块？

读线程已经持有 `CacheEntry` 的共享引用。淘汰只移除缓存表中的引用，读线程继续持有块直到完成校验和拷贝。链表节点和哈希插入所需容量先于淘汰分配。[从 Small 退到 Ghost](src/versioned_block_cache.cpp#L363) · [入库前分配](src/versioned_block_cache.cpp#L522) · [并发回归](src/m2_cache_test.cpp#L992-L1029)

### Q3：GCS 同名对象覆盖后，旧 Reader 怎样读后续区间？

GCS 适配器只调用一次 `OpenInputFile`，从该句柄读取桶、对象名、generation 和长度。嵌套子树使用完整对象名作为键。后续 Range 读复用该句柄，包装 Reader 可独立关闭。[单句柄打开](src/arrow_file_origin.hpp#L136) · [Reader Close](src/versioned_block_cache.cpp#L1617) · [M2 Test2](src/m2_cache_test.cpp#L382)

同区实测将 generation `1796628664363103` 覆盖为 `1796628664833723`。旧句柄的热块仍匹配 A（0.312 ms），冷块返回 `IOError/ENOENT`（27.927 ms）。新句柄读 4 MiB，逐字节匹配 B（187.105 ms）。测试覆盖旧代已不可读的情况。[GCS 日志](results/m4/m4_gcs_generation_race.txt#L7-L21)

### Q4：历史 CRC 已淘汰，坏块修复又失败，重读会怎样？

发现驻留块损坏时，内存项仍持有原 CRC。修复代码先准备哈希节点和容量，再把原 CRC 保存为待修历史项并摘除坏块。若历史表全是待修项，则把原 CRC 留在驻留槽位，该槽位继续占用驻留预算。重读沿用原 CRC，直到一次回源校验通过；即便源端该版本随后被永久删除，也不靠报错清空原基准（避免把瞬时网关错误误判成永久删版而放行坏字节，代价是该待修项会占用对应历史槽或驻留预算直至缓存销毁）。已淘汰且无历史记录的普通冷块在下一次成功读取时建立基准。[历史项淘汰](src/versioned_block_cache.cpp#L314) · [`RepairCorruptedBlock`](src/versioned_block_cache.cpp#L809) · [连续坏源与恢复测试](src/m4_cache_test.cpp#L134-L195)

### Q5：16 MiB 上限覆盖哪些内存？

驻留块载荷（含历史表满时退回驻留计费的待修槽位，若对应版本永久不可修复会缩减可用容量）受 `max_bytes` 约束。默认 16 MiB / 1 MiB 时，CRC 历史上限为 512 项，Ghost 也按项数限制。并发回源缓冲区、键字符串、读者和调用方持有的块引用会占用额外内存（直写热路径省掉了 Arrow 输出 `Buffer` 分配，但单次调用仍有局部 `vector::reserve` 与锁内键字符串拷贝，并非零堆分配）。开启单块切片后，父块保留到切片释放。切片阈值默认 50%，接受 `[0, 1]`。[缓存配置](include/parquet_range_cache/block_cache.hpp#L72) · [切片测试](src/m4_cache_test.cpp#L391) · [M3 内存实测](results/m3/m3_memory_overhead.csv)

### Q6：`S3-FIFO` 是不是在所有缓存大小和负载下都比 `LRU` 强？它的失效边界在哪？
- **大白话回答**：不是，有三条实测出来的清楚边界：
  1. **预算小于热工作集时一起失速（下界）**：`Q2` 热集是 `12.68 MiB`（`13` 块），预算压到 `12 MiB` 时，`S3-FIFO` 分 `10%`（`1.2 MiB`）目标给 `Small` 队列，`Main` 上限 `10.8 MiB` 装 `11` 块，每轮查询都得回源补块，从 `16 MiB` 的 `18.14 ms` 退化到 `54.44 ms`（存在冷扫触发驱逐时，超出 `90%` `Main` 上限的那部分热块也无法长留 `Main`）。
  2. **没有大扫描或预算装得下“热集 + 冷扫”时打平（上界）**：纯热无扫描时两者都是 `~18 ms` 打平；周期单分区冷扫（热 `12.68` + 冷 `32.65 = 45.33 MiB`）下，预算给到 `48 MiB` 时 `LRU` 也能把冷热全塞下（`18.49 ms` vs `17.59 ms` 打平）。
  3. **热集放得进 `Main`（`<= 90%` 预算）且冷扫描总量超出预算时的表现分阶段看**：`16 / 32 MiB` 预算下，后台冷扫很快溢出容量，`S3-FIFO` 在扫中（快 `8.9x–9.9x`）和扫后首轮恢复（快 `9.8x–9.9x`）都显著领先；`48 MiB` 预算下，扫中前台按 `200 ms` 排期串行执行的热查不断把 `Q2` 刷回 `LRU` 队头保活，扫中两者同为 `~18 ms`，等 5 次扫中热查发完、后台扫完剩余冷分区把 `LRU` 洗成 `0/13` 后，差距体现在**扫后首轮恢复**（`S3-FIFO` `18.42 ms` vs `LRU` `175.73 ms`，快 **`9.5x`**）。
- **代码与数据定位**：[`m3_bench_main.cpp:1440`](src/m3_bench_main.cpp#L1440)、[`m3_ablation_budgets.csv`](results/m3/m3_ablation_budgets.csv)。

### Q7：为什么 `M2` 诊断里底层跨洞合并（`coalesce_missing_blocks`）合并字节数是 `0`，到了 `M3` 却既能赚 `81.3 ms` 又能倒贴 `24.2 ms`？
- **大白话回答**：因为我们的缓存挂在 `RandomAccessFile` 层，只能看到**单次 `ReadAt` 内部**跨越的块。
  - **上层窄窗口锁死下层**：当 Arrow 用 `Defaults()`（空洞阈值仅 `8 KiB`）时，上层把 `Q1` 拆成了单块/双块小 `ReadAt`，单次调用里根本没有“缺块 — 已缓存块 — 缺块”的三明治结构，所以底层补洞恒为 `0 B`。
  - **上层开宽窗口（`4.48 MiB`）后看缓存岛大小算账**：每次合并一段已缓存洞块，本质是用**“多传这段洞块的带宽耗时”去换“省掉一次 `35 ms` 首包握手”**。在 `128 MiB/s` 下，`35 ms` 大约等价于传 `4.48 MiB`：
    - 前序查询留下的是 **6 段 `2–3 MiB` 分散小岛**（`Q3 -> Q1`，合计 `14 MiB`）时，跨单个洞多传 `2–3 MiB` 只花 `16–23 ms < 35 ms`，把 `8.0` 次回源 GET 压成 `2.0` 次，在 `MakeFromNetworkMetrics` 下实测净赚 **`81.27 ms`**（`516.04 -> 434.77 ms`），固定 `range = 32 MiB` 控制组也净赚 **`60.75 ms`**（`422.91 -> 362.16 ms`）；
    - 前序查询留下的是 **`7 MiB` 连续大岛**（`Q2 -> Q1`）时，`4 MiB` 档只合尾段 `2 MiB` 小洞（`412.16 ms`）不亏，但强开 `8 MiB` 档多传 `7 MiB` 大岛要花 `~54.7 ms > 35 ms`，比 `4 MiB` 档慢 `23.32 ms`、比关补洞倒贴 **`24.15 ms`**（`411.33 -> 435.48 ms`）；共享 `256 MiB/s` 总带宽下多读字节还会挤占并发水管，同样亏本。
- **代码与数据定位**：[补洞及加 pin](src/versioned_block_cache.cpp#L1269-L1316)（补洞判定与加 pin）、[`m3_bench_main.cpp:1730`](src/m3_bench_main.cpp#L1730)、[`m3_ablation_coalesce.csv`](results/m3/m3_ablation_coalesce.csv)。

### Q8：什么时候干脆不该开这套 `1 MiB` 块缓存？工程接口上怎么绕过去？
- **大白话回答**：两类场景直接绕过块缓存走直读更好，因此我们在 `M4` 的 `OpenVersionedRandomAccessFile` 和 `CachingFileSystem` 上直接提供了 `CacheOpenOptions{.bypass_cache = true}` 开关：
  1. **纯一次性全表冷扫描（无跨查询复用）**：Parquet 列块偏移和长度不按 `1 MiB` 对齐，按 `1 MiB` 整块拉取会把 3 大块原表 `Q1` 的回源字节从 `22.09 MiB` 放大到 `32.65 MiB`（多读 `+47.8%`），在慢网上比无缓存直读慢 `10.1–14.0 ms`；开启 `bypass_cache = true` 后直接透传精确字节区间（单测跨块读 `64 B` 只回源 `64 B`），且不碰缓存里的已有热块。
  2. **数据已经在操作系统页缓存里（零远端延迟）**：`M3` 独立微基准测得 `memcpy` `7.00 GiB/s`、硬件 `SSE4.2 CRC32C` `10.15 GiB/s`（热 `Q2` 每轮 `31` 次块命中累计校验约 `30.37 MiB` + 拷贝 `5.13 MiB`，串行折算约 `3.6 ms`）；在预热宿主页缓存后的零注入测试中，多线程直读 `Q2` 为 `16.63 ms`，块缓存热命中为 `17.35–17.49 ms`、冷填充 `18.02 ms`，没有远端 `35 ms` 延迟可省时无需额外垫一层应用态块缓存。
- **代码与数据定位**：[绕过配置](include/parquet_range_cache/block_cache.hpp#L244)、[绕过测试](src/m4_cache_test.cpp#L731)、[`m3_bench_main.cpp:1909`](src/m3_bench_main.cpp#L1909)、[`m3_ablation_reuse.csv` 第 10–13 行](results/m3/m3_ablation_reuse.csv#L10-L13)、[`m3_zero_latency_cpu.csv`](results/m3/m3_zero_latency_cpu.csv)。

---

## 六、源码与证据索引

- [CRC32C CPU 特性检测](src/versioned_block_cache.cpp#L48) · [不可变版本目录](src/versioned_block_cache.hpp#L314) · [历史项淘汰](src/versioned_block_cache.cpp#L314)
- [驻留淘汰](src/versioned_block_cache.cpp#L488) · [`CompleteInflightAndInsert`](src/versioned_block_cache.cpp#L619) · [`RepairCorruptedBlock`](src/versioned_block_cache.cpp#L809) · [`ReadRangeImpl`](src/versioned_block_cache.cpp#L1046)
- [文件系统打开路径](src/caching_file_system.cpp#L36) · [GCS 首次初始化](src/arrow_file_origin.hpp#L71) · [GCS verifier](src/m4_gcs_race_verify.cpp#L67)
- [慢网模拟时钟](src/simulated_file.cpp#L47) · [慢网后端](src/simulated_file.cpp#L211)
- [M3 子进程内存探测](src/m3_bench_main.cpp#L922) · [复用消融](src/m3_bench_main.cpp#L1236) · [预算消融](src/m3_bench_main.cpp#L1440) · [跨洞消融](src/m3_bench_main.cpp#L1730) · [零延迟对照](src/m3_bench_main.cpp#L1909)
- [M2 单测](src/m2_cache_test.cpp#L150) · [M4 GoogleTest](src/m4_cache_test.cpp#L31) · [RUN-007](RUNLOG.md#L172)
