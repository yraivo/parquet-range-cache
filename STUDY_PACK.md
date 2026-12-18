# `parquet-range-cache` 面试闭卷技术包（Study Pack）

> **用途**：用平实大白话把整个项目的代码路径、数据结构、核心实验数字和 8 道高频连环追问一次串透。所有行号均对应当前定稿源码与归档 CSV。

---

## 一、 一句话讲清我们在存储栈的哪一层

1. **Arrow 原生 `PreBuffer` 在哪一层**：在**单个 `ParquetFileReader` 内部**（上游 `caching.cc` / `file_reader.cc`）。它能把同一次查询的相邻列区间合起来并发预读，但 Reader 一关内存就释放，跨查询零复用；且默认 `LazyDefaults()` 是 `lazy = true, prefetch_limit = 0`，在慢网上会串行卡成 `1` 路并发。
2. **Doris BE `FileCache` 在哪一层**：在引擎专属的 `CachedRemoteFileReader` 里，结合上层扫描算子传下来的 TTL / 冷热提示做分队列磁盘块缓存与 `HoleFillPlanner` 补洞。
3. **我们 `parquet-range-cache` 在哪一层**：直接实现标准的 `arrow::io::RandomAccessFile`（[`CachedRandomAccessFile`](src/versioned_block_cache.hpp#L520)），垫在 Arrow `ParquetFileReader` 底下、对象存储句柄上面。**不改上层 Parquet 解析器一行代码**，靠进程内共享的 `VersionedBlockCache` 实现跨查询、跨 Reader 按不可变对象版本复用 `1 MiB` 数据块，并用按字节配额的 `S3-FIFO` 挡住一次性大扫描冲刷。

---

## 二、 一次 `ReadAt` 的完整读路径调用链

当 Arrow I/O 线程池在 `CachedRandomAccessFile::ReadAt`（[`versioned_block_cache.cpp:1727`](src/versioned_block_cache.cpp#L1727)）下发一段字节区间 `[position, position + nbytes)` 时，流转进 `VersionedBlockCache::ReadRange`（[`versioned_block_cache.cpp:1133`](src/versioned_block_cache.cpp#L1133)），严格分 4 步走完：

1. **前置边界检查与零分配守卫安装（[`L1140–L1209`](src/versioned_block_cache.cpp#L1140-L1209)）**
   - 用打开文件时锁死的 `origin->file_size()` 算实际可读长度 `to_read`，映射到 `[first_block, last_block]`（每块 `1 MiB`，末块按 `min(block_size, file_size - b_off)` 算真实长度）。
   - 在进锁前先预留好 `hits / waits / claims` 槽位，并挂上不分配堆内存的 `ClaimGuard`（`~ClaimGuard() noexcept` 调 `AbortClaimRangeNoAlloc`，万一中途抛异常自动撤销未发布在途项并唤醒等待者）。
2. **Step 1：短锁分类——只查表认领，绝不在锁内做 I/O 或睡眠等待（[`L1211–L1257`](src/versioned_block_cache.cpp#L1211-L1257)）**
   - 拿 `mutex_` 遍历每个块键 `(ns, object_key, immutable_version, block_offset)`：
     - **驻留命中**（`!slot.in_ghost && slot.entry`）：LRU 挪到队头，S3-FIFO 把 `freq` 加 1（封顶 `3`），拷贝一份 `shared_ptr<CacheEntry>` 放进本地 `hits`。
     - **他人在途**（`inflight_map_` 已存在）：记入本地 `waits`，并标记 `saw_foreign_inflight = true`（阻止后面的跨洞合并越过他人在途块）。
     - **全新缺块**：新建 `InflightEntry` 登记进 `inflight_map_` 和本地 `claims`，由本线程当“块主（Owner）”。
3. **Step 2：先把自己认领的缺块全部回源、校验、入库并唤醒别人（[`L1259–L1465`](src/versioned_block_cache.cpp#L1259-L1465)）**
   - 相邻缺块（`gap == 0`）在 `max_coalesce_range_bytes` 内自动拼成一段回源请求。
   - 若开启 `coalesce_missing_blocks`：先在锁外对候选洞块算 `CRC32C` 确认没坏，再进短锁核对仍是同一驻留块且未超容量，给洞块加 `pin_count`（由 `SpanPinsCleanup` 兜底解 pin，见 [`L1294–L1378`](src/versioned_block_cache.cpp#L1294-L1378)），把单洞 `<= max_coalesce_hole_bytes` 且累计多读比达标的两段缺块合成一次大 `origin->ReadAt`。
   - 回包按 `1 MiB` 拆成独立拥有的 `arrow::Buffer`（不用 `SliceBuffer`，防止钉死整块大内存），算 `CRC32C`，调 `CompleteInflightAndInsert`（[`L794–L837`](src/versioned_block_cache.cpp#L794-L837)）：在同一把 `mutex_` 里登记/比对 `expected_crc_map_`、调 `InsertBlockLocked` 入库、从 `inflight_map_` 摘除，再唤醒该块所有等待线程。
4. **Step 3 & Step 4：等待他人块 + 锁外校验命中块 `CRC32C`（[`L1467–L1523`](src/versioned_block_cache.cpp#L1467-L1523)）**
   - **Step 3**：本线程手里的缺块全喂饱别人后，才逐个 `cv.wait` 等待 `waits` 里的他人块并拷贝重叠字节。
   - **Step 4**：在锁外对 `hits` 里的驻留块逐个重算 `CRC32C`；匹配则直接拷给调用方，不匹配则调 `RepairCorruptedBlock`（[`L949–L1131`](src/versioned_block_cache.cpp#L949-L1131)）单飞剔除坏块并用同一 `OriginVersionHandle` 回源修复。

---

## 三、 五个核心数据结构与为什么这么写

| 结构 / 字段 | 源码位置 | 存什么 & 解决什么问题 |
| :--- | :--- | :--- |
| **`BlockKey`** | [`versioned_block_cache.hpp:36`](src/versioned_block_cache.hpp#L36) | 结构化四元组 `(ns, object_key, immutable_version, block_offset)`，逐字段哈希与相等比较，不用字符串拼接，名字里带任何分隔符都不会撞键。 |
| **`CacheEntry` vs `CacheSlot`** | [`versioned_block_cache.hpp:409-427`](src/versioned_block_cache.hpp#L409-L427) | `CacheEntry` 存只读块数据 `data`、`size_bytes`、`crc32c` 和 `freq / pin_count`；哈希表 `map_` 存 `CacheSlot{entry, ghost_it, in_ghost}`。`Small -> Ghost` 退化时只把 `slot.entry` 移走置空、链表节点直接 `splice` 到 `ghost_fifo_`，**绝不改老 `CacheEntry::data`**，锁外正在读老块的线程绝对安全。 |
| **`InflightEntry`** | [`versioned_block_cache.hpp:429`](src/versioned_block_cache.hpp#L429) | 单飞同步槽，自带独立 `mtx + cv + done + aborted + status + buffer`，让等块的线程睡在单块锁上，不堵全局缓存锁 `mutex_`。 |
| **`expected_crc_map_`** | [`versioned_block_cache.hpp:506`](src/versioned_block_cache.hpp#L506) | 记录每个未超容量上限的块第一次干净发布时的 `CRC32C`（随缓存实例保留）。哪怕坏块被淘汰后重读、或修复途中源端也返回同长度坏数据，都能当场识破报错。 |
| **按字节配额 `S3-FIFO`** | [`versioned_block_cache.cpp:496-697`](src/versioned_block_cache.cpp#L496-L697) | Parquet 末尾短块长度不一，不能按“块个数”算容量。`small_target_bytes_` 占 `10%`（夹在 `[1块, max-1块]`）、`main_target_bytes_` 占 `90%`、`max_ghost_entries_` 按 `Main` 可容块数上取整；驱逐检查到 `Small` 队首时，`freq >= 2` 晋升 `Main` 并循环驱逐至 `Main` 不超上限，`freq < 2` 退入 `Ghost`；下次重读若命中 `Ghost` 直接进 `Main`。 |

---

## 四、 闭卷必背的 4 组核心实验数字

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

---

## 五、 面试官最可能追问的 8 道连环拷问

### Q1：两个线程同时读交错重叠的多个块（比如 T1 读块 `[0, 1]`，T2 读块 `[1, 2]`），怎么保证单飞既不重复回源，又绝对不会互等死锁？
- **大白话回答**：如果在同一个循环里“边认领边等别人”，或者“还没把自己认领的块拉回来就先去睡等别人的块”，一旦 T1 拿着块 0 等块 1、T2 拿着块 1 等块 0 就会死锁。我们的解法是**两阶段严格拆开**：Step 1 在一把短锁里一次性把整段区间过一遍，没人拉的归入 `claims`，别人正在拉的归入 `waits`；出锁后 **Step 2 必须先把自己的 `claims` 全部回源、入库、`notify_all()` 唤醒别人**，等自己手头一个未发布的在途块都不剩了，**Step 3 才去 `wait` 别人的块**。所有等待边都指向“正在跑 Step 2、绝不会去等任何人”的线程，有向图里不可能成环。
- **万一回源报错或半途抛 C++ 异常怎么办**：若 `origin->ReadAt` 返回错误 `Status`（如短读 `IOError` 或版本缺失 `KeyError`），`FailClaimRangeWithStatus` 会清掉未发布项的 `inflight_map_` 并把该原始 `Status` 原样传给所有等待者；若是半途抛出 C++ 异常（如 `bad_alloc`），进分类锁前装好的栈上零分配 `ClaimGuard`（`noexcept`）调 `AbortClaimRangeNoAlloc` 将未发布项置 `aborted = true` 并唤醒等待者返回 `IOError`，绝不永久挂死。
- **代码与测试定位**：[`versioned_block_cache.cpp:1199-1257`](src/versioned_block_cache.cpp#L1199-L1257)（`ClaimGuard` 与分类）、[`L1259-1502`](src/versioned_block_cache.cpp#L1259-L1502)（先发后等）、[`m2_cache_test.cpp:147`](src/m2_cache_test.cpp#L147)（`Test1` 8 线程错位单飞 + 异常唤醒）。

### Q2：你在锁外校验 `CRC32C` 和拷贝命中块数据，如果这时候后台冷扫描线程刚好把这个块从 `Small` 踢进 `Ghost`（或者直接淘汰了），读线程会不会踩悬垂指针崩溃？
- **大白话回答**：不会，这也是我们在实现中专门用确定性并发单测验证过的地方。秘诀是两条：**① `CacheEntry::data` 和 `size_bytes` 一旦发布就只读不变，任何淘汰逻辑都不准调 `entry->data.reset()`**；**② 哈希表存的是 `CacheSlot{shared_ptr<CacheEntry> entry, ghost_it, in_ghost}`**。读线程在 Step 1 锁内拷贝了一份 `shared_ptr<CacheEntry>` 到栈上 `HitSlot`；哪怕下一微秒淘汰线程在 `DemoteSmallToGhostLocked` 里把 `map_it->second.entry` 移走清空、把槽位改成 `in_ghost = true` 甚至再从 `Ghost` 裁掉，读线程手里的引用计数仍然保活老的 `CacheEntry` 和 `arrow::Buffer`，等读线程 Step 4 算完 CRC 拷完数据退出作用域时才自动释放内存。
- **怎么防淘汰中途 `bad_alloc` 破坏队列计数**：`InsertBlockLocked` 在调 `EvictUntilFitLocked` **之前**，就已经把新 `CacheEntry`（含键拷贝）、`std::list` 节点和 `unordered_map` 节点句柄全部分配好并调完 `map_.reserve(size + 1)`；开始踢块之后全部是 `splice` 和指针移动，零堆内存分配。
- **代码与测试定位**：[`versioned_block_cache.hpp:409-427`](src/versioned_block_cache.hpp#L409-L427)、[`versioned_block_cache.cpp:540-573`](src/versioned_block_cache.cpp#L540-L573)（`DemoteSmallToGhostLocked`）、[`L712-763`](src/versioned_block_cache.cpp#L712-L763)（预分配入库）、[`m2_cache_test.cpp:978-1035`](src/m2_cache_test.cpp#L978-L1035)（闩锁卡住 Step 2 期间退化并裁出 `Ghost`）。

### Q3：如果一条慢查询刚读完 Parquet Footer，对象存储上同名路径被覆盖成了新版本 `v2`，怎么保证它后半程读列块不会读成“v1 的元数据 + v2 的数据块”拼盘？
- **大白话回答**：不要在每次 `ReadAt` 时去按文件名查最新对象！我们在打开 `CachedRandomAccessFile` 那一刻，调一次 `VersionedObjectStore::OpenCurrent(ns, key)` 拿到不可变的 `OriginVersionHandle`（里面锁死了 `immutable_version` 如 GCS generation、`file_size` 和底层句柄），整个 `FileReader` 生命周期里的 `GetSize()`、读 Footer 和每一次缺块回源都只走这一个句柄，拼出来的缓存键全都带着 `v1` 版本号。哪怕同名发布了 `v2` 并把 `v2` 的块塞满同一个缓存，两边四元组键里的 `immutable_version` 不同，完全隔离。另外单个 `CachedRandomAccessFile::Close()` 只把自己置 `closed_ = true`，不会关底层共享的 `OriginVersionHandle`，同代并发查询互不误伤。
- **代码与测试定位**：[`versioned_block_cache.hpp:198-331`](src/versioned_block_cache.hpp#L198-L331)、[`versioned_block_cache.cpp:425-472`](src/versioned_block_cache.cpp#L425-L472)、[`L1665-1672`](src/versioned_block_cache.cpp#L1665-L1672)、[`m2_cache_test.cpp:377`](src/m2_cache_test.cpp#L377)（`Test2`）。

### Q4：内存里某个缓存块发生了单比特翻转，如果坏块被踢掉后下一个普通缺块读刚好从故障源端拉回了同样长度的错数据，你们会误放行吗？
- **大白话回答**：不会放行。如果只靠坏块对象自己带的 `bad_entry->crc32c` 去比对，一旦坏块被容量淘汰踢出 `map_`，原校验值就丢了。因此我们在 `expected_crc_map_` 里为每个未超容量上限的块在**首次回源发布时按当次字节计算并登记** `CRC32C`（用 `try_emplace` 永不覆盖；注意它防的是入库后的静默篡改及后续偏离首次数据的异常回源包，不能鉴别首次回源前上游就已经写坏的数据）。之后无论是 `RepairCorruptedBlock` 修复路径，还是坏块被淘汰后的普通 `CompleteInflightAndInsert` 缺块入库路径，都会核对 `expected_crc_map_`；只要源端返回的字节算不出最初登记的 `CRC32C`，当场拒绝入库并向所有单飞等待者返回 `IOError`。
- **代码与测试定位**：[`versioned_block_cache.cpp:517-531`](src/versioned_block_cache.cpp#L517-L531)、[`L800-818`](src/versioned_block_cache.cpp#L800-L818)、[`L963-1124`](src/versioned_block_cache.cpp#L963-L1124)、[`m2_cache_test.cpp:516-751`](src/m2_cache_test.cpp#L516-L751)（`Test3` 含并发淘汰交错拦截）。

### Q5：你们说的 `16 MiB` 容量上限，是整个进程内存不超过 `16 MiB` 吗？连扫几千个新文件会有什么内存隐患？
- **大白话回答**：不是进程总内存，必须拆开说清：`16 MiB` 是**驻留块数据预算（`used_bytes_ <= max_bytes`）**。我们在 `M3` 用独立子进程连扫 64 个新分区实测过：无缓存光跑 Arrow 列式解压，整进程 Private 峰值就要 `117.93 MiB`；加上 `16 MiB` S3-FIFO 后，`cache_used_bytes` 确实一字节不超地停在 `16.00 MiB`，但**驻留块数据预算之外**还有三块进程内开销：① 锁外并发读者短暂持有的在途/刚淘汰块 `Buffer` 与分配器缓存页；② `Ghost` 队列里的纯键槽位（已有上限 `max_ghost_entries_`）；③ 随缓存实例保留的 `expected_crc_map_`（64 个分区扫完长到 `2,112` 项；两组整进程 Private 峰值分别为 `168.60 MiB` 与 `153.18 MiB`，差值 `15.41 MiB` 包含分配器高水位与查询缓冲波动，不能简单等同于哈希表本身字节数）。如果放到长周期守护进程里扫百万级对象，下一步就该给 `expected_crc_map_` 加上界（例如只对活跃对象代保留，或换带容量上限的校验表）。
- **代码与数据定位**：[`versioned_block_cache.hpp:335`](src/versioned_block_cache.hpp#L335)、[`m3_bench_main.cpp:920`](src/m3_bench_main.cpp#L920)、[`m3_memory_overhead.csv`](results/m3/m3_memory_overhead.csv)。

### Q6：`S3-FIFO` 是不是在所有缓存大小和负载下都比 `LRU` 强？它的失效边界在哪？
- **大白话回答**：不是，有三条实测出来的清楚边界：
  1. **预算小于热工作集时一起失速（下界）**：`Q2` 热集是 `12.68 MiB`（`13` 块），预算压到 `12 MiB` 时，`S3-FIFO` 分 `10%`（`1.2 MiB`）目标给 `Small` 队列，`Main` 上限 `10.8 MiB` 装 `11` 块，每轮查询都得回源补块，从 `16 MiB` 的 `18.14 ms` 退化到 `54.44 ms`（存在冷扫触发驱逐时，超出 `90%` `Main` 上限的那部分热块也无法长留 `Main`）。
  2. **没有大扫描或预算装得下“热集 + 冷扫”时打平（上界）**：纯热无扫描时两者都是 `~18 ms` 打平；周期单分区冷扫（热 `12.68` + 冷 `32.65 = 45.33 MiB`）下，预算给到 `48 MiB` 时 `LRU` 也能把冷热全塞下（`18.49 ms` vs `17.59 ms` 打平）。
  3. **热集放得进 `Main`（`<= 90%` 预算）且冷扫描总量超出预算时的表现分阶段看**：`16 / 32 MiB` 预算下，后台冷扫很快溢出容量，`S3-FIFO` 在扫中（快 `8.9x–9.9x`）和扫后首轮恢复（快 `9.8x–9.9x`）都显著领先；`48 MiB` 预算下，扫中前台按 `200 ms` 排期串行执行的热查不断把 `Q2` 刷回 `LRU` 队头保活，扫中两者同为 `~18 ms`，等 5 次扫中热查发完、后台扫完剩余冷分区把 `LRU` 洗成 `0/13` 后，差距体现在**扫后首轮恢复**（`S3-FIFO` `18.42 ms` vs `LRU` `175.73 ms`，快 **`9.5x`**）。
- **代码与数据定位**：[`m3_bench_main.cpp:1438`](src/m3_bench_main.cpp#L1438)、[`m3_ablation_budgets.csv`](results/m3/m3_ablation_budgets.csv)。

### Q7：为什么 `M2` 诊断里底层跨洞合并（`coalesce_missing_blocks`）合并字节数是 `0`，到了 `M3` 却既能赚 `81.3 ms` 又能倒贴 `24.2 ms`？
- **大白话回答**：因为我们的缓存挂在 `RandomAccessFile` 层，只能看到**单次 `ReadAt` 内部**跨越的块。
  - **上层窄窗口锁死下层**：当 Arrow 用 `Defaults()`（空洞阈值仅 `8 KiB`）时，上层把 `Q1` 拆成了单块/双块小 `ReadAt`，单次调用里根本没有“缺块 — 已缓存块 — 缺块”的三明治结构，所以底层补洞恒为 `0 B`。
  - **上层开宽窗口（`4.48 MiB`）后看缓存岛大小算账**：每次合并一段已缓存洞块，本质是用**“多传这段洞块的带宽耗时”去换“省掉一次 `35 ms` 首包握手”**。在 `128 MiB/s` 下，`35 ms` 大约等价于传 `4.48 MiB`：
    - 前序查询留下的是 **6 段 `2–3 MiB` 分散小岛**（`Q3 -> Q1`，合计 `14 MiB`）时，跨单个洞多传 `2–3 MiB` 只花 `16–23 ms < 35 ms`，把 `8.0` 次回源 GET 压成 `2.0` 次，在 `MakeFromNetworkMetrics` 下实测净赚 **`81.27 ms`**（`516.04 -> 434.77 ms`），固定 `range = 32 MiB` 控制组也净赚 **`60.75 ms`**（`422.91 -> 362.16 ms`）；
    - 前序查询留下的是 **`7 MiB` 连续大岛**（`Q2 -> Q1`）时，`4 MiB` 档只合尾段 `2 MiB` 小洞（`412.16 ms`）不亏，但强开 `8 MiB` 档多传 `7 MiB` 大岛要花 `~54.7 ms > 35 ms`，比 `4 MiB` 档慢 `23.32 ms`、比关补洞倒贴 **`24.15 ms`**（`411.33 -> 435.48 ms`）；共享 `256 MiB/s` 总带宽下多读字节还会挤占并发水管，同样亏本。
- **代码与数据定位**：[`versioned_block_cache.cpp:1337-1385`](src/versioned_block_cache.cpp#L1337-L1385)（补洞判定与加 pin）、[`m3_bench_main.cpp:1728`](src/m3_bench_main.cpp#L1728)、[`m3_ablation_coalesce.csv`](results/m3/m3_ablation_coalesce.csv)。

### Q8：什么时候干脆不该开这套 `1 MiB` 块缓存？
- **大白话回答**：两类场景直接关掉走直读更好：
  1. **纯一次性全表冷扫描（无跨查询复用）**：Parquet 列块偏移和长度不按 `1 MiB` 对齐，按 `1 MiB` 整块拉取会把 3 大块原表 `Q1` 的回源字节从 `22.09 MiB` 放大到 `32.65 MiB`（多读 `+47.8%`），在慢网上比无缓存直读慢 `10.1–14.0 ms`。
  2. **数据已经在操作系统页缓存里（零远端延迟）**：`M3` 独立微基准测得 `memcpy` `7.00 GiB/s`、硬件 `SSE4.2 CRC32C` `10.15 GiB/s`（热 `Q2` 每轮 `31` 次块命中累计校验约 `30.37 MiB` + 拷贝 `5.13 MiB`，串行折算约 `3.6 ms`）；在预热宿主页缓存后的零注入测试中，多线程直读 `Q2` 为 `16.63 ms`，块缓存热命中为 `17.35–17.49 ms`、冷填充 `18.02 ms`，没有远端 `35 ms` 延迟可省时无需额外垫一层应用态块缓存。
- **代码与数据定位**：[`m3_bench_main.cpp:1907`](src/m3_bench_main.cpp#L1907)、[`m3_ablation_reuse.csv` 第 10–13 行](results/m3/m3_ablation_reuse.csv#L10-L13)、[`m3_zero_latency_cpu.csv`](results/m3/m3_zero_latency_cpu.csv)。

---

## 六、 源码与单测行号速查索引

- **硬件 SSE4.2 CPUID 检测与 `CRC32C` 计算**：[`src/versioned_block_cache.cpp:46-120`](src/versioned_block_cache.cpp#L46-L120)
- **不可变版本目录 `VersionedObjectStore`**：[`src/versioned_block_cache.hpp:311-331`](src/versioned_block_cache.hpp#L311-L331) · [`src/versioned_block_cache.cpp:425-472`](src/versioned_block_cache.cpp#L425-L472)
- **缓存构造与容量防溢出切分（`Small / Main / Ghost`）**：[`src/versioned_block_cache.cpp:474-504`](src/versioned_block_cache.cpp#L474-L504)
- **零分配 `Small -> Ghost` 转换与 `S3-FIFO` 晋升/淘汰**：[`src/versioned_block_cache.cpp:540-697`](src/versioned_block_cache.cpp#L540-L697)
- **淘汰前预分配与原子 `CRC32C` 入库（`InsertBlockLocked` / `CompleteInflightAndInsert`）**：[`src/versioned_block_cache.cpp:699-837`](src/versioned_block_cache.cpp#L699-L837)
- **单比特坏块单飞自愈（`RepairCorruptedBlock`）**：[`src/versioned_block_cache.cpp:949-1131`](src/versioned_block_cache.cpp#L949-L1131)
- **四步无死锁读路径与跨洞加 pin（`ReadRange`）**：[`src/versioned_block_cache.cpp:1133-1524`](src/versioned_block_cache.cpp#L1133-L1524)
- **高精度定时器 + 每连接/全局共享慢网模拟器**：[`src/simulated_file.cpp:47-105`](src/simulated_file.cpp#L47-L105) · [`src/simulated_file.cpp:211-340`](src/simulated_file.cpp#L211-L340)
- **四套故障注入与不变量单测（`Test1`–`Test4`）**：[`src/m2_cache_test.cpp:147`](src/m2_cache_test.cpp#L147) · [`L377`](src/m2_cache_test.cpp#L377) · [`L516`](src/m2_cache_test.cpp#L516) · [`L755`](src/m2_cache_test.cpp#L755)
- **M3 子进程内存探测与三项分离消融基准**：[`src/m3_bench_main.cpp:920`](src/m3_bench_main.cpp#L920) · [`L1234`](src/m3_bench_main.cpp#L1234) · [`L1438`](src/m3_bench_main.cpp#L1438) · [`L1728`](src/m3_bench_main.cpp#L1728) · [`L1907`](src/m3_bench_main.cpp#L1907)
