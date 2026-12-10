# 量化交易策略引擎（Strategy Engine）

面向本地可执行量化交易链路的 C++20 策略运行容器：承接 Journal、共享内存或确定性合成行情，驱动策略生命周期和交易回调，经 OMS 事前风控与权威状态管理，对接模拟或确定性撮合网关，并将委托、成交、撤单和拒单回报送回策略。

代码按 `market feed / runtime / strategy / snapshot / metrics` 组织；`apps/` 提供实时闭环与压测程序，`tests/` 覆盖行情、网格、生命周期、错误传播、恢复和真实撮合模块联调。OMS、行情和撮合通过 Git 子模块复用，不在本仓库保存第三方源码副本。

## 1. 架构总览

```text
Journal / SHM / Synthetic
          │
          ▼
┌────────────────────┐
│ MarketFeed          │  合约过滤、定点归一化、序号与回放边界
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ Runtime             │  生命周期、K线、错误传播、指标、快照恢复
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ Strategy / Context  │  网格/Maker/Momentum、幂等订单、归属强制覆盖
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ OMS                 │  事前风控、订单、资金、持仓、对账与 kill-switch
└─────────┬──────────┘
          ▼
┌────────────────────┐
│ Simulated / Matching│  接口模拟或 FullBook/QuoteReplay 确定性撮合
└─────────┬──────────┘
          └──── ExecutionReport → OMS 状态 → 策略 on_report/on_order/on_trade
```

运行模型：

1. **单进程、单策略写线程**：行情、策略回调、OMS 状态变更和报告分发在同一 Runtime 中顺序执行。
2. **Feed/Gateway 可替换**：同一 Strategy 与 StrategyContext 可用于合成数据、磁盘回放和共享内存输入；撮合与模拟网关实现相同 OMS 接口。
3. **OMS 是交易权威**：策略只维护自身视图，订单、资金、持仓和交易终态由 OMS 统一管理。
4. **失败关闭**：行情损坏、回放不连续、回调异常、队列溢出和关键网关错误进入 RunStats，CLI 非零退出，不静默继续交易。
5. **可恢复但不盲目重发**：OMS、策略和运行 manifest 配对提交；恢复后先核对活动单，缺失或映射不一致时进入对账/kill-switch 状态。

### 术语说明

| 名词 | 含义 |
| --- | --- |
| `run_id` | 一次策略运行的持久身份；与策略 ID、序号共同生成幂等订单 ID。恢复时必须保持一致。 |
| `orders_sent` | 网关实际收到的新订单数；与策略提交数、OMS 接受数分别统计。 |
| `tick_to_order` | 有效行情进入 Runtime 到网关 `send_new` 返回的延迟，只统计实际接受的订单。 |
| `strategy.snapshot` | 策略内部状态；与 `oms.snapshot`、配置指纹和行情位置共同恢复。 |
| `ready` | 恢复、活动单查询对账和策略 `on_start` 均成功；不包含后续行情追赶。 |

### 关键设计

- **完整生命周期**：`on_init/on_start/on_market/on_bar/on_report/on_order/on_trade/on_stop/on_destroy`。
- **严格行情边界**：按 source/instrument 过滤，拒绝过时序号；Gap、Corrupt、Overrun、Incomplete 和版本错误不能被回放静默忽略。
- **订单归属与幂等**：Context 强制覆盖 run、owner、account、strategy 和合约字段，防止策略伪造其他账户订单。
- **固定双向库存网格**：价格档位、数量和多空库存上限可配置；支持部分成交增量、相邻档配对、拒单处理和停止撤单选项。
- **完整延迟样本**：记录 P50/P99/P999/max、样本数和丢样数；基准分别统计 tick-to-order、回调、订单到报告及订单到成交。
- **成交幂等索引**：OMS 用 `trade_id` 索引替代历史成交线性扫描，恢复时重建索引并保留重复成交检查。

## 2. 目录与实现映射

| 文件或目录 | 职责 |
| --- | --- |
| `include/strat/market_feed.h`、`src/market_feed.cpp` | Journal、SHM、SHM replay 和合成行情适配 |
| `include/strat/runtime.h`、`src/runtime.cpp` | 生命周期、事件循环、错误收口、恢复和指标埋点 |
| `include/strat/strategy.h`、`src/context.cpp` | 策略 API、订单标准化、幂等 ID 与状态视图 |
| `include/strat/strategies.h`、`src/grid.cpp` | 固定双向库存网格 |
| `src/maker.cpp`、`src/momentum.cpp` | 最小 Maker 与 Momentum 示例策略 |
| `src/snapshot.cpp` | OMS/策略/manifest 配对快照、配置指纹和恢复读取 |
| `src/metrics.cpp` | 固定容量延迟记录与分位数统计 |
| `apps/strategy_engine_live.cpp` | 可执行交易闭环 CLI |
| `apps/strategy_engine_benchmark.cpp` | 可重复性能基准，输出逐轮 JSON |
| `tests/` | 5 个策略引擎测试程序 |
| `third_party/` | 三个 Git 子模块；不作为普通源码副本保存 |
| `benchmark_release*.json` | 百万级原始基准结果 |
| `grid_release.json`、`recovery_release/*.json` | 网格和恢复原始结果 |
| `design.md` | 设计取舍、完整指标表和未验证边界 |

### 子模块版本

| 子模块 | 仓库 | 固定 commit |
| --- | --- | --- |
| OMS | `https://github.com/isaacjlwu/oms.git` | `4d892f01454826eb6234fc63bdadebf8ec3c7350` |
| Matching Engine | `https://github.com/isaacjlwu/matching_engine.git` | `d6bf9479276446192f3012bf2fe2e1e332c4d30a` |
| Market Data Feed | `https://github.com/isaacjlwu/market_data_feed.git` | `3792cbbaf70cea7c15760a073bac74480a125a60` |

默认构建不需要 QuickFIX、OpenCTP、WonderTrader-slim、Boost、Python、Node 或网络访问，因此无需递归初始化行情项目自己的可选子模块。

## 3. 独立构建与测试

环境要求：Linux、CMake ≥ 3.24、支持 C++20 的 GCC/Clang、POSIX Threads；命令使用 Ninja，安装后可直接复现。克隆和初始化子模块需要 Git，完成初始化后的构建不需要 Git、Shifu 或 Node。

```bash
git clone https://github.com/isaacjlwu/strategy_engine.git
cd strategy_engine
git submodule update --init

cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/release --parallel
cmake --build build/release --target strategy_engine_check --parallel
```

`strategy_engine_check` 显式构建并运行 12 项测试：5 个策略引擎测试，加上 OMS core、journal、market_data、recovery、reconcile、reconciliation 和 matching_engine_gateway 测试。独立副本实测 12/12 通过。

构建选项：

| 选项 | 默认 | 说明 |
| --- | --- | --- |
| `STRAT_SANITIZER` | 空 | `address` / `undefined` / `thread` |
| `STRAT_OMS_ROOT` | `third_party/oms` | 可覆盖为其他兼容 OMS 源码根 |
| `STRAT_MATCHING_ENGINE_ROOT` | `third_party/matching_engine` | 可覆盖撮合源码根 |
| `STRAT_MD_ROOT` | `third_party/market_data_feed` | 可覆盖行情源码根 |

例如运行 ASan：

```bash
cmake -S . -B build/asan -G Ninja -DCMAKE_BUILD_TYPE=Release -DSTRAT_SANITIZER=address
cmake --build build/asan --target strategy_engine_check --parallel
```

## 4. 直接运行二进制

以下命令均从 strategy_engine 仓库根目录执行，不需要 Shifu。

### 4.1 网格交易闭环

```bash
./build/release/strategy_engine_live \
  --feed synthetic:2000 --strategy grid --gateway matching \
  --grid-lower 900 --grid-upper 1100 --grid-step 10 \
  --qty 1 --grid-max-long 10 --grid-max-short 10 --grid-max-active 16
```

程序向 stdout 输出单行 JSON，可重定向保存：

```bash
./build/release/strategy_engine_live \
  --feed synthetic:2000 --strategy grid --gateway matching \
  --grid-lower 900 --grid-upper 1100 --grid-step 10 \
  --qty 1 --grid-max-long 10 --grid-max-short 10 --grid-max-active 16 \
  > grid.json
```

常用参数：

| 参数 | 说明 |
| --- | --- |
| `--feed synthetic:N` | 生成 N 条确定性合成行情 |
| `--feed journal:PATH` | 回放磁盘 journal |
| `--feed shm:NAME` / `shm-replay:NAME` | 读取共享内存实时流或回放流 |
| `--strategy grid/maker/momentum` | 选择内置策略 |
| `--gateway matching/simulated` | 选择确定性撮合或接口模拟 |
| `--run-id ID` | 设置持久运行身份，默认 `run-1` |
| `--instrument ID` | 设置交易合约，默认 `IF.TEST` |
| `--grid-cancel-on-stop` | 停止时撤销网格活动单 |

### 4.2 性能基准

小规模 smoke：

```bash
./build/release/strategy_engine_benchmark \
  --events 10000 --orders 1000 --rounds 1 \
  --output /tmp/strategy_engine_benchmark_smoke.json
```

正式百万负载：

```bash
./build/release/strategy_engine_benchmark \
  --events 1000000 --orders 1000000 --rounds 5 \
  --output benchmark_release.json
```

`--rounds 5` 是同一进程的五轮交叉验证；独立进程结果来自五次分别执行 `--rounds 1`。只有实际到达网关的新订单计入 `orders_sent` 和订单吞吐。

### 4.3 快照与恢复

```bash
mkdir -p /tmp/strategy-engine-recovery

./build/release/strategy_engine_live \
  --feed synthetic:100 --strategy grid --gateway matching \
  --run-id recovery-demo --grid-cancel-on-stop \
  --snapshot-dir /tmp/strategy-engine-recovery \
  --journal /tmp/strategy-engine-recovery/oms.journal

./build/release/strategy_engine_live \
  --feed synthetic:100 --strategy grid --gateway matching \
  --run-id recovery-demo --grid-cancel-on-stop --recover \
  --snapshot-dir /tmp/strategy-engine-recovery \
  --journal /tmp/strategy-engine-recovery/oms.journal
```

恢复要求相同 run、策略参数和合约配置。存在活动单时，新网关若无法提供匹配活动单，恢复会失败关闭，不能将示例中的无活动单恢复外推为所有故障场景。

## 5. 核心指标实测

环境：Linux x86_64、GCC 14.3.0、C++20、Release、16 个在线 CPU。2026-12-10 优化后复测为 5 次独立进程，每次 100 万有效行情、100 万实际外发订单、100 万成交和 200 万总报告。

| 指标 | 五次独立进程结果（2026-12-10 优化后） |
| --- | --- |
| 行情/订单吞吐 | 77,363.95–82,324.31 events/s 与 orders/s |
| tick-to-order P50 | 4,457–4,798 ns |
| tick-to-order P99 | 12,947–14,073 ns |
| tick-to-order P999 | 41,932–73,703 ns |
| tick-to-order max | 28,761,538–103,752,049 ns |
| 错误 / 丢样 | 均为 0 |

优化前同机 5 次为 P50 8.00–8.24μs、P99 19.55–20.59μs、P999 83.05–125.24μs；更早历史数据保留在 `benchmark_release_process_1.json` 至 `_5.json`。基准使用 `retain_reports=false`，只保留回报 ID 哈希用于去重，不保留全量回报；生产默认仍保留全量回报。

其他回调与回报延迟的逐轮完整范围见 `design.md` 和 `benchmark_release_process_1.json` 至 `_5.json`。

这些结果**未达到**设计中的 P99 <5µs、P999 <10µs、百万 tick/s 和 50 万订单/s 参考目标。零错误表示本次确定性负载完整执行，不是性能达标或生产可靠性证明。

网格示例实测：2,000 行情、24 次提交和实际外发、24 笔接受、8 笔成交，净持仓 +4，所有错误计数为 0。它只证明本地行情、策略、OMS、撮合和回报链路执行，不证明策略盈利能力。

恢复示例实测：17 笔历史订单、1 笔成交的小快照，恢复耗时 1,257,868 ns，ready 耗时 1,259,142 ns；恢复后 100 条旧行情全部跳过、零新单，资金和持仓保持一致。该单样本不构成大规模或真实故障下的 <1 秒 SLA。

## 6. 当前边界

- 当前为单进程、单策略写线程实现；不包含 Python/Lua SDK、动态库热加载、多进程隔离和多账户调度。
- 热路径仍使用 `map`、互斥锁、字符串和同步文件日志等通用机制，不宣称全链路无锁、零分配、绑核或硬实时。
- 未接入真实交易柜台，未验证真实网络 RTT、柜台排队、实盘收益或回测/实盘收益相关性。
- 多策略隔离、线程安全运行中热更新、24/72 小时长稳、崩溃注入和生产 SLA 仍需独立验收。
- 二进制依赖 Linux 动态运行库，例如 glibc、libstdc++、libgcc；不是静态单文件，跨机器部署需保证 ABI 兼容。

## 7. License

当前仓库暂未添加 LICENSE。公开可见不等于法律意义上的开源授权，也不自动授予使用、复制、修改或再分发权。作者选择许可证并添加 LICENSE 后，使用者再按照对应条款执行。
