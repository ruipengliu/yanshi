# 容量压测与实测记录

本文保留各次实验的环境、负载、实测结果和重审条件。历史数据只能用于理解当时的取舍。容量规划须在目标环境按[当前脚本](../../scripts/bench.sh)重新测量。

## 1. 要回答的问题

对照[章程](../charter.md)验证两项能力。

1. **线性扩容**：Worker 数量翻倍，吞吐近似翻倍，无单点瓶颈。
2. **故障透明**：随机杀掉任意 Worker 或网关实例，进行中的 Run 自动恢复，用户仅感知到短暂延迟。

测量时区分以下开销。

- Worker 认领时的日志读取与快照恢复。
- 空闲 Worker 等待和唤醒的成本。
- PostgreSQL 的 Event 追加与 `NOTIFY`。

## 2. 方法

不依赖真实模型。

- **`bench` 模型**：按 `bench/latency=200ms,turns=2` 这样的参数，模拟模型延迟（期间流式输出增量），先调用 `turns` 次工具再回复。这样一个 Run 包含 3 次模型调用和 2 次工具调用，接近真实 Agent 的形态。
- **`yanshi bench` 压测客户端**：并发打开 S 个 Session（每个 Session 是一个 EndUser，持有 SSE 连接），在每个 Session 中连续提交 Run，测量吞吐、端到端延迟（提交到收到 `RunCompleted`）和首个增量的延迟。请求轮流发往多个 API 进程，令牌用业务线开发密钥签发（开启鉴权）。
- **`scripts/bench.sh` 编排**：使用全新数据库，启动 P 个 `serve` 进程（每个 W 个 Worker），运行压测，抓取各进程的 `/metrics`。

实验：

| 实验 | 变量 | 观察 |
|---|---|---|
| E1 扩容 | P = 1, 2, 4，W 固定，S 足够让 Worker 饱和 | 吞吐是否 ∝ P×W；瓶颈在哪里 |
| E2 故障 | 稳定负载下 `kill -9` 一个进程 | 所有 Run 是否完成；延迟尖峰有多大 |
| E3 空闲开销 | 无负载，P×W 个 Worker | 数据库每秒查询数 |

## 3. 指标

Prometheus 格式，暴露在内部监听地址（`-peer-addr`）的 `/metrics` 上，不放在对外 API 上。

| 指标 | 说明 |
|---|---|
| `yanshi_model_call_duration_seconds{kind}` | 模型调用耗时；kind = turn / summary |
| `yanshi_model_tokens_total{direction}` | 输入、输出 token |
| `yanshi_runs_finished_total{status}`、`yanshi_run_duration_seconds` | Run 终态与从请求到终态的时长 |
| `yanshi_attempts_total{kind}` | start / takeover / resume |
| `yanshi_commit_conflicts_total` | 乐观并发冲突 |
| `yanshi_session_load_events`、`yanshi_session_load_seconds` | 认领时读取的事件数与耗时 |
| `yanshi_queue_claims_total{result}` | ok / empty / error：空闲轮询的代价 |
| `yanshi_compactions_total` | 上下文压缩 |
| `yanshi_http_requests_total{route,code}`、`yanshi_http_request_duration_seconds{route}` | 对外 API |
| `yanshi_nodes_connected`、`yanshi_live_peer_streams` | 长连接数 |
| `yanshi_db_pool_acquired_conns`、`yanshi_db_pool_max_conns` | 本进程活动 SQL 连接池正在使用的连接数与容量合计 |
| `yanshi_db_pool_acquires_total`、`yanshi_db_pool_waited_acquires_total` | 活动 SQL 池获取连接次数与因池满而等待的次数合计 |
| `yanshi_db_pool_acquire_seconds_total` | 活动 SQL 池获取连接的总耗时合计（秒，含等待） |

连接池指标由一个进程级 collector 汇总所有分片的 SQL 池，直连 LISTEN / 迁移池不计入；单库沿用相同指标名、类型与无标签形式。统计来源随存储装配登记、关闭时注销，重复装配不会重复注册同名 collector，也不会保留已关闭池的统计。计数器是当前活动池自创建以来的累计值，进程内替换池时可能重置；等待比例按 `rate(yanshi_db_pool_waited_acquires_total) / rate(yanshi_db_pool_acquires_total)` 观察。

指标只是观测手段，不影响执行结果；模拟测试中照常累加，无需关注。

## 4. 首轮压测结果摘要

开发机首轮基线（Docker Desktop + PostgreSQL 16，W=32，模型延迟 200ms）：
- **E1 扩容**：P=1→4 吞吐从 50.5 提升至 185.6 runs/s（3.67×，理论上限 87%）。
- **E2 故障**：P=4 稳定负载下 `kill -9` 一个兼任 API 与 Worker 的进程，6812 个 Run 全部完成无失败，默认租约改为 10s 后接管最大延迟 11.3s。
- **E3 空闲开销**：优化后空闲查询由 1218 次/秒降至 4.2 次/秒。

## 5. 并发与轮询优化

| 问题 | 优化机制 |
|---|---|
| pgx 默认连接池远小于 Worker 数 | 按 Worker 数配置 `pool_max_conns`（压测用 20）；见 §6 关于数据库连接总数 |
| 等待者唤醒后逐个查日志末尾 | `NOTIFY` 负载带新末尾 seq（`sid:seq`）；`Notifier` 缓存并在 `WaitAbove` 复用，仅缺失或兜底时查询 |
| Worker 每步都续租 | 距上次续租不足 TTL/3 时跳过 |
| 空闲 Worker 各自 100ms 轮询 | `workqueue.IdleGate`：同进程同池同时最多一个空闲 Worker 轮询；入队 `NOTIFY`（`workqueue.Signaler`）唤醒，否则 50ms～1s 退避 |
| 进程崩溃后等满 30s 租约 | 默认 `-lease-ttl 10s`，心跳为 TTL/3 |

## 6. 投影快照与扩展约束

- **数据库连接总数。** 按每个 PostgreSQL 实例汇总各进程的连接池、直连和运维预留，核对该实例的 `max_connections`。使用事务池代理时，`LISTEN` 与迁移锁仍须走直连 DSN。
- **增量总线与末尾提示**：SSE 经 `live.Follower` 直接跟踪执行进程；Worker 在通知值显示无新事件时跳过 `Sync`（`eventlog.HeadHinter`）。
- **投影快照。** [Session 存储](../../internal/kernel/session/store.go)按事件间隔和投影版本维护快照。测量时区分命中有效快照、回放尾部和全量重建。
- **沙箱控制器轮询门控**：已接入 `workqueue.IdleGate`。
- **绝对容量**：生产规模的绝对容量须在目标部署环境（独立 PostgreSQL、真实网络）重新测量。

## 7. 每个 Run 的数据库语句（2026-10-11）

这组历史数据用 `P=1 W=16 S=32 DURATION=20s QUOTA=1 scripts/bench.sh` 测得。`per_run` 为压测库中 `pg_stat_statements` 的语句总次数（含 begin、commit）除以完成的 Run 数。每个 Run 含 3 次模型调用、2 次工具调用，客户端保持 SSE。

| 改动 | 每个 Run 的语句 |
|---|---|
| 改动前 | 83.0 |
| 追加合并为一条语句（检查末尾、插入、通知；原来是事务中的五条语句） | 45.7 |
| 入口不再为校验归属先读一遍 Session（`service.WithAccess`）；配额读缓存的已用金额（`usage.SpentCache`，5 秒，本进程的花费立即计入）；同一分钟内的输入不再更新 Session 索引（`lifecycle.TouchEvery`） | 34.1 |

最后一组的语句分布如下。

| 语句 | 次数 | 说明 |
|---|---|---|
| 追加事件 | 9 | 每次提交一条 |
| 事件流读日志 | 9 | 每条 SSE 在每次提交后读一次新事件 |
| 加载 Session（快照 + 日志） | 4 | Submit 与 Worker 认领各一次 |
| 记录用量、复查删除记录 | 3 + 3 | 每次模型调用各一次；复查是"先写、后查"（ADR-0015），不能缓存否定结果 |
| 工作队列 | 4 | 当次实验中写日志前后各入队一次，另有认领与释放 |
| Submit 的删除记录检查 | 1 | |

当前写入与唤醒路径见 [Session 存储](../../internal/kernel/session/store.go)，订阅共享见 [feed](../../internal/kernel/feed/)。对比新版本时须重测语句分布。

## 8. 空闲负载：通知与共享事件流（2026-10-11）

空闲订阅的数据库开销取决于唤醒和重查方式。按订阅者轮询会让空闲查询量随订阅数增加。

[通知器](../../internal/platform/pg/notify.go)通过监听就绪、断线重查和轮转校准补偿通知缺口。下表列出实验参数。

| 情形 | 对策 |
|---|---|
| 频道的 `LISTEN` 尚未生效 | 等待者等 `LISTEN` 生效（至多 5 秒）再做第一次检查；生效时唤醒该频道的订阅者重查 |
| 连接断开或半开 | 心跳：LISTEN 连接每 10 秒 `NOTIFY` 自己监听的私有频道，10 秒内没回来即重建连接。重建后缓存作废，连接的代（`Generation`）加一，全部键按每秒 2000 个分批重查，而不是同时查询 |
| 其余无法预见的情形 | 校准：按轮转顺序唤醒订阅者重查，每个键至多每 5 分钟一次、每个进程每秒至多 50 个键；键很多时间隔随之拉长 |

校准预算约束常态下的重查速率。连接恢复会触发额外的分批重查。监听方的长事务也会延迟通知交付。

**共享事件流**（`feed.Hub`）。同一进程中同一 Session 的全部本地订阅（SSE、Connection 订阅、Call）共用一个读者：它等日志前进、读一次新事件，再成批分发。订阅者只在开始时（补齐此前的事件）、批次不连续与跟不上（缓冲满，`lagged`）时自己读日志。稳态下订阅数增加不增加日志的等待与读取。提交事务里的 `NOTIFY` 末尾对账保留：发布失败的末条事件由读者等到的末尾 seq 补上。

## 9. 长历史开销

- **验收**：历史扩大十倍时每次提交校验分配的字节数不随之增长（`TestCheckCostIndependentOfHistory`）。加载时解码快照仍与 Run 摘要和调用 ID 的数量成正比，但它们只是 ID，不再含调用参数。

## 10. 开放式问答与单次调用混合压测

```bash
# 已有服务：默认闭环，每个 Session 完成后再提交下一次。
./bin/yanshi bench -sessions 50 -duration 60s -out closed.json
# 固定计划，每秒 16 次提交（开放式到达）：
./bin/yanshi bench -rate 16 -warmup 20s -duration 60s -run-timeout 30s -out open.json
```

`-rate=0` 是闭环默认；`-rate>0` 按 `start + i/rate` 的固定计划发起，不等前一条完成。开放式每次到达预建一个独立 Session 并等 SSE 订阅就绪，避免 Session 自身的串行执行或新建/握手耗时污染准入测量；`-sessions` 此时不决定到达量。预建数量为 `ceil(rate × (warmup + duration))`，最多 10 万，内存及文件描述符随计划长度增长，长时间大流量应分批实验。预建失败也为对应到达记入 `setup_*` 失败，不能静默删样本。

`-warmup` 默认 0，使用相同负载预热，按计划提交时刻排除预热请求。采样结束停止新到达，已计划请求仍发起并全部等到完成或超时；`-run-timeout` 覆盖提交 HTTP 请求及等终态。开放式若客户端落后，追赶原计划并记录 `ArrivalLagMs`，不重新从“现在”排下一条。

首字为 SSE 的第一个非空 `text`（包括重连后首次观察到的正文快照），`reasoning`、空正文与结束标记不计；从实际提交前开始计时，到观察到正文为止。stdout 与 `-out` 是同一 JSON：

- `TTFTMs`、`LatencyMs`：成功执行首字与终态端到端 p50/p95/p99，保留 p90/max 兼容既有脚本；只含成功样本，须结合成功率判断。
- `Runs`：completed/failed/interrupted/timeout/429/503 及 setup_* 分类；`SuccessRate` 的分母包括全部采样到达。`TTFTSamples` 与 `MissingTTFT` 显式报告成功执行中收到或缺失正文增量的数量。
- `Seconds` 为采样窗口，吞吐按该窗口提交并最终成功的数量除以窗口秒数（含窗口结束后的收尾结果）；Timeline 按实际完成时刻，含收尾秒。`Errors`/`ErrorSamples` 是流连接故障诊断，只含类别；不把断线重复计算成失败。
- `Parameters` 记录客户端参数，不保存私钥、令牌或请求内容。服务端参数由调用方另存。

假模型新增 `ttft`：`bench/latency=1s,ttft=50ms,turns=0`，首个正文在 50ms，总调用约 1s；没有 `ttft` 时保持 `latency/8`。须满足 `0 ≤ ttft ≤ latency`。它与真实模型一样经过 Guard。

## 其他专项压测

### 百万停放压测

在 PostgreSQL 上单独执行（不进 make check，测试用独立 schema，结束自动清理）：

```bash
YANSHI_BENCH_PARK=1 YANSHI_TEST_PG='<DSN>' go test ./internal/kernel/workqueue/pgqueue -run '^TestMillionPark$' -count=1 -timeout=20m -v
```

测试先以真实 Park 生成远期停放模板，再通过 generate_series 批量插入同形数据（每项独立 ord），省去百万次客户端准备往返。1 万可认领项，预热 100 次后采样 1000 次 Claim + Release(done=false) 的端到端 p50/p99。三个场景分别是空表基线、加百万到期表停放、百万工作表停放对照；停放项先于活跃项排列，避免对照被顺序掩盖。另测 1 万项 Promote，最多 16 路并发，每 Session 独立事务，计时包含候选查询及全部提交。

第五场景在 1 万活跃项、无远期与有百万到期表停放两种情况下，对同一个已存在且未停放的项调用 Enqueue；各预热 100 次，再测 1000 次的端到端 p50/p99，量化包含事务咨询锁与到期表查找的入队路径开销，只报告、不设门槛。该比较反映远期数据规模的影响，不单独分离锁、查询或提交的耗时。

验收：到期表场景 p99 ≤ 基线 2 倍；迁移吞吐 ≥ 5000 项/秒（1 万项 ≤ 2 秒）。保持逐 Session 事务，计时包含提交，不改成跨键事务。

迁移按吞吐验收、按每轮时间预算调度，而不按固定批数：逐 Session 提交受落盘及连接池大小（约等于 CPU 数）限制；100 万个定时集中在同一钟点时，要在一小时 Horizon 内移回，至少需要约 280 项/秒，固定批数会成为瓶颈。预算默认占半个 Sweep 周期，按 5000 项/秒约合 2500 项/秒的持续迁移能力；这不是负载下的保证，仍需留出数据库竞争与故障恢复余量。

Mac mini 实测（2026-10-28；前四行的 p50/p99 是 Claim + Release，后两行是 Enqueue）：

| 场景 | p50 | p99 | 迁移总耗时 | 吞吐（项/秒） |
|---|---|---|---|---|
| 1 万活跃基线 | 1.15ms | 4.83ms | — | — |
| 加百万到期表停放 | 1.08ms | 1.74ms | — | — |
| 百万工作表停放对照 | 65.7ms | 71.0ms | — | — |
| 迁移 1 万项 | — | — | 1.59s | 约 6300 |
| Enqueue：1 万活跃、无远期 | 0.79ms | 4.42ms | — | — |
| Enqueue：1 万活跃、百万远期 | 0.94ms | 1.27ms | — | — |

认领与迁移达标；百万远期停放对入队路径没有可见的影响（基线 p99 的波动来自单机噪声）。没有到期表时，百万停放使认领慢约 50 倍，到期表是必要的。

### 历史基线：并发子限额下的首字延迟（已随 ADR-0080 退役单次调用脚本）

以下保留 2026-10-28 在 Mac mini 上对模型准入子限额的历史对照实测（C=32、O=8、B=4、64 个 Worker、假模型首字 50ms / 总耗时 1s、16 次/秒开放式到达、预热 20s、采样 60s，每组 960 条；原 TTFT 对比脚本随 v1 单次调用入口在 ADR-0080 中退役）：

| 配置 | 首字 p50/p95/p99（ms） | 端到端 p50/p95/p99（ms） | 成功率 | 低优成功/s | 低优 429 比例 |
|---|---|---|---|---|---|
| baseline | 52.41 / 52.91 / 53.19 | 1001.00 / 1002.04 / 1002.77 | 100% | — | — |
| mixed | 51.95 / 52.78 / 53.08 | 1000.99 / 1001.94 / 1002.69 | 100% | 8.00 | 96.98% |
| control | 550.77 / 992.16 / 1043.16 | 1500.41 / 1942.25 / 1991.47 | 100% | 15.98 | 0% |

判定通过：`mixed_p99 − baseline_p99 = −0.10ms`，容差 20ms；成功率不降。对照组（不受子限额约束）p99 高出 989.98ms，说明模型准入子限额能有效保护交互首字尾延迟。

### 工具结果与快照

**各来源的上限**（写日志之前）：远程 MCP 的文字结果累计 64 KiB（`nodesdk.MaxMCPText`），二进制内容本来就存为工件；沙箱 `run_python`、`exec` 的输出每路 16 KiB，`read_file` 64 KiB；进程内能力各自有小上限。**没有独立上限的**：设备 Node 的结果（只受 Connection 帧 16 MiB 限制）、后台结果（`BackgroundResult`，同设备）、委托子 Session 交回的末条回复（实际受模型输出长度限制）。

**压测**（`internal/kernel/eventlog/pglog/size_bench_test.go`，`YANSHI_BENCH_TOOLRESULT=1` 打开；Mac mini 上 OrbStack 的 PostgreSQL，逐条提交；高熵文本 / 可压缩 JSON）：

| 单条结果 | 提交 p50（ms） | 每条 WAL | 每条存储（含 TOAST） | 每条冷加载（ms） | 快照中每条 |
|---|---|---|---|---|---|
| 1 KiB | 0.76 / 0.76 | 2.5 / 4.1 KiB | 2.6 / 2.6 KiB | 0.01 / 0.02 | 1.5 KiB |
| 16 KiB | 1.05 / 0.81 | 18.7 / 4.2 KiB | 18.6 / 4.6 KiB | 0.05 / 0.04 | 16.5 KiB |
| 64 KiB | 1.52 / 1.21 | 70 / 11.6 KiB | 68 / 11.8 KiB | 0.08 / 0.11 | 64.5 KiB |
| 256 KiB | 3.74 / 2.43 | 276 / 42 KiB | 271 / 44 KiB | 0.22 / 0.21 | 256.5 KiB |
| 1 MiB | 10.9 / 4.7 | 1098 / 162 KiB | 1068 / 162 KiB | 0.80 / 1.22 | 1024.5 KiB |

删除一个含 20 条 1 MiB 结果的 Session 的日志约 5 ms、WAL 约 0.6 MiB。

**实验结论与适用范围**

- 有上限的来源（≤ 64 KiB）每条结果的提交延迟比 1 KiB 多不到 1 ms，WAL 与存储与结果大小同量级，本次负载下未观察到冷加载和删除成为主要瓶颈。
- 外置要改的契约面大：`ToolResult` 的形状与重放确定性（ADR-0004）、`Transcript` 与压缩如何取全文（目前是纯内存计算）、来源推导与注入判断读取的文字、`feed` 与三个 SDK 的事件消费、委托交还的工件数上限；换来的节省只在罕见的大结果上。
- 投影快照保存上下文压缩前的历史。Store 加载时，距上一份快照至少 200 条 Event 才适合更新快照；实测可压缩的结果在日志中经 TOAST 压到约六分之一，在快照中仍是原大小。写入含 20 条 1 MiB 结果的快照约耗时 0.1–0.24 s。

**重审条件**（任一出现）：

- 线上单条结果的 p95 超过 64 KiB，或设备、后台、委托结果出现 MiB 级的常态；
- `events` 的 WAL 中调用结果占主要部分，或快照重写成为 PG 写入的主要来源；
- 端侧（`feed`、SDK）因整条下发大结果出现延迟或内存问题。

### 终态执行快照

在 Apple Silicon 上用 `go test ./internal/kernel/session -run '^$' -bench BenchmarkTerminalProjection -benchtime=20x -benchmem` 测量。保留一个活跃执行，无对话历史，每个 DONE 提交 8 KiB 正文。恢复包含 protobuf 解码和投影重建，提交分配只计内存投影克隆及单次 Apply。下表为投影版本 46 → 47 的同机样本，耗时受并行负载影响。

| 已完成数 | 快照字节 | 提交分配字节/次 | 恢复微秒/次 |
|---:|---:|---:|---:|
| 1 | 8,299 → 103 | 9,767 → 1,575 | 3.88 → 2.92 |
| 100 | 823,763 → 4,163 | 13,055 → 4,863 | 394 → 20.7 |
| 1,000 | 8,237,063 → 41,063 | 64,168 → 55,966 | 2,710 → 393 |

已结清的 DONE 和 FAIL 保留索引，本负载每项约 41 字节。尚待派发、未知或有冲突的效果仍保留恢复正文。审计使用原始提案接受事件。
