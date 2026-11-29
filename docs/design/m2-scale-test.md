# M2 扩容压测与可观测性

> 状态：首轮完成（2026-10-09）· **边界同步（2026-11-29，见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)）** · 依赖：[章程](../charter.md) §8 成功标准
>
> **边界同步（2026-11-29，ADR-0073）**：§6/§9 的投影快照在目标架构下须与“精确恢复快照（小体量无损）”和“有损摘要检查点（L1/L2）”严格区分；§10 单次调用随演进并入 L0 统一模型流网关。

## 1. 要回答的问题

章程 §8 的两条成功标准还没有被测量过：

1. **线性扩容**：Worker 数量翻倍，吞吐近似翻倍，无单点瓶颈。
2. **故障透明**：随机杀掉任意 Worker 或网关实例，进行中的 Run 自动恢复，用户仅感知到短暂延迟。

另外要弄清楚已知的风险点在负载下是否成立：

- 每次认领都读取全部日志（`Store.Load`，[长任务设计](./m2-long-runs.md) §7）；
- 空闲 Worker 每 100ms 轮询一次队列；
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

- **数据库连接总数**：进程数 × 连接池大小不能超过 PostgreSQL 的 `max_connections`（默认 100）。规模扩大后在 PostgreSQL 前加连接池代理（PgBouncer 事务模式），`LISTEN` 与迁移锁使用直连 DSN（`-pg-listen-dsn`），见[部署](./deployment.md) §4 与 §6。
- **增量总线与末尾提示**：SSE 经 `live.Follower` 直接跟踪执行进程；Worker 在通知值显示无新事件时跳过 `Sync`（`eventlog.HeadHinter`）。
- **投影快照**：`session.Snapshots` 每 200 个事件保存一次带投影版本号的快照，加载时只回放快照之后的事件。
- **沙箱控制器轮询门控**：已接入 `workqueue.IdleGate`。
- **绝对容量**：生产规模的绝对容量须在目标部署环境（独立 PostgreSQL、真实网络）重新测量。

## 7. 每个 Run 的数据库语句（2026-10-11）

[延展性评审](../review/2026-10-11-scalability-review.md) §4.3 的目标是每个 Run 的查询降到 20 次以内。测法：`P=1 W=16 S=32 DURATION=20s QUOTA=1 scripts/bench.sh`，统计压测期间 `pg_stat_statements` 中全部语句的次数（含 begin、commit），除以完成的 Run 数（脚本输出 `per_run`）。每个 Run 包含 3 次模型调用、2 次工具调用，客户端持有一条 SSE。

| 改动 | 每个 Run 的语句 |
|---|---|
| 改动前 | 83.0 |
| 追加合并为一条语句（检查末尾、插入、通知；原来是事务中的五条语句） | 45.7 |
| 入口不再为校验归属先读一遍 Session（`service.WithAccess`）；配额读缓存的已用金额（`usage.SpentCache`，5 秒，本进程的花费立即计入）；同一分钟内的输入不再更新 Session 索引（`lifecycle.TouchEvery`） | 34.1 |

另外两项不在这个压测的路径上：每个 EndUser 的 Node 列表缓存 10 秒（`Catalog.NodeCacheTTL`）；事件流等删除通知结束，不再每 15 秒查一次删除记录（`lifecycle.Watcher`）。

剩下的 34 次中，大部分是每个 Run 固有的：

| 语句 | 次数 | 说明 |
|---|---|---|
| 追加事件 | 9 | 每次提交一条 |
| 事件流读日志 | 9 | 每条 SSE 在每次提交后读一次新事件 |
| 加载 Session（快照 + 日志） | 4 | Submit 与 Worker 认领各一次 |
| 记录用量、复查删除记录 | 3 + 3 | 每次模型调用各一次；复查是"先写、后查"（ADR-0015），不能缓存否定结果 |
| 工作队列 | 4 | 写日志前后各入队一次、认领、释放（入队现已与写日志合并为一条语句，`Store.CommitAndWake`，预计降为 2） |
| Submit 的删除记录检查 | 1 | |

再往下降需要改结构：事件流在每次提交后读日志，订阅者越多读得越多。要省掉这部分，提交的进程须把事件直接推给订阅者，只在出现缺口时才回读日志，这正是 ADR-0013 中"引入消息总线"那一步。加载时的快照与日志也可以合并成一条语句：两张表同属 Session 键，ADR-0028 允许这样做。

## 8. 空闲负载：通知与共享事件流（2026-10-11）

[延展性评审](../review/2026-10-11-scalability-review.md) §8.1 指出，原来每个等待者每 2 秒兜底查询一次日志末尾，空闲订阅的开销与订阅数成正比（百万空闲订阅约 50 万 qps）；每条事件流在每次提交后各自读一次日志，订阅者越多读得越多。

**等待者不再各自轮询**（`pg.Notifier`）。兜底查询原本是为通知丢失准备的，而通知只在三种情形下丢失，现在各有对策：

| 情形 | 对策 |
|---|---|
| 频道的 `LISTEN` 尚未生效 | 等待者等 `LISTEN` 生效（至多 5 秒）再做第一次检查；生效时唤醒该频道的订阅者重查 |
| 连接断开或半开 | 心跳：LISTEN 连接每 10 秒 `NOTIFY` 自己监听的私有频道，10 秒内没回来即重建连接。重建后缓存作废，连接的代（`Generation`）加一，全部键按每秒 2000 个分批重查，而不是同时查询 |
| 其余无法预见的情形 | 校准：按轮转顺序唤醒订阅者重查，每个键至多每 5 分钟一次、每个进程每秒至多 50 个键；键很多时间隔随之拉长 |

空闲时每个进程的兜底查询因此有上限（每秒 50 次），与订阅数无关。PostgreSQL 的相关事实：同一事务、同频道、同负载的通知只合并为一条（负载带末尾 seq，不受影响）；通知队列满时提交失败，而不是提交成功后丢通知；监听方的长事务会延迟交付。

**共享事件流**（`feed.Hub`）。同一进程中同一 Session 的全部本地订阅（SSE、Connection 订阅、Call）共用一个读者：它等日志前进、读一次新事件，再成批分发。订阅者只在开始时（补齐此前的事件）、批次不连续与跟不上（缓冲满，`lagged`）时自己读日志。稳态下订阅数增加不增加日志的等待与读取。提交事务里的 `NOTIFY` 末尾对账保留：发布失败的末条事件由读者等到的末尾 seq 补上。

尚未做的（评审 §8.3）：Session 按通知分片固定到少数归属网关进程、每个进程只监听自己分片的频道；小事件内联在 `NOTIFY` 负载中。在此之前每个网关进程监听它有订阅的全部分片，通知投递次数随进程数增长。

## 9. 有界投影（2026-10-11）

[延展性评审](../review/2026-10-11-scalability-review.md) §8.1：投影保留全部 Run 的调用明细与全部调用 ID，每次提交的校验（`State.Check` 克隆投影）与每个快照都随 Session 的历史线性增长。按 §8.3 的裁决，先把历史访问改为读日志，再裁剪投影，裁剪不依赖上下文压缩：

- **Run**：投影只保留最近的 Run（`session.KeepRuns = 2`，新 Run 请求时留下最近 2 个旧 Run，连同新 Run 至多 3 个），更早的只剩摘要（`State.Past`：ID、状态、Attempt、回合数、请求时间）。摘要在副本间共享，克隆不复制。
- **调用 ID**：唯一性仍对全部历史检查（随机 ID 不是去重的证明），但分两层存放：旧层不再修改、在副本间共享，新层至多 256 个，克隆只复制新层。
- **历史访问改读日志**：对已移出投影的 Run 中调用的重复审批或回答，经 `Store.HistoryCall` 分页扫描日志，照旧返回 conflict；Janitor 请求设备清除本地记录时扫描日志中的 `ToolCallStarted`。这些路径罕见或在后台。中断已移出投影的 Run 照旧是无操作，Session 的 Run 列表（`GET /v1/sessions/{id}`）由摘要与保留的 Run 组成，与原来一致。
- **等价性**：裁剪是 `Apply` 的一部分，全量重放与"快照 + 尾部"给出同一投影（模拟测试每步检查）；外部行为由服务的单元测试与模拟测试覆盖（`PastRuns` 计入覆盖统计；不变量：保留的 Run 至多 `KeepRuns+1` 个，摘要与 Run 合起来覆盖日志中的每个 Run）。
- **验收**：历史扩大十倍时每次提交校验分配的字节数不随之增长（`TestCheckCostIndependentOfHistory`）。加载时解码快照仍与 Run 摘要和调用 ID 的数量成正比，但它们只是 ID，不再含调用参数。


## 10. 开放式问答与单次调用混合压测（Q81）

```bash
# 已有服务：默认闭环，每个 Session 完成后再提交下一次。
./bin/yanshi bench -sessions 50 -duration 60s -out closed.json
# 固定计划，每秒 16 次问答，同时以 64 个循环客户端持续施压单次调用。
./bin/yanshi bench -rate 16 -warmup 20s -duration 60s \
  -oneshot bench-brief -oneshot-concurrency 64 -run-timeout 30s -out mixed.json
# 同机三配置比较；先在运行机器构建二进制。
make build
YANSHI_BENCH_TTFT=1 scripts/bench-ttft.sh
```

`-rate=0` 是闭环默认；`-rate>0` 按 `start + i/rate` 的固定计划发起，不等前一条完成。开放式每次到达预建一个独立 Session 并等 SSE 订阅就绪，避免 Session 自身的串行执行或新建/握手耗时污染准入测量；`-sessions` 此时不决定到达量。预建数量为 `ceil(rate × (warmup + duration))`，最多 10 万，内存及文件描述符随计划长度增长，长时间大流量应分批实验。预建失败也为对应到达记入 `setup_*` 失败，不能静默删样本。程序退出后数据仍在服务端，脚本通过重启内存后端隔离每组。

`-warmup` 默认 0，使用相同负载预热，按计划提交时刻排除预热问答；循环单次调用按实际发起时刻排除。采样结束停止新到达，已计划问答仍发起并全部等到完成或超时；`-run-timeout` 覆盖提交 HTTP 请求及等终态。开放式若客户端落后，追赶原计划并记录 `ArrivalLagMs`，不重新从“现在”排下一条。三组脚本要求到达延误 p99 ≤ 20ms，否则视为实验无效。

首字为 SSE 的第一个非空 `text`（包括重连后首次观察到的正文快照），`reasoning`、空正文与结束标记不计；从实际提交前开始计时，到观察到正文为止。stdout 与 `-out` 是同一 JSON：

- `TTFTMs`、`LatencyMs`：成功问答首字与终态端到端 p50/p95/p99，保留 p90/max 兼容既有脚本；只含成功样本，须结合成功率判断。
- `Runs`：completed/failed/interrupted/timeout/429/503 及 setup_* 分类；`SuccessRate` 的分母包括全部采样到达。`TTFTSamples` 与 `MissingTTFT` 显式报告成功问答中收到或缺失正文增量的数量。
- `Oneshots`：独立的 Outcomes、Requests、SuccessPerSecond、RequestsPerSecond 与 Rejected429Ratio；429 比例的分母为全部单次调用请求，不混入问答。`-oneshot-concurrency` 是客户端循环数，与 serve 同名参数的服务端合计上限不同。失败后至少等 10ms，避免立即拒绝导致客户端忙循环。
- `Seconds` 为采样窗口，吞吐按该窗口提交并最终成功的数量除以窗口秒数（含窗口结束后的收尾结果）；Timeline 按实际完成时刻，含收尾秒。`Errors`/`ErrorSamples` 是流连接故障诊断，只含类别；不把断线重复计算成问答失败。
- `Parameters` 记录客户端参数，不保存私钥、令牌或请求内容。服务端参数由调用方另存。

假模型新增 `ttft`：`bench/latency=1s,ttft=50ms,turns=0`，首个正文在 50ms，总调用约 1s；没有 `ttft` 时保持 `latency/8`。须满足 `0 ≤ ttft ≤ latency`。它与真实模型一样经过 Guard；三配置脚本和验收口径见 [M7 §13](./m7-kernel-primitives.md#单次调用子限额下的首字延迟q81)。结论只覆盖并发瓶颈、RPS 不受限的负载。
