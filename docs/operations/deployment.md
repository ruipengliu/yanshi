# 部署、扩容与故障切换

配置入口见[模型与工具](../guides/configuration.md)、[身份与请求重试](../guides/api.md)、[三方出站](../guides/a2a.md)。按目标环境验证部署清单，演练记录仅代表对应负载和拓扑。

## 1. 原则

- **进程边界沿扩缩容维度、权限与故障域划分；包边界沿领域划分。** 同一个镜像、同一套包，按角色裁剪后以不同的 Deployment 运行。不按领域拆服务（Session、Memory、用量……）。
- **单进程形态长期保留**（ADR-0001、章程原则 9）：开发、模拟测试与小规模私有化部署都运行全部角色；生产形态只是把角色分到不同进程，执行语义不变，`internal/sim` 仍然覆盖它。
- **单元（cell）共用一套存储。** 入口按业务线路由，Session 只属于一个单元。自家业务线通过令牌、配额、审核、保留策略和定义白名单隔离。MCP Server 按业务线和名称寻址。互不信任的业务方须分开部署（ADR-0060、0073）。
- **身份共享须显式声明。** 按 Session 和 EndUser 对 PostgreSQL 分片。EndUser 键不含业务线，便于同一用户的 Memory 和 Grant 同库访问（ADR-0028、0051）。跨业务线 Grant 只在声明了相同非空 `identity_domain` 的两条已登记业务线之间创建与生效，未声明时默认独占（[ADR-0064](../adr/0064-identity-domains-for-cross-line-grants.md)）。
  - **默认所有业务线在同一个单元。** 只有不与其他业务线共享基础设施或需要独立部署边界的业务线（例如私有化客户的独立部署）才单独成为一个单元；需要共享 Memory 的业务线既须同处一个单元，又须声明相同的非空身份域。
  - **按业务线拆单元可以作为扩容手段**，代价是分属不同单元的业务线之间不能共享 Memory / Grant：内核没有跨单元的召回与授权路径。需要共享 Memory 的业务线被迫拆开时，重审 ADR-0028、ADR-0051。
  - **定义名称**：AgentDef 与 Oneshot 的名称在一个内核中唯一（定义文件不写业务线），两条业务线各自的私有定义以名称前缀区分；MCP Server 名称只需在业务线内唯一（ADR-0060）。

## 2. 单元内的拓扑

```
Internet ──▶ Ingress（WebSocket、SSE 长超时；握手限速在网关内）
                 │
          ┌──────┴──────┐
          │  gateway    │  HTTP API · Connection（WebSocket）· SSE · Call 中转
          │  N 个 Pod   │  peer 服务：向其他进程提供本进程的实时增量（ADR-0013）
          └──────┬──────┘
                 │ 读写 PostgreSQL · 拉取 peer 增量
   ┌─────────────┼───────────────┬────────────────┐
   │             │               │                │
worker        worker-bg     sandbox-ctl        janitor
交互池        后台池         沙箱控制器          1～2 个
(Interactive) (Background)  独占节点池          租约互斥
                            持有容器/K8s API 权限
   │             │               │
   └─────────────┴───────┬───────┘
                         ▼
   PostgreSQL：主 + 同步备（Patroni 或等价方案）× 分片数
   PgBouncer 事务池（SQL）· 直连（LISTEN、迁移的 advisory lock）
   S3 兼容对象存储（工件；工作区归档）
   外联按配置显式列出，可关闭或替换（ADR-0001）
   migrate Job：滚动发布前执行 `yanshi migrate`；serve 以 -migrate=false 启动
   Prometheus：抓取各 Pod peer-addr 上的 /metrics
```

记忆内部读取审计依赖迁移 0051。迁移先在各分片运行，再滚动更新 Worker。排序候选和工具读取写入 `memory_internal_access`。
旧版和新版网关都从 `memory_access` 查询最终召回，可在滚动更新期间并存。

## 3. 角色

| 角色 | 承担 | 扩缩信号 | 部署要点 |
|---|---|---|---|
| gateway | HTTP API、Connection、SSE、Call 中转、peer 服务 | 连接数、握手速率、Call 并发 | headless Service 使 `-peer-advertise` 得到稳定的 Pod IP；PodDisruptionBudget 限制同时下线数；终止宽限期 > `-drain-timeout` |
| worker（交互池，`-worker-pool=interactive`） | 只认领 Interactive 工作（ADR-0029） | 交互队列的等待时长 | 实例小而多，保证首字延迟；长任务在两步之间移交给后台池 |
| worker（后台池，`-worker-pool=any`） | 认领任意工作，承接长任务 | 后台队列深度、模型并发余量 | Worker 数可以很大（goroutine 便宜），实际受 `-model-concurrency` 与提供商账号上限约束；`-drain-timeout` 内完成当前步后以 handoff 移交 |
| sandbox | 沙箱控制器 | 沙箱队列深度 | 单独节点池 + gVisor 的 RuntimeClass（有 KVM 的部署可改用 Kata；ADR-0053）；只有这个角色（与 Janitor，后者销毁关闭 Session 的沙箱）持有沙箱命名空间内的 K8s API 权限，不挂载节点的 `docker.sock`（ADR-0008：受信控制器与不可信沙箱不同 Pod，网关与 Worker 不碰沙箱）。所有角色都带 `-sandbox=k8s`：没有它，Worker 不登记沙箱工具、Janitor 不销毁工作区；只有 sandbox 与 janitor 角色构造 Provider |
| janitor | 关闭、删除、保留策略、清理、远期停放迁移 | 固定 1～2 个 | 靠租约互斥；小规模部署可并入 worker-bg |
| adapter | 连接外部能力 | 请求量、超时与待对账数量 | 隔离 MCP 登记与执行凭据。三方出站按[接入指南](../guides/a2a.md)单独部署 |
| l1 | 用户态决策 | 决策耗时与并发 | 仅挂载所需业务配置，不分发内核签发私钥或高危执行凭据 |
| migrate | 应用迁移 | 一次性 Job | 发布流水线中先于滚动更新；含 `CREATE INDEX CONCURRENTLY` 的迁移以 `-- yanshi:no-transaction` 单独执行 |

单进程开发可省略 `-roles`。图中的 worker-bg 和 sandbox-ctl 分别指后台 worker 和 sandbox 进程，Call 中转归 gateway。`migrate` 是单独的命令，不能传给 `-roles`。

`serve -worker-business-lines a,b` 让本进程的全部 Worker 只认领业务线 `a` 和 `b` 的工作。列表以逗号分隔，默认空表示不限业务线。该参数与 `-worker-pool`、`-interactive-workers` 一起使用，交互 Worker 同时按业务线和优先级筛选。部署时每条业务线须至少有一个进程认领它的工作，并有能承接长任务的 Worker。

## 4. 基础设施

- **PostgreSQL。** 每个分片一个主库加同步备库；已确认的 Event 不能因故障切换丢失或 seq 倒退，所以同步复制是硬要求，旧主须被隔离（fencing）后才允许新主接受写入。连接分两类：SQL 经 PgBouncer 事务模式复用；`LISTEN` 与迁移锁必须直连（事务池不保留会话状态），因此 serve 需要两个 DSN（§6）。故障切换后 `pg.Notifier` 重连、清空缓存并唤醒全部等待者，日志末尾对账补上期间的事件。
  - **长事务约束（生产基线）。** 同库的长事务会推迟所有业务线的出站水位（ADR-0046，[出站接入](../guides/api.md)）。在线角色的数据库角色设 `statement_timeout = 5s`、`idle_in_transaction_session_timeout = 5s`（`ALTER ROLE … SET`），整个事务的时长由应用 context 限制；实例设 `max_prepared_transactions = 0`；迁移、备份与报表使用独立角色与各自的超时，只读分析与备份优先走备库。上线前用出站水位滞后与最老事务指标确认这些设置生效。
- **对象存储。** 任何 S3 兼容实现（ADR-0011）；私有化环境用 SeaweedFS、MinIO 或 Ceph RGW。
- **入口。** 支持 WebSocket 升级与小时级空闲连接；SSE 与 WebSocket 不经过会缓冲响应的中间层。握手限速与带抖动的 `Retry-After` 由网关自身处理。
- **可观测性。** 指标在 peer-addr 的 `/metrics`，只记录 ID（ADR-0015）。`yanshi_db_pool_*` 由一个进程级收集器汇总活动分片的 SQL 池，沿用单库的无标签指标，不含独立直连池；来源随存储关闭注销，详见 [容量压测](benchmarks.md)。各角色用 `serve -log-format json -trace` 向 stderr 输出 JSON 行。日志格式默认 `text`，追踪默认关闭。
  - 用同一日志采集器收集网关、Worker 和沙箱控制器的日志。以 `msg=span`、`run=<run_id>` 找到 Run 的日志和 `trace_id`，再按该 `trace_id` 查询跨角色记录。以 `session` 与同一时间段关联 `queue.claim`，以 `link_trace_id` 跳转委托的父或子 Run。
  - span 结束时记录 `name`、已知的 `trace_id`、`span_id`、可空的 `parent_span_id`、`start`（RFC3339Nano）、`duration_ms`、`outcome` 及该环节已有的 ID、计数与耗时。工具和跨角色环节包括 `tool.call`、`node.deliver`、`tool.result`、`sandbox.exec`、`sandbox.prepare`、`sandbox.run`、`loop.step`、`loop.model` 与 `live.stream`。见 [ADR-0065](../adr/0065-run-tracing-as-structured-span-logs.md)。
- **配置分发。** AgentDef、Oneshot、发布配置、业务线公钥、价格表、MCP 登记以挂载卷（ConfigMap/Secret）分发，所有进程使用同一套配置。`-agents` 与 `-oneshots` 各接受逗号分隔的目录，默认分别为 `agents` 与 `oneshots`。多目录部署须挂载所列目录。同一类定义的同名版本必须集中在同一目录，跨目录重名时启动报错。每个目录的 `releases.yaml` 只列本目录的定义。进程每 10 秒合并发布配置，任一目录的配置读取或校验失败时保留整组上一版配置。
- **建会话幂等密钥。** 网关（单进程模式即全部角色）从 Secret 注入 `YANSHI_SESSION_KEY_SECRET`（或 `-session-key-secret-file`，至少 32 字节），同一单元内的网关必须相同；`-auth jwt` 下网关缺少密钥即启动失败（SDK 每次创建都带键）；`-auth none` 时使用固定的开发密钥。不做例行轮换：轮换后跨越轮换的重试会再创建一个 Session（ADR-0059）。
- **外联。** 按 ADR-0001 逐项登记启用的外部服务，包括模型、内容审核、语音、推送以及 MCP、A2A 和外部循环使用的端点。出网策略默认拒绝，按实际配置放行。各项外联应可关闭或替换。

## 5. 角色隔离

独立部署时，按[启动入口](../../cmd/yanshi/serve.go)核对角色与网络配置。

- 分离 MCP 时将登记目录与凭据只挂到 adapter。用 `-adapter-addr` 指定内部监听地址，Worker 用 `-adapter-url` 或 `YANSHI_ADAPTER_URL` 连接。非回环监听须配置 `YANSHI_ADAPTER_TOKEN`。
- 独立 L1 用 `-l1-addr` 监听，非回环地址须配置 `YANSHI_L1_TOKEN`。用 `-kernel-url` 或 `YANSHI_KERNEL_URL` 指向内核模型端点。v2 步令牌签发侧通过 `-kernel-step-keys` 加载各业务线的 PKCS#8 密钥。
- 统一提交默认关闭。在标准循环分组中，按业务线设置 `-entry-a-unified-text 业务线=百分比` 可迁移无工具回复。`-entry-a-unified-read 业务线=百分比` 包含文本迁移，优先取桶，另纳入 `scope: run` 下全部显式列出、低风险且声明只读的本地工具。外部循环、混合写入、MCP 与设备保留原路。撤回参数只改变新会话，所有 Worker 须先部署支持固定版本的实现。工具检查点受 64 KiB 内联上限约束，单次模型回复须将工具请求与最终文本分开。
- 入口 A 的新会话流量按 `-entry-a-rollout 业务线=百分比` 分配。与 AgentDef 版本灰度分别核对。切换前后按 [ADR-0072](../adr/0072-kernel-only-repository.md) 留存验证证据。

## 6. 部署入口与验收

Kubernetes 基础清单启用 `serve -production`。单进程生产部署也应显式开启。启动前按[参数检查](../../cmd/yanshi/serve_config.go)核对 JWT、独立迁移的 PostgreSQL、S3、真实 HTTP 审核和沙箱隔离。非回环 peer 还须配置同一单元共享的 `YANSHI_PEER_TOKEN`。独立 L1 和纯 A2A 适配器无需内核存储配置。调试、故障注入和压测专用开关仅用于开发环境。

示例 overlay 的地址、密钥与业务线公钥需替换。基础清单的 S3 使用 HTTPS，审核地址由 `YANSHI_MODERATION_URL` 注入。配置检查无法证明外部服务可用。发布前应在预发布环境验证工件往返、审核允许与拒绝，并确认审核超时时请求被拒绝。

| 改动 | 说明 | 验收 |
|---|---|---|
| 角色开关 | `serve -roles gateway,worker,sandbox,janitor` 是角色子集示例。省略参数默认全部；没有 gateway 的进程不监听 `-addr`，存活与就绪检查在 `-peer-addr` 上；没有 worker 时 Worker 数为 0；没有 sandbox 时沙箱工具照常登记、调用由其他进程的控制器执行。存储由装配包 `internal/app` 构造，核心对象图由 `app.NewCore` 构造：serve、模拟测试、评测与 e2e 测试共用同一张图，serve 只决定每个角色起多少个 Worker、控制器与 Janitor | 任一角色组合都能启动；全部角色等价于原来的 serve；已验证"只有 gateway"与"只有 worker、janitor"的两个进程共用 PostgreSQL 完成 Run |
| 两个 DSN | `-pg-dsn` 可经 PgBouncer 事务池；`-pg-listen-dsn`（`YANSHI_PG_LISTEN_DSN`）直连，用于 `LISTEN` 与迁移锁（`pg.OpenDirect`，小连接池）；为空时共用 `-pg-dsn` | 经事务池的部署中通知正常送达；故障切换后 LISTEN 在约定 RTO 内恢复（心跳 10 秒、超时 10 秒后重建，见 [容量压测](benchmarks.md)） |
| 就绪探针 | `/healthz` 报告进程存活；`/readyz` 按存储模式与进程角色检查数据库、通知连接及迁移，规则见 §8 | 滚动发布时流量发往就绪副本 |
| 部署清单 | Kustomize：`deploy/k8s/base`（网关、Worker、沙箱控制器、Janitor、migrate Job、网关的 Service 与 PDB、网络策略、各角色共用的探针与配置挂载），`deploy/k8s/overlays/example`（以仓库中的开发配置生成 ConfigMap，密钥为占位值）；沙箱另有集群级的 `deploy/k8s/cluster`（RuntimeClass）与每单元的 `deploy/k8s/sandbox`（沙箱命名空间、deny-all、控制器的 Role），单独应用（单元 overlay 的 namespace 会覆盖其中的命名空间）；镜像 `deploy/Dockerfile`。交互池与后台池是两个 Deployment（`-worker-pool interactive` 与 `any`） | 清单可审查（`kubectl kustomize --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/example`）；在目标环境验证无外网部署，独立 adapter 或 L1 需另配工作负载 |

### 6.1 监控与告警验收

1. 在仓库根目录用 `make check-observability` 校验真实指标、查询和故障样例。需 jq 和 Docker，离线可设 `PROMTOOL` 指向本机 promtool 3.5.0 的绝对路径。
2. 本机以 `serve -peer-addr 127.0.0.1:7070` 固定内部端口，用 [Prometheus 配置](../../deploy/observability/prometheus.yaml) 采集。生产把[告警规则](../../deploy/observability/rules.yaml)加入规则目录，每个副本单独抓取内部 `peer` 端口的 `/metrics`，设置 `job="yanshi"`、稳定的单元名 `cell` 和角色 `role`（对应 Pod 的 `app.kubernetes.io/component`）。不要经负载均衡抓取或向公网开放该端口。
3. 在 Grafana 导入[运行时看板](../../deploy/observability/dashboard.json)，选择数据源及单元。对照编排系统核实所有角色的健康副本数，在预发布向已有会话提交一次输入，确认状态码和用时有样本。将 `critical` 接入值班渠道、`warning` 接入工单，演练停采和恢复并确认通知送达。

输入受理可用性的建议起点是滚动 30 天 99.9%，按单元用 `POST /v1/sessions/{id}/inputs` 的 2xx 除以 2xx 与 5xx 之和。429 及其他 4xx 单列，503 计作失败。此口径不覆盖到达网关之前的失败或 Run 最终效果，须另配外部探测。无请求不出可用率，采集不足 30 天时仅展示已有样本；核算前检查留存与采集中断。阈值需按目标环境的流量和服务承诺校准。

| 信号 | 首先排查 |
|---|---|
| 5 分钟和 1 小时错误率同时超过 1.44% 或 0.6% | 对照状态码、发布、分片就绪与连接池。快速告警要求 5 分钟估算至少 100 次请求且持续 2 分钟，慢速要求每小时至少 20 次且持续 30 分钟。低流量单元用外部探测补足 |
| 交互排队、对账积压、结果未知 | 核对业务线与 Worker 覆盖、模型准入和下游回执。共享账本多副本取最大值。未知结果先查接收方证据，禁止盲目重投 |
| 仍使用模拟审核、采集标签或目标缺失 | 暂停放量，核对审核配置、服务发现及网络策略。规则可发现最近一小时内消失的角色，长期缺失及从未启动的角色须对照期望副本数 |

## 7. 容量与扩缩

- 扩缩信号：模型准入等待（`yanshi_model_admission_wait_seconds`）、连接数（`yanshi_nodes_connected`、`yanshi_live_peer_streams`）、握手拒绝（`yanshi_handshakes_rejected_total`）、认领结果（`yanshi_queue_claims_total`）。队列等待与积压：`yanshi_queue_wait_seconds{queue, priority}`（认领时观察，工作变为可认领到被认领的时长），`yanshi_queue_ready{queue, business_line, priority}` 与 `yanshi_queue_oldest_wait_seconds`（Janitor 所在进程每 15 秒统计）。它们也是 Submit 准入阈值的依据（`-admission-max-wait`）。
- 单元容量上限由 PostgreSQL 分片数与通知投递次数决定。生产单元上线即分 8 片（每片 128 槽、一个独立 PostgreSQL 实例，初期可多片共用主机）；扩容是把整片搬到新主机，即为该片在新主机建同步备库后按 §10 的步骤提升，槽位表不变，只冻结该片（[ADR-0051](../adr/0051-shard-slots-and-id-location.md) §5.4）。8 片都已独占实例仍不够时，才需要按槽位搬行的迁槽工具；容量矩阵与准入阈值按[容量压测](benchmarks.md)在目标环境实测后填入部署清单。
- 模型账号的并发与 RPS 在进程间静态分摊。`-model-concurrency`、`-model-rps` 按账号上限除以持有该提供商的进程数配置，可用 `-model-limit` 按提供商覆盖，也可以在 `-providers` 文件中为自定义提供商配置进程限额（[模型调用](../guides/configuration.md)）。弹性扩容时须随副本数联动。

Janitor 的 Sweep 同时把 Horizon 内的远期停放移回工作队列（[定时约束](../guides/api.md)）。默认 Horizon 一小时、Sweep 每分钟；每批 1000 项，每批重新取当前时间，直到不足一批或时间预算用尽。一次 Sweep 的全部队列迁移共用 `Janitor.PromoteBudget`，默认 SweepEvery 的一半（30 秒），可通过字段设置；在批次边界检查预算，允许已开始的一批完成。Horizon 须覆盖多轮扫描与重试。Janitor 停摆超过 Horizon，或积压长期超过预算内的迁移能力，会导致定时晚到；恢复后继续迁移，不会提前执行。

## 8. 数据库分片与定位

[ADR-0051](../adr/0051-shard-slots-and-id-location.md) 固定 1024 槽：SHA-256 的前八字节按大端解释后 `% 1024`，再由部署静态表映射到稳定分片号；不能 `% 当前库数`。Session 数据读 Session ID 的自身槽位，ByEndUser 的 Session 索引读其第二个槽位；工件与调用随 Session，Memory、Grant、用量、Tier 等随 EndUser。槽位只决定查哪个库，授权仍核对真实归属。

`internal/app.Sharded` 在装配层把每库一整套 `Stores` 组合起来；每库由 `PostgresShard` 构造自己的 Log、三类 Queue、Waking、Snapshots、Outbox 与其他存储。在线方法以参数中的真实键经 `Locator` 选唯一分片，不逐库探测。PG 工件与索引的 `Select` 只断言目标就是本库，不再另选连接。内存分片沿用同一包装，serve、sim、eval、e2e 仍经 `app.Stores` / `app.NewCore` 装配。

所有 ID 都带版本与槽位；无版本或损坏的 ID 报错，不回退任何库，也不兼容旧格式 ID（[ADR-0051](../adr/0051-shard-slots-and-id-location.md) §5）。任何单元都可以把槽位分到多个库，迁槽按 ADR-0051 §5.4 停写进行。

### 配置与迁移

不传 `-shards` 且未设置 `YANSHI_SHARDS` 时使用单库入口：`-pg-dsn`、可选的 `-pg-listen-dsn`，全部槽位到库 0。内存开发入口同样是单库。

多库使用受控 JSON 文件；`serve -storage postgres -shards <file>` 与 `yanshi migrate -shards <file>` 读取同一文件，也可用 `YANSHI_SHARDS` 指定文件路径。SQL 和直连 DSN 都必须显式填写，不从数组位置推断分片号：

```json
{
  "version": "cell-v1",
  "table": {
    "shards": [0, 1],
    "ranges": [
      {"first": 0, "last": 511, "shard": 0},
      {"first": 512, "last": 1023, "shard": 1}
    ]
  },
  "databases": [
    {"id": 0, "sql_dsn": "postgres://sql-proxy/kernel0", "direct_dsn": "postgres://pg0/kernel0"},
    {"id": 1, "sql_dsn": "postgres://sql-proxy/kernel1", "direct_dsn": "postgres://pg1/kernel1"}
  ]
}
```

文件包含凭据时按 Secret 管理；DSN 不写日志。解析拒绝未知字段、重复字段、缺失版本、重复或缺失分片、遗漏 DSN。迁移 0041 建立固定 `public.shard_identity`（Global，每库各一行），含随机 `instance_id` 与配置中的 `shard_id`。分片迁移先应用 schema，再用 INSERT ON CONFLICT 初始化空身份，随后只读核对，绝不改绑已有分片号。固定 public 防止两个 schema 把同一个 database 伪装成两个分片。SQL/直连必须读取同一身份和业务 schema；实例 ID 不得跨片重复，DSN 互换或重复都拒绝。运行角色只需 SELECT 身份表。主备复制保留该行，切换协议与旧主隔离见 §10。

生产先运行 `yanshi migrate -shards <file>`，再让各角色以 `-migrate=false` 启动；开发可用 `-migrate=true` 逐库迁移。每库使用自己的 SQL 池、直连池与 Notifier；迁移锁只走直连，启动检查可达 SQL 入口的迁移与身份，并启动每库独立重连的 Notifier。`-migrate=false` 时暂时不可达的库保留池、等待恢复，不阻止健康片冷启动；可达库身份/迁移错误仍阻止启动。恢复目标必须再次通过身份、schema 与迁移校验。所有角色使用相同配置，全部角色合在一个进程仍可运行。`notify-shards` 只控制每库内部的通知频道数，与数据库分片数无关。

`/readyz` 的 `X-Yanshi-Routing` 返回 `Locator.Identity()` 的摘要（不含 DSN）；发布时核对所有角色实例的摘要相同，不能只比版本标签。就绪探针返回每片 `sql`、`migrations`、`migration_version`、`listen`、`identity`，即使失联也保留该片。探测并发 4、每片 1 秒、整轮 4 秒，结果缓存至多 1 秒。

| 角色 | 就绪规则 | 理由 |
|---|---|---|
| gateway | 至少一片 SQL、迁移、身份与 LISTEN 正常 | 可以承接健康目标的请求及订阅；不要求控制库 0 正常 |
| worker / worker-bg | 至少一片 SQL、迁移与身份正常 | 认领轮转避开坏片，通知断开由轮询兜底 |
| sandbox | 同 worker | 健康 Session 的沙箱工作可独立执行 |
| janitor | 同 worker | 独立清理不能因另一片失联停摆 |
| 组合角色 | 含 gateway 时采用 gateway 规则，否则采用 worker 规则 | 每个已启用角色至少能处理一片工作 |
| migrate | 全部登记库完成迁移与身份核验才成功 | 发布不能把缺片报告为完成 |

目标依赖仍逐项检查：Session 日志片、EndUser 索引/屏障片、用量片分别路由，碰到不可用依赖返回固定 503 与 `Retry-After: 1`，不返回 SQL/DSN。库 0 只限制删除请求等实际依赖其控制数据的操作；无关健康 Session 继续。每个短存储操作默认 1 秒；订阅 Wait 的生命周期仍由调用者取消。汇总最多 4 秒，健康 Run 触及业务线配额时只能使用有效完整缓存或成功的完整汇总。

### 队列、离线操作与验证边界

三类队列公平轮转，各库一次 Claim 尝试默认最多一秒；空库或失败库之后继续尝试，全部为空才返回空队列。租约携带来源分片，Renew / Park / Release 回到原库并复核 Session 定位与来源一致。各库的入队通知合并给等待方，转发随进程上下文取消。Waking 在选定分片内原子写日志、队列与信封；`pg.WithTx` 遇到另一 pool 的路由或 `pg.Exec` 报错，不能静默跨库独立提交。

Offline 统一经 `app.fanout`：并发默认 4、每片 1 秒、每轮 4 秒，起点轮转。路径登记见 [`pg.Tables`](../../internal/pg/shards.go)，结果完整性的要求见 [ADR-0051](../adr/0051-shard-slots-and-id-location.md) §6：清理与保留候选允许健康片继续；List、Stats、Report、CountRequest、跨库 Inbox/Memory 清理必须全片成功。候选扫描保存每路径/每片的环扫位置，失败不推进，重启重扫；删除、队列提升和出站地板本身是持久进度。单批至多每片 limit，不丢弃已推进位置对应的行。多片 Janitor 累计错误后继续独立阶段与其他候选；某一删除步骤或注销屏障仍须所有依赖完成后才确认。

业务线 Spent 缓存完整部分和，键含 `Identity()` 的版本和摘要、统计窗口及业务线，值含全部分片、截至时间和到期时间。默认有效期 15 秒，从扫描开始计算，最多 1024 项；只有全片成功才发布。有效完整缓存可跨短暂失联使用，到期且缺片返回不可用，不补零。EndUser 直接读取其所属片。Report 不用配额缓存。静态映射重新装配会丢弃旧缓存。软配额的超出窗口包含缓存期内新增费用；它不是额度预留。

未指定 EndUser 的列表仍以 `(last_input_at,session_id)` 稳定归并，外部游标是各片共同的安全边界；不完整时不返回列表。删除进度先从库 0 读请求并授权，再有界统计所有片，缺片返回 503，不返回 done。

`GET /v1/outbox?shard=N` 读指定片，游标同时绑定分片和 epoch；跨片使用返回 403。`/v1/outbox/shards` 返回配置中全部分片及 `version`/`identity`，每项含状态、安全起点 H 和该片槽位列表，失联项保留且没有 H。每片独立订阅和周期复查。

消费者使用 `/v1/outbox/shards` 枚举配置分片，并按分片独立读取、退避与恢复。见 [游标过期恢复](../guides/api.md)。

`TestShardedConsistency` 在内存与两个真实 database 上跑适用存储套件（已有夹具全部留库 0，跨片键另测）；`TestShardedRouting`、队列/故障/事务与启动配置测试覆盖两库边界。`pgtest.Database` 创建随机、可清理 database，测试角色需要 CREATEDB；既有 Docker PostgreSQL 测试角色满足该前提，schema 只用于每库内部的用例隔离。

分片差分：模拟队列只读各库头部候选，按优先级、全局逻辑入队/归还顺序选择，并涵盖 Waking 内部入队。生产仍公平轮转。`CompareShards` 仅在分片差分种子启用：保留全部 Session 日志、状态指纹，出站列表按 Session/seq/信封 ID 规范化，忽略跨库不存在的全局插入顺序；它直接核对各库全部信封，不测试流游标。普通单库种子不启用该选项。差分包括单库内存/双库内存/双库 PG 三方比较，逐库删除不变量，以及 Session 分布、跨片父子与同用户跨片 Session 计数；短 Horizon 另外要求远期停放和提升覆盖。

`make check` 和 `make sim` 的双库差分种子数分别见 [模拟测试默认值](../../internal/sim/shards_test.go)和 [Makefile](../../Makefile)。

`TestShardOutageHealthySessionContinues` 覆盖分片不可用时的健康 Session；`make failover` 另外验证实际的 TCP 断连、同步备库提升及恢复。角色探针与冷启动由装配测试覆盖。

### 到期表的首次升级与回滚

引入远期停放表 `work_dues` 时须停写切换。不能混跑不识别该表的旧版本与新写入者。回滚到这样的版本之前，须先停止流量与全部队列写入者，用新版本的一次性维护进程反复调用 `Queue.Promote`（before 设为覆盖全部 due_at 的远未来）把到期表移回 work_items，确认 `SELECT count(*) FROM work_dues` 为零后再启动旧版本；不能用 Enqueue 代替（会丢失 ord 与 parked_until、提前唤醒），不回退 schema。

## 9. 单次调用部署参数

单次调用在 gateway HTTP 处理路径中同步执行，经 Core 共享模型、内容安全、配额、计量与删除屏障；不新增进程角色。各进程的声明与发布配置应一致。

| serve 参数 | 默认 | 语义 |
|---|---|---|
| -oneshots | oneshots | 声明目录，多个目录以逗号分隔。未加载任何声明时单次调用返回 404，并跳过单次调用限额校验 |
| -oneshot-concurrency | 8 | 本进程全部单次调用的并发上限，必须为正；model-concurrency 大于 0 时必须严格小于它 |
| -oneshot-wait | 2s | 每一层并发名额独立的等待上限，0 为只尝试立即获取，负值拒绝 |
| -oneshot-deadline | 60s | 从声明校验之前开始的总时限，含审核、排队与一次 Schema 修复；必须为正 |

业务线 YAML 可写 `oneshots: {max_concurrency: 4}`；0 表示只受合计及声明上限限制。三层都是进程内上限，分角色或多副本部署必须按提供商账号容量静态分摊，扩缩容时联动配置。只部署 gateway 也会调用模型，因此应计入持有提供商的进程数。声明模型在配置了业务线配额或引用自定义提供商时必须有价格；发布选择每 10 秒热加载，声明、并发及业务线设置修改需重启。

## 9a. v1 外部循环兼容与密钥轮换

以下共享密钥说明只适用于已登记的旧端点。v2 步令牌与审批凭证按用途和隔离域使用独立的 Ed25519 密钥环。轮换先发布验签公钥，再切换签发，最后等旧凭证过期后撤下旧公钥。见 ADR-0014、0063、0078。

外部循环经内核模型端点调用模型时，步令牌由 worker 签发、由 gateway 验证（`POST /v1/loop/chat/completions`，不经业务线令牌的中间件），不新增进程角色。

- **两个角色读同一份登记。** worker 与 gateway 都须挂载同一个 `-loops` 目录（`loops/*.yaml`）并注入登记所引用的 URL、请求头与 `token_keys` 环境变量；只有一边有密钥时，令牌要么不签发、要么验不过（401）。密钥放在密钥存储中（K8s Secret），登记里只能写 `${VAR}`（明文的 `secret` 拒绝加载）；每把密钥至少 32 个随机字节的编码（如 `openssl rand -base64 32`）。
- **轮换分两次发布。** 两个角色各读自己的登记、只在启动时读：先在所有进程加上新钥（排在后面），全部滚动完成后再发布一次把它置首；等旧令牌过期（一步的时限，默认 60 秒）后删旧钥。一次发布里"加新钥并置首"会让先升级的 worker 签发尚未升级的 gateway 不认识的令牌。
- **并发。** `-loop-model-concurrency`（默认 8）是本进程经端点调用的合计并发上限，`-model-concurrency` 大于 0 时必须严格小于它；同一步（同一张令牌）至多 2 个并发调用；排队超过 2 秒返回 503 `busy`。与单次调用一样是进程内上限，多副本部署按提供商账号容量静态分摊（端点的调用与 Run 的交互调用同类准入，上限给内置循环留出名额）。
- **网络。** 端点只给业务线登记的外部服务用：入口上只对业务线的网络开放 `/v1/loop/`，不经公网入口。
- **告警。** 这个路由的 401 突增（密钥不一致或有人试探）与 503 `busy`（并发上限过低或被单个外部服务占满），见 `yanshi_http_requests_total` 的 `route` 与 `code` 标签。

## 10. 隔离同步主备切换与容量

### 10.1 环境、持久性与代理

`deploy/failover/compose.yaml` 固定项目名 `yanshi-failover`。主库、流复制备库使用相同 `pgvector/pgvector:pg16` 镜像，独立健康 PG 实例承载另一内核分片。三者仅发布到 本机回环端口 55430、55431、55432，卷和网络均属于该项目；与共享 `yanshi` 的 54329、58333 无关。入口的每条 Compose 命令都显式给 `-p yanshi-failover -f deploy/failover/compose.yaml`，不继承 `dev run` 的共享 Compose 文件。固定端口意味着不同工作树须串行使用此环境；脚本用临时目录锁排斥并发运行。`down -v` 只删除此演练项目。

主库配置 `synchronous_standby_names='FIRST 1 (failover_standby)'`、`synchronous_commit=on`，保持 `fsync` 默认开启。开始迁移和负载前，驱动核对 `pg_stat_replication` 为 streaming/sync。`on` 在返回提交成功前等待同步备库将提交 WAL 刷入持久存储；不要求备库已经应用，但提升会重放可用 WAL。它满足本演练“单次主库失效不丢已确认写入”，不承诺主备磁盘同时损坏仍无损。`remote_apply` 还等待备库查询可见，本场景无备库读流量，因此没有选它。依据：[PG16 同步提交设置](https://www.postgresql.org/docs/16/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)、[PG16 备库提升](https://www.postgresql.org/docs/16/warm-standby.html#STANDBY-SERVER-OPERATION)。

固定端点采用 Go 驱动内可控 TCP 代理：每次演练绑定一次回环地址，所有 SQL 和 LISTEN 连接（包括生产 serve 身份检查）使用该地址。管理连接仅用于核对复制及 `pg_promote()`。代理不按“端口可达”自动挑主；切换先关闭准入和存量连接，提升备库，再停止旧主容器并核实它不在运行列表，最后原地址改指新主。任一步失败都不开放入口。旧主配置 `restart: "no"`，代理目标只有新主，没有恢复后自动回选的路径。不得对保留的现场再执行 `up` 来恢复旧主；下一轮先删除整个隔离项目及卷再建。

备库覆盖 `synchronous_standby_names=''`，提升后继续本地持久提交；这是单次切换后的明确降级状态，不代表仍有同步冗余。生产须通过 Patroni 或等价 HA 控制器选主、STONITH/实例停机/网络隔离确认旧主失去写权限，再更新 HAProxy 或等价固定主库服务端点；SQL 可再经 PgBouncer 事务池，LISTEN/迁移锁走绕过事务池的固定端点。仅 TCP 健康检查、DNS 改名或 `default_transaction_read_only` 不能取代旧主隔离。旧主只能经 rewind/重新基准备份并作为备库加入；在再次承诺容忍主库故障之前恢复同步冗余。本演练不部署自动选主或验证生产 HA 控制器。

同一物理流的同步提升保留 `public.shard_identity`、出站 epoch、cursor key、地板和检查点，不旋转 epoch。测试同时比对身份与旧事件前缀，并运行生产 `yanshi serve -migrate=false` 的 `/readyz` 身份核验。恢复备份、PITR 或不能证明连续性时仍须按 [出站接入](../guides/api.md) 在开放入口前旋转 epoch；不能用换 epoch 掩盖本演练丢失已确认数据。

### 10.2 演练与结果记录

`make failover` 显式设置 `YANSHI_TEST_FAILOVER=1`，不属于 `make check`，不依赖 `deps-up`。每次演练重建隔离集群，切换期间内核连接池继续使用同一代理地址。报告只含时间、状态与计数，不保存输入、工具正文、凭据或游标。

| 场景 | 步骤与硬断言 |
| --- | --- |
| 内核 `TestFailoverKernel` | 两分片 `app.NewCore`、Worker 与 Janitor；片 1 同步提升。保留客户端读到的 Event 前缀和信封，持续提交带 input_id 的输入；近期 ID 重投必须返回同 Run/duplicate，持续负载先以完整日志核对全部确认输入，未知结果查无记录后才沿用原 ID，日志只出现一次且 seq 连续。真实工具经 FileLedger 的 Executor 先写 started 再产生副作用，结果回写前跨切换，恢复后重开 Executor 重投同 call_id，副作用计数仍为一。工具适配器替代设备传输，此处不另验 WebSocket/mobile。 |
| 内核恢复边界 | 真实长事务取得 xid 后阻挡已完成 Run 的信封，旧游标不能越过；旧主退出后事务中止，同 epoch 的旧游标能继续读到该信封。Notifier 的 Generation 增长、重新 LISTEN 并补提示；原连接池、Worker 认领、出站读取继续。停机期间健康片持续创建、输入、完成 Run、读取出站并提交删除；故障片返回有界 503。恢复后 Janitor 删除完成、日志为空，生产 serve 核对两片身份成功。 |

内核请求使用 3 秒客户端截止；明确不可用的探针须返回 503，持续负载中的未知请求可记录状态 0（连接错误/客户端截止），之后必须按原 ID 对账。报告的 `window_requests` 只统计代理关闭至新目标开放期间结束的请求，分别使用 `http_503` 等 HTTP 状态、`timeout`、`network` 计数；0 不当作成功；`max_request_ms` 记录最长耗时。`switch_window_ms` 从代理关闭到新目标开放（含健康片验证操作）；`recovery_ms` 从开放到实际服务/Notifier 恢复；`elapsed_ms` 为完整用例耗时。窗口包含人为验证时间，不是生产 RTO 承诺。

| Mac mini / 源码摘要 | 场景 | 结果 | 用例耗时 | 切换窗口 | 恢复 | 窗口内请求 | 最长请求 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-10-29，`b3d49d144a99b0a2` | 内核（片 1 提升，片 0 持续服务） | passed | 5551ms | 604ms | 483ms | http_202=6、http_503=22 | 9ms |

PG 建连与初始 Ping 的预算为 1 秒。在线操作保留调用方的更短期限，故障分片在请求入口返回可重试的 503。

### 10.3 分片容量配方与报告

`make shard-capacity` / `scripts/shard-capacity.sh` 在独立项目中运行 `TestShardCapacity`。单库、双库和八库都创建新的 database/schema、使用固定 TCP 代理、同样的两个 Worker、同一脚本模型与 FileLedger；双库采用 0–511 / 512–1023 槽位。八库加载[示例单元](../../deploy/k8s/overlays/example/shards.json)的槽位表，忽略示例连接地址。固定 16 个 EndUser，每人 4 个 Session，每 Session 3 个 Run，每 Run 一次工具调用并消费完成信封，共 64 Session、192 Run。客户端并发固定 1，先后执行三个配置；吞吐的分母含创建、Run 执行与出站消费，p50/p95 是输入提交到读到完成信封的完整延迟，不含建 Session。不设性能阈值，逐库按 EndUser 核对索引用户数，按 Session 核对会话数和完成信封数，另验证工具副作用去重。

所有 database 位于同一隔离的 healthy PG 实例，故没有 CPU/磁盘隔离，不据此宣称双机线性扩容。记录每库 Event、Session、完成信封数、schema 的 `pg_stat_user_tables` 插入/更新/删除增量、10ms 采样的应用池连接峰值及结束时 `pg_stat_activity` 的本库连接数。PG 统计异步发布，结束后等两秒采样，表写次数是观察值。WAL 为同一实例 LSN 增量，包含该实例的其他后台写入。报告同时给出总吞吐和 p50/p95；比较每库行数与写入量是否大致随槽位分摊，不把 16 用户的小样本偏差判为失败。

| Mac mini / 源码摘要 | 配置 | Run/s | p50 / p95 ms | 各库 Session / Event / 写元组（插/改/删）/ 池连接峰值 | 实例 WAL |
| --- | --- | --- | --- | --- | --- |
| 2026-10-29，`419431b4bdce0442` | 单库 | 22.4 | 38.2 / 75.1 | 库 0：64 / 1600 / 2090·256·192 / 5 | 0.95MB |
| 同上 | 双 database、同 PG 实例（0–511 / 512–1023） | 23.3 | 37.8 / 71.8 | 库 0：32 / 800 / 1066·128·96 / 5；库 1：32 / 800 / 1016·123·90 / 5 | 0.94MB |

负载按槽位均分（各 8 个 EndUser、32 个 Session），每库写入约为单库的一半；吞吐与延迟基本不变，因为客户端并发为 1 且两个 database 共用一个 PG 实例——这一结果只说明分摊正确，不说明多机扩容能力。

结果文件分别为 `eval-results/failover/capacity-1.json`、`capacity-2.json`、`capacity-8.json`。故障隔离使用 §10.2 内核演练的两个独立 PG 实例验证，容量入口不切断同实例中的单 database；不将前者的故障隔离结论当作后者已有独立资源。

### 10.4 演练命令

隔离主备切换、分片容量与整片搬迁由 `Makefile` 与 `deploy/failover/README.md` 提供的入口执行：`make failover`、`make shard-capacity`、`make shard-move`、`make failover-down`。不要将演练项目名改成共享的 `yanshi`。

### 10.5 整片搬迁（扩容）

[ADR-0051](../adr/0051-shard-slots-and-id-location.md) §5.4：上线即 8 片（示例配置 `deploy/k8s/overlays/example/shards.json`：每片 128 槽、独立 database，初期 4 片共用一个实例），扩容是把一整片搬到新主机。物理流复制保留 `shard_identity`、出站 epoch、游标与序列；槽位表与 `Identity()` 不变，只改该片的 DSN，只冻结这一片。

#### 步骤（生产）

| 阶段 | 操作 | 该片可用 |
|---|---|---|
| 1. 建新主机 | 在新主机上对该片所在实例做 `pg_basebackup -R -X stream`（`application_name` 设为新主机的名字），以流复制备库启动。基础备份与追平在线进行，耗时随数据量增长 | 是 |
| 2. 切到同步 | 旧主设 `synchronous_standby_names = 'FIRST 1 (<新主机>)'` 并重载，等 `pg_stat_replication.sync_state = 'sync'`。此后每个已确认的提交都已落到新主机 | 是 |
| 3. 关闭准入 | 关闭该片的固定主库端点（HAProxy 或等价代理下线该后端、断开存量连接；PgBouncer 对该库 `PAUSE` 后 `KILL`）。SQL 与 LISTEN 两个入口都要关。其余分片不受影响，依赖该片的请求返回有界 503（ADR-0051 §7） | **否（窗口开始）** |
| 4. 核对 | 等新主机 `pg_last_wal_replay_lsn()` 不小于旧主 `pg_current_wal_lsn()`，比对两端各表行数与内容摘要（见下"报告"） | 否 |
| 5. 提升与隔离 | 新主机 `pg_promote()`；旧主停机或网络隔离，并核实它已失去写权限（STONITH / 实例停机 / 网络隔离，见 §10.1）；不允许靠旧主恢复可达而回选 | 否 |
| 6. 改指与开放 | 固定端点改指新主后恢复准入；只改部署配置中该片的 `sql_dsn` / `direct_dsn`（若端点名不变则无需改配置）。核对所有角色 `/readyz` 的身份与 `X-Yanshi-Routing` 摘要不变 | **是（窗口结束）** |
| 7. 恢复冗余 | 新主机此时没有同步备库（降级）：为它建同步备库后才再次承诺容忍主库失效 | 是 |

一次搬迁只冻结一片；停写预算 15 分钟（ADR-0051 §5.4），计入 3～6。第 4 步的内容摘要随数据量增长：若在目标环境估算会超出预算，窗口内只比对行数，完整摘要在开放之后对隔离的旧主（只读启动、不接入网络）离线比对。

#### 回滚与旧主的数据

- **回滚是反向搬迁**：在旧主机上从新主重新做基础备份、切到同步，再按同样步骤切回。不能直接把已隔离的旧主恢复为主库：它缺少切换之后的写入。
- **旧主的数据是个人数据**：新主恢复同步冗余（第 7 步）后删除旧主的数据目录与卷，至迟在 7 天内；它不作恢复数据的来源。
- **从备份恢复**（PITR，与搬迁不同的路径）：开放入口之前旋转出站 epoch（[出站接入](../guides/api.md)），并重放恢复点之后的删除记录（ADR-0015 的"先写后查"），否则已删除的数据会复活。

#### 报告

搬迁报告只含：源与目标分片号，前后的 `Identity()`（版本与摘要），`shard_identity` 与出站 epoch 是否不变，各表的行数与内容摘要（按行文本排序后的 MD5）及两端是否一致，各阶段耗时与窗口内的请求计数，失败对象的 ID。不含原始 EndUser、DSN、游标或内容（ADR-0051 §5.4）。

#### 演练

`make shard-move`（`TestShardMoveKernel`，不在 `make check` 中）在 `deploy/failover` 的隔离项目里演练上表的 1～6 步：分片 1 的主库起初没有备库，先在主库实例上另建一个 database 写入指定体量的数据（`YANSHI_MOVE_GB`，默认 1 与 10，每个体量一套全新集群），同时有真实 Run、工具结果、出站信封与持续的输入负载；新主机（Compose profile `move`）在线基础备份并追平，切到同步后关闭代理、比对各表摘要、提升、停旧主并核实、改指。断言：两端各表行数与摘要一致；`shard_identity`、出站 epoch 与 `Identity()` 不变；窗口内分片 0 持续完成 Run；冻结的分片返回 503；持续负载中已确认的输入不丢、未确认的按原 ID 对账；旧游标在新主上继续读到新信封；生产 `serve` 的身份核验通过；搬迁后删除正常。结果写入 `eval-results/failover/shard-move-<GB>g.json`。

| Mac mini / 源码摘要 | 体量（实例总大小） | 在线基础备份 | 备份期间分片 1 完成的 Run | 切到同步 | 停写窗口（含摘要） | 摘要比对 | 窗口内分片 0 完成的 Run | 窗口内请求 | 各表一致 | 身份 / epoch / Identity() |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026-11-21，`7445d58c14382d68` | 1GB（1.11GB） | 2.2 s | 52 | 3 ms | 403 ms | 28 ms | 12 | http_503=15、http_202=1 | 31/31 | 不变 |
| 同上 | 10GB（10.78GB） | 27.5 s | 540 | 9 ms | 573 ms | 67 ms | 13 | http_503=20 | 31/31 | 不变 |

数据量增加十倍，在线备份随之增长（约 2.7 s/GB：同一台机器上的容器之间，没有网络与独立磁盘的限制），停写窗口不随之增长（0.4～0.6 s），主要是提升、停旧主与核实的耗时；摘要比对只随内核表的大小增长（这里是演练中的 Run，体量数据在另一个 database）。窗口中的 `http_202` 是关闭代理前一刻已在途、在窗口开始后才返回的请求。

**目标环境实测。** 生产的窗口还包含 HA 控制器的隔离（STONITH 或实例停机）与代理改指，摘要比对随该片 12 个月后的内核数据量增长；在线备份受网络与磁盘带宽限制，但不计入窗口。按上表的步骤在目标环境用预期最大数据量演练，窗口不超过 15 分钟。

## 沙箱部署

生产沙箱按 [ADR-0053](../adr/0053-self-hosted-sandbox-isolation-baseline.md) 选择隔离运行时。部署前检查节点池、网络策略、权限和取消后的资源回收。

- 升级控制器时先排空旧版执行，验证接管与断线后的清理。
- **权限**：控制器与 Janitor 用 ServiceAccount `yanshi-sandbox-ctl`。Role 限于沙箱命名空间，授予 Pod 的 get / list / create / delete / patch、`pods/exec` 以及 NetworkPolicy 的 list。Pod 的 list 用于按标签扫描逾期句柄。其余角色带 `-sandbox=k8s` 只为登记沙箱工具，无需构造 Provider 或取得这些权限。
- **部署**：每个集群应用一次 `deploy/k8s/cluster`（RuntimeClass，`scheduling` 把沙箱 Pod 放到 `yanshi.io/pool: sandbox` 节点池）；每个单元应用一次 `deploy/k8s/sandbox`。

测试：`sandboxtest.RunProvider` 是 Provider 的一致性套件，Docker 与 K8s 实现都跑它。K8s 的集成测试另测超限工作区、Pod 丢失后恢复与网络策略检查，需要一个装有隔离运行时的集群：

```
YANSHI_TEST_K8S=1 YANSHI_TEST_K8S_API=https://127.0.0.1:6443 YANSHI_TEST_K8S_TOKEN_FILE=<令牌> \
YANSHI_TEST_K8S_CA_FILE=<CA> YANSHI_TEST_K8S_NAMESPACE=yanshi-sandbox YANSHI_TEST_K8S_RUNTIME_CLASS=gvisor \
go test ./internal/sandbox/k8s
```

压测工具 `scripts/sandboxbench` 比较运行时的兼容性、冷热启动、Stop、典型负载开销与密度：

```
go run ./scripts/sandboxbench -runtime runsc -out runsc.json          # Docker；-runtime 为空即 runc
go run ./scripts/sandboxbench -provider k8s -runtime gvisor -k8s-token-file … -k8s-ca-file …
```

Docker 沙箱测试可用 `YANSHI_TEST_DOCKER_RUNTIME=runsc` 在 gVisor 下运行；`make eval` 接受 `-sandbox k8s` 与相应参数，在集群里的沙箱上评测。

## 会话保留策略

在业务线配置（`businesslines/*.yaml`）中声明：

```yaml
retention:
  close_after_idle: 720h      # 最后一次输入后多久自动关闭；0 = 不自动关闭
  delete_after_close: 4320h   # 关闭后多久自动删除；0 = 不自动删除
  agents:                     # 可选：按 AgentDef 名称覆盖（整条替换，不与上面的值合并）
    short-lived-agent:
      close_after_idle: 36h
      delete_after_close: 168h
```

按 AgentDef 覆盖使短期保留的 Session（如旁听，[旁听](../../internal/agent/capture)）与长期保留的 Session 并存于同一业务线：Janitor 先按每个覆盖查询该 AgentDef 的 Session，再以业务线的值查询其余 AgentDef 的（`lifecycle.Retention.Rules`）。按保留期删除的原因是 `retention`，此时 Session 写入的 Memory 保留（ADR-0052，[Memory](../adr/0016-memory-recall-as-event-and-category-grants.md)）。

由 Janitor 周期性地按 Session 索引扫描执行。平台不设默认值：保留多久是业务线的合规决策。

### 绝对删除期限（ADR-0052）

`POST /v1/sessions` 可带 RFC3339 格式的 `delete_at`，只有服务令牌可以设置；用户令牌带此字段返回 403。非空期限必须晚于 `service.Service` 使用的时钟当前时间，否则返回 400。未设置时没有绝对期限。内核不推算业务日，擦除后重建时由业务线传回原来的期限。重建是一个新的 Session：带幂等键创建的，重建须换一个新键，原键随删除永久消耗（[建会话幂等](../adr/0059-idempotent-session-creation-by-derived-id.md)）。

期限同时记入 `SessionCreated.delete_at` 与 Session 索引，投影通过 `State.Created` 读取。委托派生的子 Session 从父日志继承期限，不延长原文副本的寿命。Janitor 在保留策略扫描中通过 `lifecycle.Index.DueBefore` 扫描期限早于当前时间的 Session；即使业务线没有配置 Retention，也会扫描。到期以 `retention` 删除，保留既有 Memory。与保留策略取较早者，期限不要求 Session 已关闭；实际清理由周期扫描与清理队列推进。
