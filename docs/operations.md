# 运维与验证指南

本文档汇总单库 PostgreSQL 部署、配置热更新、出站流恢复、事件通知排障与本地验证门禁的核心运维准则。具体配置结构与接口契约以仓库代码和 `proto/yanshi/v1/` 为准。

## 数据库与迁移

- 运行时与迁移使用单库 PostgreSQL 16+（基线迁移 `0001_init.sql`、封存冷归档清单迁移 `0002_sealed_archives.sql` 与冷归档对象账本迁移 `0003_archive_objects.sql`，均标记 `-- yanshi:min-compatible-version=1` 支持零停机滚动升级），发布前先独立执行：

```sh
yanshi migrate -config yanshi.yaml
```

- 业务连接池建立连接时会核验主库可写、`fsync` 与 `full_page_writes` 已开启，并要求 `synchronous_commit` 等待本地 WAL 刷盘。若经由连接代理访问，须保证全部后端连接满足相同条件；建连检查无法覆盖后续动态变更。副本容灾请按 [PostgreSQL 的提交语义](https://www.postgresql.org/docs/16/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT) 核对同步副本与故障域。
- 投影快照仅为恢复加速缓存；未启用封存冷归档时，历史输出与已结算效果的披露证据依赖完整热事件日志，禁止手动裁剪旧事件。启用封存冷归档（[archive.proto](../proto/yanshi/v1/archive.proto)）后，系统先将连续不可变事件页（不含快照，快照仅保存在热表 `session_snapshots` 作为重放锚点）封存至对象存储并回读校验 SHA-256，再在会话咨询锁事务内向 `session_archives` 追加新冷段、推进热表锚点快照并仅裁剪 `seq < segment.to_seq`（保留锚点事件）；显式全量回放自动透明回源并 Fail-Closed 校验摘要。

## 启动、配置与热更新

- 服务统一使用 **YAML v1** 配置文件启动（严格拒绝未知字段）；纯开源生产自托管可直接通过 `yanshi init -profile selfhost` 生成配置模板（组合 `postgres` + `pg-live` + `s3` + `otlp-http`）：

```sh
yanshi serve -config yanshi.yaml [-profile local|selfhost|<custom>] [-roles gateway,worker,janitor]
```

- 发布或升级前，可执行只读自检命令验证 YAML v1 预检、目录与 KMS 密钥覆盖、认证与策略装配、对象存储连通性（`Probe`）以及 PostgreSQL 主库持久性/通知池/待应用迁移/冷归档账本与 Outbox 水位（不自动执行迁移、不监听端口、不写入数据）：

```sh
yanshi doctor -config yanshi.yaml [-profile local|selfhost|<custom>] [-roles gateway,worker,janitor] [-offline] [-json]
```

- 内置角色为 `gateway`、`worker` 和 `janitor`。副作用对账随 `worker` 启动，没有独立的 `reconciler` 角色；冷归档对象账本对账随 `janitor` 周期运行。单机无 PostgreSQL 持久化部署可通过 `yanshi serve -data-dir ./yanshi-data`（或在 YAML 中配置 `strategies.storage.provider: file`）启用独立驱动 `spi/memstore/filestore`（Snapshot + CRC32C WAL + POSIX 排他锁），并支持 `yanshi migrate`、`yanshi outbox rotate-epoch` 与 `yanshi doctor` 只读核验。
- **高峰限流与准入边界**：在所有接收输入的网关上配置一致的 `strategies.admission.config.max_ready` 与 `max_active_per_user`，按业务线和用户限制就绪交互会话数。达到上限时，新执行与重答返回 HTTP `503`（`overloaded` + `Retry-After`），调用方按原 `input_id` 重试；已接受输入的查询、插话与审批仍正常处理。两项限额在 `local` Profile 默认关闭，在 `production: true` 下自动启用安全默认值。首次启用用户限额或更换会话密钥前请先排空在途工作。
- 通过 `spi/config` 动态源，`sources.targets` 与 `sources.businesslines` 支持原子快照热重载（包括 Kubernetes ConfigMap `..data` 软链轮询与 `SIGHUP` 立即触发）；校验失败时保留当前配置并累加 `yanshi_release_reload_errors_total`。已移除的 Target 版本保留为退役状态供在途会话收尾。`businesslines` 热重载会同步原子更新 `janitor` 持有的保留策略（`retention`），无需为此滚动重启 `janitor` 进程。
- 外部策略评估通过统一的 `strategies.policy`（内置 `none` / `http`）接入，采用 Fail-Closed 语义：外部策略服务不可用时，执行与派发会挂起退避重试，绝不降级放行。

内核统一采集进程指标。内置 Profile 显式选择 `prometheus-http`，在启用 `runtime.metrics_addr` 时暴露 `/metrics`。自定义导出器可通过 `MetricsOptions.Source` 在进程内抓取指标。若 `Handler()` 返回 `nil`，指标监听地址仅提供存活与就绪探针（`/livez`、`/readyz`）。生产级 Prometheus 告警规则与 Grafana 看板模板见 [deploy/observability/](../deploy/observability/README.md)（其中引用的全部 `yanshi_*` 指标名与标签均受 `go test` 防漂移校验）。

## 审计与证据范围

设置服务令牌环境变量 `YANSHI_TOKEN` 后运行 `yanshi inspect -addr https://gateway -session "$SESSION_ID"` 或零 PII 诊断命令 `yanshi explain -addr https://gateway -session "$SESSION_ID" [-proposal "$PROPOSAL_ID"] [-json]`。只读视图 `event_view=audit.v1` 仅允许所属业务线的服务令牌。检视固定首页的 `audit_through`，沿 `next_after` 逐页核对会话指纹与序号，缺页、游标异常或旧网关缺少水位时拒绝出具报告。未进入因果树的事件仅保留序号等元数据。标识以指纹显示，原因码经受控闭集白名单校验（未知值统一脱敏为 `custom_redacted`），不输出正文、审批摘要、强制约束载荷或自由文本原因。离线 `-file` 即使输入未脱敏日志也会在诊断前强制经过 `feed.Audit` 投影，覆盖范围标记为 `unverified`。

连续性仅说明该水位前的审计投影已读完。派发记录证明已分配投递尝试，不能证明接收端已执行。旧日志未记录的重投、能力标识或投影摘要无法补推。

### 封存冷归档启用边界与对象对账

- **策略驱动自动封存与对象生命周期账本**：除了显式调用 `Store.ArchiveSession` 外，业务线保留策略支持配置 `archive_after_idle`、`archive_after_close` 与 `archive_hot_tail`（默认保留尾部 200 条事件，单次增量阈值 200 条），由 `janitor` 自动分批执行冷归档压缩，同时受 `SafeThroughSeq` 钳制（`SafeThroughSeq` 守护 PostgreSQL MVCC 活跃事务水位 `pg_snapshot_xmin` 下的 Outbox 与事件无空洞可见性）；在 `production: true` 下若配置了冷归档保留策略但缺少对象存储或归档账本，启动、热重载与 `yanshi doctor` 均 Fail-Closed 拒绝。冷段仅存储连续不可变事件页（不含快照，快照仅存于热表 `session_snapshots` 作为重放锚点）；持久化冷对象生命周期账本 `session_archive_objects`（由 `0003_archive_objects.sql` 引入）保证上传前先在单会话咨询锁内检查墓碑并登记 `staging` 租约（默认 `DefaultArchiveStageTTL` = 15 分钟）；追加提交新冷段时，仅原子激活新段为 `active` 并保持先前冷段继续为 `active`（拒绝已被围栏的迟到提交），仅在会话删除/擦除时才将全部已追踪段围栏为 `obsolete` 执行物理回收。
- **崩溃回收与物理清除闭环**：`PurgeArchive` 会先对会话全部已追踪对象（`active` / `staging` / `obsolete`）执行原子围栏转为 `obsolete` 并逐一物理删除；若删除瞬间仍有未过期的并发 `staging` 上传，系统会立即尝试删除一次并保留围栏行，待租约到期后由 `Janitor.Sweep` 周期调用 `Store.ReconcileArchiveObjects` 完成二次清扫与账本摘除。上传中途崩溃、删除重试与提交回包丢失（已提交保留 `active`，已回滚在租约到期后围栏回收）均由 `janitor` 自动收敛，并暴露 `yanshi_archive_compactions_total`、`yanshi_archive_compacted_events_total`、`yanshi_archive_compacted_bytes_total`、`yanshi_archive_compaction_duration_seconds`、`yanshi_archive_objects`、`yanshi_archive_objects_reclaimed_total`、`yanshi_archive_reconcile_errors_total` 指标与 `yanshi doctor` 巡检。
- **冷段大小硬上限与升级盘点**：`Store.ArchiveSession` 与透明回放默认强制执行 `DefaultMaxArchiveSegmentBytes`（64 MiB，可通过 `Store.MaxArchiveSegmentBytes` 调整）硬上限并核验清单 `size_bytes` 与实测字节数。上线或收紧上限前，请按多段表结构 `(session_id, from_seq, to_seq, size_bytes)` 盘点既有冷段大小：

```sql
SELECT session_id,
       COUNT(*) AS segments,
       MAX(to_seq) AS archived_through_seq,
       SUM(size_bytes) AS total_bytes,
       MAX(size_bytes) AS max_segment_bytes
FROM session_archives
GROUP BY session_id
ORDER BY max_segment_bytes DESC
LIMIT 20;
```

  超限冷段会显式返回 `ErrArchiveTooLarge`（同时匹配 `ErrArchiveUnavailable`），绝不截断读取或自动删除旧段；如需读取超限历史段，应通过离线迁移重分段或临时提高上限处理。

## 出站订阅与 PITR 恢复

- 数据库执行时间点恢复（PITR）或跨集群恢复后、重新开放写流量前，必须轮转出站流世代，使旧游标显式失效并触发消费方按契约重建进度：

```sh
yanshi outbox rotate-epoch -config yanshi.yaml -yes
```

- 消费方需按订阅者、业务线与事件过滤条件独立维护游标与业务去重记录；处理、恢复写入与保存游标须在同一原子边界完成。游标过期后不能通过清空游标静默跳过缺口，仅在业务明确允许丢失早期历史时才显式选用 `start_from_retained` / `startFromRetained`。
- 错误处理请依据 HTTP 状态码及协议定义的 `code`、`reason`，不要解析可读文本说明；单会话恢复只有收到明确的删除原因才能推进删除状态。

## 效果对账与客户端升级

- 接收方同时支持按动作编号查询（`POLL_BY_EFFECT_ID`）与按键重试（`KEYED_RETRY`）时，对账器会先查询回执；仅在查询成功且确认无回执、且仍处于去重窗口内时才重新校验授权并重投。对账到期仍无确认结果时，内核诚实记录为未知结果，绝不猜测成功或盲目重放。
- Go 客户端统一使用 [kernel.Client](../sdk/go/kernel/client.go) 发起控制面与工件请求，工件下载校验内容摘要。Web SDK 序号按十进制字符串保存，需要运算时转为 `bigint`，避免超出 JavaScript 安全整数范围。

## 事件通知延迟或中断

事件、工作项和 Outbox 信封与唤醒记录同事务提交。写入进程可立即唤醒本地订阅者；启用 `pg-listen` 时，任一在线进程从本库 `event_notifications` 领取提示、合并重复项后发出通知并删除记录。提示可能重复、乱序或丢失，消费者仍须按自身游标重查事实，不能以通知推断授权或安全水位。

- SQL 连接池与 `pg-listen` 直连须访问同一主库与同一 schema；写者需要插入权限，通知中继需要读取、锁定与删除权限。
- 告警时检查主库健康、连接池等待与通知队列占用，并观察 `yanshi_event_relay_unavailable`（投递失败尚未恢复的库数）和 `yanshi_event_relay_delay_seconds`。中断期间按表内最老记录判断积压，不要手工删除提示行：

```sql
SELECT clock_timestamp() - enqueued_at AS pending_age
FROM event_notifications ORDER BY id LIMIT 1;
SELECT pg_notification_queue_usage();
```

## 回归与形式化验证

- `make test-recovery RECOVERY_RUNS=3` 启动开发用 PostgreSQL，从种子 207306 起逐轮验证 20 步故障恢复矩阵、回执提交前进程崩溃与对账截止时间。每轮打印的 `make test-recovery RECOVERY_SEED=数字` 可单独重跑这一轮。测试结束后可用 `make deps-down` 停止开发依赖。
- `make bench-gate`：验证核心热路径（追加与入队事务、决策视图构造、长会话校验、快照压缩与恢复、冷热归档容量与 OOM 上限）的分配与回归门禁。另由 `TestFeedAndCatalogBenchGates` 检查流式订阅的校验次数和目录工具调用的数据库往返次数。
- `scripts/check-specs.sh` / `make trace-validate`：前者运行五个核心安全性协议（含封存冷归档对象账本 `SealedArchive.tla`）的 TLA+ 有限模型检验；后者将真实 Go 内核与 PostgreSQL 产生的执行轨迹回放至 TLA+ 规约并执行负向篡改自检，详见 [形式化规约](specs/README.md)。
- `make test` / `make sim-quick` / `make test-examples`：运行全量竞态测试、确定性故障注入模拟（含内存与 PostgreSQL 差分验证）及全部可运行示例回归。
