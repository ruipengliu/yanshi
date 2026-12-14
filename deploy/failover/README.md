# 隔离同步主备演练

唯一项目为 `yanshi-failover`，主库/备库/健康实例/整片搬迁目标（`newhost`）的回环端口分别为 55430/55431/55432/55433。此目录不引用根 Compose 或 `.local` 配置。数据卷可整体删除；不能将项目名改成共享 `yanshi`。

在具备 Go 与 Docker 的环境中，从仓库根目录运行。使用 Mac mini 时，按 [AGENTS.md 的环境说明](../../AGENTS.md#先读) 选择入口。

```bash
make failover
make shard-capacity
make shard-move            # 整片搬迁（部署 §10.5）；YANSHI_MOVE_GB 选体量，默认 "1 10"
cat eval-results/failover/kernel.json
cat eval-results/failover/capacity-1.json
cat eval-results/failover/capacity-2.json
cat eval-results/failover/capacity-8.json
cat eval-results/failover/shard-move-*.json
make failover-down
```

`make failover` 是独立演练入口，脚本显式启用测试并重建隔离集群。每次运行会删除上次隔离现场，结果文件会保留。失败后保留最后现场。各工作树须串行使用同名项目。脚本锁遗留时先确认没有活跃驱动，再删除对应临时锁目录。

固定代理由 Go 驱动绑定，内核连接池保持原 DSN；管理连接才直连主备。复制使用 `FIRST 1 (failover_standby)` 与 `synchronous_commit=on`。代理关闭 → `pg_promote()` → 停旧主并核实 → 代理改指新主。旧主 `restart: no`，没有回选机制。提升后的新主没有同步备库，只承诺本次提升前已确认提交不丢；生产恢复同步冗余、fencing、epoch 规则及详细断言见 [部署 §10](../../docs/operations/deployment.md#10-隔离同步主备切换与容量)。

Mac mini 实跑结果已记入 [部署 §10](../../docs/operations/deployment.md#10-隔离同步主备切换与容量)。单库、双库和八库都使用同一健康 PG 实例。八库复用[示例槽位表](../k8s/overlays/example/shards.json)，连接仅指向本次演练的临时数据库。结果用于核对数据分摊，无法推算独立机器的扩容能力。
