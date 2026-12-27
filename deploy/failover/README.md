# 隔离同步主备演练

每次运行使用独立的 `yanshi-failover-<随机标识>` 项目，主库/备库/健康实例/整片搬迁目标（`newhost`）的回环端口分别为 55430/55431/55432/55433。此目录不引用根 Compose 或 `.local` 配置。数据卷可整体删除；不能将项目名改成共享 `yanshi`。

在具备 Go 与 Docker 的环境中，从仓库根目录运行。

```bash
make failover
make shard-capacity
make shard-move            # 整片搬迁；YANSHI_MOVE_GB 选体量，默认 "1 10"
# 用启动时打印的 results 路径查看本轮 JSON。
# 仅需清理本工作树保留的失败现场时运行
make failover-down
```

每轮结果单独保存在 `eval-results/failover/run-*/` 下。成功后脚本清理本轮容器和数据卷。失败时保留运行现场与 `.active` 项目标识，检查完毕后用 `make failover-down` 清理，再启动下一轮。各工作树使用固定端口，须串行运行。脚本锁遗留时先确认没有活跃驱动，再删除对应临时锁目录。

固定代理由 Go 驱动绑定，内核连接池保持原 DSN；管理连接才直连主备。复制使用 `FIRST 1 (failover_standby)` 与 `synchronous_commit=on`。驱动在切换前用实际写入连接核对持久化配置和同步备库状态。代理关闭 → 强制终止旧主并核实 → `pg_promote()` → 代理改指新主。旧主 `restart: no`，没有回选机制。提升后的新主没有同步备库，只承诺本次提升前已确认提交不丢。

故障演练在持续输入得到首次确认、工具已执行但尚未记录结果、另有未提交事务时，额外随机等待 0 到 400 毫秒。用 `YANSHI_FAILOVER_DELAY_MS=120 make failover` 可指定等待时长。报告保存该时长，调度与网络时序仍会波动。`stable_service_ms` 从关闭代理计起，直到在途执行恢复、故障分片连续三个新请求都完成且读到对应的出站信封。60 秒是本地演练门槛。连接恢复时间单独列出。持续输入先逐项核对原日志中的已确认请求，再以原标识重试缺失的未确认请求，最终检查每项恰好一条输入事件。`acknowledged` 统计收到 202 且执行标识匹配的请求，`recovered_without_ack` 统计未获确认但已在原日志中找到的请求，`replayed` 只统计实际补交的请求。三项之和必须等于 `verified`。

单库、双库和八库都使用同一健康 PG 实例。八库复用[示例槽位表](../k8s/overlays/example/shards.json)，连接仅指向本次演练的临时数据库。结果用于核对数据分摊，无法推算独立机器的扩容能力。
