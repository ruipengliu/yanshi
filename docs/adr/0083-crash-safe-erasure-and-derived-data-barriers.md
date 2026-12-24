# ADR-0083：崩溃安全的物理删除与派生数据屏障

- **状态**：已接受
- **日期**：2026-12-24
- **等级**：一级（物理删除、执行事务与投影缓存的一致性）
- **相关决定**：局部修订 [ADR-0015](0015-session-deletion-by-physical-removal.md)、[ADR-0074](0074-session-closed-late-effect-evidence.md) 与 [ADR-0080](0080-pure-l0-v2-single-track-and-five-layer-architecture.md)，保留 [ADR-0004](0004-event-log-as-source-of-truth.md) 的日志事实源。

## 背景

写入方检查过删除状态后可能暂停，直到 Janitor 完成清扫才写回旧投影。若它在写后复查前崩溃，已完成的墓碑不会再进入常规待清扫列表。单靠写后撤回无法阻止残留。反过来，若每次执行更新都在锁内从头重放，连续追加 N 次、每次追加固定数量事件，累计读取量会达到 Θ(N²)。

## 决定

### 1. 同片写入与清扫互斥

先立持久墓碑封锁访问，再物理清扫。迟到写入即使在提交后立刻崩溃，也不能在清扫完成后留下新的投影副本。[分片登记](../../internal/platform/pg/shards.go)将 `session_snapshots` 与 `session_tombstones` 按同一 Session 键放到同片。

[PostgreSQL 快照存储](../../internal/kernel/session/pgsnapshot/pgsnapshot.go)的 `Put` 与 `Delete` 在 `READ COMMITTED` 事务中取得同一把按 Session 区分的事务级咨询锁（`pg_advisory_xact_lock`，键由 `snapshot:` 与 Session ID 拼接后散列）。取得锁后，下一条写入语句在插入与冲突更新两个分支都检查 `NOT EXISTS (SELECT 1 FROM session_tombstones WHERE session_id = $1)`，更新还要求新序号更大。

| 取得快照锁的顺序 | 结果 |
| --- | --- |
| 写入先行 | 清扫等待写事务结束，再删除已提交的快照 |
| 清扫先行 | 写入取得锁后的语句能看到已提交的墓碑，插入与更新均不生效 |

迟到证据沿用[执行事务](../../internal/kernel/service/effect_evidence.go)和[效果账本](../../internal/kernel/effect/pgeffect/pgeffect.go)的删除检查。两条路径以同一持久墓碑为准，各自协调写入与清扫。关闭后的证据例外不能跨越删除屏障。

### 2. 执行事务内只读投影缓存

[执行更新](../../internal/kernel/service/execution.go)在事务内复制 Store，设置 `DisableSnapshotWrite`，通过 [LoadReadOnly](../../internal/kernel/session/store.go)取得投影和基准序号。快照查询复用同池事务与连接，以保存点隔离查询错误。[pg.CheckPool](../../internal/platform/pg/transaction.go)拒绝跨池访问，快照写入和删除用 `pg.CheckPool(ctx, nil)` 阻止从已绑定的池事务另开写事务。

读取方核对 Session、序号、创建记录与[投影版本](../../internal/kernel/session/snapshot.go)，从快照序号所在事件开始读日志，确认锚点后仅重放后续事件。未命中、快照损坏或锚点失配时退回全量重放，数据库查询错误向上传递。追加冲突先退出事务，再重新读取和计算。

### 3. 提交后推进，始终保留删除复查

事务成功并释放锁后，`SnapshotIfDue` 按已提交序号与基准序号之差决定是否写回，默认间隔为 200 条事件。缓存写入失败留待后续重试，不改变执行已提交的结果。正常命中且持续推进时，锁内重放只覆盖增量。缓存长期不可用时仍可能反复全量重放。

快照写后经 `lifecycle.Recheck` 复查，发现删除即调用快照存储的 `Delete`。执行更新在非冲突返回时另以 `recheckExecutionDeletion` 复查，包括可能已提交但丢失回包的错误。命中墓碑时安排清扫并撤回相关记录。清扫未完成时保留日志供追查外部引用，已完成时再清除残留快照和日志。

## 替代方案与代价

仅在写前查墓碑会留下检查与写入之间的竞争窗口，仅在写后补删依赖进程存活。数据库屏障增加一次取锁和写入条件检查。事务外推进允许缓存暂时落后，精确恢复快照仍随提案进入事件历史，保留原有备份过期边界。

## 重审条件

- 清扫完成后发现迟到写入残留，或删除后的 Session 可由快照或证据恢复。
- 派生数据移到无法与墓碑同片裁决的存储，或事务隔离级别改变了取锁后的可见性。
- 锁等待、全量重放频率或长会话恢复时延持续超出部署目标。
