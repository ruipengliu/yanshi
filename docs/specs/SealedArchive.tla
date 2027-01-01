------------------------ MODULE SealedArchive ------------------------
EXTENDS Naturals, Sequences, FiniteSets

(*
  形式化模型：封存冷归档（Sealed Compaction / Cold Log Archiving）与锚点保留裁剪协议。
  对应实现：internal/kernel/session/archive.go、internal/kernel/eventlog/{memlog,pglog}/archive.go、
            internal/kernel/janitor/janitor.go。

  核心安全不变量：
  1. LinearizableHistory：对任意未标记删除的会话，冷段前缀 [1..archivedSeq] 与热尾 (archivedSeq..head]
     无缝拼接后与逻辑完整日志完全一致，无空洞、无重复。
  2. SnapshotAnchorInvariant：一旦 archivedSeq = N > 0，热库快照 snapshotSeq >= N，且热库
     events 仍保留 seq = N 处的单条锚点，保证热路径 O(tail) 恢复及旧版进程零停机兼容。
  3. OutboxSafety：归档调度器前置约束——仅在通过安全水位 outboxWatermark >= N 后才触发封存与裁剪 seq < N。
  4. NonResurrection：一旦写入墓碑并完成 Janitor 清理，已提交的归档清单、热事件与快照不得残留或复活；
     归档器在对象上传后崩溃可能留下未引用孤儿冷对象（需由对象存储生命周期策略回收），但绝不可成为活跃历史。
*)

CONSTANTS
    MaxSeq

VARIABLES
    logicalLog,        \* 0..MaxSeq：逻辑上已提交的最高事件序号（单会话，事件集合为 1..logicalLog）
    hotEvents,         \* SUBSET (1..MaxSeq)：当前热表 events 中存在的物理序号集合
    snapshotSeq,       \* 0..MaxSeq：session_snapshots 表记录的快照序号
    archivedSeq,       \* 0..MaxSeq：session_archives 表记录的 archived_through_seq
    coldBlobs,         \* SUBSET (1..MaxSeq)：对象存储中已落盘的冷段集合（元素 N 表示覆盖 1..N 的段）
    outboxWatermark,   \* 0..MaxSeq：Outbox 安全水位
    tombstone,         \* BOOLEAN：会话是否已标记墓碑
    purged,            \* BOOLEAN：Janitor 是否已完成全量清理（含冷对象与清单）
    archiverState,     \* {"idle", "blob_written"}：归档器状态（对象上传后提交清单前可能并发发生墓碑/清理）
    archiverTarget     \* 0..MaxSeq：归档器本次正在封存的目标序号

vars == <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, outboxWatermark,
          tombstone, purged, archiverState, archiverTarget>>

RangeSet(a, b) == {k \in 1..MaxSeq : a <= k /\ k <= b}

TypeOK ==
    /\ logicalLog \in 0..MaxSeq
    /\ hotEvents \subseteq (1..MaxSeq)
    /\ snapshotSeq \in 0..MaxSeq
    /\ archivedSeq \in 0..MaxSeq
    /\ coldBlobs \subseteq (1..MaxSeq)
    /\ outboxWatermark \in 0..MaxSeq
    /\ tombstone \in BOOLEAN
    /\ purged \in BOOLEAN
    /\ archiverState \in {"idle", "blob_written"}
    /\ archiverTarget \in 0..MaxSeq

Init ==
    /\ logicalLog = 0
    /\ hotEvents = {}
    /\ snapshotSeq = 0
    /\ archivedSeq = 0
    /\ coldBlobs = {}
    /\ outboxWatermark = 0
    /\ tombstone = FALSE
    /\ purged = FALSE
    /\ archiverState = "idle"
    /\ archiverTarget = 0

\* 1. 追加一条新事件到热日志（墓碑生效后禁止追加）。
AppendEvent ==
    /\ ~tombstone
    /\ logicalLog < MaxSeq
    /\ logicalLog' = logicalLog + 1
    /\ hotEvents' = hotEvents \cup {logicalLog + 1}
    /\ UNCHANGED <<snapshotSeq, archivedSeq, coldBlobs, outboxWatermark,
                   tombstone, purged, archiverState, archiverTarget>>

\* 2. Outbox 安全水位推进（不超过已提交事件头）。
AdvanceOutboxWatermark ==
    /\ outboxWatermark < logicalLog
    /\ outboxWatermark' = outboxWatermark + 1
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs,
                   tombstone, purged, archiverState, archiverTarget>>

\* 3. 归档阶段 1：将 [1..N] 打包写入冷对象存储并回读校验 SHA-256（要求 Outbox 水位 >= N 且未标墓碑）。
WriteArchiveBlob(n) ==
    /\ archiverState = "idle"
    /\ ~tombstone
    /\ n \in 1..MaxSeq
    /\ n > archivedSeq
    /\ n <= logicalLog
    /\ n <= outboxWatermark
    /\ n \in hotEvents
    /\ coldBlobs' = coldBlobs \cup {n}
    /\ archiverState' = "blob_written"
    /\ archiverTarget' = n
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, outboxWatermark, tombstone, purged>>

\* 4. 归档阶段 2：在单会话咨询锁事务内原子核验墓碑、写入锚点快照、更新归档清单并裁剪热表 seq < N。
CommitArchiveAndPrune ==
    /\ archiverState = "blob_written"
    /\ LET n == archiverTarget
       IN IF tombstone
          THEN \* 锁内命中墓碑：Fail-Closed 拒绝提交并撤回孤儿冷对象
               /\ coldBlobs' = coldBlobs \ {n}
               /\ archiverState' = "idle"
               /\ archiverTarget' = 0
               /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, outboxWatermark, tombstone, purged>>
          ELSE /\ n \in hotEvents
               /\ n \in coldBlobs
               /\ snapshotSeq' = IF snapshotSeq < n THEN n ELSE snapshotSeq
               /\ archivedSeq' = IF archivedSeq < n THEN n ELSE archivedSeq
               /\ hotEvents' = {k \in hotEvents : k >= n}
               /\ coldBlobs' = {n} \* 旧冷段在提交后清理，仅保留最新封存段
               /\ archiverState' = "idle"
               /\ archiverTarget' = 0
               /\ UNCHANGED <<logicalLog, outboxWatermark, tombstone, purged>>

\* 5. 归档器在写完对象后崩溃/取消：现实中对象存储可能留下未提交的孤儿冷对象，不掩盖孤儿残留，只确保清单绝不引用它。
AbortArchive ==
    /\ archiverState = "blob_written"
    /\ archiverState' = "idle"
    /\ archiverTarget' = 0
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, outboxWatermark, tombstone, purged>>

\* 6. 写入会话墓碑。
MarkTombstone ==
    /\ ~tombstone
    /\ tombstone' = TRUE
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, outboxWatermark,
                   purged, archiverState, archiverTarget>>

\* 7. Janitor 清理：要求已标墓碑，并删除热事件、快照、清单引用的冷对象与归档清单。
JanitorPurge ==
    /\ tombstone
    /\ hotEvents' = {}
    /\ snapshotSeq' = 0
    /\ archivedSeq' = 0
    /\ coldBlobs' = IF archivedSeq > 0 THEN coldBlobs \ {archivedSeq} ELSE coldBlobs
    /\ purged' = TRUE
    /\ UNCHANGED <<logicalLog, outboxWatermark, tombstone, archiverState, archiverTarget>>

Next ==
    \/ AppendEvent
    \/ AdvanceOutboxWatermark
    \/ \E n \in 1..MaxSeq : WriteArchiveBlob(n)
    \/ CommitArchiveAndPrune
    \/ AbortArchive
    \/ MarkTombstone
    \/ JanitorPurge

Spec == Init /\ [][Next]_vars

\* ---- 核心安全不变量 ----

\* 不变量 1：活跃会话的冷热拼接历史与逻辑日志完全等价（零空洞、零丢失），且冷段必在对象存储中存在。
LinearizableHistory ==
    ~tombstone =>
        LET coldSet == IF archivedSeq > 0 THEN RangeSet(1, archivedSeq) ELSE {}
        IN /\ (archivedSeq > 0 => archivedSeq \in coldBlobs)
           /\ (coldSet \cup hotEvents) = RangeSet(1, logicalLog)

\* 不变量 2：锚点保留裁剪不变量——若已归档至 N，则快照序号 >= N 且热表仍保留锚点 N。
SnapshotAnchorInvariant ==
    (~tombstone /\ archivedSeq > 0) =>
        /\ snapshotSeq >= archivedSeq
        /\ archivedSeq \in hotEvents

\* 不变量 3：Outbox 安全水位约束——归档裁剪绝不越过 Outbox 已确认水位。
OutboxSafety ==
    archivedSeq <= outboxWatermark

\* 不变量 4：防复活不变量——一旦完成 Janitor 清理，热表、快照与归档清单始终为空（墓碑后不再产生已提交归档）。
NonResurrection ==
    purged =>
        /\ hotEvents = {}
        /\ snapshotSeq = 0
        /\ archivedSeq = 0

===========================================================================
