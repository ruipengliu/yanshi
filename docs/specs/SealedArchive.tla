------------------------ MODULE SealedArchive ------------------------
EXTENDS Naturals, Sequences, FiniteSets

(*
  形式化模型：封存冷归档（Sealed Compaction / Cold Log Archiving）、持久化冷对象生命周期账本
  （session_archive_objects / ArchiveObjectLedger）与锚点保留裁剪协议。
  对应实现：internal/kernel/session/archive.go、internal/kernel/eventlog/{memlog,pglog}/archive.go、
            internal/kernel/janitor/{janitor,sweep}.go。

  核心安全不变量：
  1. LinearizableHistory：对任意未标记删除的会话，冷段前缀 [1..archivedSeq] 与热尾 (archivedSeq..head]
     无缝拼接后与逻辑完整日志完全一致，无空洞、无重复。
  2. SnapshotAnchorInvariant：一旦 archivedSeq = N > 0，热库快照 snapshotSeq >= N，且热库
     events 仍保留 seq = N 处的单条锚点，保证热路径 O(tail) 零冷读恢复及零停机滚动升级兼容。
  3. OutboxSafety：归档调度前置约束——仅在通过安全水位 outboxWatermark >= N 后才触发封存与裁剪 seq < N。
  4. NonResurrection：一旦写入墓碑并完成 Janitor 清理，已提交的归档清单、热事件与快照不得残留或复活，
     且账本中不存在任何 active 冷对象。
  5. NoUntrackedColdBlobs：对象存储中存在的每一个物理冷段都必须在持久化账本中有非 none 记录，
     杜绝上传崩溃、提交回包丢失或旧段删除失败造成的不可枚举孤儿泄漏。
  6. ActiveBlobProtected：对活跃会话当前清单引用的冷段，账本状态必为 active 且物理对象存在，
     后台对账与过期围栏绝不误删活跃冷段。
  7. SingleActiveLedgerEntry：单会话账本中至多存在一个 active 冷段。
*)

CONSTANTS
    MaxSeq

VARIABLES
    logicalLog,        \* 0..MaxSeq：逻辑上已提交的最高事件序号（单会话，事件集合为 1..logicalLog）
    hotEvents,         \* SUBSET (1..MaxSeq)：当前热表 events 中存在的物理序号集合
    snapshotSeq,       \* 0..MaxSeq：session_snapshots 表记录的快照序号
    archivedSeq,       \* 0..MaxSeq：session_archives 表记录的 archived_through_seq
    coldBlobs,         \* SUBSET (1..MaxSeq)：对象存储中已落盘的物理冷段集合（元素 N 表示覆盖 1..N 的段）
    ledger,            \* [1..MaxSeq -> {"none", "staging", "active", "obsolete"}]：持久化冷对象账本
    outboxWatermark,   \* 0..MaxSeq：Outbox 安全水位
    tombstone,         \* BOOLEAN：会话是否已标记墓碑
    purged,            \* BOOLEAN：Janitor 是否已完成主元数据清理与对象围栏
    archiverState,     \* {"idle", "staged"}：归档器状态（登记并上传后、提交清单前可能并发过期围栏或墓碑）
    archiverTarget     \* 0..MaxSeq：归档器本次正在封存的目标序号

vars == <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, ledger,
          outboxWatermark, tombstone, purged, archiverState, archiverTarget>>

RangeSet(a, b) == {k \in 1..MaxSeq : a <= k /\ k <= b}

LedgerStates == {"none", "staging", "active", "obsolete"}

TypeOK ==
    /\ logicalLog \in 0..MaxSeq
    /\ hotEvents \subseteq (1..MaxSeq)
    /\ snapshotSeq \in 0..MaxSeq
    /\ archivedSeq \in 0..MaxSeq
    /\ coldBlobs \subseteq (1..MaxSeq)
    /\ ledger \in [1..MaxSeq -> LedgerStates]
    /\ outboxWatermark \in 0..MaxSeq
    /\ tombstone \in BOOLEAN
    /\ purged \in BOOLEAN
    /\ archiverState \in {"idle", "staged"}
    /\ archiverTarget \in 0..MaxSeq

Init ==
    /\ logicalLog = 0
    /\ hotEvents = {}
    /\ snapshotSeq = 0
    /\ archivedSeq = 0
    /\ coldBlobs = {}
    /\ ledger = [k \in 1..MaxSeq |-> "none"]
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
    /\ UNCHANGED <<snapshotSeq, archivedSeq, coldBlobs, ledger, outboxWatermark,
                   tombstone, purged, archiverState, archiverTarget>>

\* 2. Outbox 安全水位推进（不超过已提交事件头）。
AdvanceOutboxWatermark ==
    /\ outboxWatermark < logicalLog
    /\ outboxWatermark' = outboxWatermark + 1
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, ledger,
                   tombstone, purged, archiverState, archiverTarget>>

\* 3. 归档阶段 1：先在会话锁内校验墓碑并登记 staging 账本，再上传冷段 [1..n] 至对象存储并校验 SHA-256。
StageArchiveBlob(n) ==
    /\ archiverState = "idle"
    /\ ~tombstone
    /\ n \in 1..MaxSeq
    /\ n > archivedSeq
    /\ n <= logicalLog
    /\ n <= outboxWatermark
    /\ n \in hotEvents
    /\ ledger[n] = "none"
    /\ ledger' = [ledger EXCEPT ![n] = "staging"]
    /\ coldBlobs' = coldBlobs \cup {n}
    /\ archiverState' = "staged"
    /\ archiverTarget' = n
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, outboxWatermark, tombstone, purged>>

\* 4. 归档阶段 2（CommitStagedArchiveAndPrune）：在单会话咨询锁内原子校验墓碑与 staging 围栏：
\*    若已标墓碑或对象已被围栏/回收（ledger[n] # "staging"，防 ABA 竞态），Fail-Closed 拒绝提交；
\*    否则写入锚点快照、更新清单、将旧 active 段标为 obsolete、新段标为 active 并保留单条锚点裁剪热前缀。
CommitArchiveAndPrune ==
    /\ archiverState = "staged"
    /\ LET n == archiverTarget
       IN IF tombstone \/ ledger[n] # "staging" \/ n <= archivedSeq \/ n \notin hotEvents
          THEN \* Fail-Closed 拒绝（墓碑、过期围栏、已回收 ABA 或序号落后），保留账本由对账收敛。
               /\ archiverState' = "idle"
               /\ archiverTarget' = 0
               /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, ledger,
                              outboxWatermark, tombstone, purged>>
          ELSE /\ n \in coldBlobs
               /\ snapshotSeq' = IF snapshotSeq < n THEN n ELSE snapshotSeq
               /\ archivedSeq' = n
               /\ hotEvents' = {k \in hotEvents : k >= n}
               /\ ledger' = [k \in 1..MaxSeq |->
                      IF k = n THEN "active"
                      ELSE IF k = archivedSeq THEN "obsolete"
                      ELSE ledger[k]]
               /\ archiverState' = "idle"
               /\ archiverTarget' = 0
               /\ UNCHANGED <<logicalLog, coldBlobs, outboxWatermark, tombstone, purged>>

\* 5. 归档器在登记并上传对象后崩溃/丢回包：对象与 staging 账本保留，交由后续对账围栏并回收。
AbortArchive ==
    /\ archiverState = "staged"
    /\ archiverState' = "idle"
    /\ archiverTarget' = 0
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, ledger,
                   outboxWatermark, tombstone, purged>>

\* 6. 后台对账围栏过期 staging 对象（可与慢归档器并发发生，证明 ABA 安全）。
FenceExpiredStaging(n) ==
    /\ n \in 1..MaxSeq
    /\ ledger[n] = "staging"
    /\ n # archivedSeq
    /\ ledger' = [ledger EXCEPT ![n] = "obsolete"]
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs,
                   outboxWatermark, tombstone, purged, archiverState, archiverTarget>>

\* 7. 后台对账物理删除 obsolete 冷对象并摘除账本行（绝不触碰当前 active 清单段）。
ReclaimObsoleteBlob(n) ==
    /\ n \in 1..MaxSeq
    /\ ledger[n] = "obsolete"
    /\ n # archivedSeq
    /\ coldBlobs' = coldBlobs \ {n}
    /\ ledger' = [ledger EXCEPT ![n] = "none"]
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq,
                   outboxWatermark, tombstone, purged, archiverState, archiverTarget>>

\* 8. 写入会话墓碑。
MarkTombstone ==
    /\ ~tombstone
    /\ tombstone' = TRUE
    /\ UNCHANGED <<logicalLog, hotEvents, snapshotSeq, archivedSeq, coldBlobs, ledger,
                   outboxWatermark, purged, archiverState, archiverTarget>>

\* 9. Janitor 清理与对象围栏：清除热事件、快照与清单，并将所有已追踪对象围栏为 obsolete 供物理删除。
JanitorPurge ==
    /\ tombstone
    /\ hotEvents' = {}
    /\ snapshotSeq' = 0
    /\ archivedSeq' = 0
    /\ ledger' = [k \in 1..MaxSeq |-> IF ledger[k] = "none" THEN "none" ELSE "obsolete"]
    /\ purged' = TRUE
    /\ UNCHANGED <<logicalLog, coldBlobs, outboxWatermark, tombstone, archiverState, archiverTarget>>

Next ==
    \/ AppendEvent
    \/ AdvanceOutboxWatermark
    \/ \E n \in 1..MaxSeq : StageArchiveBlob(n)
    \/ CommitArchiveAndPrune
    \/ AbortArchive
    \/ \E n \in 1..MaxSeq : FenceExpiredStaging(n)
    \/ \E n \in 1..MaxSeq : ReclaimObsoleteBlob(n)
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

\* 不变量 4：防复活不变量——一旦完成 Janitor 清理，热表、快照与归档清单为空，且账本无 active 对象。
NonResurrection ==
    purged =>
        /\ hotEvents = {}
        /\ snapshotSeq = 0
        /\ archivedSeq = 0
        /\ \A k \in 1..MaxSeq : ledger[k] # "active"

\* 不变量 5：零无主孤儿不变量——对象存储中每个冷段均在持久化账本中有非 none 记录，绝不静默泄漏。
NoUntrackedColdBlobs ==
    \A k \in coldBlobs : ledger[k] # "none"

\* 不变量 6：活跃冷段保护不变量——未删除会话的当前归档段在账本中必为 active 且物理对象存在。
ActiveBlobProtected ==
    (~tombstone /\ archivedSeq > 0) =>
        /\ ledger[archivedSeq] = "active"
        /\ archivedSeq \in coldBlobs

\* 不变量 7：唯一活跃段不变量——单会话账本至多存在一个 active 冷段。
SingleActiveLedgerEntry ==
    \A a, b \in 1..MaxSeq : (ledger[a] = "active" /\ ledger[b] = "active") => a = b

===========================================================================
