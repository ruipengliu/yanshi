-------------------------- MODULE SlotReshardFence --------------------------
EXTENDS Naturals

(*
  形式化模型：固定槽位在线分片迁移六阶段协议：
    PreCopy -> SourceDBSlotFence -> DrainActiveLeases -> DeltaUpsertAndDeleteSync -> AtomicLocatorSwap -> PurgeSource
  对应实现：internal/platform/pg/slot_fence.go、internal/platform/pg/reshard/reshard.go。

  注：模型显式包含增量阶段的删除同步（DeltaUpsertAndDeleteSync）与源分片持续围栏，
  用于在并发写、并发删、在途租约滞后提交与过时路由写入下验证三大核心不变量。
*)

CONSTANTS
    Keys,   \* 迁出槽位内的键集合（例如 {k1, k2}）
    Leases, \* 租约持有者标识集合（例如 {l1, l2}）
    MaxVer  \* 单键最大写入版本号（0 表示不存在/已删除）

VARIABLES
    phase,           \* "pre_copy" | "fenced" | "drained" | "delta_synced" | "cutover" | "purged"
    srcDB,           \* [Keys -> 0..MaxVer] 源分片数据库状态
    dstDB,           \* [Keys -> 0..MaxVer] 目标分片数据库状态
    preCopied,       \* SUBSET Keys：预拷贝阶段已复制的键
    deltaDone,       \* SUBSET Keys：增量阶段已完成 upsert+delete 同步的键
    srcFenced,       \* BOOLEAN：源分片 slot_fences 是否已生效（切流与清理后继续保持围栏）
    dstFenced,       \* BOOLEAN：目标分片在原子切换前禁止对外写入
    locator,         \* "src" | "dst"：权威路由表当前归属
    srcActiveLeases, \* SUBSET Leases：源分片尚未排空的在途租约
    dstActiveLeases, \* SUBSET Leases：目标分片活跃租约
    lastCommitted,   \* [Keys -> 0..MaxVer] 历史预言机：最近一次已提交版本（0 表示已删或未写）
    deletedKeys,     \* SUBSET Keys：最新已提交操作为 Delete 的键集合
    nextVer          \* [Keys -> 1..(MaxVer + 1)] 单键单调版本号生成器

vars == <<
    phase, srcDB, dstDB, preCopied, deltaDone, srcFenced, dstFenced,
    locator, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer
>>

ActiveDB ==
    IF locator = "src" THEN srcDB ELSE dstDB

TypeOK ==
    /\ phase \in {"pre_copy", "fenced", "drained", "delta_synced", "cutover", "purged"}
    /\ srcDB \in [Keys -> 0..MaxVer]
    /\ dstDB \in [Keys -> 0..MaxVer]
    /\ preCopied \subseteq Keys
    /\ deltaDone \subseteq Keys
    /\ srcFenced \in BOOLEAN
    /\ dstFenced \in BOOLEAN
    /\ locator \in {"src", "dst"}
    /\ srcActiveLeases \subseteq Leases
    /\ dstActiveLeases \subseteq Leases
    /\ lastCommitted \in [Keys -> 0..MaxVer]
    /\ deletedKeys \subseteq Keys
    /\ nextVer \in [Keys -> 1..(MaxVer + 1)]

Init ==
    /\ phase = "pre_copy"
    /\ srcDB = [k \in Keys |-> 0]
    /\ dstDB = [k \in Keys |-> 0]
    /\ preCopied = {}
    /\ deltaDone = {}
    /\ srcFenced = FALSE
    /\ dstFenced = TRUE
    /\ locator = "src"
    /\ srcActiveLeases = {}
    /\ dstActiveLeases = {}
    /\ lastCommitted = [k \in Keys |-> 0]
    /\ deletedKeys = {}
    /\ nextVer = [k \in Keys |-> 1]

\* 客户端直写源分片（即便切流后客户端持过时路由，也仍受 DB 级 srcFenced 围栏拦截）。
ClientWriteSrc(k) ==
    /\ ~srcFenced
    /\ nextVer[k] <= MaxVer
    /\ srcDB' = [srcDB EXCEPT ![k] = nextVer[k]]
    /\ lastCommitted' = [lastCommitted EXCEPT ![k] = nextVer[k]]
    /\ deletedKeys' = deletedKeys \ {k}
    /\ nextVer' = [nextVer EXCEPT ![k] = nextVer[k] + 1]
    /\ UNCHANGED <<phase, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases>>

\* 客户端删除源分片上的键。
ClientDeleteSrc(k) ==
    /\ ~srcFenced
    /\ srcDB[k] > 0
    /\ srcDB' = [srcDB EXCEPT ![k] = 0]
    /\ lastCommitted' = [lastCommitted EXCEPT ![k] = 0]
    /\ deletedKeys' = deletedKeys \cup {k}
    /\ UNCHANGED <<phase, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, nextVer>>

\* 客户端写目标分片（仅在 locator 指向 dst 且 dst 未围栏时放行）。
ClientWriteDst(k) ==
    /\ locator = "dst"
    /\ ~dstFenced
    /\ nextVer[k] <= MaxVer
    /\ dstDB' = [dstDB EXCEPT ![k] = nextVer[k]]
    /\ lastCommitted' = [lastCommitted EXCEPT ![k] = nextVer[k]]
    /\ deletedKeys' = deletedKeys \ {k}
    /\ nextVer' = [nextVer EXCEPT ![k] = nextVer[k] + 1]
    /\ UNCHANGED <<phase, srcDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases>>

\* 客户端删除目标分片上的键。
ClientDeleteDst(k) ==
    /\ locator = "dst"
    /\ ~dstFenced
    /\ dstDB[k] > 0
    /\ dstDB' = [dstDB EXCEPT ![k] = 0]
    /\ lastCommitted' = [lastCommitted EXCEPT ![k] = 0]
    /\ deletedKeys' = deletedKeys \cup {k}
    /\ UNCHANGED <<phase, srcDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, nextVer>>

\* 源分片租约申请、在途写/删与释放（模拟 fenced 阶段已有租约仍可在排空前完成提交）。
AcquireLeaseSrc(l) ==
    /\ ~srcFenced
    /\ locator = "src"
    /\ l \notin srcActiveLeases
    /\ srcActiveLeases' = srcActiveLeases \cup {l}
    /\ UNCHANGED <<phase, srcDB, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

LeaseCommitWriteSrc(l, k) ==
    /\ l \in srcActiveLeases
    /\ nextVer[k] <= MaxVer
    /\ srcDB' = [srcDB EXCEPT ![k] = nextVer[k]]
    /\ lastCommitted' = [lastCommitted EXCEPT ![k] = nextVer[k]]
    /\ deletedKeys' = deletedKeys \ {k}
    /\ nextVer' = [nextVer EXCEPT ![k] = nextVer[k] + 1]
    /\ UNCHANGED <<phase, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases>>

LeaseDeleteSrc(l, k) ==
    /\ l \in srcActiveLeases
    /\ srcDB[k] > 0
    /\ srcDB' = [srcDB EXCEPT ![k] = 0]
    /\ lastCommitted' = [lastCommitted EXCEPT ![k] = 0]
    /\ deletedKeys' = deletedKeys \cup {k}
    /\ UNCHANGED <<phase, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, nextVer>>

ReleaseLeaseSrc(l) ==
    /\ l \in srcActiveLeases
    /\ srcActiveLeases' = srcActiveLeases \ {l}
    /\ UNCHANGED <<phase, srcDB, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 目标分片租约申请与释放（仅切流后允许）。
AcquireLeaseDst(l) ==
    /\ locator = "dst"
    /\ ~dstFenced
    /\ l \notin dstActiveLeases
    /\ dstActiveLeases' = dstActiveLeases \cup {l}
    /\ UNCHANGED <<phase, srcDB, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, lastCommitted, deletedKeys, nextVer>>

ReleaseLeaseDst(l) ==
    /\ l \in dstActiveLeases
    /\ dstActiveLeases' = dstActiveLeases \ {l}
    /\ UNCHANGED <<phase, srcDB, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 阶段 1：PreCopy（不阻塞源分片写入，逐键拷贝）。
PreCopy(k) ==
    /\ phase = "pre_copy"
    /\ k \notin preCopied
    /\ dstDB' = [dstDB EXCEPT ![k] = srcDB[k]]
    /\ preCopied' = preCopied \cup {k}
    /\ UNCHANGED <<phase, srcDB, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 阶段 2：SourceDBSlotFence（在源分片写入围栏，阻止新写/新删/新租约）。
SourceDBSlotFence ==
    /\ phase = "pre_copy"
    /\ preCopied = Keys
    /\ srcFenced' = TRUE
    /\ phase' = "fenced"
    /\ UNCHANGED <<srcDB, dstDB, preCopied, deltaDone, dstFenced, locator, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 阶段 3：DrainActiveLeases（等待源分片全部在途租约归零）。
DrainActiveLeases ==
    /\ phase = "fenced"
    /\ srcActiveLeases = {}
    /\ phase' = "drained"
    /\ UNCHANGED <<srcDB, dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 阶段 4：DeltaUpsertAndDeleteSync（逐键双向对齐：srcDB[k] > 0 则 upsert，为 0 则删除目标端残留行）。
DeltaUpsertAndDeleteSync(k) ==
    /\ phase = "drained"
    /\ k \notin deltaDone
    /\ dstDB' = [dstDB EXCEPT ![k] = srcDB[k]]
    /\ LET done == deltaDone \cup {k}
       IN /\ deltaDone' = done
          /\ phase' = IF done = Keys THEN "delta_synced" ELSE "drained"
    /\ UNCHANGED <<srcDB, preCopied, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 阶段 5：AtomicLocatorSwap（原子切换路由至 dst 并解除目标端围栏；源分片保持围栏）。
AtomicLocatorSwap ==
    /\ phase = "delta_synced"
    /\ srcFenced
    /\ srcActiveLeases = {}
    /\ deltaDone = Keys
    /\ locator' = "dst"
    /\ dstFenced' = FALSE
    /\ phase' = "cutover"
    /\ UNCHANGED <<srcDB, dstDB, preCopied, deltaDone, srcFenced, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

\* 阶段 6：PurgeSource（切流完成后清理源分片数据，保留 srcFenced 以防过时客户端双写）。
PurgeSource ==
    /\ phase = "cutover"
    /\ locator = "dst"
    /\ srcFenced
    /\ srcActiveLeases = {}
    /\ srcDB' = [k \in Keys |-> 0]
    /\ phase' = "purged"
    /\ UNCHANGED <<dstDB, preCopied, deltaDone, srcFenced, dstFenced, locator, srcActiveLeases, dstActiveLeases, lastCommitted, deletedKeys, nextVer>>

Next ==
    \/ \E k \in Keys : ClientWriteSrc(k)
    \/ \E k \in Keys : ClientDeleteSrc(k)
    \/ \E k \in Keys : ClientWriteDst(k)
    \/ \E k \in Keys : ClientDeleteDst(k)
    \/ \E l \in Leases : AcquireLeaseSrc(l)
    \/ \E l \in Leases : \E k \in Keys : LeaseCommitWriteSrc(l, k)
    \/ \E l \in Leases : \E k \in Keys : LeaseDeleteSrc(l, k)
    \/ \E l \in Leases : ReleaseLeaseSrc(l)
    \/ \E l \in Leases : AcquireLeaseDst(l)
    \/ \E l \in Leases : ReleaseLeaseDst(l)
    \/ \E k \in Keys : PreCopy(k)
    \/ SourceDBSlotFence
    \/ DrainActiveLeases
    \/ \E k \in Keys : DeltaUpsertAndDeleteSync(k)
    \/ AtomicLocatorSwap
    \/ PurgeSource

Spec == Init /\ [][Next]_vars

\* 不变量 1：任何已提交且未删除的写入在权威分片上永不丢失，且同步与切流后完整存在于 dst。
NoLostCommittedWrites ==
    /\ \A k \in Keys : (lastCommitted[k] > 0) => (ActiveDB[k] = lastCommitted[k])
    /\ (phase \in {"delta_synced", "cutover", "purged"}) =>
        \A k \in Keys : (lastCommitted[k] > 0) => (dstDB[k] = lastCommitted[k])

\* 不变量 2：已删除的键在权威分片及同步/切流后的目标分片上绝不复活。
NoDeletedRowResurrection ==
    /\ \A k \in Keys : (k \in deletedKeys) => (ActiveDB[k] = 0)
    /\ (phase \in {"delta_synced", "cutover", "purged"}) =>
        \A k \in Keys : (k \in deletedKeys) => (dstDB[k] = 0)

\* 不变量 3：切流后唯一权威归属为 dst，源分片持续围栏且无活跃租约，双端永不同时持租约。
SingleOwnerAfterCutover ==
    /\ (phase \in {"cutover", "purged"}) =>
        /\ locator = "dst"
        /\ srcFenced
        /\ ~dstFenced
        /\ srcActiveLeases = {}
    /\ (phase = "purged") => (\A k \in Keys : srcDB[k] = 0)
    /\ ~(srcActiveLeases # {} /\ dstActiveLeases # {})

=============================================================================
