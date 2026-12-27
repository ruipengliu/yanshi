-------------------------- MODULE SlotReshardFence --------------------------
EXTENDS Naturals

(*
  一个槽的两阶段交接（active -> draining -> fenced）。两库独立提交，路由可以晚于数据库切换。
  Keys 可以是事件、同意或撤回记录。0 表示删除或未创建，last 表示已确认的事实。
  排空期（draining）禁止新会话创建（src[k]=0，对应 events.seq=1）和新增租约，允许在途写入收尾与租约归还，
  且支持 AbortDrain（对应 AbortOnDrainTimeout）无损恢复至 active。
*)
CONSTANTS Keys, Leases, MaxVer
VARIABLES src, dst, last, pending, leases, locked, staged, phase, srcGen, dstGen, routed, purged

vars == <<src, dst, last, pending, leases, locked, staged, phase, srcGen, dstGen, routed, purged>>
Rows == [Keys -> 0..MaxVer]
Empty == [k \in Keys |-> 0]
SrcOpen == phase = "active" /\ srcGen = 0 /\ ~locked
SrcDrain == phase = "draining" /\ srcGen = 0 /\ ~locked
DstOpen == dstGen = 1
ActiveDB == IF DstOpen THEN dst ELSE src

TypeOK ==
    /\ src \in Rows /\ dst \in Rows /\ last \in Rows /\ staged \in Rows
    /\ pending \subseteq Keys /\ leases \subseteq Leases
    /\ locked \in BOOLEAN /\ routed \in BOOLEAN /\ purged \in BOOLEAN
    /\ phase \in {"active", "draining", "fenced"}
    /\ srcGen \in 0..1 /\ dstGen \in 0..1

Init ==
    /\ src = Empty /\ last = Empty
    /\ dst \in Rows \* 旧副本可以包含额外的行或错误内容。
    /\ pending = {} /\ leases = {} /\ locked = FALSE /\ staged = Empty
    /\ phase = "active" /\ srcGen = 0 /\ dstGen = 0 /\ routed = FALSE /\ purged = FALSE

\* 排空期禁止新建会话/首键写入（src[k]=0 对应 events.seq=1），允许在途键收尾更新。
BeginWrite(k) ==
    /\ (SrcOpen \/ (SrcDrain /\ src[k] > 0))
    /\ k \notin pending
    /\ pending' = pending \cup {k}
    /\ UNCHANGED <<src, dst, last, leases, locked, staged, phase, srcGen, dstGen, routed, purged>>

CommitWrite(k,v) ==
    /\ k \in pending
    /\ pending' = pending \ {k}
    /\ src' = [src EXCEPT ![k] = v]
    /\ last' = [last EXCEPT ![k] = v]
    /\ UNCHANGED <<dst, leases, locked, staged, phase, srcGen, dstGen, routed, purged>>

\* 排空期禁止新增租约，允许归还已有租约。
Lease(l) ==
    /\ IF l \in leases
       THEN (SrcOpen \/ SrcDrain) /\ leases' = leases \ {l}
       ELSE SrcOpen /\ leases' = leases \cup {l}
    /\ UNCHANGED <<src, dst, last, pending, locked, staged, phase, srcGen, dstGen, routed, purged>>

\* 两阶段迁槽：active -> draining。
StartDrain ==
    /\ SrcOpen /\ dstGen = 0
    /\ phase' = "draining"
    /\ UNCHANGED <<src, dst, last, pending, leases, locked, staged, srcGen, dstGen, routed, purged>>

\* 排空超时中止（AbortDrain / AbortOnDrainTimeout）：恢复 active 而不丢失已提交写。
AbortDrain ==
    /\ SrcDrain
    /\ phase' = "active"
    /\ UNCHANGED <<src, dst, last, pending, leases, locked, staged, srcGen, dstGen, routed, purged>>

\* 首次复制和两端封写（fenced）后的重试共用路径。已开放的目标禁止重入。
LockAndStage ==
    /\ ~locked /\ dstGen = 0 /\ pending = {} /\ leases = {}
    /\ locked' = TRUE /\ staged' = src
    /\ UNCHANGED <<src, dst, last, pending, leases, phase, srcGen, dstGen, routed, purged>>

SealSource ==
    /\ locked /\ srcGen = 0 /\ staged = src
    /\ srcGen' = 1 /\ phase' = "fenced"
    /\ UNCHANGED <<src, dst, last, pending, leases, locked, staged, dstGen, routed, purged>>

\* 在任一提交边界崩溃，未提交的目标暂存数据丢弃。源世代与 fenced 状态只在提交后改变。
Abort ==
    /\ locked
    /\ locked' = FALSE /\ staged' = Empty
    /\ UNCHANGED <<src, dst, last, pending, leases, phase, srcGen, dstGen, routed, purged>>

Activate ==
    /\ locked /\ srcGen = 1 /\ phase = "fenced" /\ dstGen = 0
    /\ dstGen' = 1 /\ dst' = staged
    /\ locked' = FALSE /\ staged' = Empty
    /\ UNCHANGED <<src, last, pending, leases, phase, srcGen, routed, purged>>

WriteDestination(k,v) ==
    /\ DstOpen
    /\ dst' = [dst EXCEPT ![k] = v]
    /\ last' = [last EXCEPT ![k] = v]
    /\ UNCHANGED <<src, pending, leases, locked, staged, phase, srcGen, dstGen, routed, purged>>

Route ==
    /\ ~routed /\ DstOpen
    /\ routed' = TRUE
    /\ UNCHANGED <<src, dst, last, pending, leases, locked, staged, phase, srcGen, dstGen, purged>>

Purge ==
    /\ DstOpen /\ srcGen = 1 /\ ~purged
    /\ src' = Empty /\ purged' = TRUE
    /\ UNCHANGED <<dst, last, pending, leases, locked, staged, phase, srcGen, dstGen, routed>>

Next ==
    \/ \E k \in Keys : BeginWrite(k)
    \/ \E k \in Keys, v \in 0..MaxVer : CommitWrite(k,v) \/ WriteDestination(k,v)
    \/ \E l \in Leases : Lease(l)
    \/ StartDrain \/ AbortDrain \/ LockAndStage \/ SealSource \/ Abort \/ Activate \/ Route \/ Purge

Spec == Init /\ [][Next]_vars
NoLostCommittedWrites == \A k \in Keys : last[k] > 0 => ActiveDB[k] = last[k]
NoDeletedRowResurrection == \A k \in Keys : last[k] = 0 => ActiveDB[k] = 0
NoPartialVisibility ==
    /\ DstOpen => (dst = last /\ staged = Empty)
    /\ locked => staged = src

SingleOwnerAfterCutover ==
    /\ ~(SrcOpen /\ DstOpen)
    /\ ~(SrcDrain /\ DstOpen)
    /\ (locked \/ srcGen = 1) => (pending = {} /\ leases = {})
    /\ srcGen = 1 => phase = "fenced"
    /\ DstOpen => (srcGen = 1 /\ phase = "fenced" /\ ~locked)
    /\ routed => DstOpen
    /\ purged => (DstOpen /\ src = Empty)

=============================================================================
