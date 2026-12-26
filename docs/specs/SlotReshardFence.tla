-------------------------- MODULE SlotReshardFence --------------------------
EXTENDS Naturals

(*
  一个槽的一次交接。两库独立提交，路由可以晚于数据库切换。
  Keys 可以是事件、同意或撤回记录。0 表示删除，last 表示已确认的事实。
  模型不假设写入者使用最新路由。两侧的写入只依赖本库围栏和事务锁。
  同一槽位的其他目标、反向迁移和真实锁超时由双库回归测试覆盖。
*)
CONSTANTS Keys, Leases, MaxVer
VARIABLES src, dst, last, pending, leases, locked, staged, srcGen, dstGen, routed, purged

vars == <<src, dst, last, pending, leases, locked, staged, srcGen, dstGen, routed, purged>>
Rows == [Keys -> 0..MaxVer]
Empty == [k \in Keys |-> 0]
SrcOpen == srcGen = 0 /\ ~locked
DstOpen == dstGen = 1
ActiveDB == IF DstOpen THEN dst ELSE src

TypeOK ==
    /\ src \in Rows /\ dst \in Rows /\ last \in Rows /\ staged \in Rows
    /\ pending \subseteq Keys /\ leases \subseteq Leases
    /\ locked \in BOOLEAN /\ routed \in BOOLEAN /\ purged \in BOOLEAN
    /\ srcGen \in 0..1 /\ dstGen \in 0..1

Init ==
    /\ src = Empty /\ last = Empty
    /\ dst \in Rows \* 旧副本可以包含额外的行或错误内容。
    /\ pending = {} /\ leases = {} /\ locked = FALSE /\ staged = Empty
    /\ srcGen = 0 /\ dstGen = 0 /\ routed = FALSE /\ purged = FALSE

\* 源库写入在检查围栏后继续持共享锁，提交和检查是两个步骤。
BeginWrite(k) ==
    /\ SrcOpen /\ k \notin pending
    /\ pending' = pending \cup {k}
    /\ UNCHANGED <<src, dst, last, leases, locked, staged, srcGen, dstGen, routed, purged>>

CommitWrite(k,v) ==
    /\ k \in pending
    /\ pending' = pending \ {k}
    /\ src' = [src EXCEPT ![k] = v]
    /\ last' = [last EXCEPT ![k] = v]
    /\ UNCHANGED <<dst, leases, locked, staged, srcGen, dstGen, routed, purged>>

Lease(l) ==
    /\ SrcOpen
    /\ leases' = IF l \in leases THEN leases \ {l} ELSE leases \cup {l}
    /\ UNCHANGED <<src, dst, last, pending, locked, staged, srcGen, dstGen, routed, purged>>

\* 首次复制和两端封写后的重试共用路径。已开放的目标禁止重入。
LockAndStage ==
    /\ ~locked /\ dstGen = 0 /\ pending = {} /\ leases = {}
    /\ locked' = TRUE /\ staged' = src
    /\ UNCHANGED <<src, dst, last, pending, leases, srcGen, dstGen, routed, purged>>

SealSource ==
    /\ locked /\ srcGen = 0 /\ staged = src
    /\ srcGen' = 1
    /\ UNCHANGED <<src, dst, last, pending, leases, locked, staged, dstGen, routed, purged>>

\* 在任一提交边界崩溃，未提交的目标暂存数据丢弃。源世代只在提交后改变。
Abort ==
    /\ locked
    /\ locked' = FALSE /\ staged' = Empty
    /\ UNCHANGED <<src, dst, last, pending, leases, srcGen, dstGen, routed, purged>>

Activate ==
    /\ locked /\ srcGen = 1 /\ dstGen = 0
    /\ dstGen' = 1 /\ dst' = staged
    /\ locked' = FALSE /\ staged' = Empty
    /\ UNCHANGED <<src, last, pending, leases, srcGen, routed, purged>>

WriteDestination(k,v) ==
    /\ DstOpen
    /\ dst' = [dst EXCEPT ![k] = v]
    /\ last' = [last EXCEPT ![k] = v]
    /\ UNCHANGED <<src, pending, leases, locked, staged, srcGen, dstGen, routed, purged>>

Route ==
    /\ ~routed /\ DstOpen
    /\ routed' = TRUE
    /\ UNCHANGED <<src, dst, last, pending, leases, locked, staged, srcGen, dstGen, purged>>

Purge ==
    /\ DstOpen /\ srcGen = 1 /\ ~purged
    /\ src' = Empty /\ purged' = TRUE
    /\ UNCHANGED <<dst, last, pending, leases, locked, staged, srcGen, dstGen, routed>>

Next ==
    \/ \E k \in Keys : BeginWrite(k)
    \/ \E k \in Keys, v \in 0..MaxVer : CommitWrite(k,v) \/ WriteDestination(k,v)
    \/ \E l \in Leases : Lease(l)
    \/ LockAndStage \/ SealSource \/ Abort \/ Activate \/ Route \/ Purge

Spec == Init /\ [][Next]_vars
NoLostCommittedWrites == \A k \in Keys : last[k] > 0 => ActiveDB[k] = last[k]
NoDeletedRowResurrection == \A k \in Keys : last[k] = 0 => ActiveDB[k] = 0
NoPartialVisibility ==
    /\ DstOpen => (dst = last /\ staged = Empty)
    /\ locked => staged = src

SingleOwnerAfterCutover ==
    /\ ~(SrcOpen /\ DstOpen)
    /\ (locked \/ srcGen = 1) => (pending = {} /\ leases = {})
    /\ DstOpen => (srcGen = 1 /\ ~locked)
    /\ routed => DstOpen
    /\ purged => (DstOpen /\ src = Empty)

=============================================================================
