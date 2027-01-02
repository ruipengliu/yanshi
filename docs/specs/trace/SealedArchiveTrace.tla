--------------------- MODULE SealedArchiveTrace ---------------------
EXTENDS SealedArchive, SealedArchiveTraceData

(*
  TLA+ Trace Validation 适配器：将真实 Go 内核（session.Store + spi/memstore/log_archive.go、
  internal/kernel/eventlog/pglog/archive.go + Janitor）产生的执行轨迹逐步回放至未修改的
  SealedArchive.tla，校验每一步均满足原规约的 Next 动作守卫、全部持久状态转移后置条件以及全部 7 项安全不变量。
  任意偏差都会导致 TLC 在分叉步骤处立即报错中止。
*)

VARIABLE l

traceVars == <<vars, l>>

TraceInit ==
    /\ Init
    /\ l = 1

TraceStep ==
    /\ l <= Len(Trace)
    /\ LET step == Trace[l] IN
       /\ ( \/ (step.action = "AppendEvent" /\ AppendEvent)
            \/ (step.action = "AdvanceOutboxWatermark" /\ AdvanceOutboxWatermark)
            \/ (step.action = "StageArchiveBlob" /\ StageArchiveBlob(step.n))
            \/ (step.action = "CommitArchiveAndPrune" /\ CommitArchiveAndPrune)
            \/ (step.action = "AbortArchive" /\ AbortArchive)
            \/ (step.action = "FenceExpiredStaging" /\ FenceExpiredStaging(step.n))
            \/ (step.action = "ReclaimObsoleteBlob" /\ ReclaimObsoleteBlob(step.n))
            \/ (step.action = "MarkTombstone" /\ MarkTombstone)
            \/ (step.action = "JanitorPurge" /\ JanitorPurge) )
       /\ logicalLog' = step.logicalLog
       /\ hotEvents' = step.hotEvents
       /\ snapshotSeq' = step.snapshotSeq
       /\ archivedSeq' = step.archivedSeq
       /\ coldBlobs' = step.coldBlobs
       /\ ledger' = step.ledger
       /\ segFrom' = step.segFrom
       /\ outboxWatermark' = step.outboxWatermark
       /\ tombstone' = step.tombstone
       /\ purged' = step.purged
    /\ l' = l + 1

TraceDone ==
    /\ l > Len(Trace)
    /\ UNCHANGED traceVars

TraceSpec == TraceInit /\ [][TraceStep \/ TraceDone]_traceVars

=============================================================================
