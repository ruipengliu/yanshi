-------------------- MODULE EventLogTombstoneTrace --------------------
EXTENDS EventLogTombstone, EventLogTombstoneTraceData

(*
  TLA+ Trace Validation 适配器：将真实 Go 存储实现（memstore 与 pglog/pglifecycle）
  在并发写入、乐观冲突、会话墓碑、EndUser 墓碑及 Janitor 分步清理下的轨迹逐步回放至
  未修改的 EventLogTombstone.tla。
*)

VARIABLE l

traceVars == <<vars, l>>

TraceInit ==
    /\ Init
    /\ l = 1

TraceStep ==
    /\ l <= Len(Trace)
    /\ LET step == Trace[l] IN
       /\ ( \/ (step.action = "StartWrite" /\ StartWrite(step.w, step.s))
            \/ (step.action = "OptimisticAppend" /\ OptimisticAppend(step.w))
            \/ (step.action = "AdvisoryLockAppend" /\ AdvisoryLockAppend(step.w))
            \/ (step.action = "RecheckTombstone" /\ RecheckTombstone(step.w))
            \/ (step.action = "MarkSessionTombstone" /\ MarkSessionTombstone(step.s))
            \/ (step.action = "MarkEndUserTombstone" /\ MarkEndUserTombstone)
            \/ (step.action = "JanitorAcquireLock" /\ JanitorAcquireLock(step.s))
            \/ (step.action = "JanitorPurge" /\ JanitorPurge(step.s)) )
       /\ log' = step.log
       /\ sesTombstone' = step.sesTombstone
       /\ euTombstone' = step.euTombstone
       /\ purged' = step.purged
       /\ sessionLock' = step.sessionLock
       /\ writerState' = step.writerState
       /\ writerSession' = step.writerSession
       /\ writerExpSeq' = step.writerExpSeq
       /\ resurrectedCommit' = step.resurrectedCommit
    /\ l' = l + 1

TraceDone ==
    /\ l > Len(Trace)
    /\ UNCHANGED traceVars

TraceSpec == TraceInit /\ [][TraceStep \/ TraceDone]_traceVars

=============================================================================
