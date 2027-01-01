-------------------- MODULE OutboxWatermarkTrace --------------------
EXTENDS OutboxWatermark, OutboxWatermarkTraceData

(*
  TLA+ Trace Validation 适配器：将真实 Outbox 存储（pgoutbox 基于 PG xid8/MVCC 或内存后备）
  在乱序事务提交、水位防空洞、+73h 清理过期（ErrExpired）与世代轮换（ErrEpoch）下的轨迹
  逐步回放至未修改的 OutboxWatermark.tla。
*)

VARIABLE l

traceVars == <<vars, l>>

TraceInit ==
    /\ Init
    /\ l = 1

TraceStep ==
    /\ l <= Len(Trace)
    /\ LET step == Trace[l] IN
       /\ ( \/ (step.action = "BeginTx" /\ BeginTx)
            \/ (step.action = "CommitTx" /\ CommitTx(step.x))
            \/ (step.action = "ReadPage" /\ ReadPage)
            \/ (step.action = "StartPrune" /\ StartPrune(step.t))
            \/ (step.action = "FinishPrune" /\ FinishPrune)
            \/ (step.action = "RotateEpoch" /\ RotateEpoch) )
       /\ nextXID' = step.nextXID
       /\ active' = step.active
       /\ committed' = step.committed
       /\ floor' = step.floor
       /\ pruneTarget' = step.pruneTarget
       /\ epoch' = step.epoch
       /\ delivered' = step.delivered
       /\ cursorXID' = step.cursorXID
       /\ cursorEpoch' = step.cursorEpoch
    /\ l' = l + 1

TraceDone ==
    /\ l > Len(Trace)
    /\ UNCHANGED traceVars

TraceSpec == TraceInit /\ [][TraceStep \/ TraceDone]_traceVars

=============================================================================
