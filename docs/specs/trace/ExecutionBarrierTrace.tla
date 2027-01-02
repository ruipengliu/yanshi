-------------------- MODULE ExecutionBarrierTrace --------------------
EXTENDS ExecutionBarrier, ExecutionBarrierTraceData

(*
  TLA+ Trace Validation 适配器：将真实 Go 内核（service.Service + internal/kernel/core/proposal.go + Proposals）
  在多 Worker 接管、插话控制事实、CommitBarrier 与幂等提案重放中产生的轨迹逐步回放至
  ExecutionBarrier.tla，校验每一步的动作守卫、后置状态与全部不变量。
*)

VARIABLE l

traceVars == <<vars, l>>

TraceInit ==
    /\ Init
    /\ l = 1

TraceStep ==
    /\ l <= Len(Trace)
    /\ LET step == Trace[l] IN
       /\ ( \/ (step.action = "WorkerTakeover" /\ WorkerTakeover(step.worker))
            \/ (step.action = "DecideAtCurrent" /\ DecideAtCurrent(step.worker, step.barrier, step.propId, step.digest, step.finish))
            \/ (step.action = "ExternalControlFact" /\ ExternalControlFact)
            \/ (step.action = "ExternalNonControlFact" /\ ExternalNonControlFact)
            \/ (step.action = "Interrupt" /\ Interrupt)
            \/ (step.action = "CommitProposal" /\ CommitProposal(step.worker))
            \/ (step.action = "DropDraft" /\ DropDraft(step.worker)) )
       /\ seq' = step.seq
       /\ controlSeqs' = step.controlSeqs
       /\ execEpoch' = step.execEpoch
       /\ stateRev' = step.stateRev
       /\ consumedSeq' = step.consumedSeq
       /\ active' = step.active
       /\ interrupted' = step.interrupted
       /\ \A p \in PropIDs :
              IF step.receipts[p].valid
              THEN receipts'[p] = step.receipts[p]
              ELSE ~receipts'[p].valid
    /\ l' = l + 1

TraceDone ==
    /\ l > Len(Trace)
    /\ UNCHANGED traceVars

TraceSpec == TraceInit /\ [][TraceStep \/ TraceDone]_traceVars

=============================================================================
