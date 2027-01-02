--------------------- MODULE EffectLifecycleTrace ---------------------
EXTENDS EffectLifecycle, EffectLifecycleTraceData, Sequences

(*
  TLA+ Trace Validation 适配器：将真实 Go 内核与受保护适配器（effect.Ledger +
  sdk/go/adapter.NewProtectedHandler）在审批、篡改拦截、派发、崩溃世代接管、在线复核消费、
  回执丢失、幂等重投、取消请求与迟到冲突回执下产生的真实轨迹逐步回放至 EffectLifecycle.tla。
*)

VARIABLE l

traceVars == <<vars, l>>

TraceInit ==
    /\ Init
    /\ l = 1

TraceStep ==
    /\ l <= Len(Trace)
    /\ LET step == Trace[l] IN
       /\ ( \/ (step.action = "Approve" /\ Approve(step.digest))
            \/ (step.action = "CancelBeforeDispatch" /\ CancelBeforeDispatch)
            \/ (step.action = "RequestCancelAfterDispatch" /\ RequestCancelAfterDispatch)
            \/ (step.action = "AcknowledgeCancel" /\ AcknowledgeCancel)
            \/ (step.action = "KernelStartDispatch" /\ KernelStartDispatch)
            \/ (step.action = "TamperAttempt" /\ TamperAttempt(step.digest))
            \/ (step.action = "WorkerCrashAndEpochTakeover" /\ WorkerCrashAndEpochTakeover)
            \/ (step.action = "AdapterOnlineCheckAndConsume" /\
                    \E p \in inFlight :
                        /\ p.deliv = step.deliv
                        /\ p.epoch = step.epoch
                        /\ p.digest = step.digest
                        /\ AdapterOnlineCheckAndConsume(p))
            \/ (step.action = "ReceiverExecuteWithJTILedger" /\
                    \E p \in authorized :
                        /\ p.deliv = step.deliv
                        /\ p.epoch = step.epoch
                        /\ p.digest = step.digest
                        /\ ReceiverExecuteWithJTILedger(p, step.execOutcome))
            \/ (step.action = "NetworkDropReceipt" /\ NetworkDropReceipt(step.receipt))
            \/ (step.action = "ReconcileRetry" /\ ReconcileRetry)
            \/ (step.action = "RecordOutcome" /\ RecordOutcome(step.nextOutcome))
            \/ (step.action = "ConflictingLateReceipt" /\ ConflictingLateReceipt(step.receipt)) )
       /\ stage' = step.stage
       /\ approved' = step.approved
       /\ approvalDigest' = step.approvalDigest
       /\ dispatchDigest' = step.dispatchDigest
       /\ authEpoch' = step.authEpoch
       /\ deliveryNo' = step.deliveryNo
       /\ consumedDeliv' = step.consumedDeliv
       /\ tamperBlocked' = step.tamperBlocked
       /\ receiverExecJTIs' = step.receiverExecJTIs
       /\ receiverEffectLedger' = step.receiverEffectLedger
       /\ receiverOutcome' = step.receiverOutcome
       /\ executedDigests' = step.executedDigests
       /\ executions' = step.executions
       /\ outcome' = step.outcome
       /\ cancelState' = step.cancelState
    /\ l' = l + 1

TraceDone ==
    /\ l > Len(Trace)
    /\ UNCHANGED traceVars

TraceSpec == TraceInit /\ [][TraceStep \/ TraceDone]_traceVars

=============================================================================
