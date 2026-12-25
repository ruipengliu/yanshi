-------------------------- MODULE EffectLifecycle --------------------------
EXTENDS Naturals

(*
  形式化模型：外部效果两层许可（Approval + ExecutionProof）、在线消费与单调结果收敛。
  对应实现：internal/kernel/effect、sdk/go/adapter/controlled_guard.go。
*)

CONSTANTS MaxDeliveries, AllowRetry

VARIABLES
    stage,          \* "planned" | "awaiting_approval" | "ready" | "dispatch_started"
    approved,       \* BOOLEAN：是否已绑定有效审批证据
    approvalDigest, \* Nat：审批绑定的参数摘要
    dispatchDigest, \* Nat：实际派发的参数摘要
    consumedDeliv,  \* 0..MaxDeliveries：在线复核已消费的最高投递序号
    executions,     \* Nat：接收方实际产生副作用的次数
    outcome,        \* "pending" | "succeeded" | "failed_confirmed" | "unknown" | "conflicted_review"
    cancelState     \* "none" | "cancel_requested" | "cancelled_before_dispatch" | "cancellation_acknowledged"

vars == <<stage, approved, approvalDigest, dispatchDigest, consumedDeliv, executions, outcome, cancelState>>

TerminalOutcomes == {"succeeded", "failed_confirmed", "conflicted_review"}

TypeOK ==
    /\ stage \in {"planned", "awaiting_approval", "ready", "dispatch_started"}
    /\ approved \in BOOLEAN
    /\ approvalDigest \in Nat
    /\ dispatchDigest \in Nat
    /\ consumedDeliv \in 0..MaxDeliveries
    /\ executions \in Nat
    /\ outcome \in {"pending", "succeeded", "failed_confirmed", "unknown", "conflicted_review"}
    /\ cancelState \in {"none", "cancel_requested", "cancelled_before_dispatch", "cancellation_acknowledged"}

Init ==
    /\ stage = "awaiting_approval"
    /\ approved = FALSE
    /\ approvalDigest = 1
    /\ dispatchDigest = 1
    /\ consumedDeliv = 0
    /\ executions = 0
    /\ outcome = "pending"
    /\ cancelState = "none"

Approve ==
    /\ stage = "awaiting_approval"
    /\ cancelState = "none"
    /\ approved' = TRUE
    /\ stage' = "ready"
    /\ UNCHANGED <<approvalDigest, dispatchDigest, consumedDeliv, executions, outcome, cancelState>>

CancelBeforeDispatch ==
    /\ stage \in {"planned", "awaiting_approval", "ready"}
    /\ cancelState = "none"
    /\ cancelState' = "cancelled_before_dispatch"
    /\ outcome' = "failed_confirmed"
    /\ UNCHANGED <<stage, approved, approvalDigest, dispatchDigest, consumedDeliv, executions>>

DispatchStartAndCheck ==
    /\ stage = "ready"
    /\ approved
    /\ approvalDigest = dispatchDigest
    /\ cancelState = "none"
    /\ consumedDeliv = 0
    /\ stage' = "dispatch_started"
    /\ consumedDeliv' = 1
    /\ executions' = executions + 1
    /\ UNCHANGED <<approved, approvalDigest, dispatchDigest, outcome, cancelState>>

ReconcileRetry ==
    /\ AllowRetry
    /\ stage = "dispatch_started"
    /\ outcome = "pending"
    /\ cancelState = "none"
    /\ consumedDeliv < MaxDeliveries
    /\ consumedDeliv' = consumedDeliv + 1
    \* 幂等重投不得新增外部副作用计数
    /\ UNCHANGED <<stage, approved, approvalDigest, dispatchDigest, executions, outcome, cancelState>>

RecordOutcome(nextOutcome) ==
    /\ stage = "dispatch_started"
    /\ nextOutcome \in TerminalOutcomes \/ nextOutcome = "unknown"
    /\ IF outcome \in TerminalOutcomes /\ nextOutcome \in TerminalOutcomes /\ nextOutcome # outcome
       THEN outcome' = "conflicted_review"
       ELSE IF outcome \in TerminalOutcomes
            THEN outcome' = outcome
            ELSE outcome' = nextOutcome
    /\ UNCHANGED <<stage, approved, approvalDigest, dispatchDigest, consumedDeliv, executions, cancelState>>

Next ==
    \/ Approve
    \/ CancelBeforeDispatch
    \/ DispatchStartAndCheck
    \/ ReconcileRetry
    \/ \E o \in {"succeeded", "failed_confirmed", "unknown"} : RecordOutcome(o)

Spec == Init /\ [][Next]_vars

\* 不变量 1：非幂等（AllowRetry = FALSE）与幂等场景均满足单次物理副作用上界 <= 1。
SingleShotAtMostOnceExecution == executions <= 1

\* 不变量 2：一旦产生副作用，必然已经过审批且摘要一致、未被派发前取消。
ApprovalBindingSafety ==
    executions > 0 => (approved /\ approvalDigest = dispatchDigest /\ cancelState # "cancelled_before_dispatch")

\* 不变量 3：终态不可回退为 pending 或 unknown。
MonotonicOutcomeConvergence ==
    [][outcome \in TerminalOutcomes => outcome' \in TerminalOutcomes]_outcome

=============================================================================
