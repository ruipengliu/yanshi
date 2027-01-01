-------------------------- MODULE EffectLifecycle --------------------------
EXTENDS Naturals

(*
  形式化模型：外部效果两层许可（Approval + ExecutionProof）、并发故障与接收方去重账本。
  对应实现：internal/kernel/effect、sdk/go/adapter/controlled_guard.go。

  与早期单步原子版本不同，本模型显式拆分：
  - 内核派发（KernelStartDispatch）与网络篡改注入（TamperAttempt）
  - 工作者崩溃与授权世代递增接管（WorkerCrashAndEpochTakeover）
  - 在线单次投递复核与消费（AdapterOnlineCheckAndConsume）
  - 接收方基于 durable JTI/effect_id 账本的执行去重（ReceiverExecuteWithJTILedger）
  - 回执丢失（NetworkDropReceipt）与幂等重投（ReconcileRetry）
  从而在不硬编码 UNCHANGED executions 的前提下验证 SingleShotAtMostOnceExecution。
*)

CONSTANTS
    MaxDeliveries, \* 最大允许投递次数（含首投）
    MaxEpochs,     \* 最大授权世代数（AuthorizationEpoch 上界）
    AllowRetry,    \* BOOLEAN：是否允许幂等键控重投
    Digests        \* 可用参数摘要集合（例如 {1, 2}）

VARIABLES
    stage,                \* "planned" | "awaiting_approval" | "ready" | "dispatch_started"
    approved,             \* BOOLEAN：是否已绑定有效审批证据
    approvalDigest,       \* {0} \cup Digests：审批绑定的参数摘要（0 表示未审批）
    dispatchDigest,       \* {0} \cup Digests：内核最近一次合法派发的参数摘要
    authEpoch,            \* 1..MaxEpochs：当前有效授权世代（AuthorizationEpoch）
    deliveryNo,           \* 0..MaxDeliveries：内核已签发的最大投递序号
    consumedDeliv,        \* 0..MaxDeliveries：在线复核已消费的最高投递序号
    inFlight,             \* SUBSET Packet：网络中待在线复核的派发包（含可能的篡改包/旧世代包）
    authorized,           \* SUBSET Packet：已通过在线复核、待接收方执行的包（允许重复投递）
    tamperBlocked,        \* Nat：被在线复核或接收方守卫拦截的异常包计数（仅用于确认攻击路径可达）
    receiverExecJTIs,     \* SUBSET (1..MaxDeliveries)：接收方已登记的 execution JTI
    receiverEffectLedger, \* BOOLEAN：接收方持久账本是否已记录本 effect_id 的副作用
    receiverOutcome,      \* "none" | "succeeded" | "failed_confirmed"：接收方账本固化的结果
    executedDigests,      \* SUBSET Digests：接收方实际产生副作用的参数摘要集合
    executions,           \* Nat：接收方实际产生副作用的次数
    receiptsInFlight,     \* SUBSET {"succeeded", "failed_confirmed"}：网络中在途的回执
    outcome,              \* "pending" | "succeeded" | "failed_confirmed" | "unknown" | "conflicted_review"
    cancelState           \* "none" | "cancel_requested" | "cancelled_before_dispatch" | "cancellation_acknowledged"

vars == <<
    stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
    inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
    receiverOutcome, executedDigests, executions, receiptsInFlight, outcome, cancelState
>>

TerminalOutcomes == {"succeeded", "failed_confirmed", "conflicted_review"}

Packet == [deliv : 0..MaxDeliveries, epoch : 1..MaxEpochs, digest : Digests, jti : 0..MaxDeliveries]

TypeOK ==
    /\ stage \in {"planned", "awaiting_approval", "ready", "dispatch_started"}
    /\ approved \in BOOLEAN
    /\ approvalDigest \in ({0} \cup Digests)
    /\ dispatchDigest \in ({0} \cup Digests)
    /\ authEpoch \in 1..MaxEpochs
    /\ deliveryNo \in 0..MaxDeliveries
    /\ consumedDeliv \in 0..MaxDeliveries
    /\ inFlight \subseteq Packet
    /\ authorized \subseteq Packet
    /\ tamperBlocked \in 0..4
    /\ receiverExecJTIs \subseteq (1..MaxDeliveries)
    /\ receiverEffectLedger \in BOOLEAN
    /\ receiverOutcome \in {"none", "succeeded", "failed_confirmed"}
    /\ executedDigests \subseteq Digests
    /\ executions \in 0..4
    /\ receiptsInFlight \subseteq {"succeeded", "failed_confirmed"}
    /\ outcome \in {"pending", "succeeded", "failed_confirmed", "unknown", "conflicted_review"}
    /\ cancelState \in {"none", "cancel_requested", "cancelled_before_dispatch", "cancellation_acknowledged"}

Init ==
    /\ stage = "awaiting_approval"
    /\ approved = FALSE
    /\ approvalDigest = 0
    /\ dispatchDigest = 0
    /\ authEpoch = 1
    /\ deliveryNo = 0
    /\ consumedDeliv = 0
    /\ inFlight = {}
    /\ authorized = {}
    /\ tamperBlocked = 0
    /\ receiverExecJTIs = {}
    /\ receiverEffectLedger = FALSE
    /\ receiverOutcome = "none"
    /\ executedDigests = {}
    /\ executions = 0
    /\ receiptsInFlight = {}
    /\ outcome = "pending"
    /\ cancelState = "none"

\* 审批阶段绑定目标摘要并推进到 ready。
Approve(d) ==
    /\ stage \in {"planned", "awaiting_approval"}
    /\ cancelState = "none"
    /\ d \in Digests
    /\ approved' = TRUE
    /\ approvalDigest' = d
    /\ stage' = "ready"
    /\ UNCHANGED <<
        dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome, cancelState
       >>

\* 派发前取消：进入终态 failed_confirmed，阻止后续派发与执行。
CancelBeforeDispatch ==
    /\ stage \in {"planned", "awaiting_approval", "ready"}
    /\ cancelState = "none"
    /\ cancelState' = "cancelled_before_dispatch"
    /\ outcome' = "failed_confirmed"
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight
       >>

\* 内核启动首次派发，签发绑定当前 authEpoch、approvalDigest 与 deliveryNo=1 的执行包。
KernelStartDispatch ==
    /\ stage = "ready"
    /\ approved
    /\ approvalDigest \in Digests
    /\ cancelState = "none"
    /\ deliveryNo = 0
    /\ MaxDeliveries >= 1
    /\ stage' = "dispatch_started"
    /\ dispatchDigest' = approvalDigest
    /\ deliveryNo' = 1
    /\ inFlight' = inFlight \cup {[deliv |-> 1, epoch |-> authEpoch, digest |-> approvalDigest, jti |-> 1]}
    /\ UNCHANGED <<
        approved, approvalDigest, authEpoch, consumedDeliv,
        authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome, cancelState
       >>

\* 对手尝试注入摘要不匹配的篡改包（会被后续在线复核与接收方守卫拦截）。
TamperAttempt(d) ==
    /\ d \in Digests
    /\ d # approvalDigest
    /\ LET forged == [deliv |-> deliveryNo, epoch |-> authEpoch, digest |-> d, jti |-> deliveryNo]
       IN /\ forged \notin inFlight
          /\ inFlight' = inFlight \cup {forged}
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome, cancelState
       >>

\* 工作者崩溃与接管：递增 AuthorizationEpoch，使尚未消费的旧世代执行包失效。
WorkerCrashAndEpochTakeover ==
    /\ stage = "dispatch_started"
    /\ outcome = "pending"
    /\ cancelState = "none"
    /\ authEpoch < MaxEpochs
    /\ authEpoch' = authEpoch + 1
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome, cancelState
       >>

\* 在线复核与原子消费（对应 ConsumeExecution 与 AuthorizeControlled）。
\* 仅放行已审批、摘要一致、未取消、世代匹配且未消费过的投递包；否则拦截拒绝。
AdapterOnlineCheckAndConsume(p) ==
    /\ p \in inFlight
    /\ IF /\ stage = "dispatch_started"
          /\ approved
          /\ approvalDigest \in Digests
          /\ cancelState = "none"
          /\ outcome = "pending"
          /\ p.digest = approvalDigest
          /\ p.epoch = authEpoch
          /\ p.deliv > consumedDeliv
       THEN /\ consumedDeliv' = p.deliv
            /\ authorized' = authorized \cup {p}
            /\ inFlight' = inFlight \ {p}
            /\ UNCHANGED tamperBlocked
       ELSE /\ inFlight' = inFlight \ {p}
            /\ tamperBlocked' = IF tamperBlocked < 4 THEN tamperBlocked + 1 ELSE tamperBlocked
            /\ UNCHANGED <<consumedDeliv, authorized>>
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo,
        receiverExecJTIs, receiverEffectLedger, receiverOutcome, executedDigests,
        executions, receiptsInFlight, outcome, cancelState
       >>

\* 派发后请求取消：阻断新的在线复核消费与重投，但不假设已通过在线复核的在途包奇迹消失。
RequestCancelAfterDispatch ==
    /\ stage = "dispatch_started"
    /\ cancelState = "none"
    /\ cancelState' = "cancel_requested"
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome
       >>

\* 接收方确认取消（可能先于或晚于在途已授权包的执行）。
AcknowledgeCancel ==
    /\ stage = "dispatch_started"
    /\ cancelState = "cancel_requested"
    /\ cancelState' = "cancellation_acknowledged"
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome
       >>

\* 接收方在本地持久账本下校验并执行：
\* 注意不移除 authorized 中的 p，以模拟网络层对已授权包的任意重复投递；
\* 即使旧世代已授权包与新世代重投包或派发后取消并发到达，仍依赖 effect_id 账本（receiverEffectLedger）确保副作用 <= 1。
ReceiverExecuteWithJTILedger(p, o) ==
    /\ p \in authorized
    /\ o \in {"succeeded", "failed_confirmed"}
    /\ approved
    /\ approvalDigest \in Digests
    /\ p.digest = approvalDigest
    /\ cancelState # "cancelled_before_dispatch"
    /\ IF receiverEffectLedger
       THEN \* 幂等命中（无论是重复 execJTI 还是新投递携带同一 effect_id）：不重复执行，仅重放既有结果回执。
            /\ receiverExecJTIs' = receiverExecJTIs \cup {p.jti}
            /\ receiptsInFlight' = receiptsInFlight \cup {receiverOutcome}
            /\ UNCHANGED <<receiverEffectLedger, receiverOutcome, executedDigests, executions>>
       ELSE IF p.jti \in receiverExecJTIs
            THEN \* 单次执行 JTI 冲突：拒绝再次产生副作用。
                 /\ UNCHANGED <<receiverExecJTIs, receiverEffectLedger, receiverOutcome, executedDigests, executions, receiptsInFlight>>
            ELSE \* 首次执行：原子登记 execJTI 与 effect_id 账本并产生唯一物理副作用。
                 /\ receiverExecJTIs' = receiverExecJTIs \cup {p.jti}
                 /\ receiverEffectLedger' = TRUE
                 /\ receiverOutcome' = o
                 /\ executedDigests' = executedDigests \cup {p.digest}
                 /\ executions' = executions + 1
                 /\ receiptsInFlight' = receiptsInFlight \cup {o}
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, outcome, cancelState
       >>

\* 网络丢弃在途回执（模拟超时/分区，使接收方已执行而内核仍处于 pending）。
NetworkDropReceipt(r) ==
    /\ r \in receiptsInFlight
    /\ receiptsInFlight' = receiptsInFlight \ {r}
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, outcome, cancelState
       >>

\* 幂等重投：签发新 deliveryNo 与当前 authEpoch 的派发包放入网络；
\* 本动作不假设 UNCHANGED executions 的魔法约束，唯一性由 ReceiverExecuteWithJTILedger 真正证明。
ReconcileRetry ==
    /\ AllowRetry
    /\ stage = "dispatch_started"
    /\ approved
    /\ outcome = "pending"
    /\ cancelState = "none"
    /\ deliveryNo < MaxDeliveries
    /\ LET nextDeliv == deliveryNo + 1
       IN /\ deliveryNo' = nextDeliv
          /\ dispatchDigest' = approvalDigest
          /\ inFlight' = inFlight \cup {[deliv |-> nextDeliv, epoch |-> authEpoch, digest |-> approvalDigest, jti |-> nextDeliv]}
    /\ UNCHANGED <<
        stage, approved, approvalDigest, authEpoch, consumedDeliv,
        authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, outcome, cancelState
       >>

\* 记录证据或对账超时（unknown），终态间若出现冲突证据则收敛至 conflicted_review，永不回退。
RecordOutcome(nextOutcome) ==
    /\ stage = "dispatch_started"
    /\ (nextOutcome \in receiptsInFlight \/ nextOutcome = "unknown")
    /\ IF outcome \in TerminalOutcomes /\ nextOutcome \in TerminalOutcomes /\ nextOutcome # outcome
       THEN outcome' = "conflicted_review"
       ELSE IF outcome \in TerminalOutcomes
            THEN outcome' = outcome
            ELSE outcome' = nextOutcome
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, receiptsInFlight, cancelState
       >>

\* 模拟外部迟到/矛盾回执抵达（验证 RecordEvidence 的 conflicted_review 收敛路径与单调性）。
ConflictingLateReceipt(o) ==
    /\ stage = "dispatch_started"
    /\ receiverEffectLedger
    /\ o \in {"succeeded", "failed_confirmed"}
    /\ o # receiverOutcome
    /\ receiptsInFlight' = receiptsInFlight \cup {o}
    /\ UNCHANGED <<
        stage, approved, approvalDigest, dispatchDigest, authEpoch, deliveryNo, consumedDeliv,
        inFlight, authorized, tamperBlocked, receiverExecJTIs, receiverEffectLedger,
        receiverOutcome, executedDigests, executions, outcome, cancelState
       >>

Next ==
    \/ \E d \in Digests : Approve(d)
    \/ CancelBeforeDispatch
    \/ RequestCancelAfterDispatch
    \/ AcknowledgeCancel
    \/ KernelStartDispatch
    \/ \E d \in Digests : TamperAttempt(d)
    \/ WorkerCrashAndEpochTakeover
    \/ \E p \in inFlight : AdapterOnlineCheckAndConsume(p)
    \/ \E p \in authorized : \E o \in {"succeeded", "failed_confirmed"} : ReceiverExecuteWithJTILedger(p, o)
    \/ \E r \in receiptsInFlight : NetworkDropReceipt(r)
    \/ ReconcileRetry
    \/ \E o \in {"succeeded", "failed_confirmed", "unknown"} : RecordOutcome(o)
    \/ \E o \in {"succeeded", "failed_confirmed"} : ConflictingLateReceipt(o)

Spec == Init /\ [][Next]_vars

\* 不变量 1：即使发生崩溃接管、世代递增、重复投递与回执丢失，物理副作用上界仍严格 <= 1。
SingleShotAtMostOnceExecution == executions <= 1

\* 不变量 2：一旦产生副作用，必然已经过审批、摘要一致（无篡改包穿透）且未被派发前取消。
ApprovalBindingSafety ==
    /\ (executions > 0 =>
            /\ approved
            /\ approvalDigest \in Digests
            /\ dispatchDigest = approvalDigest
            /\ cancelState # "cancelled_before_dispatch")
    /\ (\A d \in executedDigests : approved /\ d = approvalDigest)

\* 时序属性 3：一旦进入终态（succeeded / failed_confirmed / conflicted_review），永不回退为 pending 或 unknown。
TerminalMonotonicStep ==
    outcome \in TerminalOutcomes => outcome' \in TerminalOutcomes

MonotonicOutcomeConvergence ==
    [][TerminalMonotonicStep]_outcome

=============================================================================
