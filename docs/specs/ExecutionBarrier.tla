--------------------------- MODULE ExecutionBarrier ---------------------------
EXTENDS Naturals, Sequences, FiniteSets

(*
  形式化模型：Worker 租约代次围栏（exec_epoch）、提案乐观修订（state_rev）、
  提交屏障（CommitBarrier）与幂等提案回执（proposal_id）的一致性协议。
  对应实现：internal/kernel/transition/proposal.go、
            internal/kernel/service/execution_proposal.go、
            internal/kernel/runtime/execution.go。
*)

CONSTANTS
    Workers,     \* 并发 Worker 集合，如 {"w1", "w2"}
    PropIDs,     \* 提案 ID 集合，如 {"p1", "p2"}
    Digests,     \* 提案摘要集合，如 {"d1", "d2"}
    MaxEpoch,    \* 有限模型检验的代次上界
    MaxRev,      \* 有限模型检验的修订上界
    MaxSeq       \* 有限模型检验的日志序号上界

Barriers == {"STATE_ONLY", "CONTROL", "ALL"}

VARIABLES
    seq,          \* 0..MaxSeq：会话事件日志当前末尾序号
    controlSeqs,  \* SUBSET (1..MaxSeq)：控制面事实（输入、审批、中断等）的序号集合
    execEpoch,    \* 0..MaxEpoch：日志中最近一次 ExecutionStarted 确立的权威代次
    stateRev,     \* 0..MaxRev：当前已提交的 state_rev
    consumedSeq,  \* 0..MaxSeq：执行已消费的持久事实水位
    active,       \* BOOLEAN：执行是否仍处于活跃状态
    interrupted,  \* BOOLEAN：执行是否已被外部中断
    drafts,       \* [Workers -> DraftRecord]：各 Worker 在内存中尚未提交的决策草稿
    receipts,     \* [PropIDs -> ReceiptRecord]：持久化幂等提案回执表
    history       \* Seq(CommitRecord)：已提交提案的有序审计轨迹

vars == <<seq, controlSeqs, execEpoch, stateRev, consumedSeq, active, interrupted, drafts, receipts, history>>

NoDraft == [
    valid    |-> FALSE,
    epoch    |-> 0,
    rev      |-> 0,
    consumed |-> 0,
    barrier  |-> "STATE_ONLY",
    propId   |-> CHOOSE p \in PropIDs : TRUE,
    digest   |-> CHOOSE d \in Digests : TRUE,
    finish   |-> FALSE
]

NoReceipt == [
    valid    |-> FALSE,
    digest   |-> CHOOSE d \in Digests : TRUE,
    stateRev |-> 0,
    seq      |-> 0
]

DraftSet == [
    valid    : BOOLEAN,
    epoch    : 0..MaxEpoch,
    rev      : 0..MaxRev,
    consumed : 0..MaxSeq,
    barrier  : Barriers,
    propId   : PropIDs,
    digest   : Digests,
    finish   : BOOLEAN
]

ReceiptSet == [
    valid    : BOOLEAN,
    digest   : Digests,
    stateRev : 0..MaxRev,
    seq      : 0..MaxSeq
]

CommitRecordSet == [
    epoch     : 1..MaxEpoch,
    rev       : 1..MaxRev,
    consumed  : 0..MaxSeq,
    barrier   : Barriers,
    finish    : BOOLEAN,
    commitSeq : 1..MaxSeq,
    propId    : PropIDs
]

TypeOK ==
    /\ seq \in 0..MaxSeq
    /\ controlSeqs \subseteq 1..MaxSeq
    /\ execEpoch \in 0..MaxEpoch
    /\ stateRev \in 0..MaxRev
    /\ consumedSeq \in 0..MaxSeq
    /\ active \in BOOLEAN
    /\ interrupted \in BOOLEAN
    /\ \A w \in Workers : drafts[w] \in DraftSet
    /\ \A p \in PropIDs : receipts[p] \in ReceiptSet
    /\ \A i \in 1..Len(history) : history[i] \in CommitRecordSet

Init ==
    /\ seq = 0
    /\ controlSeqs = {}
    /\ execEpoch = 0
    /\ stateRev = 0
    /\ consumedSeq = 0
    /\ active = TRUE
    /\ interrupted = FALSE
    /\ drafts = [w \in Workers |-> NoDraft]
    /\ receipts = [p \in PropIDs |-> NoReceipt]
    /\ history = <<>>

\* 某 Worker 认领租约并写入 ExecutionStarted，递增 exec_epoch 从而物理隔离所有旧代次 Worker。
WorkerTakeover(w) ==
    /\ active
    /\ execEpoch < MaxEpoch
    /\ seq < MaxSeq
    /\ execEpoch' = execEpoch + 1
    /\ seq' = seq + 1
    /\ drafts' = [drafts EXCEPT ![w] = NoDraft]
    /\ UNCHANGED <<controlSeqs, stateRev, consumedSeq, active, interrupted, receipts, history>>

\* Worker 基于当前快照与日志水位在内存中完成一次决策（可能随后因抢占而过期）。
DecideAtCurrent(w, barrier, propId, digest, finish) ==
    /\ active
    /\ execEpoch > 0
    /\ ~drafts[w].valid
    /\ drafts' = [drafts EXCEPT ![w] = [
            valid    |-> TRUE,
            epoch    |-> execEpoch,
            rev      |-> stateRev,
            consumed |-> seq,
            barrier  |-> barrier,
            propId   |-> propId,
            digest   |-> digest,
            finish   |-> finish
       ]]
    /\ UNCHANGED <<seq, controlSeqs, execEpoch, stateRev, consumedSeq, active, interrupted, receipts, history>>

\* 外部向会话追加控制面事实（如插话 InputAccepted、ApprovalDecided）。
ExternalControlFact ==
    /\ seq < MaxSeq
    /\ seq' = seq + 1
    /\ controlSeqs' = controlSeqs \cup {seq + 1}
    /\ UNCHANGED <<execEpoch, stateRev, consumedSeq, active, interrupted, drafts, receipts, history>>

\* 外部向会话追加非控制面事实（如普通输出交付或非阻断日志）。
ExternalNonControlFact ==
    /\ seq < MaxSeq
    /\ seq' = seq + 1
    /\ UNCHANGED <<controlSeqs, execEpoch, stateRev, consumedSeq, active, interrupted, drafts, receipts, history>>

\* 外部中断当前活跃执行。
Interrupt ==
    /\ active
    /\ seq < MaxSeq
    /\ seq' = seq + 1
    /\ controlSeqs' = controlSeqs \cup {seq + 1}
    /\ active' = FALSE
    /\ interrupted' = TRUE
    /\ UNCHANGED <<execEpoch, stateRev, consumedSeq, drafts, receipts, history>>

\* Worker 尝试在单会话事务内提交内存中的决策草稿。
\* 1. 若 propId 已存在回执且摘要一致，则幂等重放成功且不改变日志或 state_rev；
\* 2. 否则必须满足活跃态、exec_epoch 精确匹配、state_rev 精确匹配、以及 CommitBarrier 检查。
CommitProposal(w) ==
    /\ drafts[w].valid
    /\ LET d == drafts[w]
           prior == receipts[d.propId]
       IN
       IF prior.valid THEN
           \* 幂等重放：仅当摘要一致时放行，绝不重复推进 state_rev 或追加事件。
           /\ prior.digest = d.digest
           /\ drafts' = [drafts EXCEPT ![w] = NoDraft]
           /\ UNCHANGED <<seq, controlSeqs, execEpoch, stateRev, consumedSeq, active, interrupted, receipts, history>>
       ELSE
           /\ active
           /\ d.epoch = execEpoch
           /\ d.rev = stateRev
           /\ stateRev < MaxRev
           /\ seq < MaxSeq
           /\ d.consumed >= consumedSeq
           /\ d.consumed <= seq
           /\ (d.barrier = "ALL" \/ d.finish) => d.consumed = seq
           /\ d.barrier = "CONTROL" => (\A k \in controlSeqs : k <= d.consumed)
           /\ seq' = seq + 1
           /\ stateRev' = stateRev + 1
           /\ consumedSeq' = d.consumed
           /\ active' = ~d.finish
           /\ receipts' = [receipts EXCEPT ![d.propId] = [
                   valid    |-> TRUE,
                   digest   |-> d.digest,
                   stateRev |-> stateRev + 1,
                   seq      |-> seq + 1
              ]]
           /\ history' = Append(history, [
                   epoch     |-> d.epoch,
                   rev       |-> stateRev + 1,
                   consumed  |-> d.consumed,
                   barrier   |-> d.barrier,
                   finish    |-> d.finish,
                   commitSeq |-> seq + 1,
                   propId    |-> d.propId
              ])
           /\ drafts' = [drafts EXCEPT ![w] = NoDraft]
           /\ UNCHANGED <<controlSeqs, execEpoch, interrupted>>

\* 过期或冲突的草稿被 Worker 放弃重算。
DropDraft(w) ==
    /\ drafts[w].valid
    /\ drafts' = [drafts EXCEPT ![w] = NoDraft]
    /\ UNCHANGED <<seq, controlSeqs, execEpoch, stateRev, consumedSeq, active, interrupted, receipts, history>>

\* 执行已终结或达到有限模型检验的日志序号上界后的合法停驻。
Terminated ==
    /\ (~active \/ seq = MaxSeq)
    /\ UNCHANGED vars

Next ==
    \/ \E w \in Workers : WorkerTakeover(w)
    \/ \E w \in Workers, b \in Barriers, p \in PropIDs, dig \in Digests, fin \in BOOLEAN :
           DecideAtCurrent(w, b, p, dig, fin)
    \/ ExternalControlFact
    \/ ExternalNonControlFact
    \/ Interrupt
    \/ \E w \in Workers : CommitProposal(w)
    \/ \E w \in Workers : DropDraft(w)
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* 不变量 1：exec_epoch 单调非降、state_rev 严格连续递增，旧代次 Worker 永不越界提交。
FencedEpochCommit ==
    /\ Len(history) = stateRev
    /\ \A i \in 1..Len(history) :
           /\ history[i].rev = i
           /\ history[i].epoch <= execEpoch
           /\ (i > 1 => history[i].epoch >= history[i - 1].epoch)
           /\ (i > 1 => history[i].consumed >= history[i - 1].consumed)
           /\ (i > 1 => ~history[i - 1].finish)

\* 不变量 2：提交屏障严格成立——ALL/终结提交绝不跳过任何未消费事实，CONTROL 提交绝不跳过控制事实。
BarrierSafety ==
    \A i \in 1..Len(history) :
        LET h == history[i] IN
        /\ h.consumed < h.commitSeq
        /\ (h.barrier = "ALL" \/ h.finish) => h.consumed = h.commitSeq - 1
        /\ h.barrier = "CONTROL" => (\A k \in controlSeqs : k < h.commitSeq => k <= h.consumed)

\* 不变量 3：同一 proposal_id 在轨迹中至多提交一次，且与持久回执表完全一致。
IdempotentProposalReplay ==
    /\ \A i, j \in 1..Len(history) : i # j => history[i].propId # history[j].propId
    /\ \A i \in 1..Len(history) :
           /\ receipts[history[i].propId].valid
           /\ receipts[history[i].propId].stateRev = history[i].rev
           /\ receipts[history[i].propId].seq = history[i].commitSeq

=============================================================================
