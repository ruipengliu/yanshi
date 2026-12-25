------------------------ MODULE EventLogTombstone ------------------------
EXTENDS Naturals, Sequences

(*
  形式化模型：EventLog 连续序号追加与 Session/EndUser 双层墓碑防复活协议。
  对应实现：internal/kernel/eventlog、internal/kernel/lifecycle。
*)

CONSTANTS MaxSeq, Sessions

VARIABLES
    log,            \* [s \in Sessions -> Seq(Nat)] 已持久化的事件序号序列
    sesTombstone,   \* [s \in Sessions -> BOOLEAN] Session 墓碑
    euTombstone,    \* BOOLEAN：EndUser 级注销屏障
    inFlightWrite,  \* [s \in Sessions -> BOOLEAN] 已通过前置检查、尚未提交/复查的在途写
    purged          \* [s \in Sessions -> BOOLEAN] Janitor 已完成清理

vars == <<log, sesTombstone, euTombstone, inFlightWrite, purged>>

TypeOK ==
    /\ log \in [Sessions -> Seq(1..MaxSeq)]
    /\ sesTombstone \in [Sessions -> BOOLEAN]
    /\ euTombstone \in BOOLEAN
    /\ inFlightWrite \in [Sessions -> BOOLEAN]
    /\ purged \in [Sessions -> BOOLEAN]

Init ==
    /\ log = [s \in Sessions |-> <<>>]
    /\ sesTombstone = [s \in Sessions |-> FALSE]
    /\ euTombstone = FALSE
    /\ inFlightWrite = [s \in Sessions |-> FALSE]
    /\ purged = [s \in Sessions |-> FALSE]

StartWrite(s) ==
    /\ ~sesTombstone[s]
    /\ ~euTombstone
    /\ ~inFlightWrite[s]
    /\ Len(log[s]) < MaxSeq
    /\ inFlightWrite' = [inFlightWrite EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<log, sesTombstone, euTombstone, purged>>

CommitAndRecheck(s) ==
    /\ inFlightWrite[s]
    /\ IF sesTombstone[s] \/ euTombstone
       THEN \* 写入方先写后查命中墓碑，必须撤回或视为不可见
            /\ inFlightWrite' = [inFlightWrite EXCEPT ![s] = FALSE]
            /\ UNCHANGED <<log, sesTombstone, euTombstone, purged>>
       ELSE
            /\ log' = [log EXCEPT ![s] = Append(@, Len(@) + 1)]
            /\ inFlightWrite' = [inFlightWrite EXCEPT ![s] = FALSE]
            /\ UNCHANGED <<sesTombstone, euTombstone, purged>>

MarkSessionTombstone(s) ==
    /\ sesTombstone' = [sesTombstone EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<log, euTombstone, inFlightWrite, purged>>

MarkEndUserTombstone ==
    /\ euTombstone' = TRUE
    /\ UNCHANGED <<log, sesTombstone, inFlightWrite, purged>>

JanitorPurge(s) ==
    /\ sesTombstone[s] \/ euTombstone
    /\ ~inFlightWrite[s]
    /\ log' = [log EXCEPT ![s] = <<>>]
    /\ purged' = [purged EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<sesTombstone, euTombstone, inFlightWrite>>

Next ==
    \/ \E s \in Sessions : StartWrite(s)
    \/ \E s \in Sessions : CommitAndRecheck(s)
    \/ \E s \in Sessions : MarkSessionTombstone(s)
    \/ MarkEndUserTombstone
    \/ \E s \in Sessions : JanitorPurge(s)

Spec == Init /\ [][Next]_vars

\* 不变量 1：任何尚未清理的日志序号严格连续且单调递增。
ContiguousMonotonicSeq ==
    \A s \in Sessions :
        \A i \in 1..Len(log[s]) : log[s][i] = i

\* 不变量 2：已清理（purged）且墓碑生效的会话永不复活新事件。
NonResurrection ==
    \A s \in Sessions :
        purged[s] => (log[s] = <<>> /\ (sesTombstone[s] \/ euTombstone))

=============================================================================
