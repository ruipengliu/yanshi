--------------------------- MODULE OutboxWatermark ---------------------------
EXTENDS Naturals, Sequences

(*
  形式化模型：基于 PostgreSQL xid8 与 REPEATABLE READ 快照下限的无间隙 Outbox 水位流。
  对应实现：internal/kernel/outbox、internal/kernel/outbox/pgoutbox。
*)

CONSTANTS MaxXID

VARIABLES
    nextXID,      \* 1..(MaxXID+1)：下一个分配的事务 XID
    active,       \* SUBSET (1..MaxXID)：进行中尚未提交的事务
    committed,    \* SUBSET (1..MaxXID)：已提交但尚未清理的信封 XID
    floor,        \* Nat：已完成清理且游标不可再读取的下限水位
    pruneTarget,  \* Nat：正在清理的目标水位（0 表示无进行中清理）
    epoch,        \* Nat：流世代号（库恢复重建时递增）
    delivered,    \* SUBSET (1..MaxXID)：消费者已读取的 XID
    cursorXID,    \* Nat：消费者当前游标
    cursorEpoch   \* Nat：消费者游标所属世代

vars == <<nextXID, active, committed, floor, pruneTarget, epoch, delivered, cursorXID, cursorEpoch>>

MinActive ==
    IF active = {} THEN nextXID
    ELSE CHOOSE x \in active : \A y \in active : x <= y

TypeOK ==
    /\ nextXID \in 1..(MaxXID + 1)
    /\ active \subseteq 1..MaxXID
    /\ committed \subseteq 1..MaxXID
    /\ floor \in 0..MaxXID
    /\ pruneTarget \in 0..MaxXID
    /\ epoch \in Nat
    /\ delivered \subseteq 1..MaxXID
    /\ cursorXID \in 0..(MaxXID + 1)
    /\ cursorEpoch \in Nat

Init ==
    /\ nextXID = 1
    /\ active = {}
    /\ committed = {}
    /\ floor = 0
    /\ pruneTarget = 0
    /\ epoch = 1
    /\ delivered = {}
    /\ cursorXID = 0
    /\ cursorEpoch = 1

BeginTx ==
    /\ nextXID <= MaxXID
    /\ active' = active \cup {nextXID}
    /\ nextXID' = nextXID + 1
    /\ UNCHANGED <<committed, floor, pruneTarget, epoch, delivered, cursorXID, cursorEpoch>>

CommitTx(x) ==
    /\ x \in active
    /\ active' = active \ {x}
    /\ committed' = committed \cup {x}
    /\ UNCHANGED <<nextXID, floor, pruneTarget, epoch, delivered, cursorXID, cursorEpoch>>

ReadPage ==
    /\ cursorEpoch = epoch
    /\ cursorXID >= floor
    /\ (pruneTarget = 0 \/ cursorXID >= pruneTarget)
    /\ LET xmin == MinActive
           visible == {x \in committed : x >= cursorXID /\ x < xmin}
       IN /\ delivered' = delivered \cup visible
          /\ cursorXID' = IF xmin > cursorXID THEN xmin ELSE cursorXID
    /\ UNCHANGED <<nextXID, active, committed, floor, pruneTarget, epoch, cursorEpoch>>

StartPrune(t) ==
    /\ pruneTarget = 0
    /\ t > floor
    /\ t <= MinActive
    /\ pruneTarget' = t
    /\ UNCHANGED <<nextXID, active, committed, floor, epoch, delivered, cursorXID, cursorEpoch>>

FinishPrune ==
    /\ pruneTarget > 0
    /\ committed' = {x \in committed : x >= pruneTarget}
    /\ floor' = pruneTarget
    /\ pruneTarget' = 0
    /\ UNCHANGED <<nextXID, active, epoch, delivered, cursorXID, cursorEpoch>>

RotateEpoch ==
    /\ epoch' = epoch + 1
    /\ floor' = 0
    /\ pruneTarget' = 0
    /\ UNCHANGED <<nextXID, active, committed, delivered, cursorXID, cursorEpoch>>

Next ==
    \/ BeginTx
    \/ \E x \in active : CommitTx(x)
    \/ ReadPage
    \/ \E t \in 1..MaxXID : StartPrune(t)
    \/ FinishPrune
    \/ RotateEpoch

Spec == Init /\ [][Next]_vars

\* 不变量：对于同一世代且游标未落后于 floor/pruneTarget 的已提交信封，
\* 凡严格小于当前 cursorXID 的信封都已被 delivered，绝无乱序提交导致的静默空洞。
GaplessOrExplicitCursorExpiry ==
    (cursorEpoch = epoch /\ cursorXID >= floor /\ (pruneTarget = 0 \/ cursorXID >= pruneTarget)) =>
        \A x \in committed : (x < cursorXID /\ x >= floor) => x \in delivered

\* 仅用于有限模型检验约束世代上界，不改变 Spec 对任意世代重启的语义。
EpochBound == epoch <= 2

=============================================================================
