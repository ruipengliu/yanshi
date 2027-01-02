------------------------ MODULE EventLogTombstone ------------------------
EXTENDS Naturals, Sequences

(*
  形式化模型：多并发写入者下的 EventLog 连续序号追加与 Session/EndUser 双层墓碑防复活协议。
  对应实现：spi/storage.SessionTx（pgwiring / memstore）、internal/kernel/eventlog/pglog、
  internal/kernel/effect/pgeffect 与 internal/kernel/lifecycle/pglifecycle。

  关键改进：
  - 支持多个并发写入者（Writers）。
  - 移除 JanitorPurge 上的全知 ~inFlightWrite[s] 守卫！
  - 真实建模：
    1) 无锁前置检查（StartWrite）读取乐观 expectedSeq；
    2) 短期会话咨询锁（sessionLock[s]，仅覆盖单事务而非整个写流程）：
       - 路径 A（pglog.CommitBatch 盲追加路径与提交后双墓碑复核）：按乐观 seq 原子追加并可由后续复核撤回物理行；
       - 路径 B（SessionTx / pg.BeginLockedSessionTx / pgeffect.lockLiveSession / pglog 归档事务）：
         会话咨询锁内复核 Session/EndUser 双墓碑后再写入；
    3) 并发 MarkSessionTombstone、MarkEndUserTombstone（pglifecycle）与 JanitorPurge（不检查在途写，仅在清理事务内持 sessionLock[s]）。
*)

CONSTANTS
    MaxSeq,
    Sessions,
    Writers

VARIABLES
    log,               \* [s \in Sessions -> Seq(1..MaxSeq)] events 表中的物理事件序列
    sesTombstone,      \* [s \in Sessions -> BOOLEAN] Session 级墓碑
    euTombstone,       \* BOOLEAN：EndUser 级注销屏障
    purged,            \* [s \in Sessions -> BOOLEAN] Janitor 是否至少完成过一次清理
    sessionLock,       \* [s \in Sessions -> Writers \cup {"janitor", "none"}] PostgreSQL 会话级咨询锁
    writerState,       \* [w \in Writers -> {"idle", "prechecked", "appended_unverified"}]
    writerSession,     \* [w \in Writers -> Sessions \cup {"none"}]
    writerExpSeq,      \* [w \in Writers -> 0..MaxSeq]
    resurrectedCommit  \* [s \in Sessions -> BOOLEAN] 是否出现过清理完成后仍确认提交成功的写

vars == <<log, sesTombstone, euTombstone, purged, sessionLock, writerState, writerSession, writerExpSeq, resurrectedCommit>>

\* 对客户端可见的日志视图：墓碑写入即刻生效，物理行撤回前对外严格不可见。
VisibleLog(s) ==
    IF sesTombstone[s] \/ euTombstone THEN <<>> ELSE log[s]

TypeOK ==
    /\ log \in [Sessions -> Seq(1..MaxSeq)]
    /\ sesTombstone \in [Sessions -> BOOLEAN]
    /\ euTombstone \in BOOLEAN
    /\ purged \in [Sessions -> BOOLEAN]
    /\ sessionLock \in [Sessions -> (Writers \cup {"janitor", "none"})]
    /\ writerState \in [Writers -> {"idle", "prechecked", "appended_unverified"}]
    /\ writerSession \in [Writers -> (Sessions \cup {"none"})]
    /\ writerExpSeq \in [Writers -> 0..MaxSeq]
    /\ resurrectedCommit \in [Sessions -> BOOLEAN]

Init ==
    /\ log = [s \in Sessions |-> <<>>]
    /\ sesTombstone = [s \in Sessions |-> FALSE]
    /\ euTombstone = FALSE
    /\ purged = [s \in Sessions |-> FALSE]
    /\ sessionLock = [s \in Sessions |-> "none"]
    /\ writerState = [w \in Writers |-> "idle"]
    /\ writerSession = [w \in Writers |-> "none"]
    /\ writerExpSeq = [w \in Writers |-> 0]
    /\ resurrectedCommit = [s \in Sessions |-> FALSE]

\* 步骤 1：写入方无锁前置检查墓碑，并读取乐观 expectedSeq。
StartWrite(w, s) ==
    /\ writerState[w] = "idle"
    /\ ~sesTombstone[s]
    /\ ~euTombstone
    /\ Len(log[s]) < MaxSeq
    /\ writerState' = [writerState EXCEPT ![w] = "prechecked"]
    /\ writerSession' = [writerSession EXCEPT ![w] = s]
    /\ writerExpSeq' = [writerExpSeq EXCEPT ![w] = Len(log[s])]
    /\ UNCHANGED <<log, sesTombstone, euTombstone, purged, sessionLock, resurrectedCommit>>

\* 步骤 2A：乐观序号追加（对应 pglog.CommitBatch 乐观并发路径）：事务依赖 (session_id, seq) 唯一约束与 expectedSeq 检查；
\* 若在 StartWrite 与 Append 之间发生墓碑/清理，提交后将在 RecheckTombstone 中撤回物理行。
OptimisticAppend(w) ==
    /\ writerState[w] = "prechecked"
    /\ LET s == writerSession[w]
       IN /\ sessionLock[s] = "none"
          /\ IF Len(log[s]) = writerExpSeq[w] /\ Len(log[s]) < MaxSeq
             THEN /\ log' = [log EXCEPT ![s] = Append(@, Len(@) + 1)]
                  /\ writerState' = [writerState EXCEPT ![w] = "appended_unverified"]
                  /\ writerExpSeq' = [writerExpSeq EXCEPT ![w] = 0]
                  /\ UNCHANGED writerSession
             ELSE \* 并发冲突或因清理导致长度变化：返回 ErrConflict 并回到 idle
                  /\ writerState' = [writerState EXCEPT ![w] = "idle"]
                  /\ writerSession' = [writerSession EXCEPT ![w] = "none"]
                  /\ writerExpSeq' = [writerExpSeq EXCEPT ![w] = 0]
                  /\ UNCHANGED log
    /\ UNCHANGED <<sesTombstone, euTombstone, purged, sessionLock, resurrectedCommit>>

\* 步骤 2B：会话咨询锁内复核 Session/EndUser 双墓碑后写入（对应 SessionTx / pgeffect.lockLiveSession / pglog 归档提交）。
AdvisoryLockAppend(w) ==
    /\ writerState[w] = "prechecked"
    /\ LET s == writerSession[w]
       IN /\ sessionLock[s] = "none"
          /\ IF sesTombstone[s] \/ euTombstone
             THEN \* 锁内命中墓碑，直接拒绝写入
                  /\ writerState' = [writerState EXCEPT ![w] = "idle"]
                  /\ writerSession' = [writerSession EXCEPT ![w] = "none"]
                  /\ writerExpSeq' = [writerExpSeq EXCEPT ![w] = 0]
                  /\ UNCHANGED log
             ELSE IF Len(log[s]) = writerExpSeq[w] /\ Len(log[s]) < MaxSeq
                  THEN /\ log' = [log EXCEPT ![s] = Append(@, Len(@) + 1)]
                       /\ writerState' = [writerState EXCEPT ![w] = "appended_unverified"]
                       /\ writerExpSeq' = [writerExpSeq EXCEPT ![w] = 0]
                       /\ UNCHANGED writerSession
                  ELSE /\ writerState' = [writerState EXCEPT ![w] = "idle"]
                       /\ writerSession' = [writerSession EXCEPT ![w] = "none"]
                       /\ writerExpSeq' = [writerExpSeq EXCEPT ![w] = 0]
                       /\ UNCHANGED log
    /\ UNCHANGED <<sesTombstone, euTombstone, purged, sessionLock, resurrectedCommit>>

\* 步骤 3：提交后双墓碑复核（对应 pglifecycle / SessionTx 屏障复查）；命中墓碑立即撤回该 Session 的物理行。
RecheckTombstone(w) ==
    /\ writerState[w] = "appended_unverified"
    /\ LET s == writerSession[w]
       IN /\ sessionLock[s] = "none"
          /\ IF sesTombstone[s] \/ euTombstone
             THEN /\ log' = [log EXCEPT ![s] = <<>>]
                  /\ UNCHANGED resurrectedCommit
             ELSE /\ IF purged[s]
                     THEN resurrectedCommit' = [resurrectedCommit EXCEPT ![s] = TRUE]
                     ELSE UNCHANGED resurrectedCommit
                  /\ UNCHANGED log
          /\ writerState' = [writerState EXCEPT ![w] = "idle"]
          /\ writerSession' = [writerSession EXCEPT ![w] = "none"]
    /\ UNCHANGED <<sesTombstone, euTombstone, purged, sessionLock, writerExpSeq>>

\* 标记 Session 墓碑：不等待写入方或咨询锁，写入即刻对外生效。
MarkSessionTombstone(s) ==
    /\ ~sesTombstone[s]
    /\ sesTombstone' = [sesTombstone EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<log, euTombstone, purged, sessionLock, writerState, writerSession, writerExpSeq, resurrectedCommit>>

\* 标记 EndUser 级注销屏障：立即屏蔽该用户全部 Session。
MarkEndUserTombstone ==
    /\ ~euTombstone
    /\ euTombstone' = TRUE
    /\ UNCHANGED <<log, sesTombstone, purged, sessionLock, writerState, writerSession, writerExpSeq, resurrectedCommit>>

\* Janitor 分两步持锁清理（无任何全知 ~inFlightWrite[s] 守卫！）。
JanitorAcquireLock(s) ==
    /\ sesTombstone[s] \/ euTombstone
    /\ sessionLock[s] = "none"
    /\ sessionLock' = [sessionLock EXCEPT ![s] = "janitor"]
    /\ UNCHANGED <<log, sesTombstone, euTombstone, purged, writerState, writerSession, writerExpSeq, resurrectedCommit>>

JanitorPurge(s) ==
    /\ sesTombstone[s] \/ euTombstone
    /\ sessionLock[s] = "janitor"
    /\ log' = [log EXCEPT ![s] = <<>>]
    /\ purged' = [purged EXCEPT ![s] = TRUE]
    /\ sessionLock' = [sessionLock EXCEPT ![s] = "none"]
    /\ UNCHANGED <<sesTombstone, euTombstone, writerState, writerSession, writerExpSeq, resurrectedCommit>>

Next ==
    \/ \E w \in Writers : \E s \in Sessions : StartWrite(w, s)
    \/ \E w \in Writers : OptimisticAppend(w)
    \/ \E w \in Writers : AdvisoryLockAppend(w)
    \/ \E w \in Writers : RecheckTombstone(w)
    \/ \E s \in Sessions : MarkSessionTombstone(s)
    \/ MarkEndUserTombstone
    \/ \E s \in Sessions : JanitorAcquireLock(s)
    \/ \E s \in Sessions : JanitorPurge(s)

Spec == Init /\ [][Next]_vars

\* 不变量 1：任何时刻物理日志（以及可见日志）的序号都严格连续且从 1 单调递增。
ContiguousMonotonicSeq ==
    \A s \in Sessions :
        \A i \in 1..Len(log[s]) : log[s][i] = i

\* 不变量 2：一旦 Session 已被墓碑标记并清理（purged）：
\* 1) 墓碑持续生效；
\* 2) 可见日志永远为空（无复活的可见事件）；
\* 3) 没有任何写入能在复查阶段误判成功提交（~resurrectedCommit）；
\* 4) 当所有在途待复查写入完成 RecheckTombstone 撤回后，物理日志也为空。
NonResurrection ==
    \A s \in Sessions :
        purged[s] =>
            /\ (sesTombstone[s] \/ euTombstone)
            /\ VisibleLog(s) = <<>>
            /\ ~resurrectedCommit[s]
            /\ ((\A w \in Writers : ~(writerSession[w] = s /\ writerState[w] = "appended_unverified"))
                => log[s] = <<>>)

=============================================================================
