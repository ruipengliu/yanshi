// -*- mode: Bluespec; -*-
/**
 * 统一提交与三正交轴效果账本（架构总纲 §4.1、§4.2、§8.2–§8.4、§9.3，ADR-0073、ADR-0015）。
 *
 * 一个 Session、一个逻辑执行、两个 Worker 和两个并发决定槽。每个提案至多携带一个高危意图，
 * 效果 ID 由提案 ID 派生。快照正文用不透明令牌表示，提案正文的结构相等抽象为摘要相等。
 * 日志序号计所有持久推进，事实游标只计 L1 可消费的事实。每个事实带连续位置，控制事实还更新
 * 最近控制事实的位置。两种计数都独立于只在接受提案时增长的 state_rev。
 *
 * 去重窗口与查询期限各由一次环境动作推进，不模拟退避算法。接收方保留已接手的投递和证据，
 * 因此在关闭或删除后仍可尝试回调。可信矛盾证据由独立核查来源提交。模型检验协议状态转换，
 * 数据库实现与真实 Go 轨迹回放留给实现阶段。
 */
module unified_commit_effects {
  const MUTANT: str

  pure val IDS = Set(1, 2)
  pure val SLOTS = Set(1, 2)
  pure val RECEIVER_MODES = Set("KEYED_RETRY", "POLL_BY_EFFECT_ID", "NONE")
  pure val KINDS = Set("progress", "wait", "done", "effect")

  type Proposal = {
    proposal_id: int, exec_epoch: int, worker: int, expected_state_rev: int,
    consumed_seq: int, facts_through: int, snapshot: int, kind: str,
    barrier: str, receiver_mode: str, mandatory_known: bool,
  }
  pure val NO_PROPOSAL: Proposal = {
    proposal_id: 0, exec_epoch: 0, worker: 0, expected_state_rev: 0,
    consumed_seq: 0, facts_through: 0, snapshot: 0, kind: "progress",
    barrier: "state_only", receiver_mode: "NONE", mandatory_known: true,
  }

  type Receipt = { proposal: Proposal, accepted_seq: int, effect_id: int }
  pure val NO_RECEIPT: Receipt = { proposal: NO_PROPOSAL, accepted_seq: 0, effect_id: 0 }
  type Reply = { code: str, receipt: Receipt }

  type Evidence = { source: str, verdict: str }
  pure val NO_EVIDENCE: Evidence = { source: "", verdict: "" }
  pure val LOCAL_CANCEL: Evidence = { source: "ledger", verdict: "not_dispatched" }
  pure val CANCEL_PROOF: Evidence = { source: "adapter_cancel", verdict: "not_dispatched" }

  type Effect = {
    dispatch_stage: str, outcome_knowledge: str, cancel_disposition: str,
    receiver_mode: str, command_digest: int, approval_seq: int, delivery_no: int, recovery_open: bool,
    receipt_lost: bool, evidence: Set[Evidence],
  }
  pure val NO_EFFECT: Effect = {
    dispatch_stage: "absent", outcome_knowledge: "pending", cancel_disposition: "none",
    receiver_mode: "NONE", command_digest: 0, approval_seq: 0, delivery_no: 0, recovery_open: true,
    receipt_lost: false, evidence: Set(),
  }

  // 接收方状态在 Session 存储之外。重投递增网络投递计数，命中去重时复用原操作。
  type Receiver = { last_delivery: int, executions: int, verdict: str }
  pure val NO_RECEIVER: Receiver = { last_delivery: 0, executions: 0, verdict: "" }

  type Notice = (int, str, Evidence)
  type Store = {
    owner: int, exec_epoch: int, state_rev: int, event_seq: int, snapshot: int,
    consumed_seq: int, facts_through: int, last_control_seq: int,
    queue: str, dirty: bool, lease_facts_through: int, park_rev: int, park_epoch: int,
    receipts: int -> Receipt, effects: int -> Effect, outbox: Set[Notice],
  }
  pure val EMPTY_STORE: Store = {
    owner: 0, exec_epoch: 0, state_rev: 0, event_seq: 0, snapshot: 0,
    consumed_seq: 0, facts_through: 0, last_control_seq: 0,
    queue: "absent", dirty: false, lease_facts_through: 0, park_rev: 0, park_epoch: 0,
    receipts: IDS.mapBy(_ => NO_RECEIPT), effects: IDS.mapBy(_ => NO_EFFECT), outbox: Set(),
  }

  // 接受时记录实际权威和屏障所见事实，便于在接管和后续提交之后仍能核对历史。
  type Acceptance = {
    receipt: Receipt, epoch: int, owner: int, prior_rev: int, prior_consumed: int,
    facts_through: int, last_control_seq: int,
  }
  type Monitor = {
    acceptances: List[Acceptance], lost_replies: Set[int], seen: Set[str],
    unauthorized_send: bool, unsafe_retry: bool, evidence: int -> Set[Evidence],
    closed_store: Store, late_notices: Set[Notice], frozen_store: Store,
  }

  // 原文、来源 Run、消费水位与摘要已由 L0 核对，固定原文的参数摘要为 11。
  type SourceWrite = { live: bool, started_params: int, writes: Set[(int, int, bool)] }

  type World = {
    lifecycle: str, store: Store, proposals: int -> Proposal, reply: Reply,
    receivers: int -> Receiver, monitor: Monitor, source_write: SourceWrite,
  }
  var world: World

  val s = world.store
  val m = world.monitor
  val isOpen = world.lifecycle == "open"
  val isClosed = world.lifecycle == "closed"
  val tombstoned = world.lifecycle == "deleting" or world.lifecycle == "deleted"
  def effect(id: int): Effect = s.effects.get(id)
  def receiver(id: int): Receiver = world.receivers.get(id)

  action init = world' = {
    lifecycle: "open",
    store: { ...EMPTY_STORE, owner: 1, exec_epoch: 1, queue: "leased" },
    proposals: SLOTS.mapBy(_ => NO_PROPOSAL),
    reply: { code: "", receipt: NO_RECEIPT },
    receivers: IDS.mapBy(_ => NO_RECEIVER),
    source_write: { live: true, started_params: 0, writes: Set() },
    monitor: {
      acceptances: List(), lost_replies: Set(), seen: Set(),
      unauthorized_send: false, unsafe_retry: false,
      evidence: IDS.mapBy(_ => Set()), closed_store: EMPTY_STORE,
      late_notices: Set(), frozen_store: EMPTY_STORE,
    },
  }

  action stutter = world' = world

  // 唤醒与新事实同一步持久化。租约期间的新事实通过 dirty 交给 Park。
  pure def appendFact(store: Store, control: bool): Store = {
    val seq = store.facts_through + 1
    {
      ...store, event_seq: store.event_seq + 1, facts_through: seq,
      last_control_seq: if (control) seq else store.last_control_seq,
      queue: if (store.queue == "leased") "leased" else "ready",
      dirty: store.queue == "leased",
    }
  }

  action inputFact(control: bool): bool = all {
    isOpen,
    world' = { ...world, store: appendFact(s, control) },
  }

  action claim: bool = all {
    isOpen,
    Set("ready", "leased").contains(s.queue),
    world' = { ...world, store: {
      ...s, owner: 3 - s.owner, exec_epoch: s.exec_epoch + 1, event_seq: s.event_seq + 1,
      queue: "leased", dirty: false, lease_facts_through: s.facts_through,
    } },
  }

  val canPark = s.park_rev == s.state_rev and s.park_epoch == s.exec_epoch

  action park: bool = all {
    isOpen, s.queue == "leased", canPark,
    world' = {
      ...world,
      store: { ...s, dirty: false, queue: if (s.dirty and MUTANT != "lose_wake_on_park") "ready" else "parked" },
      monitor: { ...m, seen: if (s.dirty and s.consumed_seq < s.facts_through)
        m.seen.union(Set("park_raced_with_fact")) else m.seen },
    },
  }

  // Decide 固定读取上界与执行版本。两个槽可并发计算，接管不撤销已在途的客户端请求。
  action decide(slot: int, id: int, kind: str, mode: str, snapshot: int): bool = all {
    isOpen, s.queue == "leased", not(canPark),
    world' = { ...world, proposals: world.proposals.set(slot, {
      proposal_id: id, exec_epoch: s.exec_epoch, worker: s.owner, expected_state_rev: s.state_rev,
      consumed_seq: s.facts_through, facts_through: s.facts_through,
      snapshot: snapshot, kind: kind, barrier: "state_only", receiver_mode: mode,
      mandatory_known: true,
    }) },
  }

  // 独立的提交入口也接收未处理完事实、游标越界或未知强制约束的提案。
  action amendProposal(slot: int, consumed: int, barrier: str, known: bool): bool = {
    val p = world.proposals.get(slot)
    all {
      isOpen, p.proposal_id != 0,
      world' = { ...world, proposals: world.proposals.set(slot,
        { ...p, consumed_seq: consumed, barrier: barrier, mandatory_known: known }) },
    }
  }

  pure def strongBarrier(p: Proposal): bool =
    p.kind == "done" or p.kind == "wait" or p.barrier == "no_unconsumed_facts"

  def rejectReason(p: Proposal): str =
    if (s.queue != "leased" or (MUTANT != "skip_fencing" and
        (p.exec_epoch != s.exec_epoch or p.worker != s.owner))) "stale_authority"
    else if (p.expected_state_rev != s.state_rev) "stale_revision"
    else if (not(p.mandatory_known)) "unknown_mandatory"
    else if (p.consumed_seq < s.consumed_seq or p.consumed_seq > p.facts_through) "invalid_cursor"
    else if (strongBarrier(p) and p.consumed_seq < s.facts_through) "unconsumed_facts"
    else if (p.kind == "effect" and p.consumed_seq < s.last_control_seq) "unconsumed_control"
    else ""

  action reply(code: str, receipt: Receipt, observation: str): bool = world' = {
    ...world, reply: { code: code, receipt: receipt },
    monitor: { ...m, seen: m.seen.union(Set(observation)) },
  }

  action accept(p: Proposal, lose_reply: bool): bool = {
    val id = p.proposal_id
    val seq = s.event_seq + 1
    val rev = s.state_rev + 1
    val receipt: Receipt = { proposal: p, accepted_seq: seq, effect_id: if (p.kind == "effect") id else 0 }
    val parkAfterCommit = p.kind == "wait" or p.kind == "done"
    val entry: Acceptance = {
      receipt: receipt, epoch: s.exec_epoch, owner: s.owner, prior_rev: s.state_rev,
      prior_consumed: s.consumed_seq, facts_through: s.facts_through, last_control_seq: s.last_control_seq,
    }
    world' = {
      ...world,
      store: {
        ...s, receipts: s.receipts.set(id, receipt), event_seq: seq, state_rev: rev,
        snapshot: p.snapshot, consumed_seq: p.consumed_seq,
        outbox: s.outbox.union(Set((id, "proposal_accepted", NO_EVIDENCE))),
        park_rev: if (parkAfterCommit) rev else s.park_rev,
        park_epoch: if (parkAfterCommit) s.exec_epoch else s.park_epoch,
        effects: if (receipt.effect_id == 0) s.effects else s.effects.set(id, {
          ...NO_EFFECT, dispatch_stage: "planned", receiver_mode: p.receiver_mode, command_digest: p.snapshot,
        }),
      },
      reply: if (lose_reply) { code: "lost", receipt: NO_RECEIPT } else { code: "accepted", receipt: receipt },
      monitor: {
        ...m, acceptances: m.acceptances.append(entry),
        lost_replies: if (lose_reply) m.lost_replies.union(Set(id)) else m.lost_replies,
        seen: if (p.kind == "progress" and p.consumed_seq < s.last_control_seq)
          m.seen.union(Set("progress_with_unconsumed_control")) else m.seen,
      },
    }
  }

  // 删除与关闭先于写入。存续期的原回执查询先于 fencing 与修订校验。
  action submit(slot: int, lose_reply: bool): bool = {
    val p = world.proposals.get(slot)
    all {
      p.proposal_id != 0,
      if (tombstoned) reply("deleted", NO_RECEIPT, "submit_after_delete")
      else if (isClosed) reply("closed", NO_RECEIPT, "submit_after_close")
      else {
        val saved = s.receipts.get(p.proposal_id)
        if (saved.accepted_seq != 0)
          if (saved.proposal == p)
            reply("duplicate", saved, if (m.lost_replies.contains(p.proposal_id))
              "replayed_lost_acceptance" else "duplicate")
          else reply("id_conflict", NO_RECEIPT, "id_conflict")
        else {
          val rejection = rejectReason(p)
          if (rejection == "") accept(p, lose_reply)
          else reply(rejection, NO_RECEIPT,
            if (rejection == "stale_authority" and p.exec_epoch < s.exec_epoch and s.queue == "leased")
              "fenced_stale_epoch" else rejection)
        }
      },
    }
  }

  pure def withEffect(store: Store, id: int, e: Effect): Store =
    { ...store, effects: store.effects.set(id, e), event_seq: store.event_seq + 1 }

  // 高危意图在批准前没有派发资格。命令摘要在创建账本时固定，到派发时仍是同一摘要。
  action prepare(id: int): bool = {
    val e = effect(id)
    all {
      isOpen, e.dispatch_stage == "planned", e.cancel_disposition == "none",
      world' = { ...world, store: withEffect(s, id, { ...e, dispatch_stage: "awaiting_approval" }) },
    }
  }

  action approve(id: int, digest: int): bool = {
    val e = effect(id)
    all {
      isOpen, e.dispatch_stage == "awaiting_approval", e.cancel_disposition == "none",
      digest == e.command_digest,
      world' = { ...world, store: withEffect(s, id, {
        ...e, dispatch_stage: "ready", approval_seq: s.event_seq + 1,
      }) },
    }
  }

  action startDispatch(id: int): bool = {
    val e = effect(id)
    all {
      isOpen, e.cancel_disposition == "none",
      e.dispatch_stage == "ready" or (MUTANT == "dispatch_without_approval" and e.dispatch_stage == "awaiting_approval"),
      world' = { ...world, store: withEffect(s, id, { ...e, dispatch_stage: "dispatch_started", delivery_no: 1 }) },
    }
  }

  pure def keyedWindow(e: Effect): bool =
    e.receiver_mode == "KEYED_RETRY" and e.recovery_open and e.cancel_disposition == "none"

  pure def safelyRetry(e: Effect): bool =
    keyedWindow(e) and e.outcome_knowledge == "pending" and e.receipt_lost

  // 投递号先落盘，外部发送另一步完成。重投复用稳定的 effect_id 与不可变命令。
  action retry(id: int): bool = {
    val e = effect(id)
    all {
      isOpen, e.dispatch_stage == "dispatch_started", e.delivery_no == 1, e.receipt_lost,
      safelyRetry(e) or (MUTANT == "blind_retry_after_unknown" and e.outcome_knowledge == "unknown"),
      world' = {
        ...world,
        store: withEffect(s, id, { ...e, delivery_no: e.delivery_no + 1, receipt_lost: false }),
        monitor: { ...m, unsafe_retry: m.unsafe_retry or not(safelyRetry(e)) },
      },
    }
  }

  def acceptedIntent(id: int, e: Effect): bool = {
    val r = s.receipts.get(id)
    r.accepted_seq > 0 and r.effect_id == id and r.proposal.kind == "effect" and
      r.proposal.receiver_mode == e.receiver_mode and r.proposal.snapshot == e.command_digest
  }

  // 审批序号是不可变命令的持久凭证，必须在接受之后落盘。
  def approvedIntent(id: int, e: Effect): bool =
    e.approval_seq > s.receipts.get(id).accepted_seq and e.approval_seq <= s.event_seq

  pure def allowsSend(e: Effect): bool =
    e.outcome_knowledge == "pending" and not(e.receipt_lost) and e.cancel_disposition == "none" and
      (e.delivery_no == 1 or keyedWindow(e))

  action send(id: int, verdict: str): bool = {
    val e = effect(id)
    val r = receiver(id)
    val safeSend = allowsSend(e)
    val deduped = r.executions > 0 and keyedWindow(e)
    all {
      isOpen, e.dispatch_stage == "dispatch_started", e.delivery_no > r.last_delivery,
      safeSend or (MUTANT == "blind_retry_after_unknown" and e.delivery_no > 1 and e.outcome_knowledge == "unknown"),
      world' = {
        ...world,
        receivers: world.receivers.set(id, {
          last_delivery: e.delivery_no, executions: if (deduped) r.executions else r.executions + 1,
          verdict: if (deduped) r.verdict else verdict,
        }),
        monitor: { ...m,
          unauthorized_send: m.unauthorized_send or not(isOpen and acceptedIntent(id, e) and approvedIntent(id, e)),
          unsafe_retry: m.unsafe_retry or (e.delivery_no > 1 and not(safeSend)),
          seen: if (deduped) m.seen.union(Set("keyed_redelivery")) else m.seen,
        },
      },
    }
  }

  pure def pollWindow(e: Effect): bool = e.receiver_mode == "POLL_BY_EFFECT_ID" and e.recovery_open

  pure def putUnknown(store: Store, id: int, e: Effect): Store =
    appendFact({
      ...store,
      effects: store.effects.set(id, { ...e, outcome_knowledge: "unknown" }),
      outbox: store.outbox.union(Set((id, "effect_unknown", NO_EVIDENCE))),
    }, false)

  action loseReceipt(id: int): bool = {
    val e = effect(id)
    val lost = { ...e, receipt_lost: true }
    all {
      isOpen, e.dispatch_stage == "dispatch_started", e.outcome_knowledge == "pending", not(e.receipt_lost),
      world' = { ...world, store:
        if (MUTANT == "timeout_as_failed")
          withEffect(s, id, { ...lost, outcome_knowledge: "failed_confirmed" })
        else if (keyedWindow(e) or pollWindow(e)) withEffect(s, id, lost)
        else putUnknown(s, id, lost) },
    }
  }

  action expireRecovery(id: int): bool = {
    val e = effect(id)
    val expired = { ...e, recovery_open: false }
    all {
      isOpen, e.dispatch_stage == "dispatch_started", e.outcome_knowledge == "pending",
      e.receiver_mode != "NONE", e.recovery_open,
      world' = { ...world, store:
        if (e.receipt_lost) putUnknown(s, id, expired) else withEffect(s, id, expired) },
    }
  }

  pure def knowsSuccess(proofs: Set[Evidence]): bool = proofs.exists(p => p.verdict == "succeeded")
  pure def knowsFailure(proofs: Set[Evidence]): bool =
    proofs.exists(p => Set("failed_confirmed", "not_dispatched").contains(p.verdict))

  pure def resolve(proofs: Set[Evidence]): str =
    if (knowsSuccess(proofs))
      if (knowsFailure(proofs)) "conflicted_review" else "succeeded"
    else "failed_confirmed"

  action requestCancel(id: int): bool = {
    val e = effect(id)
    val afterStart = e.dispatch_stage == "dispatch_started"
    val cancelled = if (afterStart) { ...e, cancel_disposition: "cancel_requested" } else {
      ...e, outcome_knowledge: "failed_confirmed",
      cancel_disposition: "cancelled_before_dispatch", evidence: Set(LOCAL_CANCEL),
    }
    val withCancel = appendFact({ ...s, effects: s.effects.set(id, cancelled) }, true)
    all {
      isOpen, Set("planned", "awaiting_approval", "ready", "dispatch_started").contains(e.dispatch_stage),
      e.cancel_disposition == "none",
      world' = {
        ...world,
        store: if (afterStart and e.outcome_knowledge == "pending" and e.receipt_lost and not(pollWindow(e)))
          putUnknown(withCancel, id, cancelled) else withCancel,
        monitor: if (afterStart) m else { ...m, evidence: m.evidence.set(id, Set(LOCAL_CANCEL)) },
      },
    }
  }

  // 关闭后只允许为已经开始派发的效果追加证据和同事务 Outbox，不推进 L1 的事实游标。
  action recordEvidence(id: int, proof: Evidence): bool = {
    val e = effect(id)
    val r = receiver(id)
    val proofs = e.evidence.union(Set(proof))
    val outcome = resolve(proofs)
    val notice: Notice = (id, if (isClosed) "effect_reconciled_after_close" else "effect_reconciled", proof)
    val observed = {
      ...e,
      outcome_knowledge: if (MUTANT == "overwrite_conflict" and outcome == "conflicted_review")
        resolve(Set(proof)) else outcome,
      evidence: proofs,
      cancel_disposition: if (proof == CANCEL_PROOF) "cancellation_acknowledged" else e.cancel_disposition,
    }
    if (tombstoned) {
      // 变体模拟回调入口仅凭接收方关联信息 upsert 已被清扫的账本。
      if (MUTANT == "resurrect_after_delete" and world.lifecycle == "deleted" and r.executions > 0)
        world' = { ...world, store: withEffect(s, id, { ...observed, dispatch_stage: "dispatch_started" }) }
      else {
        val reason = if (world.lifecycle == "deleted") "late_receipt_refused_after_sweep"
          else "late_receipt_refused_by_tombstone"
        reply("deleted", NO_RECEIPT, reason)
      }
    } else all {
      e.dispatch_stage == "dispatch_started", not(e.evidence.contains(proof)),
      world' = {
        ...world,
        store: if (isClosed) withEffect({ ...s, outbox: s.outbox.union(Set(notice)) }, id, observed)
          else appendFact({ ...s, effects: s.effects.set(id, observed), outbox: s.outbox.union(Set(notice)) }, false),
        monitor: {
          ...m, evidence: m.evidence.set(id, m.evidence.get(id).union(Set(proof))),
          late_notices: if (isClosed) m.late_notices.union(Set(notice)) else m.late_notices,
          seen: if (e.receiver_mode == "NONE" and e.outcome_knowledge == "unknown" and proof.source == "callback")
            m.seen.union(Set("none_unknown_then_receipt"))
          else if (proof.source == "poll" and e.outcome_knowledge == "pending")
            m.seen.union(Set("poll_converged"))
          else m.seen,
        },
      },
    }
  }

  action receiveReceipt(id: int): bool = all {
    receiver(id).executions > 0,
    recordEvidence(id, { source: "callback", verdict: receiver(id).verdict }),
  }

  action poll(id: int): bool = all {
    not(tombstoned), pollWindow(effect(id)),
    effect(id).receipt_lost or (isClosed and effect(id).outcome_knowledge == "pending"),
    receiver(id).executions > 0,
    recordEvidence(id, { source: "poll", verdict: receiver(id).verdict }),
  }

  action receiveCancelProof(id: int): bool = all {
    effect(id).cancel_disposition == "cancel_requested", receiver(id).executions == 0,
    recordEvidence(id, CANCEL_PROOF),
  }

  // 独立核查可能提交与接收方回执矛盾的可信终局证据。
  action receiveContraryEvidence(id: int): bool = {
    val r = receiver(id)
    all {
      r.executions > 0, effect(id).evidence.contains({ source: "callback", verdict: r.verdict }),
      recordEvidence(id, { source: "audit",
        verdict: if (r.verdict == "succeeded") "failed_confirmed" else "succeeded" }),
    }
  }

  action closeSession: bool = {
    val closed = { ...s, queue: "closed", dirty: false, event_seq: s.event_seq + 1 }
    all {
      isOpen,
      world' = { ...world, lifecycle: "closed", store: closed, monitor: { ...m, closed_store: closed } },
    }
  }

  action markDeleting: bool = all {
    not(tombstoned),
    world' = { ...world, lifecycle: "deleting", monitor: { ...m, frozen_store: s } },
  }

  action sweep: bool = all {
    world.lifecycle == "deleting",
    world' = { ...world, lifecycle: "deleted", store: EMPTY_STORE },
  }

  // ---- 并发交错 ----

  def uncancelledAt(stage: str): Set[int] = IDS.filter(id => {
    val e = effect(id)
    e.dispatch_stage == stage and e.cancel_disposition == "none"
  })

  val plannedEffects = uncancelledAt("planned")
  val awaitingApproval = uncancelledAt("awaiting_approval")
  val readyEffects = uncancelledAt("ready")
  val dispatchCandidates = if (MUTANT == "dispatch_without_approval") readyEffects.union(awaitingApproval) else readyEffects
  val startedEffects = IDS.filter(id => effect(id).dispatch_stage == "dispatch_started")
  val contactedEffects = IDS.filter(id => receiver(id).executions > 0)
  val proposalsInFlight = SLOTS.filter(slot => world.proposals.get(slot).proposal_id != 0)

  val eligibleProposals = proposalsInFlight.filter(slot => {
    val p = world.proposals.get(slot)
    s.receipts.get(p.proposal_id).accepted_seq == 0 and rejectReason(p) == ""
  })

  val toDispatch = plannedEffects.union(awaitingApproval).union(readyEffects).union(startedEffects.filter(id => {
    val e = effect(id)
    (allowsSend(e) and e.delivery_no > receiver(id).last_delivery) or (e.delivery_no == 1 and safelyRetry(e))
  }))

  action advanceDispatch(id: int): bool = {
    val e = effect(id)
    if (e.dispatch_stage == "planned") prepare(id)
    else if (e.dispatch_stage == "awaiting_approval") approve(id, e.command_digest)
    else if (e.dispatch_stage == "ready") startDispatch(id)
    else if (e.delivery_no == 1 and safelyRetry(e)) retry(id)
    else {
      nondet verdict = Set("succeeded", "failed_confirmed").oneOf()
      send(id, verdict)
    }
  }

  // 部分调度优先推进已具备前置条件的提交和派发，以便 50 步内经常走完重投与对账。
  // 其他调度仍允许所有角色竞争，包括在尚无效果时关闭或删除。
  action step = {
    nondet priority = 1.to(4).oneOf()
    if (isOpen and priority <= 2 and toDispatch.size() > 0) {
      nondet id = toDispatch.oneOf()
      advanceDispatch(id)
    } else if (isOpen and priority <= 2 and eligibleProposals.size() > 0) {
      nondet slot = eligibleProposals.oneOf()
      nondet lose_reply = Set(true, false).oneOf()
      submit(slot, lose_reply)
    } else interleave
  }

  action startSourceWrite(source_run: int, params: int): bool = all {
    isOpen, world.source_write.live, world.source_write.started_params == 0,
    source_run == 1, params == 11,
    world' = { ...world, source_write: { ...world.source_write, started_params: params } },
  }

  action withdrawSource: bool = all {
    isOpen, world.source_write.live,
    world' = { ...world, source_write: { ...world.source_write, live: false } },
  }

  action writeBoundMemory(params: int): bool = {
    val source = world.source_write
    val valid = source.live and params == source.started_params
    all {
      isOpen, source.started_params != 0,
      valid or MUTANT == "reuse_source_binding_with_changed_params",
      world' = { ...world, source_write: {
        ...source, writes: source.writes.union(Set((params, source.started_params, source.live))),
      } },
    }
  }

  val ApprovalFreeMemoryHasMatchingSource = world.source_write.writes.forall(write =>
    write._1 == write._2 and write._3)

  action interleave = any {
    { nondet source_run = Set(1, 2).oneOf() nondet digest = Set(11, 22).oneOf() startSourceWrite(source_run, digest) },
    withdrawSource,
    { nondet params = Set(11, 22).oneOf() writeBoundMemory(params) },
    {
      nondet slot = SLOTS.oneOf()
      nondet id = IDS.oneOf()
      nondet kind = KINDS.oneOf()
      nondet mode = RECEIVER_MODES.oneOf()
      nondet snapshot = Set(1, 2).oneOf()
      decide(slot, id, kind, mode, snapshot)
    },
    {
      nondet slot = proposalsInFlight.oneOf()
      nondet lose_reply = Set(true, false).oneOf()
      submit(slot, lose_reply)
    },
    {
      nondet slot = proposalsInFlight.oneOf()
      val p = world.proposals.get(slot)
      nondet cursor = Set(s.consumed_seq, p.facts_through + 1).oneOf()
      nondet known = Set(true, false).oneOf()
      amendProposal(slot, cursor, "no_unconsumed_facts", known)
    },
    { nondet id = plannedEffects.oneOf() prepare(id) },
    { nondet id = awaitingApproval.oneOf() approve(id, effect(id).command_digest) },
    { nondet id = dispatchCandidates.oneOf() startDispatch(id) },
    {
      nondet id = startedEffects.oneOf()
      nondet verdict = Set("succeeded", "failed_confirmed").oneOf()
      send(id, verdict)
    },
    { nondet id = startedEffects.oneOf() any { loseReceipt(id), retry(id) } },
    { nondet id = startedEffects.oneOf() poll(id) },
    { nondet id = contactedEffects.oneOf() any { receiveReceipt(id), receiveContraryEvidence(id) } },
    { nondet id = startedEffects.oneOf() receiveCancelProof(id) },
    {
      nondet gate = 1.to(4).oneOf()
      nondet id = plannedEffects.union(awaitingApproval).union(readyEffects).union(startedEffects).oneOf()
      all { gate == 1, requestCancel(id) }
    },
    {
      nondet gate = 1.to(5).oneOf()
      nondet id = startedEffects.oneOf()
      all { gate == 1, expireRecovery(id) }
    },
    { nondet control = Set(true, false).oneOf() inputFact(control) },
    claim,
    park,
    {
      nondet gate = 1.to(10).oneOf()
      all {
        gate == 1 or (contactedEffects.size() > 0 and gate <= 3),
        any { closeSession, markDeleting },
      }
    },
    sweep,
    all { not(isOpen), stutter },
  }

  // ---- 安全性质 ----

  val NoDispatchWithoutAcceptedIntent = not(m.unauthorized_send) and
    IDS.forall(id => {
      val e = effect(id)
      and {
        e.dispatch_stage != "absent" implies acceptedIntent(id, e),
        (world.lifecycle != "deleted" and receiver(id).executions > 0) implies and {
          e.dispatch_stage == "dispatch_started",
          acceptedIntent(id, e),
          approvedIntent(id, e),
        },
      }
    })

  val AtMostOneAcceptance = and {
    (world.lifecycle != "deleted") implies s.state_rev == m.acceptances.length(),
    IDS.forall(id => {
      val commits = m.acceptances.select(a => a.receipt.proposal.proposal_id == id)
      val persisted = s.receipts.get(id)
      and {
        commits.length() <= 1,
        (world.lifecycle != "deleted") implies and {
          persisted == commits.foldl(NO_RECEIPT, (_, a) => a.receipt),
          persisted.accepted_seq != 0 implies s.outbox.contains((id, "proposal_accepted", NO_EVIDENCE)),
          persisted.effect_id != 0 implies effect(id).dispatch_stage != "absent",
        },
      }
    }),
  }

  val NoStaleAuthority = m.acceptances.indices().forall(i => {
    val a = m.acceptances[i]
    val p = a.receipt.proposal
    p.exec_epoch == a.epoch and p.worker == a.owner and p.expected_state_rev == a.prior_rev and a.prior_rev == i
  })

  val CommitBarriersHold = m.acceptances.indices().forall(i => {
    val a = m.acceptances[i]
    val p = a.receipt.proposal
    and {
      p.mandatory_known,
      a.prior_consumed <= p.consumed_seq and p.consumed_seq <= p.facts_through,
      strongBarrier(p) implies p.consumed_seq == a.facts_through,
      p.kind == "effect" implies p.consumed_seq >= a.last_control_seq,
    }
  })

  val NoBlindRetryAfterUnknown = not(m.unsafe_retry) and IDS.forall(id => receiver(id).executions <= 1)

  val LateReceiptPreservesTruth = world.lifecycle != "deleted" implies IDS.forall(id => {
    val e = effect(id)
    val r = receiver(id)
    val proofs = m.evidence.get(id)
    val conflicted = knowsSuccess(proofs) and knowsFailure(proofs)
    val hasReceiverProof = proofs.exists(p => Set("callback", "poll").contains(p.source))
    and {
      e.evidence == proofs,
      if (proofs.size() == 0) Set("pending", "unknown").contains(e.outcome_knowledge)
      else not(conflicted) implies
        e.outcome_knowledge == (if (hasReceiverProof) r.verdict else resolve(proofs)),
      Set("cancelled_before_dispatch", "cancellation_acknowledged").contains(e.cancel_disposition)
        implies r.executions == 0,
      (e.cancel_disposition == "cancellation_acknowledged") == proofs.contains(CANCEL_PROOF),
      e.outcome_knowledge == "unknown" implies s.outbox.contains((id, "effect_unknown", NO_EVIDENCE)),
    }
  })

  val NoLostWake = and {
    (isOpen and s.consumed_seq < s.facts_through) implies Set("ready", "leased").contains(s.queue),
    (isOpen and s.queue == "leased" and s.facts_through > s.lease_facts_through) implies s.dirty,
    isClosed implies (s.queue == "closed" and not(s.dirty)),
  }

  val NoResurrectionAfterDeletion = and {
    (world.lifecycle == "deleting") implies s == m.frozen_store,
    (world.lifecycle == "deleted") implies s == EMPTY_STORE,
  }

  val ConflictNotOverwritten = world.lifecycle != "deleted" implies IDS.forall(id => {
    val proofs = m.evidence.get(id)
    (knowsSuccess(proofs) and knowsFailure(proofs)) implies
      (effect(id).outcome_knowledge == "conflicted_review" and proofs.subseteq(effect(id).evidence))
  })

  val OnlyLateEvidenceAfterClose = isClosed implies and {
    { ...s, effects: m.closed_store.effects, event_seq: m.closed_store.event_seq, outbox: m.closed_store.outbox }
      == m.closed_store,
    s.outbox == m.closed_store.outbox.union(m.late_notices),
    s.event_seq == m.closed_store.event_seq + m.late_notices.size(),
    IDS.forall(id => {
      val before = m.closed_store.effects.get(id)
      val after = effect(id)
      if (before.dispatch_stage == "dispatch_started")
        { ...after, evidence: before.evidence, outcome_knowledge: before.outcome_knowledge,
          cancel_disposition: before.cancel_disposition } == before
      else after == before
    }),
  }

  val allInvariants = and {
    NoDispatchWithoutAcceptedIntent,
    AtMostOneAcceptance,
    NoStaleAuthority,
    CommitBarriersHold,
    NoBlindRetryAfterUnknown,
    LateReceiptPreservesTruth,
    NoLostWake,
    NoResurrectionAfterDeletion,
    ConflictNotOverwritten,
    OnlyLateEvidenceAfterClose,
    ApprovalFreeMemoryHasMatchingSource,
  }

  // ---- 可达性见证 ----
  // 把目标状态的否定交给随机模拟。每个见证都必须找到一条违例轨迹。

  val witnessNoReplayOfLostAcceptance = not(m.seen.contains("replayed_lost_acceptance"))
  val witnessNoProposalIdConflict = not(m.seen.contains("id_conflict"))
  val witnessNoTakeoverRefusal = not(m.seen.contains("fenced_stale_epoch"))
  val witnessNoStaleRevision = not(m.seen.contains("stale_revision"))
  val witnessNoUnconsumedControlRefusal = not(m.seen.contains("unconsumed_control"))
  val witnessNoUnconsumedFactsRefusal = not(m.seen.contains("unconsumed_facts"))
  val witnessNoUnknownMandatoryRefusal = not(m.seen.contains("unknown_mandatory"))
  val witnessNoKeyedRedelivery = not(m.seen.contains("keyed_redelivery"))
  val witnessNoPollConvergence = not(m.seen.contains("poll_converged"))
  val witnessNoUnknownThenLateReceipt = not(m.seen.contains("none_unknown_then_receipt"))
  val witnessNoCancelWhileUnknown = not(IDS.exists(id => {
    val e = effect(id)
    e.dispatch_stage == "dispatch_started" and receiver(id).executions > 0 and
      e.cancel_disposition == "cancel_requested" and e.outcome_knowledge == "unknown"
  }))
  val witnessNoLateEvidenceAfterClose = not(isClosed and m.late_notices.size() > 0)
  val witnessNoConflictAfterClose = not(isClosed and m.late_notices.size() > 0 and IDS.exists(id => {
    effect(id).outcome_knowledge == "conflicted_review" and
      m.late_notices.exists(notice => notice._1 == id and notice._3.source == "audit")
  }))
  val witnessNoParkRace = not(m.seen.contains("park_raced_with_fact") and s.queue == "ready")
  val witnessNoLateReceiptAfterSweep = not(m.seen.contains("late_receipt_refused_after_sweep"))
}

module correct { import unified_commit_effects(MUTANT = "none").* }

module scenarios {
  import unified_commit_effects(MUTANT = "none").*

  action planEffect(mode: str): bool =
    decide(1, 1, "effect", mode, 11).then(submit(1, false))

  action startEffect(mode: str): bool =
    planEffect(mode).then(prepare(1)).then(approve(1, 11)).then(startDispatch(1))

  run lostAcceptanceReplaysOriginalReceiptTest =
    init.then(decide(1, 1, "effect", "NONE", 11)).then(submit(1, true))
      .then(claim).then(submit(1, false))
      .then(all {
        assert(world.reply == { code: "duplicate", receipt: s.receipts.get(1) }),
        assert(world.reply.receipt.accepted_seq == 1 and world.reply.receipt.effect_id == 1),
        assert(s.state_rev == 1 and s.snapshot == 11 and effect(1).dispatch_stage == "planned"),
        decide(2, 1, "effect", "NONE", 22),
      })
      .then(submit(2, false)).then(all {
        assert(world.reply.code == "id_conflict" and effect(1).command_digest == 11 and s.state_rev == 1),
        assert(allInvariants), stutter,
      })

  run takeoverAndConcurrentRevisionTest =
    init.then(decide(1, 1, "progress", "NONE", 11)).then(claim).then(submit(1, false))
      .then(all {
        assert(world.reply.code == "stale_authority" and s.state_rev == 0),
        decide(1, 1, "progress", "NONE", 22),
      })
      .then(decide(2, 2, "progress", "NONE", 33)).then(submit(1, false)).then(submit(2, false))
      .then(all {
        assert(world.reply.code == "stale_revision" and s.state_rev == 1 and s.snapshot == 22),
        assert(allInvariants), stutter,
      })

  run l0UpgradesBarriersTest =
    init.then(decide(1, 1, "progress", "NONE", 11)).then(inputFact(true)).then(submit(1, false))
      .then(all {
        assert(world.reply.code == "accepted" and s.consumed_seq == 0 and s.facts_through == 1),
        decide(1, 2, "effect", "NONE", 22),
      })
      .then(inputFact(true)).then(submit(1, false))
      .then(all {
        assert(world.reply.code == "unconsumed_control" and effect(2) == NO_EFFECT),
        decide(1, 2, "done", "NONE", 22),
      })
      .then(inputFact(false)).then(submit(1, false)).then(all {
        assert(world.reply.code == "unconsumed_facts" and s.state_rev == 1),
        assert(allInvariants), stutter,
      })

  run rejectsUnseenFactsAndUnknownMandatoryTest =
    init.then(decide(1, 1, "progress", "NONE", 11)).then(inputFact(false))
      .then(amendProposal(1, 1, "state_only", true)).then(submit(1, false))
      .then(all {
        assert(world.reply.code == "invalid_cursor"),
        amendProposal(1, 0, "state_only", false),
      })
      .then(submit(1, false)).then(all {
        assert(world.reply.code == "unknown_mandatory" and s.state_rev == 0),
        assert(allInvariants), stutter,
      })

  run wakeSurvivesParkRaceTest =
    init.then(decide(1, 1, "wait", "NONE", 11)).then(submit(1, false))
      .then(inputFact(false)).then(park)
      .then(all {
        assert(s.queue == "ready" and s.facts_through == 1 and s.consumed_seq == 0),
        claim,
      })
      .then(decide(1, 2, "wait", "NONE", 22)).then(submit(1, false)).then(park)
      .then(all {
        assert(s.queue == "parked" and s.consumed_seq == 1),
        inputFact(false),
      })
      .then(all { assert(s.queue == "ready"), assert(allInvariants), stutter })

  run keyedRetryReusesEffectIdTest =
    init.then(startEffect("KEYED_RETRY"))
      .then(all {
        assert(effect(1).delivery_no == 1 and receiver(1).executions == 0),
        send(1, "succeeded"),
      })
      .then(loseReceipt(1)).then(retry(1)).then(send(1, "failed_confirmed")).then(receiveReceipt(1))
      .then(all {
        assert(effect(1).outcome_knowledge == "succeeded"),
        assert(receiver(1).last_delivery == 2 and receiver(1).executions == 1),
        assert(allInvariants), stutter,
      })

  run approvalFreeMemoryBindsWholeCommandTest =
    init.then(startSourceWrite(1, 11)).then(writeBoundMemory(11)).then(withdrawSource)
      .then(all { assert(ApprovalFreeMemoryHasMatchingSource), writeBoundMemory(11).fail() })

  run rejectsCrossRunMemorySourceTest =
    init.then(startSourceWrite(2, 11).fail())

  run rejectsChangedSourceBoundParamsTest =
    init.then(startSourceWrite(1, 11)).then(writeBoundMemory(22).fail())

  run approvalBindsCommandDigestTest =
    init.then(planEffect("NONE")).then(prepare(1)).then(approve(1, 22).fail())

  run closedBlocksNewDispatchTest =
    init.then(planEffect("NONE")).then(prepare(1)).then(approve(1, 11)).then(closeSession)
      .then(all {
        assert(effect(1).dispatch_stage == "ready" and receiver(1).executions == 0),
        assert(allInvariants), startDispatch(1).fail(),
      })

  run closedAllowsOnlyPollingEvidenceTest =
    init.then(startEffect("POLL_BY_EFFECT_ID")).then(send(1, "succeeded")).then(closeSession).then(poll(1))
      .then(all {
        assert(effect(1).outcome_knowledge == "succeeded" and s.queue == "closed" and not(s.dirty)),
        assert(s.outbox.contains((1, "effect_reconciled_after_close", { source: "poll", verdict: "succeeded" }))),
        assert(s.facts_through == m.closed_store.facts_through),
        assert(allInvariants), stutter,
      })

  run expiredKeyedWindowExposesUnknownTest =
    init.then(startEffect("KEYED_RETRY")).then(send(1, "succeeded"))
      .then(loseReceipt(1)).then(expireRecovery(1))
      .then(all {
        assert(effect(1).outcome_knowledge == "unknown" and effect(1).delivery_no == 1),
        assert(allInvariants), stutter,
      })

  run pollConvergesDespiteCancelTest =
    init.then(startEffect("POLL_BY_EFFECT_ID")).then(send(1, "succeeded"))
      .then(loseReceipt(1)).then(requestCancel(1)).then(poll(1))
      .then(all {
        assert(effect(1).dispatch_stage == "dispatch_started" and effect(1).outcome_knowledge == "succeeded"),
        assert(effect(1).cancel_disposition == "cancel_requested" and receiver(1).last_delivery == 1),
        assert(allInvariants), stutter,
      })

  run cancellationNeedsEvidenceTest =
    init.then(startEffect("NONE")).then(requestCancel(1))
      .then(all {
        assert(effect(1).outcome_knowledge == "pending"),
        receiveCancelProof(1),
      })
      .then(all {
        assert(effect(1).cancel_disposition == "cancellation_acknowledged"),
        assert(effect(1).outcome_knowledge == "failed_confirmed" and receiver(1).executions == 0),
        assert(allInvariants), stutter,
      })

  run executedEffectCannotAcknowledgeCancelTest =
    init.then(startEffect("NONE")).then(send(1, "succeeded")).then(requestCancel(1))
      .then(receiveCancelProof(1).fail())

  run cancelBeforePreparationTest =
    init.then(planEffect("NONE")).then(requestCancel(1))
      .then(all {
        assert(effect(1).dispatch_stage == "planned" and not(plannedEffects.contains(1))),
        assert(effect(1).cancel_disposition == "cancelled_before_dispatch"),
        prepare(1).fail(),
      })

  run cancelDuringApprovalTest =
    init.then(planEffect("NONE")).then(prepare(1)).then(requestCancel(1))
      .then(all {
        assert(effect(1).dispatch_stage == "awaiting_approval" and not(awaitingApproval.contains(1))),
        assert(effect(1).cancel_disposition == "cancelled_before_dispatch"),
        approve(1, 11).fail(),
      })

  run cancelBeforeDispatchTest =
    init.then(planEffect("NONE")).then(prepare(1)).then(approve(1, 11)).then(requestCancel(1))
      .then(all {
        assert(effect(1).dispatch_stage == "ready" and not(readyEffects.contains(1))),
        assert(effect(1).cancel_disposition == "cancelled_before_dispatch"),
        assert(effect(1).outcome_knowledge == "failed_confirmed" and receiver(1).executions == 0),
        assert(effect(1).delivery_no == 0 and approvedIntent(1, effect(1))),
        assert(allInvariants), startDispatch(1).fail(),
      })

  run lateEvidenceAfterCloseAndDeleteTest =
    init.then(startEffect("NONE")).then(send(1, "succeeded")).then(requestCancel(1)).then(loseReceipt(1))
      .then(all {
        assert(effect(1).outcome_knowledge == "unknown" and effect(1).cancel_disposition == "cancel_requested"),
        closeSession,
      })
      .then(submit(1, false))
      .then(all {
        assert(world.reply.code == "closed"),
        receiveReceipt(1),
      })
      .then(all {
        assert(effect(1).outcome_knowledge == "succeeded" and effect(1).cancel_disposition == "cancel_requested"),
        assert(s.outbox.contains((1, "effect_reconciled_after_close", { source: "callback", verdict: "succeeded" }))),
        assert(s.facts_through == m.closed_store.facts_through and s.queue == "closed" and not(s.dirty)),
        receiveContraryEvidence(1),
      })
      .then(all {
        assert(effect(1).outcome_knowledge == "conflicted_review" and effect(1).evidence.size() == 2),
        markDeleting,
      })
      .then(receiveReceipt(1)).then(all {
        assert(world.reply.code == "deleted" and s == m.frozen_store),
        sweep,
      })
      .then(receiveReceipt(1)).then(submit(1, false)).then(all {
        assert(world.reply.code == "deleted" and s == EMPTY_STORE),
        assert(allInvariants), stutter,
      })
}

// 每个变体只放宽一条规则，脚本要求对应不变量产生真实违例。
module skip_fencing { import unified_commit_effects(MUTANT = "skip_fencing").* }
module timeout_as_failed { import unified_commit_effects(MUTANT = "timeout_as_failed").* }
module blind_retry_after_unknown { import unified_commit_effects(MUTANT = "blind_retry_after_unknown").* }
module overwrite_conflict { import unified_commit_effects(MUTANT = "overwrite_conflict").* }
module resurrect_after_delete { import unified_commit_effects(MUTANT = "resurrect_after_delete").* }
module lose_wake_on_park { import unified_commit_effects(MUTANT = "lose_wake_on_park").* }
module dispatch_without_approval { import unified_commit_effects(MUTANT = "dispatch_without_approval").* }

module reuse_source_binding_with_changed_params { import unified_commit_effects(MUTANT = "reuse_source_binding_with_changed_params").* }
