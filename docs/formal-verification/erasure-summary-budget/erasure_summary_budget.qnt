// -*- mode: Bluespec; -*-
/**
 * 擦除与树级硬预算（架构总纲 §8.3、§8.5–§8.6、§9.3，ADR-0073、ADR-0015）。
 * 擦除模型固定一个 Session、一个带版本的来源、一个受管工件和两层摘要 DAG。
 * 读副本只提供候选记录。删除标记、封读标记和来源代次均从权威端检查。
 * 两个模型独立交错，省略正文、存储重试次数以及已交付给客户端的内容。
 */
module erasure {
  const MUTANT: str

  pure val IDS = Set("a", "b")
  type Summary = { status: str, epoch: int, parent_summary_ids: Set[str] }
  pure val NO_SUMMARY: Summary = { status: "absent", epoch: 0, parent_summary_ids: Set() }
  pure val EMPTY_ROWS = IDS.mapBy(_ => NO_SUMMARY)
  type Publication = { phase: str, input: Summary, unsafe_at_recheck: bool }
  pure val NO_PUBLICATION: Publication = { phase: "absent", input: NO_SUMMARY, unsafe_at_recheck: false }

  type ErasureState = {
    lifecycle: str, source_epoch: int, min_valid_epoch: int,
    artifact: str, blocked_at: int, confirmed_hidden: bool, purged_unsealed: bool,
    rows: str -> Summary, replica: str -> Summary, dependencies: Set[str],
    publications: str -> Publication, backfill_attempted: Set[str], late_writes: int,
    snapshot_epoch: int, download_epoch: int, blocked_download: bool,
    now: int, cached_epoch: int, cache_until: int, unsafe_reads: int, deleted_reads: int,
    cascaded: bool,
  }
  var erasure: ErasureState

  action init = erasure' = {
    lifecycle: "open", source_epoch: 1, min_valid_epoch: 1,
    artifact: "active", blocked_at: 0, confirmed_hidden: false, purged_unsealed: false,
    rows: EMPTY_ROWS, replica: EMPTY_ROWS, dependencies: Set(),
    publications: IDS.mapBy(_ => NO_PUBLICATION), backfill_attempted: Set(), late_writes: 0,
    snapshot_epoch: 0, download_epoch: 0, blocked_download: false,
    now: 1, cached_epoch: 0, cache_until: 0, unsafe_reads: 0, deleted_reads: 0,
    cascaded: false,
  }

  action stutter = erasure' = erasure
  val isOpen = erasure.lifecycle == "open"
  val blobReadable = erasure.artifact == "active" and erasure.blocked_at == 0
  def sourceCurrent(epoch: int): bool = epoch >= erasure.min_valid_epoch
  def allowsSource(epoch: int): bool =
    sourceCurrent(epoch) or (MUTANT == "positive_ttl_cache" and epoch == erasure.cached_epoch
      and erasure.now < erasure.cache_until)
  def mayRead(epoch: int): bool = isOpen and blobReadable and allowsSource(epoch)

  def publication(id: str): Publication = erasure.publications.get(id)
  def candidateRows(fromReplica: bool): str -> Summary =
    if (fromReplica) erasure.replica else erasure.rows

  // B 继承父行的来源版本。两层 DAG 只需检查候选行与 A，父状态仍以主库为准。
  pure def parentsValid(input: Summary, rows: str -> Summary): bool =
    input.parent_summary_ids.forall(id => rows.get(id).status == "valid")
  pure def validIn(id: str, rows: str -> Summary): bool =
    rows.get(id).status == "valid" and parentsValid(rows.get(id), rows)

  def publicSummaries(fromReplica: bool): Set[str] = {
    val rows = candidateRows(fromReplica)
    IDS.filter(id => validIn(id, rows) and validIn(id, erasure.rows)
      and mayRead(rows.get(id).epoch))
  }

  action revokeSource: bool = all {
    isOpen, sourceCurrent(erasure.source_epoch),
    erasure' = { ...erasure, min_valid_epoch: erasure.source_epoch + 1 },
  }

  // 新版本可以使用。已固定在提案、摘要和快照中的旧版本不会被抬升。
  action supersedeSource: bool = all {
    isOpen, erasure.source_epoch < 3,
    erasure' = { ...erasure, source_epoch: erasure.source_epoch + 1,
      min_valid_epoch: erasure.source_epoch + 1 },
  }

  action proposeSummary(id: str, fromReplica: bool): bool = {
    val rows = candidateRows(fromReplica)
    val parents = if (id == "a") Set() else Set("a")
    val epoch = if (id == "a") erasure.source_epoch else rows.get("a").epoch
    all {
      isOpen, publication(id).phase == "absent",
      parentsValid({ ...NO_SUMMARY, parent_summary_ids: parents }, rows),
      erasure' = { ...erasure, publications: erasure.publications.set(id, {
        ...NO_PUBLICATION, phase: "proposed",
        input: { status: "valid", epoch: epoch, parent_summary_ids: parents },
      }) },
    }
  }

  // 预查在 BySession 事务之外读取 ByEndUser 屏障。
  action precheckSummary(id: str): bool = {
    val p = publication(id)
    val allowed = mayRead(p.input.epoch) and parentsValid(p.input, erasure.rows)
    all {
      p.phase == "proposed",
      erasure' = { ...erasure, publications: erasure.publications.set(id,
        { ...p, phase: if (allowed) "prechecked" else "rejected" }) },
    }
  }

  // 摘要和依赖边随 BySession 提交。该事务内不读取 ByEndUser 屏障。
  action recordSummary(id: str): bool = {
    val p = publication(id)
    val allowed = isOpen and blobReadable and parentsValid(p.input, erasure.rows)
    all {
      p.phase == "prechecked",
      erasure' = { ...erasure,
        publications: erasure.publications.set(id, { ...p, phase: if (allowed) "published" else "rejected" }),
        rows: if (allowed) erasure.rows.set(id, p.input) else erasure.rows,
        dependencies: if (allowed) erasure.dependencies.union(Set(id)) else erasure.dependencies,
      },
    }
  }

  pure def invalidatedBy(rows: str -> Summary, root: str): Set[str] =
    IDS.filter(id => rows.get(id).status == "valid"
      and (id == root or rows.get(id).parent_summary_ids.contains(root)))

  pure def invalidate(data: ErasureState, root: str): ErasureState = {
    val invalidated = invalidatedBy(data.rows, root)
    { ...data,
      rows: IDS.mapBy(id => {
        val row = data.rows.get(id)
        if (invalidated.contains(id)) { ...row, status: "invalidated" } else row
      }),
      cascaded: data.cascaded or invalidated == IDS,
    }
  }

  // 模拟 recheckProposalSummaries。完成时保存权威判定，区分发布中途撤回与完成后的新撤回。
  action recheckSummary(id: str): bool = {
    val p = publication(id)
    val unsafe = not(sourceCurrent(p.input.epoch)) or not(blobReadable)
    val updated = if (unsafe and MUTANT != "skip_publish_recheck") invalidate(erasure, id) else erasure
    all {
      isOpen, p.phase == "published",
      erasure' = { ...updated, publications: updated.publications.set(id,
        { ...p, phase: "complete", unsafe_at_recheck: unsafe }) },
    }
  }

  // 擦除任务可独立于发布方使已存在的依赖失效，Janitor 随后清扫。
  action invalidateRevoked(id: str): bool = all {
    isOpen, erasure.rows.get(id).status == "valid",
    not(sourceCurrent(erasure.rows.get(id).epoch)) or not(blobReadable),
    erasure' = invalidate(erasure, id),
  }

  action sweepInvalidated: bool = {
    val invalid = IDS.filter(id => erasure.rows.get(id).status == "invalidated")
    all {
      invalid.size() > 0,
      erasure' = { ...erasure,
        rows: IDS.mapBy(id => if (invalid.contains(id)) NO_SUMMARY else erasure.rows.get(id)),
        dependencies: erasure.dependencies.exclude(invalid),
      },
    }
  }

  action syncReplica: bool = all {
    erasure.replica != erasure.rows, erasure' = { ...erasure, replica: erasure.rows },
  }

  // 记录公开出口的交付时刻。旧的已交付数据不计入撤回后的披露。
  def observedRead(epoch: int, granted: bool): ErasureState = {
    ...erasure,
    unsafe_reads: erasure.unsafe_reads +
      (if (granted and (not(sourceCurrent(epoch)) or not(blobReadable))) 1 else 0),
    deleted_reads: erasure.deleted_reads + (if (granted and not(isOpen)) 1 else 0),
  }

  action rememberPositive: bool = all {
    MUTANT == "positive_ttl_cache", isOpen, blobReadable, sourceCurrent(erasure.source_epoch),
    erasure.cached_epoch != erasure.source_epoch or erasure.now >= erasure.cache_until,
    erasure' = { ...erasure, cached_epoch: erasure.source_epoch, cache_until: erasure.now + 5 },
  }

  action expirePositive: bool = all {
    erasure.now < erasure.cache_until,
    erasure' = { ...erasure, now: erasure.cache_until },
  }

  action saveSnapshot: bool = all {
    erasure.snapshot_epoch == 0, isOpen, blobReadable, sourceCurrent(erasure.source_epoch),
    erasure' = { ...erasure, snapshot_epoch: erasure.source_epoch },
  }

  // 精确恢复尝试读取工件引用，可以与摘要读取分开，也可来自滞后的执行投影。
  action restoreSnapshot: bool = all {
    erasure.snapshot_epoch != 0,
    erasure' = observedRead(erasure.snapshot_epoch, mayRead(erasure.snapshot_epoch)),
  }

  // Open 可能在初查后持有 Blob 读句柄，向调用者交付前须重查。
  action beginDownload: bool = all {
    erasure.download_epoch == 0, mayRead(erasure.source_epoch),
    erasure' = { ...erasure, download_epoch: erasure.source_epoch },
  }

  action finishDownload: bool = {
    val updated = observedRead(erasure.download_epoch, mayRead(erasure.download_epoch))
    all {
      erasure.download_epoch != 0,
      erasure' = { ...updated, download_epoch: 0,
        blocked_download: updated.blocked_download or not(blobReadable) },
    }
  }

  action download: bool = {
    val updated = observedRead(erasure.source_epoch, mayRead(erasure.source_epoch))
    erasure' = { ...updated, blocked_download: updated.blocked_download or not(blobReadable) }
  }

  action blockArtifact: bool = all {
    erasure.artifact == "active",
    erasure' = { ...erasure, artifact: "blocked", blocked_at: erasure.now },
  }

  action confirmHidden: bool = all {
    erasure.artifact == "blocked", not(erasure.confirmed_hidden), not(blobReadable),
    erasure' = { ...erasure, confirmed_hidden: true },
  }

  action purgeArtifact: bool = all {
    erasure.artifact != "purged",
    erasure.confirmed_hidden or MUTANT == "purge_before_block",
    erasure' = { ...erasure, artifact: "purged",
      purged_unsealed: erasure.blocked_at == 0 or not(erasure.confirmed_hidden) },
  }

  action beginDeletion: bool = all {
    isOpen,
    erasure' = { ...erasure, lifecycle: "deleting" },
  }

  action finishDeletion: bool = all {
    erasure.lifecycle == "deleting", erasure.artifact == "purged",
    erasure' = { ...erasure, lifecycle: "deleted", rows: EMPTY_ROWS, dependencies: Set() },
  }

  // 在途任务可能保留摘要和依赖边，删除标记必须拦住异步回填。
  action backfillDependencies(id: str): bool = {
    val p = publication(id)
    val allowed = if (isOpen) erasure.rows.get(id).status == "valid" else MUTANT == "resurrect_on_delete"
    all {
      Set("prechecked", "published", "complete").contains(p.phase),
      not(erasure.backfill_attempted.contains(id)),
      erasure' = { ...erasure,
        backfill_attempted: erasure.backfill_attempted.union(Set(id)),
        rows: if (allowed and not(isOpen)) erasure.rows.set(id, p.input) else erasure.rows,
        dependencies: if (allowed) erasure.dependencies.union(Set(id)) else erasure.dependencies,
        late_writes: erasure.late_writes + (if (allowed and not(isOpen)) 1 else 0),
      },
    }
  }

  action advancePublication = any {
    { nondet id = IDS.oneOf(); nondet lag = Set(false, true).oneOf(); proposeSummary(id, lag) },
    { nondet id = IDS.oneOf(); precheckSummary(id) },
    { nondet id = IDS.oneOf(); recordSummary(id) },
    { nondet id = IDS.oneOf(); recheckSummary(id) },
  }

  action cleanupOrRead = any {
    { nondet id = IDS.oneOf(); invalidateRevoked(id) },
    { nondet id = IDS.oneOf(); backfillDependencies(id) },
    revokeSource, supersedeSource, syncReplica, sweepInvalidated,
    rememberPositive, expirePositive, saveSnapshot, restoreSnapshot,
    beginDownload, finishDownload, download, blockArtifact, confirmHidden, purgeArtifact,
    beginDeletion, finishDeletion,
  }

  // 先选发布方或其他角色，让多步发布有机会在 Janitor 清理前推进。
  action step = any { advancePublication, cleanupOrRead }

  val NoResurrectionAfterDeletion = and {
    erasure.late_writes == 0, erasure.deleted_reads == 0,
    isOpen or (publicSummaries(false).size() == 0 and publicSummaries(true).size() == 0),
    erasure.lifecycle != "deleted" or
      (erasure.rows == EMPTY_ROWS and erasure.dependencies.size() == 0 and erasure.artifact == "purged"),
  }

  val NoDisclosureAfterBlockOrRevoke = erasure.unsafe_reads == 0 and
    Set(false, true).forall(lag => publicSummaries(lag).forall(id =>
      blobReadable and sourceCurrent(candidateRows(lag).get(id).epoch)))

  val NoConcurrentSummaryBypassRevocation = IDS.forall(id =>
    not(publication(id).unsafe_at_recheck) or invalidatedBy(erasure.rows, id).size() == 0)

  val BlockBeforePurge = erasure.artifact != "purged" or
    (not(erasure.purged_unsealed) and erasure.blocked_at != 0 and erasure.confirmed_hidden)

  val witnessNoPublicationRecheckInvalidation = not(IDS.exists(id =>
    publication(id).unsafe_at_recheck and not(sourceCurrent(publication(id).input.epoch))
      and erasure.rows.get(id).status == "invalidated"))

  val witnessNoCascade = not(erasure.cascaded and not(publicSummaries(true).contains("b"))
    and not(publicSummaries(false).contains("b")))

  val witnessNoSealedPurge = not(erasure.artifact == "purged" and erasure.blocked_download
    and erasure.confirmed_hidden)
}

/**
 * 同一 EndUser 下固定一个 root_exec_id。root 与 child 各提交一个效果，
 * 每个批次占用两个维度。calls 只余一份，tokens 可容纳两份以检验整批失败。
 * 成功的实际用量有界于预留（当前 Go 效果对账按预留额结清）。
 */
module tree_budget {
  const MUTANT: str

  pure val SESSIONS = Set("root", "child")
  pure val DIMENSIONS = Set("tokens", "calls")
  pure val KEYS = SESSIONS.fold(Set(), (acc, sid) => acc.union(DIMENSIONS.map(dim => budgetKey(sid, dim))))
  pure def budgetKey(sid: str, dim: str): (str, str, str) =
    ("root_exec", if (sid == "root") "root_effect" else "child_effect", dim)
  pure def amount(dim: str): int = if (dim == "tokens") 2 else 1
  pure def limit(dim: str): int = if (dim == "tokens") 4 else 1

  type Reservation = { status: str, held: int, actual: int }
  pure val NO_RESERVATION: Reservation = { status: "absent", held: 0, actual: 0 }
  type Submission = {
    phase: str, saw_capacity: bool, reply: str, receipt: str, failure: str, recovered: bool,
  }
  pure val NO_SUBMISSION: Submission = {
    phase: "absent", saw_capacity: false, reply: "none", receipt: "none", failure: "none", recovered: false,
  }
  type Effect = { outcome: str, evidence: str, held_while_unknown: bool }
  pure val NO_EFFECT: Effect = { outcome: "pending", evidence: "none", held_while_unknown: false }

  type BudgetState = {
    committed_used: str -> int, reserved_holds: str -> int,
    reservations: (str, str, str) -> Reservation, submissions: str -> Submission,
    effects: str -> Effect, last_unit_race: bool,
  }
  var budget: BudgetState

  action init = budget' = {
    committed_used: DIMENSIONS.mapBy(_ => 0), reserved_holds: DIMENSIONS.mapBy(_ => 0),
    reservations: KEYS.mapBy(_ => NO_RESERVATION), submissions: SESSIONS.mapBy(_ => NO_SUBMISSION),
    effects: SESSIONS.mapBy(_ => NO_EFFECT), last_unit_race: false,
  }

  action stutter = budget' = budget
  def submission(sid: str): Submission = budget.submissions.get(sid)
  def effect(sid: str): Effect = budget.effects.get(sid)
  def reservation(sid: str, dim: str): Reservation = budget.reservations.get(budgetKey(sid, dim))
  def funded(sid: str): bool = DIMENSIONS.forall(dim => reservation(sid, dim).held == amount(dim))
  val fits = DIMENSIONS.forall(dim =>
    budget.committed_used.get(dim) + budget.reserved_holds.get(dim) + amount(dim) <= limit(dim))

  action proposeBudget(sid: str): bool = all {
    submission(sid).phase == "absent",
    budget' = { ...budget, submissions: budget.submissions.set(sid, { ...NO_SUBMISSION, phase: "pending" }) },
  }

  // 两个竞争者可以先后读到同一可用额度。正确实现仍在 ReserveBatch 内重验。
  action observeBudget(sid: str): bool = {
    val s = submission(sid)
    all {
      s.phase == "pending",
      budget' = { ...budget, submissions: budget.submissions.set(sid,
        { ...s, phase: "observed", saw_capacity: fits }) },
    }
  }

  action reserveBatch(sid: str, loseReply: bool): bool = {
    val s = submission(sid)
    val sibling = if (sid == "root") "child" else "root"
    val replay = reservation(sid, "calls").status != "absent"
    val allowed = if (MUTANT == "unsynchronized_budget_check") s.saw_capacity else fits
    val allocate = not(replay) and allowed
    val debit = allocate or (MUTANT == "non_idempotent_reserve" and replay and s.reply == "lost")
    val reply = if (loseReply) "lost" else if (replay) "replayed" else if (allocate) "reserved" else "exceeded"
    all {
      s.phase == "observed" and s.reply == "none" or replay and s.reply == "lost",
      not(loseReply) or allocate,
      budget' = { ...budget,
        submissions: budget.submissions.set(sid, { ...s, reply: reply }),
        reservations: if (allocate) DIMENSIONS.fold(budget.reservations, (rows, dim) =>
          rows.set(budgetKey(sid, dim), { status: "reserved", held: amount(dim), actual: 0 }))
          else budget.reservations,
        reserved_holds: if (debit) DIMENSIONS.mapBy(dim => budget.reserved_holds.get(dim) + amount(dim))
          else budget.reserved_holds,
        last_unit_race: budget.last_unit_race or (not(replay) and not(allocate) and s.saw_capacity
          and reservation(sibling, "calls").held == limit("calls")),
      },
    }
  }

  // 客户端看见失败或丢回包时，不足以判断 Session 有没有提交。
  action acceptProposal(sid: str, loseReply: bool): bool = {
    val s = submission(sid)
    all {
      Set("reserved", "replayed").contains(s.reply), funded(sid), s.receipt == "none",
      budget' = { ...budget, submissions: budget.submissions.set(sid,
        { ...s, receipt: "accepted", failure: if (loseReply) "lost_reply" else "none" }) },
    }
  }

  action failProposal(sid: str, reason: str): bool = {
    val s = submission(sid)
    all {
      funded(sid), s.receipt == "none", s.failure == "none",
      budget' = { ...budget, submissions: budget.submissions.set(sid, { ...s, failure: reason }) },
    }
  }

  // 使用同一 Session 提交锁确认回执。如果已接受就保留额度，否则先写 fence。
  action fenceRejected(sid: str): bool = {
    val s = submission(sid)
    all {
      s.failure != "none", s.receipt != "fenced", not(s.recovered),
      budget' = { ...budget, submissions: budget.submissions.set(sid,
        if (s.receipt == "accepted") { ...s, recovered: true } else { ...s, receipt: "fenced" }) },
    }
  }

  // 已派发的调用无论成败都计次，示例中的 token 仍按成功结果结算。
  def actualUse(sid: str, status: str, dim: str): int =
    if (status == "settled" and (dim == "calls" or effect(sid).outcome == "succeeded")) 1 else 0

  def updateHolds(sid: str, status: str, keep: bool): BudgetState = {
    ...budget,
    reservations: DIMENSIONS.fold(budget.reservations, (rows, dim) =>
      rows.set(budgetKey(sid, dim), {
        status: status, held: if (keep) reservation(sid, dim).held else 0,
        actual: actualUse(sid, status, dim),
      })),
    reserved_holds: if (keep) budget.reserved_holds else
      DIMENSIONS.mapBy(dim => budget.reserved_holds.get(dim) - reservation(sid, dim).held),
    committed_used: DIMENSIONS.mapBy(dim => budget.committed_used.get(dim) + actualUse(sid, status, dim)),
  }

  action releaseRejected(sid: str): bool = all {
    submission(sid).receipt == "fenced",
    Set("reserved", "released_unstarted").contains(reservation(sid, "calls").status),
    budget' = updateHolds(sid, "released_unstarted", false),
  }

  action startEffect(sid: str): bool = all {
    submission(sid).receipt == "accepted", funded(sid), effect(sid).outcome == "pending",
    budget' = { ...budget, effects: budget.effects.set(sid, { ...NO_EFFECT, outcome: "in_flight" }) },
  }

  action markUnknown(sid: str): bool = {
    val updated = if (MUTANT == "auto_refund_unknown")
      updateHolds(sid, "released_unstarted", false) else budget
    all {
      effect(sid).outcome == "in_flight",
      budget' = { ...updated, effects: updated.effects.set(sid, { ...effect(sid), outcome: "unknown" }) },
    }
  }

  action holdUnknown(sid: str): bool = {
    val updated = updateHolds(sid, "unknown_held", true)
    all {
      effect(sid).outcome == "unknown", reservation(sid, "calls").status == "reserved",
      budget' = { ...updated, effects: updated.effects.set(sid, { ...effect(sid), held_while_unknown: true }) },
    }
  }

  action recordEvidence(sid: str, verdict: str, origin: str): bool = {
    val e = effect(sid)
    all {
      e.outcome == "unknown" or (e.outcome == "in_flight" and origin == "adapter"),
      budget' = { ...budget, effects: budget.effects.set(sid, { ...e, outcome: verdict, evidence: origin }) },
    }
  }

  action settle(sid: str): bool = all {
    Set("succeeded", "failed_confirmed").contains(effect(sid).outcome),
    Set("reserved", "unknown_held", "settled").contains(reservation(sid, "calls").status),
    budget' = if (reservation(sid, "calls").status == "settled") budget
      else updateHolds(sid, "settled", false),
  }

  action step = {
    nondet sid = SESSIONS.oneOf()
    any {
      proposeBudget(sid), observeBudget(sid),
      { nondet lose = Set(false, true).oneOf(); reserveBatch(sid, lose) },
      { nondet lose = Set(false, true).oneOf(); acceptProposal(sid, lose) },
      { nondet reason = Set("conflict", "crash").oneOf(); failProposal(sid, reason) },
      fenceRejected(sid), releaseRejected(sid), startEffect(sid), markUnknown(sid), holdUnknown(sid),
      { nondet verdict = Set("succeeded", "failed_confirmed").oneOf()
        nondet origin = Set("adapter", "operator").oneOf()
        recordEvidence(sid, verdict, origin) },
      settle(sid),
    }
  }

  val BudgetConservation = DIMENSIONS.forall(dim =>
    budget.committed_used.get(dim) >= 0 and budget.reserved_holds.get(dim) >= 0
      and budget.committed_used.get(dim) + budget.reserved_holds.get(dim) <= limit(dim))

  val NoAutoRefundOnUnknown = SESSIONS.forall(sid =>
    effect(sid).outcome != "unknown" or funded(sid))

  val NoDoubleSpendAcrossSiblingSessions = not(funded("root") and funded("child")) and
    DIMENSIONS.forall(dim => and {
      budget.reserved_holds.get(dim) == SESSIONS.fold(0, (sum, sid) => sum + reservation(sid, dim).held),
      budget.committed_used.get(dim) == SESSIONS.fold(0, (sum, sid) => sum + reservation(sid, dim).actual),
    })

  val BudgetAdmissionAndReconciliation = SESSIONS.forall(sid => and {
    effect(sid).outcome == "pending" or submission(sid).receipt == "accepted",
    (effect(sid).outcome != "in_flight" and effect(sid).outcome != "unknown") or funded(sid),
    DIMENSIONS.forall(dim => {
      val r = reservation(sid, dim)
      and {
        r.status == reservation(sid, "calls").status,
        r.status != "released_unstarted" or submission(sid).receipt == "fenced",
        r.status != "settled" or Set("succeeded", "failed_confirmed").contains(effect(sid).outcome),
        r.status != "settled" or dim != "calls" or r.actual == 1,
      }
    }),
  })

  val witnessNoLastUnitRace = not(budget.last_unit_race and
    SESSIONS.exists(sid => submission(sid).reply == "exceeded" and reservation(sid, "calls").status == "absent"))

  val witnessNoFencedRelease = not(SESSIONS.exists(sid =>
    submission(sid).receipt == "fenced" and reservation(sid, "calls").status == "released_unstarted"))

  val witnessNoUnknownThenLateFailure = not(SESSIONS.exists(sid =>
    effect(sid).held_while_unknown and effect(sid).outcome == "failed_confirmed" and effect(sid).evidence == "adapter"
      and reservation(sid, "calls").status == "settled" and reservation(sid, "calls").held == 0))
}

module erasure_summary_budget {
  const MUTANT: str
  import erasure(MUTANT = MUTANT) as Erasure
  import tree_budget(MUTANT = MUTANT) as Budget

  action init = all { Erasure::init, Budget::init }
  action step = any {
    all { Erasure::step, Budget::stutter },
    all { Erasure::stutter, Budget::step },
    all { Erasure::stutter, Budget::stutter },
  }

  val NoResurrectionAfterDeletion = Erasure::NoResurrectionAfterDeletion
  val NoDisclosureAfterBlockOrRevoke = Erasure::NoDisclosureAfterBlockOrRevoke
  val NoConcurrentSummaryBypassRevocation = Erasure::NoConcurrentSummaryBypassRevocation
  val BlockBeforePurge = Erasure::BlockBeforePurge
  val BudgetConservation = Budget::BudgetConservation
  val NoAutoRefundOnUnknown = Budget::NoAutoRefundOnUnknown
  val NoDoubleSpendAcrossSiblingSessions = Budget::NoDoubleSpendAcrossSiblingSessions

  val allInvariants = and {
    NoResurrectionAfterDeletion, NoDisclosureAfterBlockOrRevoke,
    NoConcurrentSummaryBypassRevocation, BlockBeforePurge, BudgetConservation,
    NoAutoRefundOnUnknown, NoDoubleSpendAcrossSiblingSessions, Budget::BudgetAdmissionAndReconciliation,
  }

  val witnessNoPublicationRecheckInvalidation = Erasure::witnessNoPublicationRecheckInvalidation
  val witnessNoCascade = Erasure::witnessNoCascade
  val witnessNoSealedPurge = Erasure::witnessNoSealedPurge
  val witnessNoLastUnitRace = Budget::witnessNoLastUnitRace
  val witnessNoFencedRelease = Budget::witnessNoFencedRelease
  val witnessNoUnknownThenLateFailure = Budget::witnessNoUnknownThenLateFailure
}

module correct { import erasure_summary_budget(MUTANT = "none").* }
module positive_ttl_cache { import erasure_summary_budget(MUTANT = "positive_ttl_cache").* }
module purge_before_block { import erasure_summary_budget(MUTANT = "purge_before_block").* }
module skip_publish_recheck { import erasure_summary_budget(MUTANT = "skip_publish_recheck").* }
module resurrect_on_delete { import erasure_summary_budget(MUTANT = "resurrect_on_delete").* }
module auto_refund_unknown { import erasure_summary_budget(MUTANT = "auto_refund_unknown").* }
module non_idempotent_reserve { import erasure_summary_budget(MUTANT = "non_idempotent_reserve").* }
module unsynchronized_budget_check { import erasure_summary_budget(MUTANT = "unsynchronized_budget_check").* }

module scenarios {
  import erasure(MUTANT = "none") as Erasure
  import tree_budget(MUTANT = "none") as Budget

  action recordPublication(id: str): bool = Erasure::proposeSummary(id, false)
    .then(Erasure::precheckSummary(id)).then(Erasure::recordSummary(id))

  action publishSummary(id: str): bool = recordPublication(id).then(Erasure::recheckSummary(id))

  run publishedParentAndChildAreInvalidatedTest =
    Erasure::init.then(recordPublication("a")).then(publishSummary("b")).then(Erasure::syncReplica)
      .then(all {
        assert(Erasure::publicSummaries(true) == Set("a", "b")),
        assert(Erasure::erasure.rows.get("b").parent_summary_ids == Set("a")),
        Erasure::revokeSource,
      })
      .then(all {
        assert(Erasure::publicSummaries(true) == Set()),
        assert(Erasure::erasure.rows.get("b").status == "valid"),
        Erasure::recheckSummary("a"),
      })
      .then(all {
        assert(Erasure::erasure.rows.get("a").status == "invalidated"),
        assert(Erasure::erasure.rows.get("b").status == "invalidated"),
        Erasure::sweepInvalidated,
      })
      .then(all {
        assert(Erasure::publicSummaries(true) == Set() and Erasure::erasure.dependencies == Set()),
        assert(Erasure::NoDisclosureAfterBlockOrRevoke and Erasure::NoConcurrentSummaryBypassRevocation),
        Erasure::stutter,
      })

  run publicationRecheckCatchesRevocationWithLaggingReplicaTest =
    Erasure::init.then(Erasure::saveSnapshot).then(Erasure::proposeSummary("a", false))
      .then(Erasure::precheckSummary("a")).then(Erasure::revokeSource).then(Erasure::recordSummary("a"))
      .then(Erasure::syncReplica).then(Erasure::restoreSnapshot)
      .then(all {
        assert(Erasure::erasure.replica.get("a").status == "valid" and Erasure::publicSummaries(true) == Set()),
        assert(Erasure::NoDisclosureAfterBlockOrRevoke),
        Erasure::proposeSummary("b", true),
      })
      .then(Erasure::recheckSummary("a")).then(Erasure::precheckSummary("b"))
      .then(all {
        assert(Erasure::erasure.rows.get("a").status == "invalidated"),
        assert(Erasure::publication("b").phase == "rejected"),
        assert(Erasure::NoConcurrentSummaryBypassRevocation),
        Erasure::stutter,
      })

  run newerSourceDoesNotRefreshOldDependenciesTest =
    Erasure::init.then(Erasure::saveSnapshot).then(Erasure::revokeSource)
      .then(Erasure::supersedeSource).then(publishSummary("a")).then(Erasure::restoreSnapshot)
      .then(all {
        assert(Erasure::mayRead(2) and not(Erasure::mayRead(1))),
        assert(Erasure::publicSummaries(false) == Set("a")),
        assert(Erasure::NoDisclosureAfterBlockOrRevoke),
        Erasure::stutter,
      })

  run sealedBeforePurgeAndNoLateSummaryBackfillTest =
    Erasure::init.then(publishSummary("a")).then(Erasure::syncReplica)
      .then(Erasure::proposeSummary("b", true)).then(Erasure::precheckSummary("b"))
      .then(Erasure::beginDownload).then(Erasure::blockArtifact).then(Erasure::finishDownload)
      .then(all {
        assert(Erasure::erasure.blocked_download and not(Erasure::mayRead(1))),
        Erasure::confirmHidden,
      })
      .then(Erasure::beginDeletion).then(Erasure::recordSummary("b"))
      .then(Erasure::purgeArtifact).then(Erasure::finishDeletion)
      .then(Erasure::backfillDependencies("a")).then(Erasure::download)
      .then(all {
        assert(Erasure::publication("b").phase == "rejected"),
        assert(Erasure::erasure.replica.get("a").status == "valid" and Erasure::publicSummaries(true) == Set()),
        assert(Erasure::erasure.dependencies == Set() and Erasure::erasure.rows.get("a").status == "absent"),
        assert(Erasure::BlockBeforePurge and Erasure::NoResurrectionAfterDeletion),
        Erasure::stutter,
      })

  action observeBoth: bool = Budget::proposeBudget("root").then(Budget::proposeBudget("child"))
    .then(Budget::observeBudget("root")).then(Budget::observeBudget("child"))

  run siblingsCompeteAndUnknownHoldsUntilLateFailureTest =
    Budget::init.then(observeBoth).then(Budget::reserveBatch("root", true))
      .then(Budget::reserveBatch("root", false)).then(Budget::acceptProposal("root", false))
      .then(Budget::startEffect("root")).then(Budget::markUnknown("root")).then(Budget::holdUnknown("root"))
      .then(Budget::reserveBatch("child", false)).then(all {
        assert(Budget::submission("root").reply == "replayed" and Budget::submission("child").reply == "exceeded"),
        assert(Budget::reservation("child", "tokens").status == "absent"),
        assert(Budget::reservation("root", "calls").status == "unknown_held"),
        assert(Budget::budget.reserved_holds.get("calls") == 1 and Budget::budget.committed_used.get("calls") == 0),
        Budget::recordEvidence("root", "failed_confirmed", "adapter"),
      })
      .then(Budget::settle("root")).then(Budget::settle("root")).then(all {
        assert(Budget::reservation("root", "calls").status == "settled" and not(Budget::fits)),
        assert(Budget::budget.committed_used.get("calls") == 1 and Budget::budget.committed_used.get("tokens") == 0),
        assert(Budget::BudgetConservation and Budget::NoAutoRefundOnUnknown and Budget::NoDoubleSpendAcrossSiblingSessions),
        Budget::stutter,
      })

  run fencedReleaseLetsSiblingSettleActualUseTest =
    Budget::init.then(observeBoth).then(Budget::reserveBatch("root", false))
      .then(Budget::failProposal("root", "crash")).then(Budget::fenceRejected("root"))
      .then(Budget::releaseRejected("root")).then(Budget::releaseRejected("root"))
      .then(Budget::reserveBatch("child", false)).then(Budget::acceptProposal("child", true))
      .then(Budget::fenceRejected("child")).then(Budget::startEffect("child"))
      .then(Budget::recordEvidence("child", "succeeded", "adapter")).then(Budget::settle("child"))
      .then(all {
        assert(Budget::submission("root").receipt == "fenced" and Budget::submission("child").recovered),
        assert(Budget::budget.committed_used.get("tokens") == 1 and Budget::budget.reserved_holds.get("tokens") == 0),
        assert(Budget::BudgetConservation and Budget::BudgetAdmissionAndReconciliation),
        Budget::stutter,
      })
}
