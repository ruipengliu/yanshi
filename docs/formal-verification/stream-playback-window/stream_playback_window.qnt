// 播放真值由播放器逐采样记录。网关只能用 ACK 和发送水位构造证据。
module playback {
  const MUTANT: str

  pure val GENERATIONS = Set(1, 2)
  pure val CHUNKS = Set(1, 2, 3)
  pure val SAMPLES = 0.to(5)
  pure val ABSENT = -1

  type Ack = { received: int, played: int, missing: Set[int], finalAck: bool }
  type Generation = {
    generated: int, sent: int, received: Set[int], dropped: Set[int], played: Set[int],
    aligned: bool, done: bool, playbackTimeElapsed: bool, cancelled: bool, moderated: bool, window: str,
    acks: List[Ack], lostAcks: Set[int], appliedAcks: Set[int], ackReceived: int, ackPlayed: int,
  }
  type Evidence = {
    generation: int, reason: str, received: int, lower: int, upper: int, upperUnknown: bool,
    capability: str, segments: Set[int],
    playback: str, completed: bool, natural: bool, moderated: bool, txn: int,
  }
  type World = {
    generations: int -> Generation,
    latest: int, current: int, playedAtSwitch: Set[int], staleEndChangedCurrent: bool,
    acceptedLateAck: bool,
    alive: bool, disconnected: bool, negotiated: bool, log: List[Evidence],
  }
  var world: World

  pure val EMPTY_GENERATION: Generation = {
    generated: 0, sent: 0, received: Set(), dropped: Set(), played: Set(),
    aligned: false, done: false, playbackTimeElapsed: false, cancelled: false, moderated: false, window: "idle",
    acks: List(), lostAcks: Set(), appliedAcks: Set(), ackReceived: ABSENT, ackPlayed: ABSENT,
  }
  pure val EMPTY_EVIDENCE: Evidence = {
    generation: 0, reason: "", received: ABSENT, lower: ABSENT, upper: ABSENT,
    upperUnknown: false, capability: "unnegotiated", segments: Set(),
    playback: "none", completed: false, natural: false, moderated: false, txn: 0,
  }

  action initWith(negotiated: bool): bool = world' = {
    generations: GENERATIONS.mapBy(_ => EMPTY_GENERATION),
    latest: 0, current: 0, playedAtSwitch: Set(), staleEndChangedCurrent: false,
    alive: true, disconnected: false, negotiated: negotiated, acceptedLateAck: false,
    log: List({ ...EMPTY_EVIDENCE, reason: "callStarted" }),
  }
  action init = any { initWith(false), initWith(true) }
  action stutter = world' = world

  def gen(g: int): Generation = world.generations.get(g)
  def withGen(g: int, updated: Generation): World = {
    ...world, generations: world.generations.set(g, updated),
  }
  val callActive = world.log.select(e => e.reason == "callEnded").length() == 0
  val sessionClosed = world.log.select(e => e.reason == "sessionClosed").length() > 0
  val gatewayActive = callActive and world.alive
  val connected = gatewayActive and not(world.disconnected)

  pure def chunkOf(s: int): int = s / 2 + 1
  pure def max(a: int, b: int): int = if (a >= b) a else b
  pure def prefix(covered: Set[int]): int =
    SAMPLES.fold(6, (end, s) => if (s < end and not(covered.contains(s))) s else end)

  action startGeneration(aligned: bool): bool = {
    val newGeneration = world.latest + 1
    all {
      connected, GENERATIONS.contains(newGeneration),
      world.latest == 0 or gen(1).cancelled or gen(1).done,
      world' = { ...withGen(newGeneration, { ...EMPTY_GENERATION, aligned: aligned }),
        latest: newGeneration, current: newGeneration,
        playedAtSwitch: if (newGeneration == 2) gen(1).played else Set(),
      },
    }
  }

  action generate(g: int): bool = {
    val x = gen(g)
    all {
      connected, g == world.current, not(x.done or x.cancelled), x.generated < 3,
      world' = withGen(g, { ...x, generated: x.generated + 1 }),
    }
  }

  action send(g: int): bool = {
    val x = gen(g)
    all {
      connected, g == world.current, not(x.done or x.cancelled), x.sent < x.generated,
      world' = withGen(g, { ...x, sent: x.sent + 1 }),
    }
  }

  def inFlight(g: int, c: int): bool = {
    val x = gen(g)
    CHUNKS.contains(c) and c <= x.sent and not(x.received.union(x.dropped).contains(c))
  }

  action dropChunk(g: int, c: int): bool = {
    val x = gen(g)
    all {
      inFlight(g, c),
      world' = withGen(g, { ...x, dropped: x.dropped.union(Set(c)) }),
    }
  }

  action receive(g: int, c: int): bool = {
    val x = gen(g)
    all {
      inFlight(g, c),
      // 在途旧片仍可到达。连接切断、代次退役或清队后，播放器丢弃该片。
      world' = if (callActive and not(world.disconnected) and g == world.latest and not(x.cancelled))
        withGen(g, { ...x, received: x.received.union(Set(c)) })
      else withGen(g, { ...x, dropped: x.dropped.union(Set(c)) }),
    }
  }

  pure def playable(x: Generation, s: int): bool = {
    val playbackHead = x.played.fold(ABSENT, max)
    and {
      SAMPLES.contains(s), x.received.contains(chunkOf(s)), s > playbackHead,
      // 可以越过尚未收到的片。迟到的片不能使消费位置倒退。
      not(SAMPLES.exists(p => playbackHead < p and p < s and x.received.contains(chunkOf(p)))),
    }
  }

  action play(g: int, s: int): bool = {
    val x = gen(g)
    all {
      callActive, g == world.latest, not(x.cancelled), playable(x, s),
      world' = withGen(g, { ...x, played: x.played.union(Set(s)) }),
    }
  }

  action responseDone(g: int): bool = {
    val x = gen(g)
    all {
      gatewayActive, g <= world.latest,
      if (g < world.latest) {
        val afterEnd = if (MUTANT == "old_end_clears_current")
          { ...world, current: 0 }
        else world
        world' = { ...afterEnd, staleEndChangedCurrent: world.staleEndChangedCurrent or
          afterEnd.current != world.current or afterEnd.generations.get(world.latest) != gen(world.latest),
        }
      } else if (x.cancelled or x.done) stutter
      else all {
        g == world.current, x.sent == 3,
        world' = withGen(g, { ...x, done: true, window: "beforeDeadline" }),
      },
    }
  }

  action cancel(g: int): bool = {
    val x = gen(g)
    all {
      gatewayActive, g == world.current, not(x.cancelled),
      world' = { ...world, generations: GENERATIONS.mapBy(k => {
        val pending = gen(k)
        if (k == g or (k < g and pending.done and pending.window != "settled"))
          { ...pending, cancelled: true,
            window: if (pending.window == "idle") "beforeDeadline" else pending.window }
        else pending
      }) },
    }
  }

  action rejectText(g: int): bool = {
    val x = gen(g)
    all {
      gatewayActive, g == world.current, not(x.moderated), x.window != "settled",
      world' = withGen(g, { ...x, moderated: true, cancelled: true,
        window: if (x.window == "idle") "beforeDeadline" else x.window,
      }),
    }
  }

  // 播放器取快照与网关收包分开，旧快照可以晚于新快照到达。
  action captureAck(g: int, reportsPlayed: bool, finalAck: bool): bool = {
    val x = gen(g)
    val missing = CHUNKS.filter(c => c <= x.sent and not(x.received.contains(c)))
    val stopped = x.cancelled or g < world.latest or
      (x.done and missing.subseteq(x.dropped) and not(SAMPLES.exists(s => playable(x, s))))
    val ack = {
      received: prefix(SAMPLES.filter(s => x.received.contains(chunkOf(s)))),
      played: if (reportsPlayed) prefix(x.played) else ABSENT,
      missing: missing, finalAck: finalAck,
    }
    all {
      callActive, not(world.disconnected), world.negotiated, g <= world.latest, x.acks.length() < 3,
      finalAck implies (reportsPlayed and stopped),
      world' = withGen(g, { ...x, acks: x.acks.append(ack) }),
    }
  }

  action dropAck(g: int, seq: int): bool = {
    val x = gen(g)
    all {
      x.acks.indices().contains(seq - 1), not(x.lostAcks.union(x.appliedAcks).contains(seq)),
      world' = withGen(g, { ...x, lostAcks: x.lostAcks.union(Set(seq)) }),
    }
  }

  action deliverAck(g: int, seq: int): bool = {
    val x = gen(g)
    all {
      x.acks.indices().contains(seq - 1), not(x.lostAcks.contains(seq)),
      if (connected and not(x.appliedAcks.contains(seq)) and
          (x.window == "idle" or x.window == "beforeDeadline" or
            (MUTANT == "late_ack" and x.window == "expired"))) {
        val ack = x.acks[seq - 1]
        val updated = { ...x, appliedAcks: x.appliedAcks.union(Set(seq)),
          ackReceived: max(x.ackReceived, ack.received),
          ackPlayed: max(x.ackPlayed, if (MUTANT == "receive_as_play") ack.received else ack.played),
        }
        val earlyFinal = ack.finalAck and x.window == "beforeDeadline"
        val afterAck = { ...withGen(g, updated), acceptedLateAck: world.acceptedLateAck or x.window == "expired" }
        world' = if (earlyFinal) recordFinal(afterAck, g, "terminal_final") else afterAck
      } else world' = world,
    }
  }

  // 略去具体时长，只区分生成结束与从首片计算的预计播放结束（含宽限）。
  action reachPlaybackEstimate(g: int): bool = {
    val x = gen(g)
    all {
      connected, x.done, x.window == "beforeDeadline", not(x.cancelled or x.playbackTimeElapsed),
      world' = withGen(g, { ...x, playbackTimeElapsed: true }),
    }
  }

  action expireWindow(g: int): bool = {
    val x = gen(g)
    all {
      gatewayActive, x.window == "beforeDeadline",
      x.cancelled or world.disconnected or x.playbackTimeElapsed or (MUTANT == "done_as_playback_end" and x.done),
      world' = withGen(g, { ...x, window: "expired" }),
    }
  }

  pure def capability(negotiated: bool, lower: int): str =
    if (lower != ABSENT) "confirmed"
    else if (negotiated) "negotiated_no_ack" else "unnegotiated"

  pure def evidence(w: World, g: int, reason: str, inferText: bool): Evidence = {
    val x = w.generations.get(g)
    val full = x.done and x.ackPlayed == 6
    val natural = x.done and x.playbackTimeElapsed and not(x.cancelled or w.disconnected)
    val allowUnverified = x.ackPlayed == ABSENT and (natural or (MUTANT == "done_as_playback_end" and x.done))
    val segments = if (x.moderated) Set()
      else if (x.aligned) Set(2, 6).filter(end => end <= x.ackPlayed)
      else if (full or (inferText and x.cancelled)) Set(6) else Set()
    val playback = if (reason == "progress" or x.moderated) "none"
      else if (full) "confirmed"
      else if (allowUnverified or MUTANT == "unverified_interrupt") "unverified" else "none"
    {
      ...EMPTY_EVIDENCE,
      generation: g, reason: reason, received: x.ackReceived, lower: x.ackPlayed,
      upper: 2 * x.sent, upperUnknown: false,
      capability: capability(w.negotiated, x.ackPlayed), segments: segments,
      playback: playback, completed: x.done, natural: natural, moderated: x.moderated, txn: w.log.length(),
    }
  }

  pure def recordFinal(w: World, g: int, reason: str): World = {
    val x = w.generations.get(g)
    { ...w,
      generations: w.generations.set(g, { ...x, window: "settled" }),
      log: w.log.append(evidence(w, g, reason, MUTANT == "unaligned_text")),
    }
  }

  pure def isFinal(e: Evidence): bool =
    Set("terminal_final", "window_expired", "gateway_crash", "session_close", "call_replaced").contains(e.reason)

  // 恢复分支允许窗口边界已有一条非 FINAL 证据。ACK 到达与逐片发送都不写日志。
  action persistProgress(g: int): bool = {
    val x = gen(g)
    all {
      gatewayActive, x.window == "beforeDeadline", x.ackPlayed != ABSENT,
      world.log.select(e => e.generation == g).length() == 0,
      world' = { ...world, log: world.log.append(evidence(world, g, "progress", false)) },
    }
  }

  action finalizeExpired(g: int): bool = all {
    gatewayActive, gen(g).window == "expired",
    world' = recordFinal(world, g, "window_expired"),
  }

  action crash: bool = all {
    gatewayActive,
    world' = { ...world, alive: false, current: 0,
      generations: GENERATIONS.mapBy(g => {
        val x = gen(g)
        { ...x, appliedAcks: Set(), ackPlayed: ABSENT, ackReceived: ABSENT,
          window: if (x.window == "settled") "settled" else "idle",
        }
      }),
    },
  }

  action disconnect: bool = all {
    callActive, not(world.disconnected),
    world' = { ...world, disconnected: true, generations: GENERATIONS.mapBy(g => {
      val x = gen(g)
      if (gatewayActive and g <= world.latest and x.window == "idle")
        { ...x, window: "beforeDeadline" }
      else x
    }) },
  }

  pure def recoveryEvidence(w: World, reason: str, txn: int): List[Evidence] = {
    val last = w.log.select(e => e.generation > 0 and (isFinal(e) or e.reason == "progress"))
      .foldl(EMPTY_EVIDENCE, (_, e) => e)
    val known = if (isFinal(last)) EMPTY_EVIDENCE else last
    val reuseAck = MUTANT == "recovery_ack_as_upper" and known.lower != ABSENT
    val inventedUpper = MUTANT == "invented_upper"
    val pretendPlayed = MUTANT == "generated_as_played" and w.latest > 0
    val lower = if (pretendPlayed) 2 * w.generations.get(w.latest).generated else known.lower
    w.log.append({ ...EMPTY_EVIDENCE,
      generation: if (pretendPlayed) w.latest else known.generation,
      reason: reason, lower: lower, capability: if (pretendPlayed) "confirmed" else known.capability,
      upper: if (reuseAck) lower else if (inventedUpper) 0 else ABSENT,
      upperUnknown: not(reuseAck or inventedUpper), txn: txn,
    })
  }

  pure def endCall(w: World, reason: str, txn: int): World = {
    val evidenceTxn = if (MUTANT == "non_atomic_end") txn + 1 else txn
    val log = if (MUTANT == "close_without_final") w.log else recoveryEvidence(w, reason, evidenceTxn)
    { ...w, current: 0, log: log.append({ ...EMPTY_EVIDENCE, reason: "callEnded", txn: txn }) }
  }

  // 到期扫描独立于客户端。整个结束批次成功后，重试只看到该流已结束。
  action recoverCall: bool = all {
    callActive, not(world.alive),
    world' = endCall(world, "gateway_crash", world.log.length()),
  }

  action retryRecovery: bool = all {
    not(callActive), world.log.select(e => e.reason == "gateway_crash").length() > 0,
    if (MUTANT == "duplicate_recovery") world' = endCall(world, "gateway_crash", world.log.length())
    else stutter,
  }

  action closeSession: bool = {
    val txn = world.log.length()
    val ended = if (callActive) endCall(world, "session_close", txn) else world
    all {
      not(sessionClosed), world.log.select(e => e.reason == "callReplaced").length() == 0,
      world' = { ...ended, log: ended.log.append({ ...EMPTY_EVIDENCE, reason: "sessionClosed", txn: txn }) },
    }
  }

  // 替换标记代表新 CallStarted，后续只检验旧流的证据围栏。
  action replaceCall: bool = {
    val txn = world.log.length()
    val ended = endCall(world, "call_replaced", txn)
    all {
      callActive,
      world' = { ...ended, log: ended.log.append({ ...EMPTY_EVIDENCE, reason: "callReplaced", txn: txn }) },
    }
  }

  action step = any {
    { nondet aligned = Set(false, true).oneOf() startGeneration(aligned) },
    { nondet g = GENERATIONS.oneOf() generate(g) },
    { nondet g = GENERATIONS.oneOf() send(g) },
    { nondet g = GENERATIONS.oneOf() nondet c = CHUNKS.oneOf() receive(g, c) },
    { nondet g = GENERATIONS.oneOf() nondet c = CHUNKS.oneOf() dropChunk(g, c) },
    { nondet g = GENERATIONS.oneOf() nondet s = SAMPLES.oneOf() play(g, s) },
    { nondet g = GENERATIONS.oneOf() responseDone(g) },
    { nondet g = GENERATIONS.oneOf() cancel(g) },
    { nondet g = GENERATIONS.oneOf() rejectText(g) },
    { nondet g = GENERATIONS.oneOf() nondet reports = Set(false, true).oneOf()
      nondet finalAck = Set(false, true).oneOf() captureAck(g, reports, finalAck) },
    { nondet g = GENERATIONS.oneOf() nondet seq = CHUNKS.oneOf() dropAck(g, seq) },
    { nondet g = GENERATIONS.oneOf() nondet seq = CHUNKS.oneOf() deliverAck(g, seq) },
    { nondet g = GENERATIONS.oneOf() reachPlaybackEstimate(g) },
    { nondet g = GENERATIONS.oneOf() expireWindow(g) },
    { nondet g = GENERATIONS.oneOf() persistProgress(g) },
    { nondet g = GENERATIONS.oneOf() finalizeExpired(g) },
    crash, disconnect, recoverCall, retryRecovery, closeSession, replaceCall, stutter,
  }

  val evidenceLog = world.log.select(e => e.reason == "progress" or isFinal(e))
  val ConfirmedSubsetOfPlayed = evidenceLog.foldl(true, (ok, e) =>
    ok and (if (e.generation == 0) e.lower == ABSENT
      else e.lower <= prefix(gen(e.generation).played)))
  val KnownUpperContainsPlayed = evidenceLog.foldl(true, (ok, e) =>
    ok and (if (e.upper == ABSENT) e.upperUnknown
      else e.generation > 0 and gen(e.generation).played.forall(s => s < e.upper)))
  val NoOldPlaybackAfterGenerationSwitch = world.latest == 2 implies gen(1).played == world.playedAtSwitch
  // 正常结束帧只开启本代窗口。当前代标识保留到切换代次或通话结束。
  val OldEndCannotCloseNewGeneration = not(world.staleEndChangedCurrent) and
    (gatewayActive implies world.current == world.latest)
  val CrashAndDisconnectHonestUnknown = evidenceLog.foldl(true, (ok, e) =>
    ok and ((e.reason == "gateway_crash") implies (e.upperUnknown and e.upper == ABSENT)))
  val NoTextWithoutAlignment = evidenceLog.foldl(true, (ok, e) =>
    ok and (if (e.generation == 0) e.segments == Set()
      else e.segments.forall(end => {
        val x = gen(e.generation)
        end <= e.lower and end <= prefix(x.played) and
          (if (x.aligned) Set(2, 6).contains(end) else x.done and end == 6)
      })))
  val AtMostOneFinalPerGeneration = Set(0, 1, 2).forall(g =>
    evidenceLog.select(e => isFinal(e) and e.generation == g).length() <= 1)

  val EvidenceWatermarksOrdered = evidenceLog.foldl(true, (ok, e) =>
    ok and ((e.capability == "confirmed") == (e.lower != ABSENT)) and
      (e.upper != ABSENT implies (not(e.upperUnknown) and e.lower <= e.upper)) and
      (if (e.generation == 0) e.received == ABSENT
        else (e.received != ABSENT implies e.lower <= e.received) and e.received <= 2 * gen(e.generation).sent and
          e.upper <= 2 * gen(e.generation).sent and gen(e.generation).sent <= gen(e.generation).generated))
  val NoEvidenceAfterCallEnded = (sessionClosed implies not(callActive)) and world.log.indices().forall(i =>
    if (world.log[i].reason != "callEnded" or i == world.log.length() - 1) true
    else i == world.log.length() - 2 and Set("sessionClosed", "callReplaced").contains(world.log[i + 1].reason))
  val NoAckAfterWindow = not(world.acceptedLateAck)
  val EndSettlesAtomically = world.log.indices().forall(i => {
    val e = world.log[i]
    if (e.reason == "callEnded") {
      if (i == 0) false else isFinal(world.log[i - 1]) and world.log[i - 1].txn == e.txn
    } else if (e.reason == "callReplaced") {
      if (i == 0) false else world.log[i - 1].reason == "callEnded" and world.log[i - 1].txn == e.txn
    } else if (e.reason == "sessionClosed") {
      // 已结束的通话允许后续另开事务关闭 Session。
      if (world.log.select(entry => entry.reason == "callEnded").length() != 1 or i == 0) false
      else world.log[i - 1].reason == "callEnded" and
        (if (i >= 2 and world.log[i - 2].reason == "session_close") world.log[i - 1].txn == e.txn else true)
    } else true
  })
  val TranscriptPlaybackRespectsEvidence = evidenceLog.foldl(true, (ok, e) => {
    val full = e.completed and e.lower == 6 and e.capability == "confirmed" and e.segments.contains(6)
    val required = if (not(isFinal(e)) or e.moderated) "none"
      else if (full) "confirmed" else if (e.natural and e.lower == ABSENT) "unverified" else "none"
    ok and e.playback == required
  })

  val allInvariants = and {
    ConfirmedSubsetOfPlayed, KnownUpperContainsPlayed, NoOldPlaybackAfterGenerationSwitch,
    OldEndCannotCloseNewGeneration, CrashAndDisconnectHonestUnknown, NoTextWithoutAlignment,
    AtMostOneFinalPerGeneration, EvidenceWatermarksOrdered, NoEvidenceAfterCallEnded,
    NoAckAfterWindow, EndSettlesAtomically, TranscriptPlaybackRespectsEvidence,
  }
}

module correct { import playback(MUTANT = "none").* }

module scenarios {
  import playback(MUTANT = "none").*

  action sendChunk(g: int): bool = generate(g).then(send(g))

  run normalPlaybackWitnessTest = initWith(true).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1))
    .then(responseDone(1)).then(receive(1, 2)).then(receive(1, 1)).then(receive(1, 3))
    .then(play(1, 0)).then(play(1, 1)).then(play(1, 2))
    .then(play(1, 3)).then(play(1, 4)).then(play(1, 5))
    .then(captureAck(1, true, true)).then(deliverAck(1, 1)).then(deliverAck(1, 1))
    .then(all {
      assert(evidenceLog.length() == 1 and evidenceLog[0].reason == "terminal_final"),
      assert(evidenceLog[0].lower == 6 and evidenceLog[0].segments == Set(6) and evidenceLog[0].playback == "confirmed"),
      assert(allInvariants),
      stutter,
    })

  run lostAckMidChunkInterruptWitnessTest = initWith(true).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(receive(1, 1)).then(play(1, 0))
    .then(captureAck(1, true, false)).then(dropAck(1, 1)).then(cancel(1))
    .then(startGeneration(false)).then(receive(1, 2)).then(responseDone(1)).then(generate(2))
    .then(expireWindow(1)).then(finalizeExpired(1))
    .then(all {
      assert(world.current == 2 and gen(1).played == Set(0) and gen(1).dropped == Set(2)),
      assert(evidenceLog[0].lower == ABSENT and evidenceLog[0].upper == 4),
      assert(evidenceLog[0].capability == "negotiated_no_ack" and evidenceLog[0].segments == Set()),
      assert(allInvariants),
      stutter,
    })

  run recoveryWithDurableGenerationWitnessTest = initWith(true).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1)).then(responseDone(1))
    .then(receive(1, 1)).then(play(1, 0)).then(captureAck(1, true, false)).then(deliverAck(1, 1))
    .then(persistProgress(1)).then(crash).then(disconnect).then(play(1, 1)).then(recoverCall)
    .then(all {
      assert(not(callActive) and evidenceLog[1].reason == "gateway_crash"),
      assert(evidenceLog[1].generation == 1 and evidenceLog[1].lower == 1 and gen(1).played == Set(0, 1)),
      assert(evidenceLog[1].upperUnknown and evidenceLog[1].upper == ABSENT),
      assert(allInvariants),
      stutter,
    })

  run recoveryWithoutDurableGenerationWitnessTest = initWith(true).then(startGeneration(false))
    .then(sendChunk(1)).then(receive(1, 1)).then(play(1, 0))
    .then(captureAck(1, true, false)).then(deliverAck(1, 1))
    .then(crash).then(recoverCall).then(retryRecovery)
    .then(all {
      assert(not(callActive) and evidenceLog.length() == 1 and evidenceLog[0].reason == "gateway_crash"),
      assert(evidenceLog[0].generation == 0 and evidenceLog[0].lower == ABSENT),
      assert(evidenceLog[0].upperUnknown and evidenceLog[0].upper == ABSENT),
      assert(allInvariants),
      stutter,
    })

  run gapReorderedAckAndCloseTest = initWith(true).then(startGeneration(true))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1))
    .then(receive(1, 1)).then(dropChunk(1, 2)).then(receive(1, 3))
    .then(play(1, 0)).then(captureAck(1, true, false)).then(play(1, 1)).then(play(1, 4))
    .then(captureAck(1, true, false)).then(deliverAck(1, 2)).then(deliverAck(1, 1))
    .then(cancel(1)).then(captureAck(1, true, true)).then(persistProgress(1)).then(expireWindow(1))
    .then(deliverAck(1, 3)).then(closeSession).then(deliverAck(1, 3))
    .then(all {
      assert(gen(1).acks[2].missing == Set(2) and gen(1).played == Set(0, 1, 4)),
      assert(evidenceLog[0].lower == 2 and evidenceLog[0].received == 2 and evidenceLog[0].upper == 6),
      assert(evidenceLog[0].segments == Set(2) and evidenceLog[1].reason == "session_close"),
      assert(evidenceLog[1].lower == 2 and evidenceLog[1].upperUnknown and evidenceLog[1].segments == Set()),
      assert(evidenceLog.length() == 2 and world.log[3].reason == "callEnded" and sessionClosed),
      assert(world.log[2].txn == world.log[3].txn and world.log[3].txn == world.log[4].txn),
      assert(allInvariants),
      stutter,
    })

  run finalizedGenerationIsNotFinalizedAgainTest = initWith(false).then(startGeneration(false))
    .then(sendChunk(1)).then(cancel(1)).then(expireWindow(1)).then(finalizeExpired(1))
    .then(startGeneration(false)).then(sendChunk(2)).then(crash).then(recoverCall).then(retryRecovery)
    .then(closeSession)
    .then(all {
      assert(evidenceLog.length() == 2 and evidenceLog[0].reason == "window_expired"),
      assert(evidenceLog[1].generation == 0 and evidenceLog[1].upperUnknown),
      assert(evidenceLog[0].capability == "unnegotiated" and evidenceLog[0].lower == ABSENT),
      assert(evidenceLog[0].generation == 1 and not(callActive) and sessionClosed),
      assert(allInvariants),
      stutter,
    })

  run replacementSettlesInSameTransactionTest = initWith(false).then(startGeneration(false))
    .then(sendChunk(1)).then(replaceCall)
    .then(all {
      assert(world.log[1].reason == "call_replaced" and world.log[2].reason == "callEnded"),
      assert(world.log[3].reason == "callReplaced" and world.log[1].txn == world.log[3].txn),
      assert(allInvariants),
      stutter,
    })

  run naturalWithoutPlaybackAckIsUnverifiedTest = initWith(false).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1)).then(responseDone(1))
    .then(reachPlaybackEstimate(1)).then(expireWindow(1)).then(finalizeExpired(1))
    .then(all { assert(evidenceLog[0].playback == "unverified" and allInvariants), stutter })

  run interruptBeforePlaybackEstimateOmitsTextTest = initWith(false).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1)).then(responseDone(1))
    .then(cancel(1)).then(expireWindow(1)).then(finalizeExpired(1))
    .then(all { assert(evidenceLog[0].playback == "none" and allInvariants), stutter })

  run partialPlaybackAckOmitsTextTest = initWith(true).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1)).then(responseDone(1))
    .then(receive(1, 1)).then(play(1, 0)).then(captureAck(1, true, false)).then(deliverAck(1, 1))
    .then(reachPlaybackEstimate(1)).then(expireWindow(1)).then(finalizeExpired(1))
    .then(all { assert(evidenceLog[0].lower == 1 and evidenceLog[0].playback == "none" and allInvariants), stutter })

  run disconnectKeepsAckButOmitsUnverifiedTextTest = initWith(true).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1)).then(responseDone(1))
    .then(receive(1, 1)).then(play(1, 0)).then(captureAck(1, true, false)).then(deliverAck(1, 1))
    .then(disconnect).then(expireWindow(1)).then(finalizeExpired(1))
    .then(all {
      assert(evidenceLog[0].playback == "none" and evidenceLog[0].lower == 1 and evidenceLog[0].upper == 6),
      assert(evidenceLog[0].capability == "confirmed" and allInvariants),
      stutter,
    })

  run moderationOmitsUnverifiedTextTest = initWith(false).then(startGeneration(false))
    .then(sendChunk(1)).then(sendChunk(1)).then(sendChunk(1)).then(responseDone(1))
    .then(rejectText(1)).then(expireWindow(1)).then(finalizeExpired(1))
    .then(all { assert(evidenceLog[0].playback == "none" and allInvariants), stutter })

}

module counterexamples {
  import playback(MUTANT = "receive_as_play") as Received
  import playback(MUTANT = "recovery_ack_as_upper") as Recovery
  import playback(MUTANT = "old_end_clears_current") as OldEnd
  import playback(MUTANT = "unaligned_text") as Text
  import playback(MUTANT = "late_ack") as Late
  import playback(MUTANT = "generated_as_played") as Generated
  import playback(MUTANT = "invented_upper") as Upper
  import playback(MUTANT = "close_without_final") as Close
  import playback(MUTANT = "non_atomic_end") as Split
  import playback(MUTANT = "duplicate_recovery") as Duplicate
  import playback(MUTANT = "unverified_interrupt") as Transcript
  import playback(MUTANT = "done_as_playback_end") as Done

  // 每条调度都走原规约的动作。终态必须违反指定性质，工具错误也会让检查失败。
  run receiveAsPlayViolatesConfirmedSubsetOfPlayedTest =
    Received::initWith(true).then(Received::startGeneration(false))
      .then(Received::generate(1)).then(Received::send(1)).then(Received::receive(1, 1))
      .then(Received::captureAck(1, false, false)).then(Received::deliverAck(1, 1))
      .then(Received::cancel(1)).then(Received::expireWindow(1))
      .then(Received::finalizeExpired(1))
      .then(all { assert(not(Received::ConfirmedSubsetOfPlayed)), Received::stutter })

  run recoveryAckAsUpperViolatesKnownUpperContainsPlayedTest =
    Recovery::initWith(true).then(Recovery::startGeneration(false))
      .then(Recovery::generate(1)).then(Recovery::send(1)).then(Recovery::receive(1, 1))
      .then(Recovery::play(1, 0)).then(Recovery::captureAck(1, true, false))
      .then(Recovery::deliverAck(1, 1)).then(Recovery::play(1, 1))
      .then(Recovery::cancel(1)).then(Recovery::persistProgress(1))
      .then(Recovery::crash).then(Recovery::disconnect).then(Recovery::recoverCall)
      .then(all {
        assert(not(Recovery::KnownUpperContainsPlayed)),
        assert(not(Recovery::CrashAndDisconnectHonestUnknown)),
        Recovery::stutter,
      })

  run oldEndClearsCurrentViolatesOldEndCannotCloseNewGenerationTest =
    OldEnd::initWith(true).then(OldEnd::startGeneration(false)).then(OldEnd::cancel(1))
      .then(OldEnd::startGeneration(false)).then(OldEnd::responseDone(1))
      .then(all { assert(not(OldEnd::OldEndCannotCloseNewGeneration)), OldEnd::stutter })

  run unalignedTextViolatesNoTextWithoutAlignmentTest =
    Text::initWith(true).then(Text::startGeneration(false))
      .then(Text::generate(1)).then(Text::send(1)).then(Text::receive(1, 1)).then(Text::play(1, 0))
      .then(Text::cancel(1)).then(Text::captureAck(1, true, true)).then(Text::deliverAck(1, 1))
      .then(all { assert(not(Text::NoTextWithoutAlignment)), Text::stutter })

  run lateAckViolatesWindowTest = Late::initWith(true).then(Late::startGeneration(false))
    .then(Late::generate(1)).then(Late::send(1)).then(Late::receive(1, 1))
    .then(Late::play(1, 0)).then(Late::cancel(1)).then(Late::captureAck(1, true, false))
    .then(Late::expireWindow(1)).then(Late::deliverAck(1, 1))
    .then(all { assert(not(Late::NoAckAfterWindow)), Late::stutter })

  run generatedAsPlayedViolatesConfirmedSubsetTest = Generated::initWith(true).then(Generated::startGeneration(false))
    .then(Generated::generate(1)).then(Generated::send(1)).then(Generated::crash).then(Generated::recoverCall)
    .then(all { assert(not(Generated::ConfirmedSubsetOfPlayed)), Generated::stutter })

  run inventedUpperViolatesCrashUnknownTest = Upper::initWith(false).then(Upper::crash).then(Upper::recoverCall)
    .then(all { assert(not(Upper::CrashAndDisconnectHonestUnknown)), Upper::stutter })

  run closeWithoutFinalViolatesAtomicSettlementTest = Close::initWith(false).then(Close::closeSession)
    .then(all { assert(not(Close::EndSettlesAtomically)), Close::stutter })

  run splitReplaceViolatesAtomicSettlementTest = Split::initWith(false).then(Split::replaceCall)
    .then(all { assert(not(Split::EndSettlesAtomically)), Split::stutter })

  run recoveryRetryViolatesFinalUniquenessTest = Duplicate::initWith(false)
    .then(Duplicate::crash).then(Duplicate::recoverCall).then(Duplicate::retryRecovery)
    .then(all { assert(not(Duplicate::AtMostOneFinalPerGeneration)), Duplicate::stutter })

  run unverifiedInterruptedTextViolatesTranscriptRulesTest = Transcript::initWith(false)
    .then(Transcript::startGeneration(false)).then(Transcript::cancel(1))
    .then(Transcript::expireWindow(1)).then(Transcript::finalizeExpired(1))
    .then(all { assert(not(Transcript::TranscriptPlaybackRespectsEvidence)), Transcript::stutter })

  run responseDoneAsPlaybackEndViolatesTranscriptRulesTest = Done::initWith(false).then(Done::startGeneration(false))
    .then(Done::generate(1)).then(Done::send(1)).then(Done::generate(1)).then(Done::send(1))
    .then(Done::generate(1)).then(Done::send(1)).then(Done::responseDone(1))
    .then(Done::expireWindow(1)).then(Done::finalizeExpired(1))
    .then(all { assert(not(Done::TranscriptPlaybackRespectsEvidence)), Done::stutter })
}
