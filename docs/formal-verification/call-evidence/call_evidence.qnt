// 以一个源采样为步长建模。网关崩溃后只知道持久证据。
module playback {
  const MUTANT: str
  var s: {phase: str, now: int, sent: int, truth: int, ack: int,
    lower: int, upper: int, committed: bool, lateAck: bool, closed: bool}

  action init = s' = {
    phase: "open", now: 0, sent: 0, truth: 0, ack: 0,
    lower: 0, upper: -1, committed: false, lateAck: false, closed: false,
  }

  action send = all {
    s.phase == "open", s.sent < 3,
    s' = { ...s, sent: s.sent + 1 },
  }

  action consume = all {
    s.truth < s.sent, s.phase != "final",
    s' = { ...s, truth: s.truth + 1 },
  }

  action seal = all {
    s.phase == "open",
    s' = { ...s, phase: "window", now: 0 },
  }

  action tick = all {
    s.phase == "window", s.now < 300,
    s' = { ...s, now: s.now + 100 },
  }

  action acknowledge = all {
    s.phase != "final", s.ack < s.truth,
    s.phase == "open" or s.phase == "window" and (s.now < 300 or MUTANT == "late_ack"),
    s' = { ...s, ack: s.truth, lateAck: s.phase == "window" and s.now >= 300 },
  }

  action finish = all {
    s.phase == "window", s.now == 300,
    s' = { ...s, phase: "final", committed: true, lower: s.ack, upper: s.sent },
  }

  action loseGateway = all {
    s.phase != "final",
    s' = { ...s, phase: "final", committed: true,
      lower: if (MUTANT == "generated_as_played") s.sent else 0,
      upper: if (MUTANT == "invented_upper") 0 else -1,
    },
  }

  action closeSession = all {
    not(s.closed),
    s' = { ...s, phase: "final", closed: true,
      committed: s.committed or MUTANT != "close_without_final",
    },
  }

  action step = any {
    send, consume, seal, tick, acknowledge, finish, loseGateway, closeSession,
    s' = s,
  }

  val allInvariants = all {
    not(s.lateAck),
    s.lower <= s.truth,
    s.upper == -1 or s.truth <= s.upper and s.upper <= s.sent,
    not(s.closed) or s.committed,
  }
}

module correct {
  import playback(MUTANT = "none").*
}

module lateAck {
  import playback(MUTANT = "late_ack").*
}

module generatedAsPlayed {
  import playback(MUTANT = "generated_as_played").*
}

module inventedUpper {
  import playback(MUTANT = "invented_upper").*
}

module closeWithoutFinal {
  import playback(MUTANT = "close_without_final").*
}
