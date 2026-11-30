# 播放窗口 Quint 规约

本规约覆盖一个通话、一个终端、两个输出代次。每代提供三个音频片的位置，每片两个源采样，打断可发生在任意采样之后。片号从 1 开始，源采样位置从 0 开始。水位为连续前缀的首个未覆盖采样，`ABSENT` 表示字段缺省，数值 0 表示已知为零。[ADR-0076 第 3–7 条](../../adr/0076-stream-generation-and-playback-evidence.md#决定) · [架构总纲 §9.2–§9.3](../../design/kernel-business-architecture.md#93-形式化验证与存储一致性门禁清单)

## 模型边界

- 生成数、可能已发送数和已收到片集合各自推进。播放器按源采样记录实际消费，可跨过缺片播放，连续水位保守停在首个洞。ACK 快照在播放器生成，单代最多三条，允许丢失、乱序与重复交付。消费回报的有效协商在通话建立时固定。只有含播放水位的 ACK 能把播放能力推进到已确认。
- `ResponseDone` 或取消开启 `beforeDeadline` 窗口。对于生成已结束且未打断的轮次，`reachPlaybackEstimate` 表示首片发出后的音频时长与宽限已过，随后才可用 `expireWindow` 抽象额外的 300 ms。取消或断线可独立开启停播后的 300 ms 窗口。窗口内，只有播放器保证本代已排空或清队、并带齐缺口时，最终 ACK 才能提前结清。取消表示终端已应用清队，换代同时封住旧代消费。端停播、网关过滤和远端终止的实测延迟由黄金路径夹具独立采集。
- 网关失效后，独立播放器仍可能消费已经排队的音频。按通话恢复把通话租约到期及复查抽象为一步，保留最后一个未结清代次的持久下界并省略上界。无持久代次或最后一条已结清时，以代次 0 记录未知代次。恢复无需等待客户端，成功后的扫描重试保持日志原样。
- 关闭与替换按持久证据保守结清。规约为每条日志分配事务标识，核对同批次的 FINAL、`CallEnded` 和 `SessionClosed` 或新 `CallStarted`。转写播放标记随 FINAL 一起建模。审核简化为是否拒绝正文，真实计时、网络连接协商和提供商行为由外部夹具负责。

## 检查

从仓库根目录运行 `bash docs/formal-verification/stream-playback-window/run.sh`。脚本复用相邻预算规约锁定的 Quint 依赖，并接入 `make verify`。默认使用种子 `0x76` 做 10,000 条、每条最多 40 步的随机模拟。确定性场景给出可达路径。反例测试在相应变异体上重放具体调度，断言指定不变量在终态为假。

脚本还用 `TestGoldenPath2` 导出并回放正常播完、丢 ACK 后打断和网关崩溃恢复三条轨迹。崩溃场景需要 `YANSHI_TEST_PG` 指向可用的测试 PostgreSQL，网关子进程与重启后的网关共用该库。篡改轨迹把丢 ACK 场景的接收水位写成已播下界，必须在连续消费不变量处失败。`make check` 随 Go 测试检查导出快照的确定性。

| 不变量 | 含义 |
| --- | --- |
| `ConfirmedSubsetOfPlayed` | 每条持久下界都由播放器的真实连续消费覆盖。 |
| `KnownUpperContainsPlayed` | 已知上界覆盖每个实际消费的采样，包括缺片之后的消费。 |
| `NoOldPlaybackAfterGenerationSwitch` | 换代时记录旧代真值，之后旧代消费集合保持不变。 |
| `OldEndCannotCloseNewGeneration` | 旧结束帧保持当前代标识和当前代状态不变。 |
| `CrashAndDisconnectHonestUnknown` | 恢复 FINAL 省略上界并设置 `upper_unknown`。 |
| `NoTextWithoutAlignment` | 已确认句段有可靠对齐，或有覆盖整轮独立合成音频的完整消费证据。 |
| `AtMostOneFinalPerGeneration` | 每个持久代次，包括恢复占位代次 0，最多一条 FINAL。 |
| `EvidenceWatermarksOrdered` | 可选水位及播放能力保持一致，已知水位保持顺序。 |
| `NoEvidenceAfterCallEnded` | 结清证据先于 `CallEnded`，会话关闭后没有新的证据。 |
| `NoAckAfterWindow` | 到期后的 ACK 无法改变本轮证据。 |
| `EndSettlesAtomically` | FINAL 与 `CallEnded` 同批，抢先关闭或替换的事件也属于该批次。 |
| `TranscriptPlaybackRespectsEvidence` | 完整播放才标为已确认。没有消费水位时，预计播放时间及宽限已过且全程未打断才能标为未确认。 |

反例覆盖已接收或已生成冒充已播、虚构恢复上界、旧结束帧越界、无对齐打断写正文、窗外 ACK 被采纳、结束漏写 FINAL、替换跨事务、恢复重试重复结清及把 `ResponseDone` 当作播放结束。场景覆盖完整播放、预计播完后无 ACK、预计播完前被打断、只确认部分播放、部分播放后断线、审核拒绝、关闭抢先、替换、网关崩溃后的两种恢复分支，以及已结清代次的恢复重试。

## 卡 8 的 Go 轨迹回放约定

1. 黄金路径 2 的 Go 测试按因果顺序导出观测。提供商夹具记录生成，传输夹具记录发送、投递和丢失，独立播放器记录实际消费，事件存储提交记录持久证据和关闭顺序。用同一 `stream_id`、`terminal_id`、`generation`、`ack_seq` 关联，取消 ACK 先核对 `cancel_id`。导出只含标识、枚举、采样区间、证据是否存在及提交顺序。
2. 每条定向轨迹把单通话内开启的真实代次依次映射为 1、2，未知恢复代次仍为 0。用 `startGeneration(aligned)` 标记开启代次，固定夹具产生每片两个源采样。播放器每次消费展开为逐采样 `play(g, sample)`，保留洞和片内停播位置。生成、发送、到达、丢片映射为 `generate`、`send`、`receive`、`dropChunk`。ACK 采集与交付分开映射为 `captureAck`、`deliverAck`、`dropAck`，按采集次序编号，从 1 开始，保留交付乱序和重复。终端应用取消映射为 `cancel`，两种旧结束帧统一映射为对应旧代的 `responseDone`。网关失效、终端失联、预计播放结束和窗口超时分别映射为 `crash`、`disconnect`、`reachPlaybackEstimate`、`expireWindow`。以实际观察到的持久化事务映射 `persistProgress`、`finalizeExpired`、`recoverCall`、`closeSession` 或 `replaceCall`，最终 ACK 提前关闭时由 `deliverAck` 同步落盘。
3. 导出器使用 `YANSHI_TRACE_OUT` 接收目标路径，生成 Quint 测试模块，实例化 `playback(MUTANT = "none")`。每条轨迹生成一个名称以 `Test` 结尾的 `run`，从 `initWith(negotiated)` 开始，用 `.then` 按观测连接上述动作。每个边界使用 `assert` 比对播放器真值与 `gen(g).played`，并比对实测的当前代、持久下界和上界（含缺省、`upper_unknown`）、播放能力、句段、FINAL 归属、转写播放标记和结束批次顺序。每步断言 `allInvariants`。如果动作未使能、观测无法映射，或真实值与模型不同，回放失败。
4. 卡 8 在与模型同一目录输出临时 `playback_trace_replay.*.qnt`，使生成模块能用 `import playback(MUTANT = "none").* from "./stream_playback_window"`。用本规约锁定的 Quint 执行 `quint test --main=playback_trace_replay` 并传入生成文件路径。现有生命周期轨迹已按同类方式导出 Quint 场景并逐步断言。[internal/sim/lifecycle_trace_test.go:397](../../../internal/sim/lifecycle_trace_test.go#L397) · [poc1-lifecycle-recheck/run.sh:64](../poc1-lifecycle-recheck/run.sh#L64)
