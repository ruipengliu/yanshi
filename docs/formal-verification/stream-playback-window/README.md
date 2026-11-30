# 播放窗口 Quint 规约

本规约覆盖一个通话、一个终端、两个输出代次。每代提供三个音频片的位置，每片两个源采样，打断可发生在任意采样之后。片号从 1 开始，源采样位置从 0 开始。水位为连续前缀的首个未覆盖采样，`ABSENT` 表示字段缺省，数值 0 表示已知为零。[ADR-0076 第 3–7 条](../../adr/0076-stream-generation-and-playback-evidence.md#决定) · [架构总纲 §9.2–§9.3](../../design/kernel-business-architecture.md#93-形式化验证与存储一致性门禁清单)

## 模型边界

- 生成数、可能已发送数和已收到片集合各自推进。播放器按源采样记录实际消费，可跨过缺片播放，连续水位保守停在首个洞。ACK 快照在播放器生成，单代最多三条，允许丢失、乱序与重复交付。消费回报的有效协商在通话建立时固定。只有含播放水位的 ACK 能把播放能力推进到已确认。
- `ResponseDone` 或取消开启 `beforeDeadline` 窗口，超时抽象为 `expired`。窗口内，只有播放器保证本代已排空或清队、并带齐缺口时，最终 ACK 才能提前结清。取消表示终端已应用清队，换代同时封住旧代消费。端停播、网关过滤和远端终止的实测延迟由黄金路径夹具独立采集。
- 网关失效后，独立播放器仍可能消费已经排队的音频。按通话恢复把在场到期与宽限期复查抽象为一步，读取最后一条持久证据，保留确认下界并省略上界。无持久代次时用 0。最后一条已是 FINAL 时只追加 `CallEnded`。模型允许在窗口边界已有一条非 FINAL 证据，以覆盖两条恢复分支。
- 关闭一步完成所有仍可结清的窗口、`CallEnded` 和 `SessionClosed` 的有序提交。播放器消费之外的安全审核、真实计时、网络连接协商和提供商行为由外部夹具负责。

## 检查

从仓库根目录运行 `bash docs/formal-verification/stream-playback-window/run.sh`。脚本复用相邻预算规约锁定的 Quint 依赖，并接入 `make verify`。默认使用种子 `0x76` 做 10,000 条、每条最多 40 步的随机模拟。确定性场景给出可达路径。反例测试在相应变异体上重放具体调度，断言指定不变量在终态为假。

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

四个变异体分别把已接收水位当作确认下界、把最后已持久化 ACK 的水位当作恢复上界、让旧结束帧清除当前代，以及在无对齐的打断中写入文本。见证覆盖正常播完并提前结清、ACK 丢失后的片内打断、带持久代次恢复和无持久代次恢复。另有缺片、ACK 乱序与关闭抢先的组合场景，以及已结清代次的恢复去重场景。

## 卡 8 的 Go 轨迹回放约定

1. 黄金路径 2 的 Go 测试按因果顺序导出观测。提供商夹具记录生成，传输夹具记录发送、投递和丢失，独立播放器记录实际消费，事件存储提交记录持久证据和关闭顺序。用同一 `stream_id`、`terminal_id`、`generation`、`ack_seq` 关联，取消 ACK 先核对 `cancel_id`。导出只含标识、枚举、采样区间、证据是否存在及提交顺序。
2. 每条定向轨迹把单通话内开启的真实代次依次映射为 1、2，未知恢复代次仍为 0。用 `startGeneration(aligned)` 标记开启代次，固定夹具产生每片两个源采样。播放器每次消费展开为逐采样 `play(g, sample)`，保留洞和片内停播位置。生成、发送、到达、丢片映射为 `generate`、`send`、`receive`、`dropChunk`。ACK 采集与交付分开映射为 `captureAck`、`deliverAck`、`dropAck`，按采集次序编号，从 1 开始，保留交付乱序和重复。终端应用取消映射为 `cancel`，两种旧结束帧统一映射为对应旧代的 `responseDone`。网关失效、终端失联和窗口超时分别映射为 `crash`、`disconnect`、`expireWindow`。以实际观察到的持久化事务映射 `persistProgress`、`finalizeExpired`、`recoverCall` 或 `closeSession`，最终 ACK 提前关闭时由 `deliverAck` 同步落盘。
3. 导出器使用 `YANSHI_TRACE_OUT` 接收目标路径，生成 Quint 测试模块，导入 `correct.*`。每条轨迹生成一个名称以 `Test` 结尾的 `run`，从 `initWith(negotiated)` 开始，用 `.then` 按观测连接上述动作。每个边界使用 `assert` 比对播放器真值与 `gen(g).played`，并比对实测的当前代、持久下界和上界（含缺省、`upper_unknown`）、播放能力、句段、FINAL 归属和关闭顺序。每步断言 `allInvariants`。如果动作未使能、观测无法映射，或真实值与模型不同，回放失败。
4. 卡 8 在与模型同一目录输出临时 `playback_trace_replay.qnt`，使生成模块能用 `import correct.* from "./stream_playback_window"`。用本规约锁定的 Quint 执行 `quint test --main=playback_trace_replay` 并传入生成文件路径。现有生命周期轨迹已按同类方式导出 Quint 场景并逐步断言。[internal/sim/lifecycle_trace_test.go:397](../../../internal/sim/lifecycle_trace_test.go#L397) · [poc1-lifecycle-recheck/run.sh:64](../poc1-lifecycle-recheck/run.sh#L64)
