---
status: 已接受
---

# 流代次与播放证据

- **相关决定**：[ADR-0027](0027-call-relayed-through-the-gateway.md)、[ADR-0074](0074-session-closed-late-effect-evidence.md)、[ADR-0080](0080-pure-l0-v2-single-track-and-five-layer-architecture.md)。

## 背景

模型生成、网关发送和播放器实际消费各有进度。接收乱序、播放队列积压和断线会让它们分离，打断后的迟到片段也可能与下一次生成交错。通话需要保存可重放的播放证据与工具请求，同时守住实时热路径的延迟预算。[ADR-0027](0027-call-relayed-through-the-gateway.md) · [ADR-0073](0073-kernel-business-layering-and-interaction.md)

## 决定

1. **流标识与代次由服务端分配。** 文本流使用 Run ID，Worker 在每次逻辑生成前分配 `generation = attempt << 32 | attempt 内生成序号`。Attempt 内序号从 1 开始单调递增，成功、失败和压缩均不回拨。Call 使用服务端 `CallStarted` 事件 ID（与 `MeterID` 相同），本次通话的输出代次由持有媒体会话的网关分配。下行片号在代次内从 1 开始，线上代次与片号的 0 保留给旧协议。通话按音频和文本分别计片，`total_chunks` 统计音频片。
2. **握手和播放器能力分开协商。** `Hello.stream_features` 声明最高向后兼容版本、接收回报和播放器消费回报，`Welcome.stream_features` 返回交集。`CallStart.player_features` 按实际播放器收紧，`CallReady` 返回服务端流标识和有效能力。缺省或版本为 0 时走旧协议，旧连接只收旧形状，网关丢弃这些连接发来的 `PlaybackAck`。网关对首帧与后续文本帧使用 protojson `DiscardUnknown`；新文本客户端向旧网关发送新形状 `Hello` 后若收到 1008，重连并退回旧形状 `Hello`。
3. **水位按源采样，缺口按片号。** 下行音频区间为 `[start_sample, end_sample)`，采用源采样率，重采样后的播放器位置须换算回源采样。`PlaybackAck` 的两个水位分别指连续接收、连续实际消费前缀中首个未覆盖的采样。缺省表示无证据，显式 0 表示已知为零。`missing_chunks` 是代次内音频片号的闭区间，跨洞部分保守排除在连续前缀之外。P3 仅记录连续前缀。ACK 按 `(stream_id, generation, terminal_id, ack_seq)` 去重。`CallResponseDone` 报告已生成的总音频片数和源采样数。宿主排空或停播清队、保证此代不会再消费且报告全部缺口后，才以 `final` 提前关闭默认 300 ms 的证据聚合窗口。
4. **取消分三段。** 端侧收到 `StreamCancelled{stream_id, generation, cancel_id, reason}` 后停止并清空对应代次，网关停发并拒绝该代的迟到增量与结束帧，远端算力终止依据独立证据结算。`CallControl` 带流标识、代次与取消标识，停播 ACK 用 `cancel_id` 关联，`stop_elapsed_us` 以微秒记录单调时钟耗时。`StreamCancelled` 经不可静默丢弃的控制通道发送，满队列时先挤掉普通增量，控制消息仍无法进入时断开；SSE 透传同一信号。旧端仅在被取消的代次仍是本连接当前输出时，以 `LiveDelta{end}` 或 `CallSpeech{}` 降级。
5. **证据按版本校验。** `StreamEvidenceRecorded` 仍为 Event 字段 48。版本 0 保留原回放语义，版本 1 启用下列校验，未知版本拒绝。v1 的四个已知水位保持 `played ≤ possibly_played ≤ sent ≤ generated`，已知的接收水位处在确认播放与发送之间。未协商播放器消费回报或尚无可确认的 ACK 时，`played_through` 须缺省。播放能力为 `CONFIRMED` 时必须填写 `played_through`，已知零播须显式填写 0，即使句段列表为空。v1 的句段与引用只写入 `confirmed_segments`，归约器拒绝填写旧字段 `confirmed_content_ref`。已审核句段须有可靠对齐以及独立证据覆盖整个句段，独立合成且完整播完的句段可提供句段级对齐。无可靠对齐时只保存采样证据，禁止按字数比例推断已播文本。整句生成、`Say` 和 `CallResponseDone` 都无法证明实际消费。端侧 feed 仅公开水位、范围和解释这些值所需的元数据，剥离信封与受控引用。
6. **崩溃按通话恢复。** 网关以预分配的 `CallStarted` 事件 ID 在现有 presence 存储登记通话租约，随后写入 `CallStarted`。租约独立于 Session 订阅，不计入对外的在场列表。网关每 30 秒续期，有效期 90 秒。Janitor 默认每 60 秒扫描一次，正常运转时自网关停止续期起最多 150 秒结清。首片前不写逐代 `OPEN`。Janitor 锁定过期租约后经 service 在同一个日志事务写入保守的 `FINAL` 与 `CallEnded`。失败保留候选供下轮复查。恢复采用最后一条未结清持久证据的代次与确认下界。已结清代次的证据保持原样，未知代次用 0 表示。恢复证据设 `upper_unknown` 并省略上界。v1 只有 `upper_unknown` 为真且 `end_reason` 非空的保守恢复证据可使用代次 0。删除沿用 `app.SessionData` 的在场清理。恢复无需任何客户端动作。
7. **关闭竞争按日志提交顺序裁决。** Call 被替换或 Session 关闭时，先在同一事务内结清证据并写 `CallEnded`，再开启新 Call 或写 `SessionClosed`。关闭提交后，播放证据和通话工具事实都不可追加。删除屏障依然优先。[ADR-0074](0074-session-closed-late-effect-evidence.md)
8. **通话工具请求是给 L1 的事实。** L0 以 Event 49 `StreamToolRequested` 记录 `MODEL_RELAY` 来源和不透明参数。`(stream_id, generation, provider_tool_call_id)` 在 Session 内只接受一次。L0 写入方须在提交前按该键去重，并在并发冲突后重新检查已提交事实。到达归约器的重复提交表明写入方有缺陷，因此同键同参和同键异参均拒绝追加。事实进入 `History`，去重键在上下文压缩后仍由投影保留。端侧 feed 默认拒绝。入口 A 经 `call.Orchestrator{Prepare, Attach}` 配置媒体会话及桥接结果，工具的路由和编排策略由 L1 承担。L0 用 Event 50 `StreamToolSettled` 记录未被接受的终态，字段为 `stream_id`、`generation`、`provider_tool_call_id` 和 `disposition`。按相同键绑定当前通话中未结清的请求，每键至多一条，Session 关闭后拒绝追加。处置可为 `REJECTED_BY_MODERATION` 或 `INVALID_PARAMS`，缺省与未知取值拒绝。暂时超额保留待处理事实。接受时由派生输入事件的 `causal_event_id` 指向请求。端侧 feed 默认隐藏回执。该回执记录流工具请求的处理结果，独立于 [ADR-0030](0030-decisions-as-events.md) 的 Run 和 Attempt 内判断 `DecisionMade`。滚动升级必须先升级日志读方，再启用写方写入新事件。投影快照在独立字段保存当前通话的流标识与待处理事实。

9. **助手语音转写随最终证据提交。** `CallTranscript.playback` 使用字段 5。默认 `UNSPECIFIED` 保留旧回放语义，并沿用于用户 ASR。收到有效的消费水位后，仅当水位覆盖整轮音频且无缺口，才把已审核的正文记为 `CONFIRMED`。回报中断时保留已有的水位，部分消费只写证据，有可靠对齐时可以写确认句段。没有有效消费水位时，整轮正文须通过审核，并从首片发出起至预计播放结束均未观察到 VAD、本地插话、审核取消、挂断或断线，才可标记为 `UNVERIFIED`。预计播放结束等于首片发出时刻加源音频总时长与宽限，宽限默认 1 秒，由网关配置，计时取自 `clock.Clock`。模型与摘要读者显式保留未确认转写的不确定性。历史 `interrupted=true` 转写沿用旧前缀。
10. **按预计播放结束关闭证据窗口。** 已结束生成的代次在 `max(ResponseDone 时刻, 预计播放结束时刻) + 300ms` 关窗。第一片发出之前没有可用的预计播放结束时刻。满足消费与缺口条件的 `final` ACK 可以提前关窗。尚在等待播放的代次被打断时，改为封代时刻加 300 ms。窗口已到期时仍拒收新 ACK。

## 验收与重审

验收以独立播放器记录的实际消费轨迹为准，覆盖乱序、缺片、旧代结束帧、网关重启及取消无回应。分别测量端停播、网关拒旧代和远端终止延迟，并统计无终止证据次数。若业务需要保留跨洞播放证明或逐代崩溃恢复，再重审证据形状与热路径写入成本。[架构总纲](../architecture.md)

**残余风险。** 没有消费水位时，实际播放可能因传输、排队或暂停超出音频时长与配置的宽限。如果打断晚于 FINAL 提交，已写入的 `UNVERIFIED` 正文无法撤回。收到过有效消费水位时，只有完整播放证据才允许写入整句正文。

## 修订注记（2026-12-24）

保留流代次与播放证据规则。[内核装配](../../internal/kernel/wiring/kernel.go)显式安装 `RecoverCallTools`，默认按日志顺序[恢复待处理工具事实](../../internal/kernel/service/call_recover.go)，无需构造 [Gateway](../../internal/gateway/assembly.go)。自定义输入语义须在各角色配置相同恢复逻辑。有待处理请求却缺少恢复器时，[Worker 接管](../../internal/kernel/wiring/kernel_execution.go)与[通话替换或结束](../../internal/kernel/service/call.go)返回 `ErrExecutionConfiguration`，禁止跳过事实。
