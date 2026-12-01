# 模型流网关

`internal/modelgw` 是 L0 的受管调用入口。应用装配同一网关给 Worker、单次调用、外部循环端点和无状态语音。模型路由仍由 `model.Gateway` 完成，提供商的并发、限速和退避继续由 `model.Guard` 执行。交互、后台 Run 与单次调用沿用原准入类别。发出首个增量后，Guard 停止透明重试。

## 准入与删除

- **同进程入口 A**。Worker 持有租约且投影中的 Run/Attempt 仍归它时，L0 把已绑定的 `model.Provider` 注入 `decisionstep.Step`。句柄按 L0 配置限制模型，标准决策句柄只调用一次。它绑定当步上下文及已持有的租约期限，续约更新期限，步骤退出、租约到期或丢失即失效。L1 自报的 `ExecEpoch` 不参与签发，L1 也无需持有签名私钥。
- **入口 A 的删除屏障**。继续使用现有的删除后租约移除、事件流 `WaitDeleted` 和计量及 `Store.Update` 的事后墓碑检查。热路径只做本地验证，模型调用本身不新增墓碑查询、事件日志读写或 HTTP 往返。跨进程删除和本地取消存在传播窗口，已发出的增量无法收回。Go 句柄依赖分层和安全的 Go 代码，部署隔离用于需要更强的进程边界的 L1。
- **跨进程入口**。`executionModelGrant` 经 `AuthorizeExecutionModel` 核对 Ed25519 用途、隔离域、期限、归属和权威执行代次，再核定配置与披露范围。服务在调用前检查删除，在成功回包前再次检查。空模型白名单拒绝。旧端点仍核对登记的循环和 AgentDef，Worker 对外发整步也照旧先查删除记录。

- **无 Session 的具名操作**。部署在装配时提供操作与固定版本的模型白名单、并发、调用次数上界（最多两次）及工作类别。受信入口固定业务线、EndUser、操作、发布版本、模型和原请求的取消信号。网关核验入口身份、操作权限和注销屏障，签发绑定该请求的进程内句柄，期限取请求、身份和策略的最早截止点。同一请求共享一次配额与并发准入，每次调用单独计量。L0 强制审核输入和输出，按调用时限复查注销，成功回包须采用已审核的内容。模板和 Schema 修复由 L1 处理。见 [ADR-0078](../adr/0078-model-call-ownership-and-admission.md)。

## HTTP 与取消

以下模型端点使用 `Authorization: Bearer <StepToken>`。具名操作经原有 `POST /v1/oneshots/{name}` 进入网关。旧 `POST /v1/loop/chat/completions` 同时支持登记的 HS256 和已有的 Ed25519 调用方。以下路径只接受 Ed25519。

| POST 路径 | 输入与输出 |
|---|---|
| `/v1/model/chat/completions` | Chat Completions JSON，响应支持 JSON 和 SSE |
| `/v1/model/speech/transcribe` | 原始录音字节，返回 JSON `text` |
| `/v1/model/speech/synthesize` | JSON `text`，内容安全检查通过后返回 WAV |
| `/v1/model/streams/{key}/cancel` | `key` 取已授权的 Run ID，原生执行无来源 Run 时取执行 ID，`X-Yanshi-Stream-Generation` 指定正整数代次，接受取消或重复取消返回 204，查无活跃调用及既有取消时返回 404 |

发起请求时可用同一请求头标识代次。缺省时以断开 HTTP 请求取消，网关为其分配私有调用键以便清扫。取消权限绑定 Session、执行 ID 和执行代次。网关先持久化取消请求，再以 PG 通知提示 owner 重查；即使接收取消的网关没有本地调用也能接受。通知丢失时 owner 在周期续租时发现取消，停止转发输出并向提供商传播上下文取消。相同身份和代次的既有记录屏蔽重复准入。

客户端停播、网关拒旧代、远端算力终止是三段独立的观测。前两段分别从取消指令到播放器确认、到网关拒绝旧代测时，第三段到提供商确证停止为止。只有断连或本地取消时远端终止状态未知，记为 `stream_termination_unknown_total`。实时通话只有收到可归因于本次取消的提供方证据才计入 `stream_cancel_remote_seconds`。网关在最后写口封代时记录 `stream_cancel_gateway_seconds`。同一次取消通过 `cancel_id` 关联，指标标签只使用流类别。

## 租约与接管

- 持久流登记在按 Session 分片的 `model_streams`，默认每 10 秒续约一次，30 秒到期。厂商流的增量与媒体帧只读本地租约期限。Session 删除清扫控制记录及未写入账本的回执，准入后经墓碑复查撤回迟到写入。
- Janitor 扫描到期租约，按 `owner_epoch` 封代并记录 `termination_unknown`。到期封代和用量重试分别限批。旧 owner 的续租和终态提交会被拒绝。之后的推理由调用方发起新的逻辑代次。
- Call 的模型流绑定 `CallStarted` 事件 ID。owner 正常关闭会话时写入 `ended/owner_closed`。逐轮计量沿用现有键，已知用量来自提供商的报告。现有通话租约和保守 FINAL 负责播放结清。[ADR-0076](../adr/0076-stream-generation-and-playback-evidence.md) · [ADR-0078](../adr/0078-model-call-ownership-and-admission.md)

## 计量与前缀

- Worker 保留超额挂起和复查。主回复和摘要由网关在结果采用时写用量，压缩前缀回退只计最终采用的摘要。外部循环整步仍按原规则独立计量，端点模型用量保留评测 `OnUsage`。
- 单次调用共享一次配额和并发准入，初次返回与 Schema 修复返回分别计量。识别按音频秒数向上取整，合成按字数计量。旧语音接口复核已持久化的 Run 回复来源，并审核 L1 选出的朗读文本。
- `System`、`Messages`、`Tools` 以原顺序和内容传给提供商。调用标识与代次仅用于控制与计量。现有 `usage_entries` 支撑写入幂等，现有执行预算继续沿用其预留规则。
- 持久模型与短语音调用的已知用量随终态提交。清扫方以同一用量幂等键重试未完成的结清。已失去所有权的调用无法提交用量回执。实时 Call 经同进程 `modelgw.OpenRealtime` 准入，网关按提供商逐轮报告记录用量与复核配额；无 Run 的 Call 仍绑定其 Session。持久调用控制见 ADR-0078 §2。[ADR-0063](../adr/0063-loop-model-gateway-and-step-token.md)
