# M4 内容安全

> 状态：已实现（接口与检查点，提供商为模拟实现；**上线前须接入真实提供商**）· **边界同步（2026-11-29，见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)）** · ADR-0021
>
> **边界同步（2026-11-29，ADR-0073）**：写前审核与 fail-closed 原则不变；审核检查点随架构演进对齐 L0 统一提交网关、模型流网关与全外发出口（正文、附件、URL、卡片、工具与外部 Agent）的数据披露控制，流式草稿与 Call 音频窗须结合流代次（`generation`）、三段取消与端侧确认证据标明治理边界。

## 1. 目标

EndUser 的输入和模型的正式输出在提交日志前审核，被拦截的内容会从正式记录与后续模型上下文中排除。流式草稿、实时语音和调用结果的边界见 §3。检查由可替换的 `moderation.Moderator` 完成，当前提供关键词模拟实现，真实提供商须在上线前接入。

不做：人工复审工作台；按业务线定制的审核策略（提供商可以按 `BusinessLine` 区分，但配置方式随真实提供商确定）。

## 2. 接口

```go
type Moderator interface {
    Check(ctx, Request) (Verdict, error)
}
type Request struct {
    Stage        Stage   // input | output
    BusinessLine string
    SessionID    string  // 所属 Session：按 Session 注入故障（ADR-0033）与审计，不发给提供商的外部服务
    Text         string  // 输入文本；输出时为回复文本、调用参数与写入日志的思考过程
    Images       []Image // 输入中的图片工件（artifact ID 与 MIME 类型），由提供商自行读取
    Audio        []Audio // 输入中的语音消息工件：模型直接听音频、不经转写，所以须检查音频本身
}
type Verdict struct {
    Block  bool
    Labels []string // 提供商给出的违规类别，用于统计与审计，不含原文
}
```

## 3. 检查点

| 检查点 | 位置 | 违规时 | 提供商不可用时 |
|---|---|---|---|
| 用户输入（新 Run 与插话） | Service.Submit，写日志之前 | 拒绝，HTTP 422；输入不写入日志 | 拒绝，HTTP 503 |
| 模型输出（回复文本、调用参数与写入日志的思考过程） | Worker，模型返回之后、写日志之前（计量之后） | 回复替换为固定的拒答文本，丢弃全部调用，并写入 `ContentModerated`；Run 正常完成 | 丢弃回复（其中的调用从未执行），写入不含正文的 `RunSuspended{reason: "moderation_unavailable"}` 并停放，30 秒起翻倍、至多 10 分钟后重新生成并送检；从第一次挂起起超过 6 小时仍不可用时 Run 以 `moderation unavailable` 失败（ADR-0054） |
| attested MCP 旁听页 | Worker 执行调用路径，写 ToolResult 之前 | 整页送检、逐段复核、违规段占位；组合违规整页占位，不写 ContentModerated | 固定平台错误，不写原文 |
| Call 的转写（用户的话、助手的话） | `service.AppendTranscript`，写日志之前（[Call](./m3-call.md) §6） | 不写日志；中止进行中的回复、停止播放；用户的话违规时说出拒答 | 同违规 |

- **Call 播出的语音**边生成边播放，只能依赖厂商的严格审核；我们的检查在助手整句生成时进行（早于播完），违规时中止剩余的播放（ADR-0027）。
- **失败即拒绝**：内容安全服务不可用时不放行。
- **调用参数也检查**：模型可能以用户的名义发送消息、写文件、保存 Memory，这些内容由调用参数携带。
- **普通调用结果暂不单独检查**：设备、沙箱、未带可信结构化页的 MCP 的结果进入模型上下文，但由其衍生、展示给用户的内容都经过输出检查。上线前评估是否需要对外部来源（MCP、网页）的结果单独检查。
- **上下文压缩的摘要不检查**：它不展示给用户，内容来自已检查过的输入与输出。

attested 页使用 `moderation.Request{Stage: Input, BusinessLine, SessionID, Text}`，Text 为片段文字换行拼接；不使用模型输出的 For 构造。不同读取不缓存审核结果，本次执行完成后的追加重试复用 Worker 的 executed 结果。格式及错误回显边界见 [旁听](./captures.md) §12。

### `ContentModerated` 事件

`{run_id, attempt, stage, labels}`，不含原文。它与替换后的 AssistantMessage 同批提交，记录"这一轮的输出被拦截"，供审计与统计；违规原文不进入日志。

### 流式草稿

实时增量（ADR-0013）在模型生成过程中推送，此时尚未检查。增量本来就是草稿，客户端以提交的 AssistantMessage 为准；输出被拦截时，客户端收到替换后的拒答文本，须用它覆盖草稿。监管若要求草稿也不得展示违规内容，需要真实提供商支持流式检查（按片段检查、违规时取消生成）。

## 4. 模拟提供商

`moderation.Mock`：命中关键词列表即拦截，标签为 `mock`。默认列表只包含测试用的标记词（如 `【违规测试】`），可用 `serve -moderation-terms <文件>` 替换。它不具备真实的识别能力，**只用于开发与测试**；`serve` 使用它时启动日志打印警告，指标 `yanshi_moderation_mock` 为 1。

### 容灾（延展性评审 §8.2）

`moderation.Failover` 接受逗号分隔的提供商列表。前一个提供商超时（`-moderation-timeout`，默认 3 秒）或出错时询问下一个，采用第一个给出的结论。全部不可用时拒绝放行。当前 CLI 只有 `mock` 可加入链，生产容灾须接入故障域独立、经合规确认等价的真实提供商。

尚未做（须先与合规确认）：全部不可用时暂存模型输出而不是重做——内容加密隔离、按 Session 可删、有 TTL，恢复后只重试检查、不重新生成。流式草稿与 Call 音频"先展示后检查"须另定策略：日志的失败即拒绝不等于展示合规。

## 5. 观测

- `yanshi_moderation_checks_total{stage, result}`，result 为 allow | block | error；
- `yanshi_moderation_duration_seconds{stage}`；
- `yanshi_moderation_failovers_total{provider}`：该提供商超时或出错、改问下一个的次数。
- `yanshi_moderation_waits_total{result}`：输出审核不可用时的处理，result 为 suspended（挂起等待，即本轮被丢弃、之后重新生成的次数）| failed（超过等待上限）（ADR-0054）。

日志只记录 Session、Run ID 与标签，不记录内容。

## 6. 验证

- 单元测试：输入拦截时日志中没有该输入；输出拦截时日志中只有拒答文本、没有调用、有 `ContentModerated`；提供商出错时输入返回不可用；输出使 Run 挂起，退避逐次翻倍至上限，退避未到期时被唤醒只重新停放、不写事件，超过等待上限后失败（`TestModerationWait`，ADR-0054）。
- 模拟测试：模拟提供商按随机源拦截或报错；不变量：被拦截的输出原文从不出现在日志中，每个 `ContentModerated` 之后的 AssistantMessage 是拒答文本且没有调用；覆盖统计包含输入拦截、输出拦截、提供商错误，以及输出审核不可用时的挂起（`ModerationWaits`）与挂起之后完成的 Run（`ModerationResumes`）。不变量的镜像与检查点对写入日志的值调用同一函数（输入用 `moderation.ForInput`，输出用 `runtime.ModerationText`），送检文本因此不会与镜像分叉。

## 7. 验证结果

输入/输出拦截、提供商不可用挂起退避与模拟测试不变量均已纳入 `make check` 与 `make sim` 持续回归。
