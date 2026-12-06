# 模型调用的时限、重试与准入

受管调用的身份、删除屏障、计量和取消入口见[模型流网关](model-gateway.md)。本篇说明提供商路由和调用约束。

> 状态：已实现（当前代码基线）· **目标架构演进方向见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)（2026-11-29）** · 来源：[延展性评审](../review/2026-10-11-scalability-review.md) §4.2、§8.4 第 5 项 · 关联：ADR-0029、ADR-0063
>
> **架构方向调整（2026-11-29，以 ADR-0073 为准）**：
> - **升格为 L0 统一模型流网关（一等标准设施）**：统一服务全部 L1 三类入口与无状态调用，补齐调用标识、硬预算控制、单调流代次（`generation`）、三段取消（端侧停播 / 网关停发并拒旧代次 / 远端停算）与前缀缓存性能治理；不再对“外部循环”与“单次调用”割裂治理。
> - **去业务耦合**：§4 中涉及 `show_card` 提示词调优与 Memory 嵌入策略的内容归 L1/L2，网关自身聚焦提供商治理、流代次与准入。

## 1. 提供商配置

AgentDef 用 `provider/model` 选择模型。`ark` 设置 `ARK_API_KEY`，`tokenhub` 设置 `TOKENHUB_API_KEY`，私有化 OpenAI 兼容服务 `local` 设置 `YANSHI_LOCAL_BASE_URL`。端点与可选凭据见 [网关装配](../../internal/commandconfig/models.go)。

部署可以用 `yanshi serve -providers providers.yaml` 与 `yanshi-eval eval -providers providers.yaml` 注册附加的 OpenAI 兼容提供商。示例文件注册了两个提供商。

```yaml
providers:
  - name: openrouter
    base_url: https://openrouter.example/api/v1
    api_key_env: OPENROUTER_API_KEY
    headers:
      X-Client: yanshi
    effort_suffixes:
      fast: minimal
    concurrency: 16
    min_background: 2
    rps: 8
    timeout: 30s
  - name: gemini-gw
    base_url: http://gemini-gw.internal/v1
```

- `name` 唯一，须避开内置名称（`ark`、`tokenhub`、`local`、`bench`、`echo`、`script`、`codex` 和实时语音使用的 `volc`），且不能含空白、`/` 或 `:`。用 `openrouter/vendor/model:fast` 这类引用选择自定义模型，模型部分可以包含 `/`。
- `base_url` 必须是 HTTP(S) 接口的根地址，客户端追加 `/chat/completions` 或嵌入端点路径。配置 `api_key_env` 时，必须填写非空的环境变量名，变量值用作 Bearer 凭据且必须非空。省略该字段时，客户端不自动设置鉴权头。可选 `headers` 提供请求头，大小写不敏感的重名和保留头 `Authorization`、`Content-Type`、`Accept`、`Content-Length`、`Host` 会使启动失败。自定义供应商的客户端拒绝重定向。YAML 中的未知字段会导致启动失败。
- `effort_suffixes` 将模型 ID 最后一个冒号后的自定义后缀映射成发给上游的 `reasoning_effort`，并从上游模型 ID 中移除该后缀。该映射优先于内置后缀，未匹配时沿用 §4 的规则。
- `concurrency`、`min_background`、`rps`、`timeout` 可独立设置，省略时使用默认值，见 §2 和 §5。`timeout` 是单次尝试的时限（如 `30s`），`0s` 表示不设单次时限。
- `serve` 启动时检查声明中引用的自定义提供商模型是否已在 `pricing.yaml` 中定价，见[配额与用量](./m4-quota-usage.md#价格表)。

Memory 向量检索由 `serve -embedding-model` 或 `YANSHI_EMBEDDING_MODEL` 配置，留空时使用文本相似度。

## 2. 做法

每个真实提供商及压测用的 `bench` 提供商在网关中由 `model.Guard` 包装，各自计数。下表列出 `serve -model-*` 的全局默认配置，提供商可以覆盖自己的准入参数（§5）。`echo`、`script` 直接由网关路由。

| 约束 | 默认 | 配置 |
|---|---|---|
| 一次调用的时限（不含排队与重试等待） | 10 分钟；超时返回 `model.ErrTimeout`，不重试 | `serve -model-timeout` |
| 总时限：准入排队、每次尝试、重试前的等待都计入 | 15 分钟；到期返回 `model.ErrTimeout`；剩余时间等不到下一次重试时立即放弃 | `serve -model-deadline` |
| 流停滞：两次收到数据之间的最长间隔 | 2 分钟；返回 `model.ErrStalled` | `openaicompat.Provider.StallTimeout` |
| 建连、TLS 握手、等待响应头 | 10 秒、10 秒、2 分钟 | `openaicompat.DefaultClient` |
| 暂时性失败的重试 | 2 次，指数退避 1 秒起、最长 30 秒，带抖动；提供商给出更长的 `Retry-After` 时以它为准，不受 30 秒截断（提前重试只会再被限流一次） | `serve -model-retries` |
| 并发上限 | 不限；受限时使用四类优先级与后台 Run 最低份额 | `serve -model-concurrency` |
| 后台 Run 最低在途份额 | 并发上限的 1/8 向上取整（ceil）；不限并发时为 0。须非负且在并发受限时严格小于上限；并发为 1 时须显式设为 0 | `serve -model-min-background`、`model.Limits.MinBackground` |
| 发起速率 | 不限（令牌桶，突发量为一秒的量） | `serve -model-rps` |

- **可以重试的失败**（`model.Retryable`）：HTTP 408、409、425、429、500、502、503、504、529；流中途报告的错误；连接中断与流停滞。
- **不重试**：上下文超长、参数错误、鉴权失败、超时、取消。
- **已输出过增量后不重试**：订阅者已经看到了部分输出，重试会让它们看到两份。这种失败交给 Worker：本步返回错误，下一步重新调用，连续失败计入 `MaxModelErrors`。
- **准入排队按优先级。** 四个队列依次为交互 Run、交互单次调用、后台 Run、后台单次调用，各自先来先得。长任务（ADR-0029）的 Step 标记 `model.WithBackground`；单次调用标记 `model.WithOneshot`，两者组合即后台单次调用。每次释放先扣除离开者的在途数：若后台 Run 在途数小于最低份额且有后台 Run 在等，先交给它；否则按四类顺序交付。后台单次调用不计入最低份额。有空名额且没有任何等待者时直接进入。最低份额只是释放时回填，不抢占、不给后台设上限：空闲时后台仍可占满全部名额。每次重试重新准入，退避期间不占提供商名额。
- **单次调用的并发上限工具。** `model.Slots` 是进程内按键的信号量，零值可用；`model.Slots.Acquire` 接收 ctx、键、限额、最长等待时间，成功返回幂等的释放函数。同键先来先得，限额不大于 0 表示不限，等待时间不大于 0 表示只尝试立即获取；等待超时返回 `model.ErrBusy`，ctx 结束返回其错误。同一键仍有持有者或等待者时，正限额须一致，否则返回配置错误；键空闲即清除。`model.Slots.AcquireAll` 按 `model.SlotReq` 列表顺序获取，部分失败逆序释放全部已持有名额，重复的受限键会被拒绝。每层等待独立计时，总时限由 ctx 控制。`oneshot.Service` 按合计、业务线、声明名的固定顺序构造互不冲突的键，同名各版本共用键，持有到逻辑调用结束（含退避），将 `model.ErrBusy` 映射为 429。服务通过 `app.Options.Oneshots` 与 `app.NewCore` 装配，合计上限默认 8、每层等待默认 2 秒、整个逻辑调用时限默认 60 秒（从声明校验之前开始，覆盖两次模型调用）。业务线配置 oneshots.max_concurrency 为 0 时不再施加该层上限，负数拒绝加载。serve 只有加载到单次调用声明时才校验合计上限必须为正，受限的提供商并发必须严格大于合计上限；声明各版本的并发必须相同且为正。无可用名额返回 429，总时限到期返回 504。
- **连接复用。** `DefaultClient` 每个主机保留最多 256 个空闲连接。`http.DefaultTransport` 只保留 2 个，并发的流式调用多了，每次都要重新握手。
- **外部循环经内核模型端点的调用**（2026-11-25，ADR-0063）走同一个网关与 `Guard`：准入类别沿用这一步（后台 Run 的步在步令牌中带后台标记），时限另受步令牌有效期（这一步的时限）约束。网关错误映射为 OpenAI 形状的错误码，不带提供商原文：上下文超长为 400 `context_length_exceeded`、准入繁忙为 503 `busy`、超时为 504、提供商限流（重试用尽后）为 429 `rate_limit_exceeded`、其余为 502；平台配额超出另为 429 `quota_exceeded`（`docs/design/m5-inputs-triggers-loops.md` §7）。业务线需要内核未接入的提供商时，先按 §5 接入；接入之前它的 AgentDef 不声明 `loop.models`、外部服务自带模型（ADR-0063 第 3 条）。
- 时限、退避与准入只影响调用的节奏和失败方式，不改变执行语义。模拟测试使用脚本化模型，不经过 `Guard`。

## 3. 指标

| 指标 | 说明 |
|---|---|
| `yanshi_model_retries_total{provider}` | 因暂时性失败重试的次数 |
| `yanshi_model_admission_wait_seconds{provider,class}` | 成功准入的每次尝试在速率与并发上限处排队的时间；class 为 interactive、oneshot、background、background_oneshot，只记类别，不记业务线与声明名 |
| `yanshi_model_deadlines_total{provider}` | 总时限内没有结果的调用（排队过久或重试耗尽时间） |

## 4. 提供商：火山方舟（2026-10-11 起默认）

对话与嵌入默认使用火山方舟（`ark`，`ARK_API_KEY`；coding plan 的 `ARK_BASE_URL` 为 `…/api/coding/v3`）。以下行为都用真实请求确认过：

- **思考强度写在模型引用的后缀上**：`ark/doubao-seed-2-1-lite-260915:minimal`。后缀取 `minimal | low | medium | high`，以 `reasoning_effort` 发送（`openaicompat.SplitEffort`）；其他带冒号的模型 ID 原样发送。方舟不接受 `thinking: auto`。默认会先思考，首字延迟明显变长。实测（2026-10-12，同一问题）：`low` 先思考约 27 秒才出正文，思考中途最长停顿 5.7 秒；`minimal` 首字约 0.7 秒。各 Agent 取 `minimal`，以响应速度为先。代价是 `doubao-seed-2-1-lite` 在 `minimal` 下不总按指令用 `show_card` 展示结果（`low` 与 `pro:minimal` 都能），留待其他手段改进。价格表按不带后缀的模型计价。
- **图片与音频**：用户消息中的图片以 `image_url`（data URL）发送，语音消息以 `input_audio` 发送（格式 wav、mp3、m4a；不支持 webm、ogg）。控制台的按住说话不用它，而是先识别成文字（[按住说话](./speech.md)）。二者都由 Worker 从工件内联（单个不超过 4 MB）；语音消息的内容安全检查须覆盖音频本身（`moderation.Request.Audio`）。
- **多模态嵌入**（`doubao-embedding-vision-*`）只提供 `/embeddings/multimodal`：一次请求的全部输入合成一个向量，所以每段文本单独请求（并发 4）。2048 维。Memory 目前只嵌入文本。
- 流式输出中的思考过程（`reasoning_content`）以单独的增量推送给订阅者，随回复写入 `AssistantMessage.reasoning`（ADR-0034）。它不发回给模型。思考的 token 计入输出用量，另记在 `Usage.reasoning_tokens` 中。

## 5. 提供商准入配置与边界

- `serve -model-limit <provider>:<key>=<value>[,<key>=<value>…]` 可重复，支持 `ark`、`tokenhub`、`local`、`bench` 和 `-providers` 声明的名称。例如 `-model-limit ark:concurrency=16,rps=8 -model-limit openrouter:concurrency=1,min-background=0`。键为 `concurrency`、`min-background`、`rps`。优先级从高到低依次为 `-model-limit`、供应商 YAML、全局参数。重复指定同一键时取最后一次。各层均未显式设置后台最低份额时，按最终并发上限推导。
- 同时限制并发和 RPS 时，调用先按类别取得并发名额，再持有名额等待令牌。并发门外的调用尚不能消耗令牌，已有名额的调用共用提供商的令牌桶。RPS 成为瓶颈时，部分名额会用在等待令牌上。只限制 RPS 时，四类调用直接竞争令牌，令牌桶无类别优先级。
- 单次调用的启动校验读取全局 `-model-concurrency`。部署按提供商覆盖并发时，仍须满足 §2 的单次调用容量约束。
- 准入与单次调用的按键上限仍是单进程的。多进程须按持有提供商的进程数静态分摊账号并发与 RPS，并分摊单次调用上限；扩缩容时联动配置，不能把每个进程的最低份额当成全局保证。共享令牌服务尚未实现。
