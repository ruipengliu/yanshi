# 配置模型、工具与发布

先按[身份指南](api.md)准备业务线配置。最小示例见 [agents](../../agents/)、[价格表](../../pricing.yaml) 和 [业务线配置模板](../../deploy/k8s/overlays/example/businesslines/example.yaml)。模板未填公钥，本地开发用 `yanshi keygen -business-line demo` 生成配置。每个部署的实际参数以 `yanshi serve -h` 为准。

## 执行审批密钥

按 [ADR-0014](../adr/0014-business-line-signed-tokens.md) 为每个部署单元、业务线和用途分别生成独立 Ed25519 密钥。通过本地 Secret 挂载目录，文件名为 `<business_line>@<kid>.pem`，每份文件只放一把密钥。`kid` 在同一密钥环内全局唯一，不含 `@`。原有 `<business_line>.pem` 仍对应 `step-<business_line>` 或 `approval-<business_line>`。身份令牌仍由业务线签发。

- `-kernel-step-keys` 只用于 v2 步令牌，网关和 Worker 均挂载签发目录。启用 JWT 时，声明了 `loop.models` 的 v2 循环须在每个登记业务线有可用的步令牌签发私钥，缺少时启动失败。缺少审批私钥时仍可启动，但不能批准受控效果。
- `-kernel-approval-keys` 用于绑定命令的 `approval_proof`。网关（含合跑的 `-roles all`）挂载 PKCS#8 私钥目录，独立 Worker 在同名参数下挂载对应 PKIX 公钥目录，仅验签。勿向独立 L1 或适配器分发签名私钥。适配器使用网关公布的 JWKS 或受信公钥包。
- 受信本地能力通过 `ApprovalParams` 指定可公开且必须核对的顶层标量字段，`OptionalApprovalParams` 声明命令中出现就须展示并核对的字段，固定接收方用 `ApprovalRecipient`。有参数的审批缺少字段声明时拒绝，旧待办无法核对时可否决或等待超时。

### 轮换内核密钥

签发目录中每个业务线须有且仅有一把 PKCS#8 私钥，可同时放多把 PKIX 公钥。独立 Worker 的审批目录只放公钥。以下以业务线 `biz` 的审批密钥为例，逐阶段更新挂载并滚动重启对应角色。

1. 保留网关的 `biz.pem` 私钥，向网关、Worker 和适配器发布新公钥 `biz@approval-next.pem`，确认验签方已按新旧两个 `kid` 加载。
2. 在网关的一次挂载更新中，将 `biz.pem` 换为原公钥，将 `biz@approval-next.pem` 换为新私钥。Worker 继续保留两把公钥。
3. 确认所有签发实例完成切换，旧凭证已过期，再撤下旧公钥。步令牌按相同顺序独立轮换，各用途和隔离域不得复用密钥。

## 提供商配置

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
- `effort_suffixes` 将模型 ID 最后一个冒号后的自定义后缀映射成发给上游的 `reasoning_effort`，并从上游模型 ID 中移除该后缀。该映射优先于内置思考强度后缀（`openaicompat.SplitEffort`），均未匹配时原样发送模型 ID。
- `concurrency`、`min_background`、`rps`、`timeout` 可独立设置，省略时使用默认值，见 `yanshi serve -h`。`timeout` 是单次尝试的时限（如 `30s`），`0s` 表示不设单次时限。
- `serve` 启动时检查声明中引用的自定义提供商模型是否已在 `pricing.yaml` 中定价，见配额与用量。

Memory 向量检索由 `serve -embedding-model` 或 `YANSHI_EMBEDDING_MODEL` 配置，留空时使用文本相似度。

- **思考强度写在模型引用的后缀上**：`ark/doubao-seed-2-1-lite-260915:minimal`。后缀取 `minimal | low | medium | high`，以 `reasoning_effort` 发送（`openaicompat.SplitEffort`）；其他带冒号的模型 ID 原样发送。方舟不接受 `thinking: auto`。默认会先思考，首字延迟明显变长。实测（2026-10-12，同一问题）：`low` 先思考约 27 秒才出正文，思考中途最长停顿 5.7 秒；`minimal` 首字约 0.7 秒。各 Agent 取 `minimal`，以响应速度为先。代价是 `doubao-seed-2-1-lite` 在 `minimal` 下不总按指令用 `show_card` 展示结果（`low` 与 `pro:minimal` 都能），留待其他手段改进。价格表按不带后缀的模型计价。
- **图片与音频**：用户消息中的图片以 `image_url`（data URL）发送，语音消息以 `input_audio` 发送（格式 wav、mp3、m4a；不支持 webm、ogg）。控制台的按住说话不用它，而是先识别成文字（[按住说话](speech.md)）。二者都由 Worker 从工件内联（单个不超过 4 MB）；语音消息的内容安全检查须覆盖音频本身（`moderation.Request.Audio`）。
- **多模态嵌入**（`doubao-embedding-vision-*`）只提供 `/embeddings/multimodal`：一次请求的全部输入合成一个向量，所以每段文本单独请求（并发 4）。2048 维。Memory 目前只嵌入文本。

## 准入与限流

- `serve -model-limit <provider>:<key>=<value>[,<key>=<value>…]` 可重复，支持 `ark`、`tokenhub`、`local`、`bench` 和 `-providers` 声明的名称。例如 `-model-limit ark:concurrency=16,rps=8 -model-limit openrouter:concurrency=1,min-background=0`。键为 `concurrency`、`min-background`、`rps`。优先级从高到低依次为 `-model-limit`、供应商 YAML、全局参数。重复指定同一键时取最后一次。各层均未显式设置后台最低份额时，按最终并发上限推导。
- 同时限制并发和 RPS 时，调用先按类别取得并发名额，再持有名额等待令牌。并发门外的调用尚不能消耗令牌，已有名额的调用共用提供商的令牌桶。RPS 成为瓶颈时，部分名额会用在等待令牌上。只限制 RPS 时，四类调用直接竞争令牌，令牌桶无类别优先级。
- 单次调用的启动校验读取全局 `-model-concurrency`。部署按提供商覆盖并发时，仍须满足[单次调用容量约束](../operations/deployment.md#9-单次调用部署参数)。
- 准入与单次调用的按键上限仍是单进程的。多进程须按持有提供商的进程数静态分摊账号并发与 RPS，并分摊单次调用上限；扩缩容时联动配置，不能把每个进程的最低份额当成全局保证。

## 上下文范围

需要跨轮对话时沿用默认的 `session` 范围。若每次输入独立、由外部状态衔接，在 AgentDef 中设置 `context: {scope: run}`。此时之前各轮的对话和摘要不进入本轮上下文，Session 历史仍保留。验证时覆盖连续两轮、轮内压缩和版本切换，参考[压缩测试](../../internal/runtime/compact_test.go)和[评测指南](evaluation.md)。

## 外部循环

在 `serve -loops` 指向的目录（默认 `loops/`）中登记业务线自营的外部服务。设置 `name`、`business_line`、`url`、`headers` 和 `timeout`。URL 和请求头都支持从环境变量展开 `${VAR}`，部署前确认变量可用。业务线和名称须与 AgentDef 的授权范围及 `loop.server` 一致。

按 [ADR-0063](../adr/0063-loop-model-gateway-and-step-token.md) 区分新旧端点。登记只确定服务归属。向外部循环发送上下文前仍检查披露授权，设备结果等受限内容可能阻止下一步。只有已登记的 v1 兼容配置可使用共享的 `token_keys`。接入时运行 `make looptest-adapters`，参考 [Python 示例](../../sdk/python/README.md) 和 [启动校验](../../cmd/yanshi/loops.go)。

若自营 v1 循环需要用设备结果继续决策，可由平台在该业务线的循环登记里逐项指定允许回传的设备工具。示例只适用于已确认结果适合共享的工具。

```yaml
device_results: [macbook__list_files, macbook__read_file]
```

只接受完整工具名。限该循环发起、有设备派发证据的前台文本结果。未登记、无法核实调用来源、混入其他不可信来源、带敏感标签或授权失效时仍拒绝。结果保留外部来源标记，设备调用本身仍须满足能力范围和审批要求。此配置不适用于 v2、MCP、沙箱与委托。

## 远程 MCP

业务线在 `mcp/*.yaml` 中登记 MCP Server，与 AgentDef 一样是版本化的声明：

```yaml
name: crm                      # 工具名前缀，[a-z0-9-]
business_line: demo            # 只有该业务线的 Session 可以使用
url: "${CRM_MCP_ORIGIN}/mcp"
headers:                       # 业务线级凭证；${VAR} 从环境变量注入，不写明文
  Authorization: "Bearer ${CRM_MCP_TOKEN}"
timeout: 30s
tools:
  allow: ["search_*", "get_*", "create_ticket"]   # 可选：只开放这些工具
  no_approval: ["create_ticket"]                  # 可选：业务线确认无需审批的工具
  taint_gated: ["create_ticket"]                  # 可选：上述工具在上下文含外部内容时仍须审批（ADR-0061）
cite_captures: false           # 可选：解析参数中的旁听引用，附上说话人（ADR-0052）
attests_speakers: false         # 可选：采信同业务线结构化旁听页，由平台渲染与审核（ADR-0052）
```

- **模型看到的工具名**是 `mcp_<server>__<tool>`，例如 `mcp_crm__search_customer`。设备标签只含 `[a-z0-9-]`、不含下划线，所以不会与 `<label>__<capability>` 冲突。超过 64 字符的名字会截断，并附加短哈希。工具命名与校验约定定义在 `internal/capability/capname`。
- **AgentDef 白名单**使用 `mcp:<server>/<glob>`，例如 `mcp:crm/*`，与 `device:`、`sandbox:` 的写法一致。
- **工具发现**：启动时调用 `tools/list`，结果缓存 5 分钟。调用时发现工具不存在，会立即刷新一次缓存。
- **旁听引用**：开启 `cite_captures` 时，调用参数中恰为引用编号的字符串（如 `"#57.3"`）由平台按发起调用的 Session 的日志解析，`_meta["yanshi/captures"]` 带上被引用片段的说话人（`wearer` 或 `other`、`speaker_key`、是否拦截），不带文字；本 Session 中没有的编号为 `missing`。业务线据此核对承诺人，而不是相信模型自报（ADR-0052）。
- **可信结构化旁听页**：`attests_speakers` 只对同业务线生效。请求附 `yanshi/page_options`，结果页取 `yanshi/page`；有页时丢弃业务线 content，由 L0 校验与审核，L1 渲染并写 attested 标记。完整线上契约见 [旁听](../../internal/agent/capture)。`cite_captures` 只对同业务线生效，在调用投影之前的 attested 结果中查找最近出现的业务线引用，查不到为 missing，不回退到旧内核日志位置。旧登记的 acks 字段按现有宽松 YAML 解析规则忽略，不再采信回执。
- `url` 支持 `${VAR}`，变量名须匹配 `[A-Za-z_][A-Za-z0-9_]*`。变量缺失或为空，或展开后的地址不是有效的 HTTP(S) URL，都会拒绝启动。静态 HTTP(S) URL 也可直接登记。
- **出网白名单**：yanshi 只连接登记过的 URL，模型无法指定任意地址。私有化部署中，这些 URL 就是需要放通的外联项（ADR-0001）。

云端禁止 stdio。未明确只读的工具默认需要审批，例外必须满足 ADR-0017、0061 的限制。业务线自己的服务可依据平台传入的 `X-Yanshi-End-User` 选择账户。

## 端侧 MCP

电脑上的 HostApp 连接本机的 MCP Server，再用端侧 SDK 的 `nodesdk.MCPCapabilities` 桥接：

- stdio：由 HostApp 启动的子进程，例如 `npx @modelcontextprotocol/server-filesystem ~/Documents`；
- 本机 HTTP。

`MCPCapabilities` 把这些 Server 的工具声明为该 Node 的 Capability，名称是 `<server>_<tool>`，模型看到的工具名是 `<label>__<server>_<tool>`。只读的工具无需审批，其余需要审批。设备协议不携带只读证据，平台仍把所有 Node 工具视为未知，不据设备端注解授予重答资格。

调用沿用设备节点的全部机制：Inbox 投递、离线挂起、以 `call_id` 去重、审批、超时。SDK 收到调用后转发给本机 MCP Server。

这种方式下，用户数据与 MCP Server 的凭证都留在本机，yanshi 只看到工具声明和调用结果。`yanshi node` 新增 `-mcp name=command` 参数，用来演示。

## 价格与配额

### 价格表

金额的内部单位是**微元**（10⁻⁶ 元，整数），避免浮点误差。价格表是部署配置 `pricing.yaml`（`serve -pricing`）：

```yaml
currency: CNY
models:                         # 元 / 百万 token；数值等于"微元 / token"
  tokenhub/deepseek-v4.1-flash: {input: 1.0, output: 4.0}
sandbox:
  per_hour: 0.36                # 元 / 小时执行时间
```

`cached_input` 是命中提供商前缀缓存的输入单价（`Usage.cached_input_tokens`，TokenHub 在 `prompt_tokens_details.cached_tokens` 中报告）；不写时按 `input` 计，不假设折扣。用量记录与 `GET /v1/usage` 同时给出缓存命中的 token 数，指标 `yanshi_model_tokens_total{direction="cached_input"}`。

金额按记录时的价格计算，之后调价不影响已有记录。任一业务线配置了配额时，所有 AgentDef 与单次调用声明引用的模型都必须有价格，否则启动失败。声明中引用的自定义提供商模型（`serve -providers`）也必须有价格，无论是否配置业务线配额。这也包括 `-injection-check` 的自定义模型。查价优先使用完整引用。仅当后缀是内置思考强度或列在该供应商的 `effort_suffixes` 中时，自定义模型才回退到无后缀的价格。

### 配额

业务线配置顶层可设置 `managed_call_limit: 10`，限制每棵执行树的受管能力调用次数。省略时不限，设为零时禁止调用。根执行启动时固定上限，子孙共享，配置变化只影响新树。派发后成功和确认失败均计次，结果未知时继续占用，派发前取消才释放。

配额写在业务线配置（`businesslines/*.yaml`）中，与保留策略并列：

```yaml
quota:
  monthly: 5000          # 元，业务线每个自然月
  end_user_daily: 2      # 元，每个 EndUser 每个自然日
  timezone: Asia/Shanghai  # 日、月的边界，默认 Asia/Shanghai
  tiers:
    free: {end_user_daily: 2}
    pro:  {end_user_daily: 10}
```

未配置的一层不限制。周期的边界必须与整点对齐（时区偏移为整小时），因为聚合按小时进行。

`Quotas.Status` 统一解析 EndUser 的档位，提交、模型调用、压缩、Call 与语音沿用这一入口。已分配且配置存在时只替换 EndUser 日限额；未分配时使用默认日限额。业务线月限额、周期与已用金额保持不变，升级不清零，降级不追溯。已存档位在配置中不存在时回落默认日限额（默认为 0 即不限），每次解析增加无标签指标 `yanshi_quota_unknown_tier_total`；删除档位配置前应先迁移已分配的用户。该指标不带业务线、EndUser 或档位名。

## 单次调用

`oneshots/*.yaml`（可配置多个目录），与 AgentDef 同样版本化、经 `oneshots/releases.yaml` 灰度（ADR-0020）；业务线只能调用自身 `oneshots.allow` 列出的单次调用（ADR-0060），费用记在调用方（与 AgentDef 一致）：

```yaml
name: daily-brief
version: "1"
model: ark/doubao-seed-2-1-lite-260915:minimal
instructions: |
  用两三句话概括这段旁听正在谈什么……
input: {max_chars: 8000}       # 按 Unicode 字符计
output:                        # 可选：JSON Schema，平台校验（不解析外部引用），不合格时修复一次后失败
  type: object
  properties: {brief: {type: string}}
  required: [brief]
  additionalProperties: false
max_output_tokens: 300
concurrency: 8                 # 本声明（各版本共享）的并发上限
work_class: interactive        # interactive | background
```

使用 [部署手册](../operations/deployment.md) 核对每个进程的并发预算。

## 灰度发布

每个 AgentDef 文件定义一个 (name, version)，随部署上线。发布配置放在定义所在目录的 `releases.yaml`，如随平台部署的 `agents/releases.yaml`。业务线也在自己的 AgentDef 目录维护发布配置。

```yaml
assistant:
  stable: "1"                  # 默认版本
  canary:                      # 可选：灰度版本
    version: "2"
    percent: 10                # 分给 10% 的 EndUser
    end_users: [qa-zhang]      # 白名单：内部测试人员总是进入灰度
  withdrawn: ["2-rc1"]         # 撤回的版本（回滚）
```

- 没有出现在 `releases.yaml` 中的 Agent 沿用原规则：默认版本为最后加载的版本。
- 发布条目只能引用同一目录的定义及其已加载版本。`stable` 与 `canary.version` 必须是未撤回的版本。

先跑 `make eval EVAL_FLAGS="-sandbox docker -agent-version <版本>"`。保留撤回版本的定义文件，等使用该版本的 Session 全部切换或结束后再清理。单次调用用 `-oneshot-version` 单独验证。

## 审核与判断

调试可用 `-moderation mock`。生产配置经验证的审核服务，例如 `-moderation http -moderation-url <地址>` 或设置 `YANSHI_MODERATION_URL`。请求与判定见 [HTTP 提供商](../../internal/moderation/http.go)。验证超时、拒绝和恢复，不把模拟审核当作生产兜底。注入判断仅作影子观测，见[离线评估](evaluation.md#注入判断的离线评估)。
