# HTTP 接入与重试

从 [README 的本地示例](../../README.md#http-api) 开始。查 [HTTP 路由](../../internal/httpapi/httpapi.go) 和 [SDK](sdk.md) 确认可用入口。下文关注接入时容易出错的授权、重试与恢复。

## 业务线身份

令牌采用 JWT（RFC 7519），**由业务线用自己的私钥签发**，yanshi 只保存各业务线的公钥。v2 步令牌与审批凭证由 L0 内核 Ed25519 密钥环按域签发（见[配置](configuration.md#执行审批密钥)、ADR-0014、ADR-0063）；旧 v1 兼容外部循环的共享密钥见[部署](../operations/deployment.md#9a-v1-外部循环兼容与密钥轮换)。

```yaml
# businesslines/demo.yaml
name: demo
identity_domain: corp     # 可选；声明相同的非空身份域后才能与其他业务线互相创建与生效 Memory Grant（ADR-0064）；留空表示独占
keys:
  - kid: demo-2026-10
    alg: EdDSA            # EdDSA | ES256 | RS256
    public_key: |
      -----BEGIN PUBLIC KEY-----
      ...
max_ttl: 1h               # 拒绝有效期更长的令牌
```

`identity_domain` 声明该业务线所属的 EndUser 身份域（[ADR-0064](../adr/0064-identity-domains-for-cross-line-grants.md)）：为空表示独占，不与任何其他业务线共享 Memory；非空时不得包含空白或控制字符（在加载配置与构造 JWT 校验器时校验）。只有在配置中声明了相同非空 `identity_domain` 的两条已登记业务线才能互相创建与生效 Memory Grant。

| 声明 | 要求 |
|---|---|
| `iss` | 业务线名，必须与 `kid` 所属的业务线一致 |
| `aud` | 部署标识（`-auth-audience`，默认 `yanshi`），防止令牌被拿到别的环境使用 |
| `sub` | EndUser；服务令牌不带 `sub` |
| `scope` | `user`（默认）或 `service` |
| `exp` / `iat` | 必填，`exp - iat ≤ max_ttl`；允许 60 秒时钟偏差 |

验签使用每个 `kid` 配置的固定算法，拒绝令牌头中的 `alg: none` 以及与配置不一致的算法。

## 授权规则

| 操作 | 用户令牌 (bl, eu) | 服务令牌 (bl) |
|---|---|---|
| 创建 Session | bl、eu 取自令牌；请求体中的值只能为空或与令牌一致 | bl 取自令牌；eu 必须在请求体中给出 |
| Session 的读写、流、中断、审批 | 仅 `SessionCreated` 的 (bl, eu) 与令牌一致的 Session | 仅 bl 一致的 Session |
| 工件 | 由所属 Session 决定 | 同左 |
| Node 列表 | 自己的 (bl, eu) | 查询参数中指定的 eu，bl 必须一致 |
| Node 接入（Hello） | 身份取自令牌；Hello 中自报的 bl、eu 只能为空或与令牌一致 | 不允许：Node 总是代表某个 EndUser |

访问不属于自己的资源时，返回 **404**，不返回 403，避免泄露资源是否存在。

## 传输与长连接

- HTTP 请求（包括 SSE）使用 `Authorization: Bearer <token>`。浏览器端因 `EventSource` 不能设置请求头，网页 SDK（`sdk/web`）通过 WebSocket（`/v1/connect`）接入并在 `Hello.token` 携带令牌（[端侧 SDK](sdk.md)、[多端双工通道](../../proto/yanshi/v1/node.proto)）。
- Node 接入在协议内携带令牌（`Hello.token`，契约中原有的字段），不依赖 WebSocket 升级请求头，因此不能设置请求头的 WebSocket 客户端也能接入。
- SSE 在令牌到期时先发出 `event: token_expired` 再断开。
- **长连接只在建立时校验令牌，令牌到期时由服务端主动断开。** SDK 通过 HostApp 提供的 `TokenSource` 回调取得新令牌后重连。断线重连本来就是 SDK 和 SSE 支持的正常路径（Inbox 重新投递、`Last-Event-ID` 续传）。这样，泄露的令牌最多在其有效期内可用。
- 暂不做吊销列表，靠短有效期控制风险。

## 开发模式

- `serve -auth jwt -businesslines <目录>`：生产方式。
- `serve -auth none`：信任请求中自报的身份，默认只允许监听回环地址。局域网调试的 `-insecure-remote` 会让网络中的调用方自报任意身份，仅限开发联调。
- `yanshi token -key <私钥> -user u1`：开发工具，扮演业务线服务端签发令牌（业务线名从私钥文件读取）。`chat` 与 `node` 命令可直接使用 `-key` 自行签发。另有 `yanshi keygen` 生成开发用的密钥对和 `businesslines/*.yaml`。

## 幂等建会话

`POST /v1/sessions` 的请求体支持可选的 `idempotency_key`：

- 格式：1～128 个字符，取自 `[A-Za-z0-9._:-]`；不合法返回 400。
- 建议每个“创建意图”生成一个随机值（UUID）并在调用之前持久保存；以业务实体编号作键也可以，但同一实体需要第二个 Session 时（例如擦除后重建）必须换键。
- 用户令牌与服务令牌都可以带键；键的作用域是令牌认定的业务线与 EndUser（`claim`），与请求体中的值一致。

响应：

| 情形 | 状态码 | 响应体 |
|---|---|---|
| 首次创建 | 201 | `{"session_id": ...}` |
| 重放：已有 Session，参数一致 | 200 | 同上，同一个 ID |
| 同一键、参数不一致 | 409 | 通用错误体 `{"error": ...}` |
| 该键对应的 Session 已删除，或 EndUser 正在注销 | 404 | 同上 |

连接中断或响应丢失后，使用原键和同一创建参数重试。明确创建另一个会话时换键。所有共享存储的网关必须使用同一份持久密钥，参见 [ADR-0059](../adr/0059-idempotent-session-creation-by-derived-id.md)。

## 错误处理

HTTP API 路由返回的 JSON 错误包含 `error`（供人阅读的现有文本）、`code`（稳定的错误类别）与可选的 `reason`（该类别下的稳定子原因）。配额错误仍可带 `quota`，已有的 `Retry-After` 响应头继续有效。

`code` 和 `reason` 使用 ASCII snake_case。发布后只增不改，客户端须容许未知值与缺省的 `reason`。客户端不得解析 `error` 文本。

错误映射见 [HTTP 错误处理](../../internal/httpapi/errors.go) 和 [验收用例](../../internal/httpapi/errors_test.go)。

## 输入状态

向 `POST /v1/sessions/{id}/inputs` 提交普通输入时，为每次输入生成独立的 `input_id`。丢失响应后以同一 ID 和原内容重试。Session 内的持久接受索引保留首次回执，跨重连和进程重启有效。省略 ID 时每次提交单独处理。接受回执只说明输入已进入 Run，外部动作是否完成须查执行证据。

`GET /v1/sessions/{id}/inputs?input_id=…` 与 `GET /v1/sessions/{id}/events` 接受相同的令牌。客户端提供写入日志的 `input_id`，长度为 1 至 128 字节。缺少 ID 或长度无效返回 `400 invalid_argument`。Session 不存在、归属不符或已标记删除均返回 `404 not_found`，关闭的 Session 仍可查询。

查询覆盖至本次投影的日志位置 `as_of_seq`。未命中返回 `200 {"found":false,"as_of_seq":"…"}`。命中返回 200，含 `found: true`、`as_of_seq`、`input_id`、`run_id`、`event_id`、`accepted_seq` 及 `acceptance_kind`。序号与 Events 的 `seq` 一样用十进制字符串。接受类型为 `requested`（含重答）、`steered` 或 `answered`（另有 `answered_call_id`）。同一 ID 多次公开接受时返回 `409 conflict`，`reason` 为 `input_accepted_more_than_once`。

命中同时返回 `run_status`（`queued`、`running`、`suspended`、`completed`、`failed`、`interrupted`）、`attempt_count` 与 `takeover_count`。后者只计 Run 在 `running` 时开始的 Attempt。`calls` 对整个 Run 按 `call_id` 统计至少一次以 `read_only=false` 开始的调用，旧记录缺字段也按 false 解释：

| 字段 | 含义 |
|---|---|
| `writes_without_result` | 到查询上界仍无 `ToolResult` 的调用数 |
| `writes_with_error` | 结果带 `is_error=true` 的调用数，含内核合成的错误结果 |
| `writes_backgrounded` | 结果带 `backgrounded` 的调用数，后台占位也是 `ToolResult` |
| `resumes_with_pending_writes` | 从挂起恢复时仍有任一上述调用缺结果的恢复次数 |

`steered` 另外返回 `since_acceptance`，其中 `calls` 仅基于此次接受之后开始的调用和此后可见的挂起、恢复与结果。`attempts_without_prior_suspend` 统计该范围中 Attempt 编号大于 1、且自上次 Attempt 或接受位置以来未见 `RunSuspended` 的开始次数。

平台派生的接受事件视为未命中。定时 ID 按 `capname.IsScheduleInput` 判定，委托 ID 按当前 Session 的父调用和 `session.DelegatedInputID` 匹配，卡片动作按 `card.InputID` 或回答的 `ToolResult.card_action` 识别，Call 派生输入按事件的 `from_call` 识别。后台结果投递没有 `input_id`。

服务通过 `input_acceptances` 索引定位已接受输入及其 Run，再读取该 Run 所需的证据。索引未覆盖 `as_of_seq` 时，服务尝试同步回填。索引未装配、禁用回填或回填后仍未到达查询上界时，返回 `503 input_index_not_ready`。未命中只覆盖该序号之前及该序号上的事件，不能排除在途请求稍后被接受。

## 重答

向 `POST /v1/sessions/{id}/inputs` 发送 `{"redo":true,"input_id":"新请求标识","expected_run_id":"页面显示的 Run 标识"}`，不要附带输入内容。超时重试沿用同一 `input_id`。若目标已变化或不符合重答条件，收到 409 后刷新会话，由用户重新选择。重答一经接受就替代旧回答，即使新 Run 失败也不会回退。详见[重答入口](../../internal/service/redo.go)。

## 模型端点

具名操作走 `POST /v1/oneshots/{name}`，使用业务线身份。外部循环模型端点使用 `Authorization: Bearer <StepToken>`。旧 `POST /v1/loop/chat/completions` 同时支持登记的 HS256 和已有的 Ed25519 调用方。以下路径只接受 Ed25519。

| POST 路径 | 输入与输出 |
|---|---|
| `/v1/model/chat/completions` | Chat Completions JSON，响应支持 JSON 和 SSE |
| `/v1/model/speech/transcribe` | 原始录音字节，返回 JSON `text` |
| `/v1/model/speech/synthesize` | JSON `text`，内容安全检查通过后返回 WAV |
| `/v1/model/streams/{key}/cancel` | `key` 取已授权的 Run ID，原生执行无来源 Run 时取执行 ID，`X-Yanshi-Stream-Generation` 指定正整数代次，接受取消或重复取消返回 204，查无活跃调用及既有取消时返回 404 |

用同一请求头标识代次。缺省时可通过断开 HTTP 请求取消。取消权限绑定 Session、执行 ID 和执行代次。接受取消请求不保证远端算力已经终止，见 ADR-0078。

## 记忆同意与跨线授权

**健康信息按业务线开启、按 EndUser 单独同意（ADR-0022）。** 业务线在配置中声明 `memory: {health: true}` 表示提供取得同意的流程。每个 EndUser 同意后，业务线还须以服务令牌登记。

- `PUT /v1/end_users/{id}/consents/health` 登记同意，返回 `{kind, granted_at}`；`granted_at` 是平台侧可出示的同意记录，重复登记保留最初的时间。业务线未开启时 400，用户令牌 403。`DELETE` 撤回，`?purge=true` 一并删除该用户在本业务线的健康 Memory（连同被它们取代的、以别的类别记下的同一件事），返回删除条数。

- 跨业务线读取时，只有写入方业务线已开启、且已为该 EndUser 登记同意，健康信息才能经 Grant 被读取——即使用户授权了 `health` 类别。读取方业务线自己是否开启不影响。
- 关闭开关或撤回同意后，已有的健康信息不再被召回或检索，但默认不删除（用户可能暂时撤回、之后重新同意）；它们仍可经 `GET /v1/memories` 列出与删除，或撤回时带 `?purge=true` 一并删除。

- 授权粒度是**业务线对加类别**：EndUser 允许业务线 B 读取自己在业务线 A 中某些类别的 Memory。
- **只在同身份域内创建与生效（ADR-0064）**：`from` 与 `to` 必须都已在业务线配置中登记，且声明了相同的非空 `identity_domain`；未声明身份域的业务线默认独占，不与任何其他业务线同域（即便另一方把 `identity_domain` 显式写成前者的业务线名）。判定放在 L0 的 `memory.Authority`，所有入口统一经过它；不满足时创建返回 400（错误只含业务线名），`Scopes`（召回与 `memory_search`）与 `ListGrants` 实时跳过配置变更后不再同域或未登记的旧授权，撤销（`RevokeGrant`）不受影响。`-auth none` 开发模式、评测与模拟测试不做身份域检查。
- **只能由 EndUser 本人创建**：需要用户令牌，并且令牌的业务线是 A 或 B 之一。具体由哪一侧的 App 发起授权界面，属于产品层的问题。
- **撤销 Grant** 后停止跨线读取。曾经写入目标 Session 的历史事实随该 Session 清理，历史记录不能替代新的授权。受影响的摘要与外发须复查撤回状态。
- 授权只能读，不能写：B 写下的 Memory 永远归属 B。

## 用户档位与注销

- 使用服务令牌向 `PUT /v1/end_users/{id}/tier` 提交 `{"tier":"pro"}`。对同一路径执行 `DELETE` 恢复[默认日限额](configuration.md#配额)。调整档位不重置已用额度。
- 注销用户使用服务令牌调用 `DELETE /v1/end_users/{id}`。202 表示已受理异步清理。注销期间停止为该用户发起新请求，避免重试与清理交错。

## 定时

```
Schedule {
  schedule_id,                       // 创建方给出（能力由 call_id 派生），按它去重
  input: [ContentBlock],             // 到期时的输入文字；只允许 Text
  time_zone?: "Asia/Shanghai",       // IANA；省略时取 Session 的时区，Session 没有时区则必填
  at?: "2026-10-30T17:00",           // 一次性：当地时间
  rrule?: "FREQ=WEEKLY;BYDAY=FR;BYHOUR=17;BYMINUTE=0",   // 周期：RRULE 子集（FREQ=DAILY|WEEKLY|MONTHLY，INTERVAL=1–52，BYDAY=MO…SU〔MONTHLY 可带 1–4 或 -1 序数〕，BYMONTHDAY=1–31 或 -1〔仅 MONTHLY〕，BYHOUR、BYMINUTE、COUNT、UNTIL）
  until?: 时间戳
}
```

- **Session 的时区**：创建 Session 时可带 `time_zone`（IANA，记入 `SessionCreated`，用户令牌与服务令牌都可设），是定时与 `clock_now` 省略时区时的默认值。
- **时区规则**：当地时刻不存在（夏令时跳过）时顺延到之后第一个存在的时刻；重复时取第一次。每次解析出的 UTC 时间写入事件，重放不依赖升级后的时区数据库。
- **限额**：每个 Session 至多 50 个有效定时；`rrule` 的最小间隔为 1 小时；`at` 须晚于现在。委托派生的子 Session 不能创建定时。

| 入口 | 说明 |
|---|---|
| 内置能力 `schedule` | `{action: create \| list \| cancel, ...}`，由能力白名单授予；create 的结果写明下次执行的当地时间与星期；当前 Run 受外部内容影响时（写入闸门的判断），create 与 cancel 须用户批准 |
| HTTP | `POST /v1/sessions/{id}/schedules`、`GET`、`DELETE /v1/sessions/{id}/schedules/{schedule_id}`：用户令牌（本人的 Session）与服务令牌（本业务线）；不审批 |

## 出站流
兼容消费者可用 `GET /v1/outbox/shards` 发现分片，再逐片请求 `GET /v1/outbox` 并分别保存游标。新接入优先用 [Go SDK](../../sdk/go/outbox/) 处理分区与补读。默认订阅只含原有七种信封，效果与交互需要显式选择。有效种类和各版本过滤规则见 [Outbox](../../internal/outbox/) 与 ADR-0046。

### v2 逻辑分区接口

下列操作只接受业务线服务令牌。过滤集沿用 v1 规范化与默认值。契约定义在
[`outbox.proto`](../../proto/yanshi/v2/outbox.proto)，HTTP 使用 snake_case 的 Protobuf JSON。

| 操作 | 路径 | 响应 |
|---|---|---|
| 发现 | `GET /v2/outbox/partitions` | 拓扑版本、单分区模式、每个分区的稳定句柄、可用状态与安全起点 H |
| 读取 | `GET /v2/outbox/partitions/{handle}/events?token=&limit=` | 一页信封及下一位置。省略令牌从保留地板开始 |
| 补读 | `GET /v2/outbox/partitions/{handle}/recovery?token=` | 按 `end_user`、`after_session` 列举本分区会话，或按 `session_id`、`after_seq`、`snapshot_seq` 读取公开事实 |

发现列出所有配置分区，暂时失联的分区没有 H。恢复分页复用同一个 H；单个 Session 的首次事实补读取日志上界 `snapshot_seq`，后续页固定该上界。应用持久化 `through_seq`，其中包含被公开视图隐藏的事件位置。列表的空页仍可能带有下一位置。

点读本分区的不可访问 Session 返回 404。会话归属其他分区时返回 `out_of_partition`，SDK 继续按当前拓扑检查。未知分区返回 `404 outbox_unknown_partition`；错误业务线、错误过滤集或篡改令牌无法通过绑定校验。世代变化与保留地板过期用两种 410 标识。短期故障返回 503 并保留进度。

网关通过 `-outbox-v2-keys`（或 `YANSHI_OUTBOX_V2_KEYS`）读取共享 JSON 配置。字段为 `active_kid`、`keys`（从 kid 到 Base64 编码 32 字节密钥的映射）以及 `partition_key`（独立的 Base64 编码 32 字节密钥）。轮换时先在所有网关加入新读密钥，再切换签发者，保留旧读密钥到现有消费者更新游标。句柄密钥保持稳定。缺少配置时 v2 返回 503，v1 沿用分片原有游标密钥。

### 游标过期恢复

应用通过 [Go Outbox SDK](../../sdk/go/outbox/checkpoint.go) 注入账号枚举与事务性 checkpoint。SDK 为每个分区独立推进以下步骤。

1. 重新发现可用分区并持久化 H，开始新的恢复轮次。
2. 以稳定的账号顺序分页列举 Session，按不可变 Session ID 排序并包含已关闭会话。从每个 Session 已存的 seq 补读事实。
3. 对已知且未确认的 Session 逐 ID 读取。只在收到删除信封或逐 ID 得到 404 后记为已不可访问。
4. 从 H 追赶出站流，将业务处理、`envelope_id` 去重和下一游标在同一应用事务中提交。H 过期或分区换代后重新恢复。

全局拓扑版本用于重新发现和识别退役。暂时不可用保留 checkpoint 并重试；退役停止轮询，再加入时从新 H 恢复。单库与多库的轮次分别记录，只有单库自身的本轮访问记录可以跳过单库逐 ID 确认。对账的槽位判断由服务端执行；v1 调用方仍可按原有分片视图工作。

恢复保证选定事实与当前可访问状态收敛。没有追平就迁槽时，尚未送达的删除信封会随源端出站行清除；逐 ID 的 404 可以确认删除，删除原因和请求 ID 只能从曾送达的删除信封取得。迁槽顺序见 [ADR-0046](../adr/0046-business-line-outbox.md)。
