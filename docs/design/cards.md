# 卡片

依赖 [多端双工通道](./m3-duplex-channel.md)、[端侧 SDK](./m3-client-sdks.md) 与 [工件](./m2-artifacts.md)。兼容契约见 [ADR-0032](../adr/0032-cards-as-show-card-results.md) 和 [ADR-0077](../adr/0077-durable-interactions-and-input-acceptance.md)。

`internal/l1/card` 与 `internal/l1/askuser` 持有入口 A 的卡片组件、表单 Schema、字段校验和模型文案。业务线可在 L2 独立演进 UI。L0 提供受控交互，负责主体、期限、持久防重、Redo 失效、大小、外链、工件归属和审核。[内核与业务线架构](./kernel-business-architecture.md)

## 1. 目的

C 端对话里，很多结果用文字说不清楚，或者说清楚了也不好操作。例如：

- 订好的闹钟：时间、重复、设备，下面带"再加一个""取消"；
- 一段行程：路线、预计时间、天气；
- 几个候选的对比：图片、价格、评分，点一个继续；
- 一张简单的表单：确认前改一下时间、选一下重复方式。

卡片是 Agent 展示这类内容的方式。它要满足下面几点：

- 在三个 SDK、多台设备上一致地出现；
- 被模型理解；
- 和其他交互一样经过校验、内容安全检查与去重。

## 2. 卡片（`Card`）

| 部分 | 说明 |
|---|---|
| `card_id` | Session 内标识一张卡片。模型可以指定；省略时由调用 ID 生成。同一 ID 再次展示时替换前一版 |
| `call_id` | 展示这一版卡片的 `show_card` 调用 |
| `title`、`subtitle`、`image` | 标题必填；头图是 `artifact://<id>` 或 `icon:<名称>` |
| `body` | 至多 20 个元素：`markdown`、`image`、`facts`（键值）、`list`（条目可点选）、`field`（text / number / date / time / select / toggle） |
| `buttons` | 至多 6 个，`style` 为 primary / default / danger |

图片只能是本 Session 的工件或内置图标（`card.Icons`）。外部地址可以用来追踪用户，也不随 Session 删除，所以不允许。

Markdown 由客户端只渲染安全的子集：不执行 HTML，链接只允许 `https:` 与 `artifact://`。

## 3. 展示：`show_card`

`show_card` 是进程内的内置能力，在 AgentDef 白名单中写 `show_card`。模型以 JSON 给出卡片，`body` 的元素以 `type` 区分。平台的处理分三步：

1. L1 校验组件上限、ID 和字段类型，并核对 select 初始值。不合法时把原有错误交还模型改正。
2. L0 从实际输出提取媒体地址与待审文字，检查字节上限、工件归属及披露权限。通过后，把规范化的 `Card` 与一行说明（“已展示卡片 alarm（闹钟 07:00）”）作为调用结果写入日志。
3. 客户端从事件流里的结果读出卡片并渲染（`Cards` / `CardOf`）。

还有三点需要注意：

- **内容安全。** 卡片文字是调用参数，与回复文本一起在写日志之前检查（ADR-0021）。
- **只能由平台写入。** `session.Apply` 只接受 `show_card` 的、由 Worker 写入的结果中带卡片。设备结果、用户输入中的卡片都被拒绝。工具名的约定定义在 `internal/capability/capname`。
- **不阻塞。** 展示即返回，Run 继续。必须等用户回答才能继续时用 `ask_user`，它的选项可以带 `image`，客户端以卡片样式渲染提问。

模型看不到卡片本身，只看到那一行说明。卡片的内容就是模型自己写的参数，重复放进上下文只会占用窗口。

## 4. 动作：`CardAction`

用户在卡片上点按钮或点选列表项时，客户端提交一条输入，其中带一个 `CardAction`：

- `card_id`、`call_id`、`action`；
- `values`：卡片上字段的填写值；
- `seq`：收到这一版卡片的事件序号。

SDK 的方法分别是 `submitCardAction`（网页）、`SubmitCardAction`（Go 与移动端）。

`service.submit` 先按动作查持久交互，再在 `Store.Update` 的每次决策中重新核验。

1. 由 `call_id` 和动作推导交互键，历史输入 ID 继续随兼容事件送达。同一动作只生效一次，重复点击返回 `duplicate`。其他动作仍可点击。
2. Redo 与来源 Run 的未消费动作失效一同提交。已接受动作优先返回原回执。动作恰好回答待决问题时，一条结果事件同时消费动作和等待，并唤醒一次。[ADR-0077](../adr/0077-durable-interactions-and-input-acceptance.md)
3. **按日志中的那一版卡片核对。** 优先按交互开启序号读取，旧未知动作可按客户端 `seq` 查询或回扫历史。L1 对卡片内容做字段核对。动作必须是卡片上的按钮或可点选的列表项。字段只能是卡片声明过的，值要符合字段类型；按按钮时必填字段要填。
4. **填写显示文字。** `label` 取自卡片，客户端提交的值被忽略。模型看到的是"[卡片动作] 用户在卡片 alarm 上选择了「好的」（动作 ok），填写：repeat=工作日"。
5. **之后与普通输入相同。** 有进行中的 Run 时并入它；Run 正在等回答时作为回答；否则开启新 Run。内容安全检查覆盖填写的值，准入与配额也照常检查。

作为回答时，这条输入不写成 `RunRequested` 或 `Steered`，而是写成该提问的结果（`ToolResult`）。模型看到的回答文字就是上面那行动作文字（随文字一起提交时，回答文字是用户的话，动作随附）。结果另在 `card_action` 中记下核对后的动作，与写进输入时的相同：客户端只有从这里才能得知动作已执行，否则各设备都不把按钮显示为已选，再点却得到 `duplicate`。重答接受后，Apply 在新 Run 输入、插话和回答提问的结果中再次拒绝旧 call_id 的动作；回答同时带文字与动作时，`ToolResult.content` 中的动作块也检查。这个字段与卡片一样只由平台写入：`session.Apply` 只接受用户回答提问的外部结果带它，且这条回答必须有输入 ID。

## 5. 客户端

- **渲染**：调试控制台的 `static/console/cards.js` 是参考实现，与 DOM 无关的部分（收集卡片、组装动作）在 SDK 中。
- **替换**：同一 `card_id` 只显示最新版。旧版本仍在日志里，回看历史时可以展开。
- **点过的动作**：动作提交后，客户端把该版卡片的按钮显示为已选。其他设备从事件流里看到这个动作后同样更新：它在 `Steered` 或 `RunRequested` 的输入中，或者（Run 等回答时点的）在回答提问的 `ToolResult.card_action` 中。三处都要看，SDK 的 `cardActionOf`（网页）、`CardActionOf`（Go）把它们合在一起；网页的 `Cards` 同时跟踪已执行的动作（`taken(callId, action)`）。键是 `call_id` 与动作，与平台推导输入 ID 的键相同。
- **`ask_user` 的提问**以卡片样式渲染：问题是标题，选项是可点选的列表项（带说明与配图），字段与"提交"按钮在下方。回答走 `answer`，不是卡片动作。单选且没有字段时点选即提交；有字段时点选只是选中，由"提交"把选项、字段与文字一起发出。
- **填写的值**：同一 Run 的后续消息会让客户端重建卡片，已填写的字段按卡片（`card_id` 与 `call_id`）保存、重建时恢复，提问的选择与填写同样。开关字段没有初始值时按关闭（`false`）提交。

旧 WS、SSE、HTTP 和三端 SDK 继续读取和提交原 v1 载荷。`ContentBlock.card`（4）、`ContentBlock.card_action`（5）与 `ToolResult.card_action`（8）标记弃用，沿用原字段编号、名称和 JSON 形状。旧端继续以同一游标续传，并沿用 `/answers/{call}` 和动作提交的状态码。

已授权的端侧可通过 `GET /v1/sessions/{id}/stream?event_view=interactions.v1` 读取通用交互的开启（46）与响应（47）。视图保留原序号、交互 ID、版本及开启期限。受控引用、信封、摘要、响应主体和作用域留在内部事件中。

## 6. 验证

| 层 | 覆盖 |
|---|---|
| 单元测试 | `internal/l1/card` 与 `internal/l1/askuser` 验证 Schema、选项和动作核对，`internal/interactionwire` 保留旧输入 ID；`internal/service`：核对、标签、去重、并入或开新 Run、等回答时作为回答（结果带规范化的动作、内容不变）；`session.Apply` 拒绝伪造的卡片与卡片动作；SDK 的 `cardActionOf` / `CardActionOf` 覆盖三处 |
| 模拟测试 | 模型随机展示卡片（含不合法的参数、替换同一 ID，有时紧接着提问），客户端随机点按钮、连点两次、等回答时点卡片（`Cards`、`CardActions`、`CardDuplicates`、`CardAnswers`）。不变量：生效的卡片动作都能从记下它的事件读出，输入 ID 由它推导 |
| 控制台场景 | "卡片"：展示、替换、点按钮、两台设备连点只生效一次；"等回答时点卡片"：动作作为回答、另一台设备显示为已选、再点为 duplicate |
| 评测 | `card-*`：结构化结果用卡片展示、卡片动作驱动后续操作、需要等待时用 `ask_user` 而不是卡片 |
