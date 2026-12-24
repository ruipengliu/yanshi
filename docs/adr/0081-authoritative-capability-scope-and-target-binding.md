# ADR-0081：权威能力范围与确定性目标解析

- **状态**：已接受
- **日期**：2026-12-24
- **等级**：一级（委托授权衰减、能力准入与执行目标绑定）
- **相关决定**：局部修订 [ADR-0002](0002-device-as-node.md)、[ADR-0073](0073-kernel-business-layering-and-interaction.md) 与 [ADR-0080](0080-pure-l0-v2-single-track-and-five-layer-architecture.md)。接收端授权见 [ADR-0082](0082-controlled-dispatch-and-receiver-authorization.md)。

## 背景

父子 Session 可能各自拥有同名能力，却只获准使用不同版本。如果用空列表同时表示“未限制”和“没有获准的能力”，一次交集就可能把已排除的能力全部交还子会话。另一个风险来自目标的默认版本变化。若 Worker 和模型网关各自重新选择默认版本，接收事实的 Decider 与模型白名单可能来自不同的目标版本。

## 决定

### 1. 显式区分未限制与禁止全部

[能力范围](../../internal/kernel/policy/lattice.go)用 `CapabilityScope{Restricted, Allowed}` 表示。交集按能力 ID 与版本精确匹配。父会话只允许某能力的 v1、子目标只提供 v2 时，该能力的两个版本都不可用。

| Restricted | Allowed | 本层约束 |
| --- | --- | --- |
| false | 不参与过滤 | 仍受目标目录、会话上界与出口策略约束 |
| true | 非空 | 仅允许列出的能力版本 |
| true | 空或 nil | 禁止全部能力 |

[委托](../../internal/kernel/delegation/delegator.go)将父会话当前授权与子目标能力的交集写入子会话创建信封，即使交集为空也在[继承披露约束](../../internal/kernel/session/provenance.go)中保留限制位。[CurrentCapabilityScope](../../internal/kernel/service/service.go)沿父链逐层复查当前目录与各层继承上界。祖先已关闭、已删除或目标不再获准时返回禁止全部，遇到环、主体不符或查询错误时拒绝继续。

[能力发现与效果解析](../../internal/kernel/authority/resolver.go)均按实时范围过滤。受信适配器按能力名接管该目标下的同名工具，先屏蔽再过滤。[适配器策略](../../internal/kernel/authority/adapter_policy.go)核对版本、目的端与授权范围，失配时禁止回退到同名工具。

### 2. 风险声明与审批分别校验

[Node 握手](../../internal/kernel/node/hub.go)只接受显式的 `RISK_LOW` 或 `RISK_HIGH`，未指定和未知枚举均拒绝登记。[工具审批判定](../../internal/kernel/capability/catalog.go)仅对显式低风险解除风险等级要求，其他值默认须审批。低风险仍受来源与披露策略约束。

[受信目录](../../internal/kernel/authority/catalog.go)另行校验审批模式。高风险只能逐次审批，未知风险或审批模式不得注册。目录配置的免审不能免除执行许可与在线复核。

### 3. 选择一次版本，按绑定查询

[创建 Session](../../internal/kernel/service/session_create.go)时按业务线、目标 ID 和指定版本选择目标，省略版本才选择默认值。[目标目录](../../internal/kernel/wiring/target_adapter.go)拒绝新选已退役版本，将完整的 `TargetRef` 交给创建方写入 `SessionCreated.target`。当前绑定由日志投影，显式的 `TargetSwitched` 可更新它。

- [Worker](../../internal/kernel/runtime/execution_v2.go)按当前绑定查找目标和 Decider，构造远端循环时拒绝空版本。
- [决策选项与模型准入](../../internal/kernel/wiring/kernel_execution.go)按相同绑定查询模型清单和能力，决策元数据携带目标 ID 与版本。[通话准备](../../internal/gateway/call/remote.go)按同一版本核验实时模型。
- [决策披露](../../internal/kernel/runtime/decide_disclosure.go)使用当前目标标识，目的端键为 `业务线/目标 ID`。模型网关另用 `业务线/model-gateway`。版本用于选取配置，目的端键不附加版本。

## 替代方案与代价

只保存创建时的能力清单无法及时反映祖先撤权。逐层复查增加目录和父会话读取，查询失败时不能放行。重新选择默认版本可简化旧版本退场，但会改变在途执行的准入依据。部署方须保留在用版本的登记，或显式切换目标。

## 重审条件

- 出现空交集仍可发现或派发能力、祖先撤权后子会话仍获准执行，或未知风险被免审。
- 切换默认版本改变在途会话的 Decider 或模型清单，或同一目标的不同版本需要独立披露目的端。
- 父链复查持续成为能力发现或派发的主要延迟来源。
