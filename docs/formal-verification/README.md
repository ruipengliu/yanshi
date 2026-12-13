# 形式化验证

合入条件见 [AGENTS.md](../../AGENTS.md#不变量)。安装 JDK、Node.js 和 pnpm 后从仓库根运行 `make verify`。实际命令和依赖以 [Makefile](../../Makefile) 为准。各目录的 `run.sh` 可单独复现对应模型。

| 需要验证的协议 | 规约与运行入口 |
|---|---|
| 删除与写后复查 | [lifecycle](poc1-lifecycle-recheck/) |
| 迁槽与游标 | [迁槽说明](a5-slot-migration/README.md) |
| 外部循环接管 | [external-loop](external-loop/) |
| 统一提交与效果 | [unified-commit-effects](unified-commit-effects/) |
| 擦除、摘要与预算 | [erasure-summary-budget](erasure-summary-budget/) |
| 播放证据 | [播放窗口](stream-playback-window/README.md) |

## 验证方法

| 手段 | 用于 | 不用于 |
|---|---|---|
| Go `pgregory.net/rapid` 属性测试 + `go test -fuzz` | 纯判定与小接口：来源推导、写入闸门、MCP 污点门、子 Run 能力交集、检查点的平台字段校验、健康类 Grant 的同意检查；有状态小接口（队列、Ledger）用 rapid 的状态机模式 | 跨进程、跨存储的交错 |
| Quint 随机模拟 + 可达见证 + 指定违例的变体 | 协议的主力检查：深交错靠大量随机轨迹，见证证明关键状态确实走到过，变体证明不变量不空洞 | 输入域枚举（交给 rapid） |
| Apalache 有界检查 | 小模型（动作少、参数小）做到能走完一次完整协议的深度；大模型只用来检查中途性质，并在报告中写明深度 | 宣称"穷举" |
| Quint 归纳不变量（Init ⇒ I，I ∧ Next ⇒ I′，I ⇒ P） | 拆出的安全核（如 A5 的所有权与残留），只有过了三项检查才能写"不限步数成立" | 活性、难归纳的收敛性质 |
| 由规约生成调度驱动 Go（模型驱动测试） | 跨组件的少见交错：把模型找到的调度固化成 Go 场景，在内存与 PG 后端复跑 | — |
| Go → Quint 轨迹回放 | 定向锚点：确认抽象与真实语义一致（PoC #1 已证明它能发现模型错误） | 批量随机种子回放：先拿几条定向轨迹量出映射成本再决定 |


## 防止模型与实现漂移

核对协议的动作、使能条件、持久化顺序、错误语义和环境假设。明确性质与对应的 ADR、Go 实现、见证和变体。记录实际检查参数、深度和样本数。变体须违反指定性质，工具错误不能算作发现反例。放宽性质、减少检查范围或增加假设时，单独列出变更供独立审查。只有归纳检查成立后才能声称结论不受步数限制。
