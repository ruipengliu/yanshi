# 编码与文档规范

评审时逐条检查，验证范围按[分级验证](AGENTS.md#分级验证)确定。完整静态检查见 `make lint`（gofmt、`go vet`、`buf lint`、`scripts/docrefs`、`scripts/archlint`、`sdk/web` 的 `prettier --check`），这里只列需要判断的。

## 代码

- 内部注释与文档使用中文，标识符使用英文；公开 SDK（`sdk/go`、`sdk/python`、`sdk/web`）的对外 API 文档使用英文，根文档提供英文 `README.md` 与中文 `README.zh-CN.md`。注释说明调用契约、前置条件、失败语义及不易看出的原因。删掉复述语句、过期计划与孤立的工单或阶段编号。保留生成、构建等工具指令和兼容性依据。
- 日志与指标中只记录 ID（Session、Execution、调用、工件），不记录用户输入、模型输出、调用参数或结果：这些是个人数据，只能存放在可被删除的地方（ADR-0015）。
- 追踪记录同样只含 ID、枚举、计数与耗时，经 `internal/platform/tracing` 的类型化属性写入（ADR-0065）。
- TypeScript 改动后运行 `cd sdk/web && pnpm format`。

## 文档

- 遵循 [文档生命周期](AGENTS.md#文档生命周期)。同一规则只在一处定义，其他位置链接过去。实现细节查代码、协议与测试，长期保留架构约束、决策理由和使用说明。提案落地时删除对应内容，同步清理链接、注释和命令帮助中的引用。
- 引用现行 ADR，重审条件触发时记录证据，不因实现偏差直接取消约束。提到已被取代的 ADR 时，同一行写出取代它的 ADR（`scripts/docrefs` 检查）。完整历史用 Git 查阅。
- `AGENTS.md` 只放开发约定、导航指针与不变量。决策状态和重审条件见 [ADR 索引](docs/adr/README.md)，不在文档中重复跟踪实施进度。
