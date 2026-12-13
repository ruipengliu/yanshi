# 编码与文档规范

评审时逐条检查，验证范围按[分级验证](AGENTS.md#分级验证)确定。完整静态检查见 `make lint`（gofmt、`go vet`、`buf lint`、`scripts/docrefs`、`scripts/archlint`、`sdk/web` 的 `prettier --check`），这里只列需要判断的。

## 代码

- 注释与文档使用中文，标识符使用英文。注释说明"为什么"，不复述代码做了什么。
- 日志与指标中只记录 ID（Session、Run、调用、工件），不记录用户输入、模型输出、调用参数或结果：这些是个人数据，只能存放在可被删除的地方（ADR-0015）。
- 追踪记录同样只含 ID、枚举、计数与耗时，经 `internal/tracing` 的类型化属性写入（ADR-0065）。
- TypeScript 改动后运行 `cd sdk/web && pnpm format`。

## 文档

- 遵循 [文档生命周期](AGENTS.md#文档生命周期)。实现细节查代码、协议与测试，长期保留架构约束、决策理由和使用说明。提案落地时删除对应内容，同步清理链接、注释和命令帮助中的引用。
- 引用现行 ADR。提到已被取代的 ADR 时，同一行写出取代它的 ADR（`scripts/docrefs` 检查）。完整历史用 Git 查阅。
- `AGENTS.md` 只放开发约定、导航指针与不变量。决策状态和重审条件见 [ADR 索引](docs/adr/README.md)，不在文档中重复跟踪实施进度。
