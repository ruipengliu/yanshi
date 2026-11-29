# 编码与文档规范

评审时逐条检查。能机械检查的规则已在 `make lint` 中（gofmt、`go vet`、`check-deps`、`buf lint`、`scripts/docrefs`、`sdk/web` 的 `prettier --check`），这里只列需要判断的。

## 代码

- 注释与文档使用中文，标识符使用英文。注释说明"为什么"，不复述代码做了什么。
- 日志与指标中只记录 ID（Session、Run、调用、工件），不记录用户输入、模型输出、调用参数或结果：这些是个人数据，只能存放在可被删除的地方（ADR-0015）。
- 追踪记录同样只含 ID、枚举、计数与耗时，经 `internal/tracing` 的类型化属性写入（ADR-0065）。
- TypeScript 改动后运行 `cd sdk/web && pnpm format`。

## 文档

- 设计文档只描述现行设计。讨论过程、未选的方案、评审轮次与阶段记录放在 `docs/review`；被取代的章节删去正文，保留标题与编号，只留一行指向现行规则（其他文档按"§N"引用它们）。
- 引用 ADR 时引用现行的一条；提到已被取代的 ADR 时，同一行写出取代它的 ADR（`scripts/docrefs` 检查）。
- `AGENTS.md` 只放导航指针与不变量，不写进度、日期与"已删除"之类的状态；状态写在所指的文档或 ADR 索引中。
