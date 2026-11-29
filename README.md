# yanshi

分布式 Agent 运行时内核，提供公开协议、SDK 和独立部署入口。见 [项目章程](docs/charter.md)、[内核与业务线架构](docs/design/kernel-business-architecture.md) 与 [术语表](CONTEXT.md)。

## 快速开始

```sh
make build-yanshi
./bin/yanshi serve                       # 内存存储 + 4 个 Worker，监听 127.0.0.1:8080
```

在另一个终端运行 `./bin/yanshi chat -agent echo`，离线验证输入和回复。需要真实模型时，在启动服务的环境中设置 `ARK_API_KEY`，用 `./bin/yanshi chat -agent assistant` 对话。默认模型与推理档位见 [assistant AgentDef](agents/assistant.yaml)。

需要持久化时，先用 `make deps-up` 启动 PostgreSQL 和 S3 兼容对象存储，再用 `./bin/yanshi serve -storage postgres -blob s3` 替换上面的服务。

接入一台"电脑"时，把某个目录作为 Node 暴露，`write_file` 需审批。保持 Node 运行，在另一个终端发起对话。

```sh
./bin/yanshi node -root ~/Documents/share -label macbook
./bin/yanshi chat                         # 例如：读一下电脑上 notes.txt 并总结；/upload <文件> 上传给助手
```

启用云端代码沙箱（代码解释器，默认无网络）：

```sh
make sandbox-image
./bin/yanshi serve -sandbox docker       # 可加 -sandbox-runtime runsc 使用 gVisor
```

默认 `-auth none` 信任客户端自报的身份，监听回环地址。要验证业务线签发的令牌，先生成本地开发密钥，再重启服务并开启 JWT 鉴权。共享 Session 存储的网关须使用同一份持久的建会话幂等密钥。见[鉴权设计](docs/design/auth.md)。

```sh
./bin/yanshi keygen -business-line demo  # 仅初次执行，生成 demo.key 与 businesslines/demo.yaml
export YANSHI_SESSION_KEY_SECRET="$(openssl rand -hex 32)" # 仅本地演示，重启时复用
./bin/yanshi serve -auth jwt
```

在另一个终端运行 `./bin/yanshi chat -key demo.key -user u1 -agent echo`。`node` 同样支持 `-key`。`yanshi token -key demo.key -user u1` 可签发 HTTP 请求所需的 Bearer 令牌。

MCP（[设计](docs/design/m5-mcp.md)）：远程 MCP Server 登记在 `mcp/*.yaml`（`name`、`business_line`、`url`、`headers` 中的 `${VAR}` 从环境变量注入），AgentDef 用 `mcp:<server>/<glob>` 开放；电脑上的本机 MCP Server 由设备 SDK 桥接，例如：

```sh
./bin/yanshi node -label laptop -mcp "fs=npx -y @modelcontextprotocol/server-filesystem ~/Documents"
```

未声明只读的 MCP 工具默认需要审批。

AgentDef 的 `model` 选择提供商与模型。`serve -agents` 可加载多个 AgentDef 目录，默认加载 `agents/`。提供商、环境变量和 Memory 嵌入模型见[模型调用](docs/design/model-calls.md)与[Memory 检索](docs/design/m4-memory-grant.md)。

## 调试控制台

服务启动后浏览器打开 `http://localhost:8080/console`。`serve -faults` 另启用进程调试与故障注入接口。见[控制台设计](docs/design/console.md)。

- **对话**：一台设备全屏聊天，可以附图片和文件、按住说话转写、打电话。卡片、审批与提问都在对话里处理。Agent `concierge` 可把闹钟、导航和查资料委托给专员，在模拟设备上执行后用卡片汇总（需 `ARK_API_KEY`）。
- **设备**：手机、电脑、手表、音箱、车机与网页，各自一条 Connection。可以上线、下线、断网、崩溃，看模拟应用的状态（闹钟、日程、短信、导航……），切换每个能力的执行方式（自动、手工、报错、不回应、执行中崩溃）。
- **控制台**：按 Run 与 Attempt 分泳道的时间线（委托的子 Session 嵌套显示）、事件、帧、投影、服务端故障注入（`-faults`）、进程指标与一键运行的验证场景。

没有模型密钥时选 Agent `console`（脚本化模型）：`call <设备标签>__<能力> {JSON}` 调用设备能力，`call show_card {…}` 展示卡片，`ask 问题 | 选项 | 选项` 提问，`stream 200` 长输出。

## 端侧 SDK

接入网关的 SDK（[设计](docs/design/m3-client-sdks.md)）：`sdk/nodesdk`（Go，电脑与服务端）、`sdk/web`（TypeScript，`@yanshi/client`，网页只作会话客户端）、`sdk/mobile`（gomobile 绑定，`make mobile` 生成 `build/mobile/Yanshi.xcframework` 并在 macOS 与 iOS 模拟器上实测）、`sdk/python`（外部循环的 LangGraph 与 Pydantic AI 参考适配，ADR-0062/0063）。

## 语音通话

设置 `VOLC_SPEECH_API_KEY`（豆包语音控制台的 API Key）后，`serve` 支持 Call（[设计](docs/design/m3-call.md)）：实时语音模型应答，需要做事时派生后台 Run。

浏览器打开调试控制台 `http://localhost:8080/console`，在对话视图中新建 Session 后点 📞。浏览器只在 localhost 或 HTTPS 下允许使用麦克风，建议戴耳机。

## HTTP API

接口见 [HTTP API 包注释](internal/httpapi/httpapi.go)。使用默认的本地服务，先创建 Session。

```sh
curl -fsS http://127.0.0.1:8080/v1/sessions -H 'Content-Type: application/json' \
  -d '{"business_line":"demo","end_user":"u1","agent":"echo"}'
```

把响应中的 `session_id` 赋给 `SID`，再提交输入并订阅事件。

```sh
curl -fsS "http://127.0.0.1:8080/v1/sessions/$SID/inputs" -H 'Content-Type: application/json' \
  -d '{"text":"你好"}'
curl -fsSN "http://127.0.0.1:8080/v1/sessions/$SID/stream" # SSE，支持 Last-Event-ID 续传
```

## 配额与用量

业务线配置（`businesslines/*.yaml`）中的 `quota` 声明业务线每月、EndUser 每日的金额上限，价格表在 `pricing.yaml`（[设计](docs/design/m4-quota-usage.md)）。超额时新 Run 返回 429，进行中的 Run 挂起到额度恢复；`GET /v1/quota`、`GET /v1/usage` 查询配额与用量。

## 内容安全

用户输入与模型输出在写日志之前检查（[设计](docs/design/m4-moderation.md)）。当前提供商是模拟实现（`serve -moderation mock`，关键词列表），**上线前须接入真实提供商**。

## AgentDef 灰度

`agents/releases.yaml` 声明每个 Agent 的稳定版本、灰度版本与比例、撤回的版本，`serve` 每 10 秒重新加载（[设计](docs/design/m4-agent-rollout.md)）。新版本先评测：`make eval EVAL_FLAGS="-sandbox docker -agent-version 2"`；按版本比较：指标的 `agent` 标签与 `GET /v1/usage?group_by=agent`。

## 压测与指标

`scripts/bench.sh` 在全新数据库上启动多个进程并压测（见[设计与结果](docs/design/m2-scale-test.md)），例如 `POOL=20 P=4 W=32 S=256 scripts/bench.sh`。Prometheus 指标在内部监听地址（`-peer-addr`）的 `/metrics` 上。

## 评测

`make eval` 用真实模型运行 `evals/` 中的内核用例，与 `evals/baselines/` 比较。模型密钥、默认评分器及沙箱准备见[评测运行说明](docs/design/m4-eval.md#3-运行)。

## 开发

Go 版本见 [go.mod](go.mod)。安装 Docker（含 Compose）、Node.js 和 pnpm 后，运行 `make tools` 安装 Go 工具，再运行 `make check`。入口包含格式、静态检查、文档引用、网页 SDK、Go 测试及默认规模的确定性模拟。面向 Agent 的环境与开发约定见 [AGENTS.md](AGENTS.md)。

仓库范围见 [ADR-0072](docs/adr/0072-kernel-only-repository.md)，内核与业务分层总纲见 [ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md) 与 [内核与业务线架构](docs/design/kernel-business-architecture.md)。当前设计与实现状态从 [ADR 索引](docs/adr/README.md) 和 [项目章程](docs/charter.md) 查起。[架构评估](docs/architecture/architecture-evaluation.html)及带日期的评审与调研为历史资料。
