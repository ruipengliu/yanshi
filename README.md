# yanshi

分布式 Agent 运行时内核，提供公开协议、SDK 和独立部署入口。见 [项目章程](docs/charter.md)、[内核与业务线架构](docs/architecture.md) 与 [术语表](GLOSSARY.md)。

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

默认 `-auth none` 信任客户端自报的身份，监听回环地址。要验证业务线签发的令牌，先生成本地开发密钥，再重启服务并开启 JWT 鉴权。共享 Session 存储的网关须使用同一份持久的建会话幂等密钥。见[身份与重试](docs/guides/api.md)。

```sh
./bin/yanshi keygen -business-line demo  # 仅初次执行，生成 demo.key 与 businesslines/demo.yaml
export YANSHI_SESSION_KEY_SECRET="$(openssl rand -hex 32)" # 仅本地演示，重启时复用
./bin/yanshi serve -auth jwt
```

在另一个终端运行 `./bin/yanshi chat -key demo.key -user u1 -agent echo`。`node` 同样支持 `-key`。`yanshi token -key demo.key -user u1` 可签发 HTTP 请求所需的 Bearer 令牌。

MCP（[接入指南](docs/guides/configuration.md)）：远程 MCP Server 登记在 `mcp/*.yaml`（`name`、`business_line`、`url`、`headers` 中的 `${VAR}` 从环境变量注入），AgentDef 用 `mcp:<server>/<glob>` 开放；电脑上的本机 MCP Server 由设备 SDK 桥接，例如：

```sh
./bin/yanshi node -label laptop -mcp "fs=npx -y @modelcontextprotocol/server-filesystem ~/Documents"
```

未声明只读的 MCP 工具默认需要审批。

AgentDef 的 `model` 选择提供商与模型。`serve -agents` 可加载多个 AgentDef 目录，默认加载 `agents/`。提供商、环境变量和 Memory 嵌入模型见[模型调用](docs/guides/configuration.md)与[Memory 检索](docs/guides/configuration.md)。

## 选择业务接入方式

| 需求 | 入口 | 从这里开始 |
|---|---|---|
| 平台托管对话和工具循环 | A，标准循环 | [离线 AgentDef](agents/echo.yaml) 与[模型配置](docs/guides/configuration.md) |
| 业务编写分支、等待与恢复步骤 | B，Go 持久编排 | [20 步理赔](examples/l2/claims20step/workflow.go) 与[编排 SDK](sdk/go/orchestrator) |
| 保留已有框架，按步提交决策 | C，外部循环 | [LangGraph 和 Pydantic AI 示例](sdk/python/README.md) |

运行 `make smoke-entrypoints` 试通三种入口，需要 Go、uv 和支持 Ed25519 的 OpenSSL，首次安装锁定依赖需要联网。测试在临时目录启用 A 的统一文本路径，通过本机网关验证 A、C 的重复提交和重答，B 运行内存后端的 20 步故障恢复矩阵。无需模型密钥，不改部署灰度。生产隔离要求见[架构总纲](docs/architecture.md)。

## 调试控制台

服务启动后浏览器打开 `http://localhost:8080/console`。`serve -faults` 另启用进程调试与故障注入接口。见[控制台指南](docs/guides/console.md)。

- **对话**：一台设备全屏聊天，可以附图片和文件、按住说话转写、打电话。卡片、审批与提问都在对话里处理。Agent `concierge` 可把闹钟、导航和查资料委托给专员，在模拟设备上执行后用卡片汇总（需 `ARK_API_KEY`）。
- **设备**：手机、电脑、手表、音箱、车机与网页，各自一条 Connection。可以上线、下线、断网、崩溃，看模拟应用的状态（闹钟、日程、短信、导航……），切换每个能力的执行方式（自动、手工、报错、不回应、执行中崩溃）。
- **控制台**：按 Run 与 Attempt 分泳道的时间线（委托的子 Session 嵌套显示）、事件、帧、投影、服务端故障注入（`-faults`）、进程指标与一键运行的验证场景。

没有模型密钥时选 Agent `console`（脚本化模型）：`call <设备标签>__<能力> {JSON}` 调用设备能力，`call show_card {…}` 展示卡片，`ask 问题 | 选项 | 选项` 提问，`stream 200` 长输出。

## 端侧 SDK

接入网关的 SDK（[接入指南](docs/guides/sdk.md)）：`sdk/nodesdk`（Go，电脑与服务端）、`sdk/web`（TypeScript，`@yanshi/client`，网页只作会话客户端）、`sdk/mobile`（gomobile 绑定，`make mobile` 生成 `build/mobile/Yanshi.xcframework` 并在 macOS 与 iOS 模拟器上实测）、`sdk/python`（外部循环的 LangGraph 与 Pydantic AI 参考适配，ADR-0062/0063）。

## 语音通话

设置 `VOLC_SPEECH_API_KEY`（豆包语音控制台的 API Key）后，`serve` 支持 Call（[接入指南](docs/guides/speech.md)）：实时语音模型应答，需要做事时派生后台 Run。

浏览器打开调试控制台 `http://localhost:8080/console`，在对话视图中新建 Session 后点 📞。浏览器只在 localhost 或 HTTPS 下允许使用麦克风，建议戴耳机。

## HTTP API

接口见 [HTTP 路由](internal/httpapi/httpapi.go)，授权与重试见[接入指南](docs/guides/api.md)。使用默认的本地服务，先创建 Session。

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

业务线配置（`businesslines/*.yaml`）中的 `quota` 声明业务线每月、EndUser 每日的金额上限，价格表在 `pricing.yaml`（[接入指南](docs/guides/configuration.md)）。超额时新 Run 返回 429，进行中的 Run 挂起到额度恢复；`GET /v1/quota`、`GET /v1/usage` 查询配额与用量。

## 内容安全

用户输入与模型输出在写日志之前检查（[接入指南](docs/guides/configuration.md)）。默认使用模拟审核，生产部署须配置经过验证的审核服务。

## AgentDef 灰度

各定义目录中的 `releases.yaml` 声明稳定版、灰度范围和撤回版本。多目录配置整组校验通过后才生效。新版本先[评测](docs/guides/evaluation.md)，再按[发布配置](docs/guides/configuration.md)灰度。

## 压测与指标

`scripts/bench.sh` 在全新数据库上启动多个进程并压测（见[压测方法与实测记录](docs/operations/benchmarks.md)），例如 `POOL=20 P=4 W=32 S=256 scripts/bench.sh`。Prometheus 指标在内部监听地址（`-peer-addr`）的 `/metrics` 上。

## 评测

`make eval` 用真实模型运行 `evals/` 中的内核用例，与 `evals/baselines/` 比较。模型密钥、默认评分器及沙箱准备见[评测运行说明](docs/guides/evaluation.md#3-运行)。

## 开发

Go 版本见 [go.mod](go.mod)。提交前按[分级验证](AGENTS.md#分级验证)选择检查。纯文档或普通注释运行 `make check-docs` 即可。开发分支可用 `make check-local PKGS="./scripts/docrefs"` 检查 Go 改动，将示例包替换为实际受影响的包和调用方。

完整开发环境需要 Docker（含 Compose）、Node.js 和 pnpm，运行 `make tools` 安装 Go 工具。合入时的检查范围和专项验证见 [AGENTS.md](AGENTS.md#分级验证)。

## 文档导航

- [项目章程](docs/charter.md) 与 [架构总纲](docs/architecture.md) 规定目标、分层及验收标准。查 [ADR 索引](docs/adr/README.md) 了解决定、取代关系与重审条件。仓库边界见 [ADR-0072](docs/adr/0072-kernel-only-repository.md)。
- 了解当前行为，先从 [开发入口](AGENTS.md) 找到代码与测试，再查 [协议](proto/yanshi/)、[迁移](internal/pg/migrations/) 和 [形式化验证](docs/formal-verification/README.md)。[临时提案](docs/proposals/) 只描述未落地的范围。
- 接入可查 [HTTP 与重试](docs/guides/api.md)、[端侧 SDK](docs/guides/sdk.md)、[语音](docs/guides/speech.md)、[模型与工具配置](docs/guides/configuration.md)、[三方出站](docs/guides/a2a.md)。
- 运行与验证可查 [控制台](docs/guides/console.md)、[评测与回放](docs/guides/evaluation.md)、[部署与故障切换](docs/operations/deployment.md)、[容量压测](docs/operations/benchmarks.md)。
