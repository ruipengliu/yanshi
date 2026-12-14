# 外部循环的参考适配（Python）

[LangGraph](src/yanshi_loop/langgraph_loop.py) 与 [Pydantic AI](src/yanshi_loop/pydantic_loop.py) 共用 [HTTP 服务](src/yanshi_loop/server.py)。新框架实现 `decide(step, cfg) -> Reply`。模型经平台调用，适配器使用每步请求的临时令牌。

## 运行

从仓库根目录运行 `make smoke-entrypoints` 可直接验证两个框架的 v2 接入。测试使用临时配置和 echo 模型。[脚本](scripts/smoke-entrypoints.py) 包含完整的循环登记、AgentDef 和重答请求。

单独启动适配器时，先按协议选择内核的模型地址，端口以网关监听地址为准。

| 循环登记 | 模型地址 | 配置 |
|---|---|---|
| `protocol: v2` | `http://127.0.0.1:8080/v1/model` | 内核通过 `-kernel-step-keys` 加载业务线的签发私钥，适配器无需私钥 |
| 已登记的 v1 兼容循环 | `http://127.0.0.1:8080/v1/loop` | 循环登记使用 `token_keys`，参见 [ADR-0063](../../docs/adr/0063-loop-model-gateway-and-step-token.md) |

```sh
cd sdk/python
uv sync --frozen
.venv/bin/python -m yanshi_loop --framework pydantic --port 8001 --model-base-url http://127.0.0.1:8080/v1/model
```

在 [循环登记](../../docs/guides/configuration.md#外部循环) 中将服务 URL 设为 `http://127.0.0.1:8001`，在 AgentDef 的 `loop` 中指定 `server` 与 `models`。v2 的 [请求解码和提案编码](src/yanshi_loop/v2.py) 处理增量事实与精确快照。参考实现只支持内联快照，不支持读取外置快照或解释自定义强制约束。

以下 Make 目标从仓库根目录运行。真实模型的冒烟评测：`make eval-loop`（`LOOP_FRAMEWORK=pydantic|langgraph`，消耗真实 token），用例在 `evals/loop`。

一致性：`make looptest-adapters`（需要 uv 与联网安装 `uv.lock` 锁定的依赖，不在 `make check` 中）。它对两个适配依次运行 `yanshi looptest -step-token`，假模型在 `127.0.0.1:18471`。改动 `loop.proto`、回答校验或 looptest 的场景之后运行。

## v1 兼容循环的约束

- **无状态。** 每一步从请求的 `messages` 重建框架的输入，不在进程里保存跨步的东西；不按 `(run_id, attempt, turn)` 去重或缓存回答，同一步可能以相同或递增的 attempt 再来，两次可以回答不同（ADR-0062 第 2、3 条）。
- **调用交给平台。** 模型要调用工具时结束这一步，把调用放进回答；结果在下一步的 `messages` 中以平台改写过的调用 ID 带回，按 ID 配对即可。被拒、失败的结果也是一条 tool 消息。最后一条不一定是调用结果：插话排在结果之后。
- **模型与凭证来自请求。** 模型用请求 `models` 的第一个（评测换模型时它会变），API key 用请求的 `step_token`，base URL 指向内核的模型端点（ADR-0063）。客户端不重试：端点已经重试过，配额错误（429 `quota_exceeded`）在这一步内重试也没用。
- **系统指令照转。** 平台的指令只在请求的 `system` 里，框架不能把它丢掉或换掉。
- **失败返回非 200。** 模型或框架失败时返回 502，平台按模型错误处理。日志只记 ID，不记内容。

## v1 的状态

两个适配都不用 `state`：对话每步都由平台给出。需要停在图中途的 LangGraph 图（例如工具存根里 `interrupt()`）把 checkpoint 去掉消息后放进 `Reply.state`、下一步从 `Step.state` 恢复，`thread_id` 只用 `run_id`；消息留在 checkpoint 里会让状态随轮数增长，超过 64 KiB 的上限（ADR-0062 的原型结论）。

## 版本

依赖版本见 [uv.lock](uv.lock)。升级用 `uv lock --upgrade`，之后跑 `make looptest-adapters`。
