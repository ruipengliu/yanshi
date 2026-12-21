---
name: dispatch
description: 调度本项目多 Agent 配置协同完成任务：架构方案或技术决策做双模型讨论；多文件或需试错的代码实现交由 Codex 执行并在必要时独立评审；大范围查询定位或构建测试检查按当前宿主派给轻量模型；用户要求多 agent 派发协同。
---

# dispatch

## 核心责任

**宿主承担最终决策权与质量保证责任。** 分包只交付提案、diff 或带 `file:line` 证据的报告；原文与试错留在分包，最终方案裁决、关键事实核查、不变量与验证把关、返工或接手、合入与汇报一律由宿主负责。

## 环境前提与回退

与 `AGENTS.md` 中的 `.local/macmini/README.md` 同级处理：执行前先检查本机 `PATH` 是否具备对应角色所需的 `agy` / `codex` CLI。仅在所需 CLI 可用时通过 `dispatch.py` 派发；在云端远程环境、容器或缺少对应 CLI 的单工具宿主中，不调用 `dispatch.py` 报错阻塞，而是保持宿主把关职责不变，自动回退为使用当前宿主的内置 subagent（只读调研/独立评审）或由宿主直接完成实现与验证。

## 角色路由

统一入口：`.agents/skills/dispatch/scripts/dispatch.py`（模型清单以 `dispatch.py roles` 为准）。

| 场景 | 角色预设 | 模型 / Effort | 默认权限 | 调度规则 |
|---|---|---|---|---|
| 架构方案 / 设计 / 决策 | `design-gemini` + `design-codex` | `gemini-4-neon-xhigh` + `gpt-6.2-astra` (`xhigh`) | `ro` | 双盲并行提案 → 交叉质询 → 宿主裁决 |
| 代码实现 / 重构 / 修复 | `coder` | `gpt-6.2-sol` (`xhigh`) | `rw` | 极小改动或宿主已是 `gpt-6.2-sol` (`xhigh`) 单卡可直做，其余派发 |
| 必要场景独立评审 | `reviewer` | `gemini-4-neon-high` | `ro` | 命中评审清单时触发；宿主已是 `gemini-4-neon`（`high`/`xhigh`）可直审，大改或防盲区时外派干净只读实例 |
| 查询定位 / 构建测试检查 | `fast-gemini` 或 `fast-codex` | `gemini-4-hydrogen-high` / `gpt-6.2-sol` (`medium`) | `ro` / `check` | `agy` 宿主用 `fast-gemini`，`codex` 宿主用 `fast-codex`，其余宿主按需择一 |

需要写简报、组织多轮架构讨论、核对评审触发清单或规范 `ro`/`check` 回报格式时，先读 [references/protocols.md](references/protocols.md)。

## 三类场景步骤

### 1. 架构方案 / 设计 / 决策

1. **独立双盲提案（第 1 轮）**：
   - 若宿主当前模型已是 `gemini-4-neon-xhigh` 或 `gpt-6.2-astra` (`xhigh`)：先在 `/tmp/yanshi-dispatch/<run>/host-proposal.md` 独立写下己方提案，再只向另一方派发**不含己方结论**的中立简报（防锚定）。
   - 若宿主为其他模型：并行派发 `design-gemini` 与 `design-codex`，使用同一份中立简报。
2. **交叉质询（第 2 轮）**：把对方的提案要点与分歧交给各自会话 `resume` 审阅、反驳与修正。
3. **收敛与裁决**：仅剩关键未决分歧时最多追加第 3 轮。由宿主核对双方引用的关键 `file:line` 与仓库不变量，独立拍板并输出结构化方案（共识 / 分歧与取舍依据 / 最终方案 / 不变量与风险）。
4. **拍板门禁**：涉及不可逆架构变更（ADR 级）或双方存在未收敛的核心分歧时，向用户呈现宿主的单一推荐方案与取舍依据，等用户确认后再进入实现。

完成标准：双方核心论点均已交叉质询，宿主依赖的仓库事实均已核对原文，产出唯一明确的最终方案（或已交用户拍板的清晰决策项）。

### 2. 代码实现与必要评审

1. **拆卡与工作区**：每张卡一个可检查交付物。多卡并行或需隔离验收时用 `dispatch.py worktree add <card>` 在 `.agents/worktrees/<card>` 建独立工作树；若改动依赖主工作树尚未提交的前置修改，则在当前目录串行派发（避免 worktree 丢失未提交改动）。
2. **写简报并派发 `coder`**：简报落盘到 `/tmp/yanshi-dispatch/<run>/<card>/brief.md`（按 [references/protocols.md](references/protocols.md) 写清目标、先读路径、改动边界与完成标准），后台并发或串行运行：
   ```bash
   .agents/skills/dispatch/scripts/dispatch.py run coder <workdir> <brief.md> <outdir>
   ```
3. **必要评审**：按 [references/protocols.md](references/protocols.md) 的评审触发清单判定；命中任一条即做独立评审（宿主已是 `gemini-4-neon` `high`/`xhigh` 可亲自审 diff，大改或需干净视角时派 `reviewer`）。
4. **验证与宿主把关**：
   - 读 `<outdir>/report.md`（仅当报告为空、报错、超时或可疑时查 `raw.log`）。
   - 宿主必须亲自核对 diff（对照目标、`AGENTS.md` 不变量与 `CODING_STANDARDS.md`）、抽查报告中后续要依赖的 `file:line`，并确认所需测试/检查（`make check` / `make sim` / `make verify` / 定向 `go test`）已真实通过。
5. **返工与合入**：验收或评审发现问题时，将返工项写入 `followup.md` 并 `dispatch.py resume <outdir> <followup.md>`，保留上下文修正。同一张卡返工 2 轮仍不过，由宿主直接接手修复或重新拆卡。验收通过后由宿主合入、清理 worktree（`dispatch.py worktree remove <card> --delete-branch`）并按要求汇报。

完成标准：diff 与每条完成标准均经宿主核实，必需评审已闭环，必需测试检查全绿，残留风险已向用户明示。

### 3. 查询定位与构建测试检查

按当前执行宿主选择 `fast-gemini`（`agy`）或 `fast-codex`（`codex`），其余宿主按需择一：

- **只读查询/定位（`--mode ro`）**：大范围搜符号、调用链、文档或日志摘要，交回带 `file:line` 的结论。
- **构建/测试/检查（`--mode check`）**：跑 `make check`、`make sim`、`make eval` 或定向 `go test`（遵守 `AGENTS.md` 中的 `.local/macmini/README.md`）。若 `codex` 执行需要联网（如远程 `dev` 或 `make eval`），显式加 `--network`。脚本会在 `check` 前后校验 `git status`，确保零源码改动。

完成标准：问题每一问都有带 `file:line` 或日志原文的证据；宿主后续决策依赖的关键事实已抽查原文确认。

## 执行速查

```bash
# 查看角色预设
.agents/skills/dispatch/scripts/dispatch.py roles

# 派发（默认允许并发；低内存机器加 --serial 或 DISPATCH_SERIAL=1）
.agents/skills/dispatch/scripts/dispatch.py run <role> <workdir> <brief.md> <outdir> [--mode ro|check|rw] [--network] [--allow RULES]

# 同一会话续聊（多轮讨论 / 评审返工）
.agents/skills/dispatch/scripts/dispatch.py resume <outdir> <followup.md>

# 隔离 worktree 管理（位于 .agents/worktrees/<card>）
.agents/skills/dispatch/scripts/dispatch.py worktree add <card> [--base HEAD]
.agents/skills/dispatch/scripts/dispatch.py worktree remove <card> --delete-branch
```

运维约定：
- 简报、报告与原始日志统一放在 `/tmp/yanshi-dispatch/<run-id>/<card>/`，不污染仓库。
- `agy` 报告末尾出现「被拒绝的动作」时，确认安全后通过 `--allow 'command(<cmd>)'` 放行并 `resume`，或调整简报换用内置工具。
- 格式化、提交、推送与对外动作一律由宿主把关执行，不交由分包。
