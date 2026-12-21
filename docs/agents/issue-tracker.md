# GitHub Issues

工单和需求规格统一发布到 [ruipengliu/yanshi](https://github.com/ruipengliu/yanshi/issues)。
使用 gh 操作。每次会话首次创建前用 `gh repo view --json nameWithOwner` 核对仓库。

- 用 `gh issue list` 查重，用 `gh issue view <编号> --comments` 阅读正文与讨论。
- 用 `gh issue create` 创建工单，正文写明交付目标和可验证的验收条件。
- 有父工单时用 `--parent`，前置依赖用 `--blocked-by`。仅在原生依赖不可用时将前置工单写入正文。
- 用 `gh issue edit` 管理标签和依赖。仅领取标记为 `ready-for-agent` 且所有前置工单已关闭的开放工单。
- 用 `gh issue comment` 记录结论，关闭前说明依据，再用 `gh issue close` 关闭。分支或批量迭代合入 `main` 时，须同步核对验收条件、在关联 Issue 评论记录合入提交并关闭工单，避免已落地工单滞留 `OPEN` + `ready-for-agent` 状态误导后续领单。

**PRs as a request surface: no.**
