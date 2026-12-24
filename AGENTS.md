# yanshi

- **长期方向**：项目愿景、定位与边界哲学见 [docs/vision.md](docs/vision.md)。
- **事实源**：具体架构、接口契约、数据模型与模块边界均以仓库中的代码、协议定义和测试为准，不在文档中重复维护实现细节。
- **核心底线**：遵循 [docs/vision.md](docs/vision.md) 的长期准则——安全失败（Fail-Closed）、诚实表达能力与证据边界、避免向日志/指标/追踪写入用户敏感内容。
- **验证方式**：按改动范围运行 [Makefile](Makefile) 中的对应检查与测试目标，最终以自动化检查（lint、静态检查、测试与 CI）为准，不通过放宽规则绕过失败。
- **语言习惯**：内部注释与 `docs/` 使用中文，标识符使用英文；公开 SDK API 文档使用英文；根 README 维护中英双语（[README.md](README.md)、[README.zh-CN.md](README.zh-CN.md)）。
