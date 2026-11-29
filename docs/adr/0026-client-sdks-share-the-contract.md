---
status: accepted
---

# 端侧 SDK：移动端绑定 Go 核心，网页按协议实现，消息一律用契约生成的类型

> **边界补充（2026-11-29，[ADR-0073](0073-kernel-business-layering-and-interaction.md)）**：多端共享生成契约原则继续有效；按新架构，(1) 端侧协议分离 L0 信封与不透明业务载荷，不再把 L2 卡片/表单 Schema 固化在 L0 SDK 核心；(2) 端侧执行器与会话客户端须补齐流代次与终端播放确认证据、取消直达及 `Outcome Unknown` 对账上报能力。

章程中待决的"端侧 SDK 实现方式"（Go 共享核心 vs 协议先行、各平台原生实现）按端分别决定（2026-11-14 标注：前两条是现行的技术选择，按文末的重审条件重新评估；第三条"消息类型一律从 `proto/` 生成"是契约原则，见 ADR-0006）：

- **手机与电脑：共享 Go SDK。** `sdk/nodesdk` 已经实现了连接与重连、以 call_id 去重执行、账本落盘顺序、续订、输入去重重试。这些都是容易写错、出错后果严重的逻辑（重复执行有副作用的调用、输入生效两次）。所以移动端不重写，而是用 gomobile 绑定同一份实现（`sdk/mobile`），电脑端直接用 Go。
- **网页：TypeScript 按协议实现（`sdk/web`）。** Go 核心编译成 WebAssembly 后体积在 MB 级，网页上不划算。网页只作会话客户端，没有 Node 角色，所以不需要执行器与账本，要重写的只有连接、续订与重试。这部分语义与 Go SDK 一一对应，由互通测试对真实网关验证。
- **消息类型一律从 `proto/` 生成。** 网页用 protobuf-es 生成并提交的类型，线上用二进制帧。移动端绑定层跨语言只传 protobuf 字节，原生侧用 swift-protobuf / protobuf-javalite 从同一份 `proto/` 生成类型。我们没有为每种语言手写一套消息类型，所以契约变化不会在某个端静默漂移，`buf breaking` 对所有端同样有效。

## Consequences

- gomobile 只能跨语言传基本类型、字节、结构体指针与接口。所以移动端的 API 是"字节进、字节出"，再加原生侧实现的回调接口。各平台若要更顺手的类型化 API，在原生侧再包一层。
- 回调在 Go 的线程中调用，原生侧更新界面前要切回主线程。
- 改动 `sdk/nodesdk`、`sdk/mobile` 或 `node.proto` 时运行 `make mobile`（需要 Xcode），它会在 macOS 与 iOS 模拟器上实测绑定。Android 的 aar 需要 NDK，目前只编译 Java 绑定。
- 网页 SDK 的类型检查、单元测试与互通测试在 `make check` 中，所以 `make check` 也需要 Node.js 与 pnpm。

## 重审条件

（2026-11-14 补充）任一出现即重新评估：

- 网页需要承担 Node 角色（例如浏览器扩展执行本地能力），需要执行器与账本：重新比较 TypeScript 重写与 WebAssembly；
- gomobile 的限制（只传基本类型与字节、回调线程）成为移动端集成的主要成本，或 gomobile 不再维护；
- 新增的端平台没有可用的 protobuf 代码生成（与 ADR-0006 一并重审）。
