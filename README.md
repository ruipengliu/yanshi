# Yanshi

**An open-source distributed Agent Harness** — a neutral, verifiable execution substrate that separates durable runtime guarantees from fast-evolving agent orchestration.

[简体中文](./README.zh-CN.md) · [Vision](docs/vision.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## Why Yanshi?

Agent frameworks, models, and orchestration patterns evolve rapidly, while production requirements for real-world execution remain constant: processes crash, network replies drop, tasks span hours or days, and untrusted inputs can trigger unintended actions.

Yanshi separates **what changes fast** from **what must never break**:

- **Your agent owns intelligence & domain logic** — loops, prompts, tools, workflows, memory schemas, and user experience, in any language or framework.
- **Yanshi owns durable & safe execution** — fault-tolerant state progression, honest side-effect governance, non-bypassable authorization and privacy boundaries, multi-surface/multimodal collaboration, and zero-PII observability.

Read [docs/vision.md](docs/vision.md) for the project's long-term vision, boundary philosophy, and guiding principles.

## Getting Started

Concrete interfaces, protocols, SDKs, and runnable demos live directly in the repository:

- **Build & run locally**:
  ```bash
  go build -o bin/yanshi ./cmd/yanshi
  ./bin/yanshi --help
  ```
- **Explore contracts, SDKs, and examples**: browse `proto/`, `sdk/`, and `examples/`.
- **Run checks & tests**: see [Makefile](Makefile) for available lint, test, and simulation targets.

## Documentation & Source of Truth

Yanshi keeps documentation intentionally minimal so it never restricts evolution or drifts from reality:

- [Project Vision & Direction](docs/vision.md) — long-term goals, boundaries, and decision principles.
- [Contributing](CONTRIBUTING.md) & [Security Policy](SECURITY.md) — collaboration and vulnerability reporting.
- **Code, protocol definitions, and tests** are the authoritative source of truth for current behavior and APIs.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
