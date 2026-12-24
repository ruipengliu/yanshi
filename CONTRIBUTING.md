# Contributing to Yanshi

Thank you for your interest in contributing to **Yanshi**.

## Direction & Boundaries

Before proposing major features or boundary changes, please read [docs/vision.md](docs/vision.md) to align with the project's long-term vision, boundary philosophy, and guiding principles.

Concrete architecture, module boundaries, contracts, and invariants are defined directly by the codebase, protocol schemas, tests, and automated checks rather than prose documentation.

## Language Conventions

- **Internal comments and `docs/`**: Written in Chinese (identifiers in English).
- **Public SDK API docs**: Written in English.
- **Root READMEs**: Maintained bilingually ([README.md](README.md) in English, [README.zh-CN.md](README.zh-CN.md) in Chinese).

## Development & Verification

- Use [Makefile](Makefile) targets to run local formatting, linting, tests, and simulations appropriate for your changes.
- Rely on automated checks and CI as the source of truth for quality gates; do not weaken linters, tests, or assertions to silence failures.

## Pull Requests

- Open an issue first for substantial direction or contract changes.
- Keep pull requests focused, well-tested, and passing all CI checks.
