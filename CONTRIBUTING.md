# Contributing to Yanshi

Thank you for your interest in contributing to **Yanshi** — a pure-L0 open-source distributed agent harness.

## Architecture Principles

Yanshi strictly separates **L0 infrastructure mechanisms** from **L1/L2 business logic**. All code under `internal/` follows a 5-layer unidirectional DAG enforced by `scripts/archlint`:

```text
internal/platform (L0)
  <- internal/kernel (L1)
    <- internal/gateway (L2)
      <- internal/extensions (L3)
        <- internal/testkit (L4)
```

Before proposing changes to the kernel boundary, read `docs/charter.md`, `docs/architecture.md`, and `docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md`.

## Non-Negotiable Invariants

- **Pure-L0 single-track `yanshi.v2` contract**: No business schemas, prompts, or agent loops inside `internal/`. Breaking protocol changes are forbidden (`buf breaking`, enforced by `make lint`). Run `make gen` after modifying `proto/yanshi/v2/`.
- **Modular file size**: Keep every hand-written non-test `.go` file under **600 lines**.
- **Deterministic execution**: `Worker.Step` must read time from `clock.Clock` and generate IDs from `ids.Generator` so `internal/testkit/sim` can reproduce failures by seed.
- **Zero-PII observability**: Never log or trace user text, tool arguments, or secrets. Use typed attributes from `internal/platform/tracing`.
- **Lightweight public modules**: `api/`, `sdk/go/`, and `examples/` must never import `internal/*` or heavy server dependencies (`pgx`, `minio`, `prometheus`, `golang-jwt`, `x/mobile`).
- **Database migrations**: Only add new numbered files under `internal/platform/pg/migrations/`; never edit existing migrations. Register every new table's shard key in `pg.Tables`.
- **Doc-code integrity**: `make check-docs` (`scripts/docrefs`) verifies backticked file paths, markdown relative links, ADR status/references, and package references across documentation.

## Language Conventions

- **Internal Go comments, ADRs, and `docs/`**: Written in Chinese (`CODING_STANDARDS.md`).
- **Public SDK API docs (`sdk/go`, `sdk/python`, `sdk/web`)**: Written in English (GoDoc, docstrings, TSDoc).
- **Root READMEs**: Maintained bilingually (`README.md` in English, `README.zh-CN.md` in Chinese).

## Local Verification Workflow

1. Start local dependencies (PostgreSQL 16 + S3-compatible object storage):
   ```bash
   make deps-up
   ```
2. Run targeted checks during development:
   ```bash
   make check-local PKGS="./internal/kernel/session ./internal/kernel/service"
   make check-modules
   make web
   ```
3. Run Python SDK tests (including live `yanshi conformance` verification):
   ```bash
   cd sdk/python && uv sync --frozen && uv run pytest -v tests
   ```
4. Run full static checks, race tests, and deterministic simulation before submitting a PR:
   ```bash
   make lint
   make check-observability
   make test-race
   make sim-quick
   ```
5. For changes touching deletion rechecks, slot migration, unified commit/effects, erasure/summary budgets, or stream playback windows, run formal verification:
   ```bash
   make verify
   ```
6. Tear down containers when done:
   ```bash
   make deps-down
   ```

## Pull Requests

- Keep PRs focused and well-scoped; link any relevant ADR or issue.
- Never weaken `scripts/archlint`, `scripts/docrefs`, simulation assertions, or Quint invariants to silence a failure.
- Ensure CI passes (`lint`, `golangci-lint`, `modules`, `web`, `python`, `test-race`, `sim-quick`, `verify`).
