# Yanshi

**A minimal, neutral, fail-closed L0 execution kernel for distributed AI agents.**
Yanshi separates durable execution guarantees — idempotency, human approval proofs, crash reconciliation, and cryptographic auditability — from fast-evolving agent intelligence.

[简体中文](./README.zh-CN.md) · [Vision](docs/vision.md) · [Architecture](docs/architecture.md) · [Operations](docs/operations.md) · [TLA+ Specs](docs/specs/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## The 60-Second Golden Path

**The bank debited the account. The worker crashed before the receipt arrived. Should the agent send the transfer again?**

Run the [controlled approval example](examples/02-controlled-approval-go/README.md) with Go 1.27.1+ (zero Docker, zero database, zero API keys):

```bash
go test -count=1 -v ./examples/02-controlled-approval-go -run '^TestControlledApprovalWorkflow$/^crash$'
```

1. **Deduplicate input** with one opaque `input_id`.
2. **Block dispatch** until an Ed25519 approval proof binds the canonical JCS params and `SafetyProjection`.
3. **Simulate a crash** right after the bank debits the account — the kernel honestly stays `PENDING`.
4. **Reconcile** via `POLL_BY_EFFECT_ID` over the same store: **one debit, one lookup, zero resends**.
5. **Inspect** the zero-PII evidence tree before delivering output:

```text
Execution [done]
├─ Input accepted
├─ Proposal WAIT_EFFECTS
│  └─ Effect
│     ├─ Approval requested → approved
│     ├─ Dispatch #1 → Receipt sha256:… SUCCEEDED
│     └─ Outcome SUCCEEDED
└─ Proposal DONE → Output delivered
```

Replace `crash` with `expired` to see Yanshi record `UNKNOWN` rather than guessing when recovery arrives past the deadline. Run `make test-public-example` to test the standalone public SDK module.

## Five Core Concepts

**Session → Execution → Proposal → Effect → Evidence**

| Concept | What it owns |
| --- | --- |
| **Session** | Append-only durable history and deletion tombstone boundary |
| **Execution** | Active run and fenced worker `exec_epoch` |
| **Proposal** | Atomic next step proposed by an external Decider against consumed facts |
| **Effect** | Kernel-authorized side effect tracked under a stable `effect_id` |
| **Evidence** | Verifiable receiver receipts (`PENDING` / `SUCCEEDED` / `FAILED_CONFIRMED` / `UNKNOWN` / `CONFLICTED_REVIEW`) |

Pure deterministic rules live in `internal/kernel/core` (zero I/O, zero `context`, enforced by `scripts/archlint`) and are verified by 5 TLA+ specs with real-trace replay (`make specs` & `make trace-validate`).

## Quickstart

```bash
# Build the single binary and launch the zero-config local runtime
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi serve

# Single-node durable restarts without PostgreSQL (Snapshot + CRC32C WAL)
./bin/yanshi serve -data-dir ./yanshi-data

# Verify an external v1 Decider against the kernel conformance suite
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

For production self-hosting (`postgres`, `pg-live`, `s3`, `otlp-http`), admission limits, cold archive compaction, and PITR outbox recovery, see [docs/operations.md](docs/operations.md).

## Multi-Language SDKs

All three SDKs are verified against the same SSOT golden vectors in `testdata/` (JCS, control plane, decider, adapter, outbox, effects, errors, and workflows):

| SDK | Client | Decider / Workflow | Verify |
| --- | --- | --- | --- |
| [Go](sdk/go/README.md) | `kernel.Client`, `AgentClient` | `SimpleDecider`, `orchestrator.Workflow`, `DeciderHandler` | `make check-modules` |
| [Python 3.12+](sdk/python/README.md) | `KernelClient` | `SimpleAgent`, `Workflow`, ASGI `DeciderApp` | `make test-python` |
| [TypeScript / Node 22+](sdk/web/README.md) | `Client` | `SimpleAgent`, `Workflow`, Fetch `DeciderApp` | `make web` |

## Verification & Source of Truth

Code, `proto/yanshi/v1/`, `testdata/`, and automated checks are the single source of truth:

```bash
make lint             # docrefs, gofmt, go vet, archlint + surface budget ratchet, golangci-lint, buf
make check-modules    # Standalone Go api and sdk/go module checks (GOWORK=off)
make test             # Race tests and deterministic fault-injection simulations
make specs            # TLC model checking on all 5 TLA+ formal specs
make trace-validate   # Replay real Go/PostgreSQL traces against all 5 TLA+ specs
```

- [Vision & Principles](docs/vision.md) — Fail-Closed, Honest Guarantees, Zero-PII observability.
- [Architecture & Verification Map](docs/architecture.md) — pure core, `spi/memstore` vs `filestore`, `CapabilityModule`, TLA+ mapping.
- [Operations Guide](docs/operations.md) — PostgreSQL baseline, YAML v1, cold archive, admission, PITR recovery (Chinese).
- [Glossary](docs/glossary.md) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
