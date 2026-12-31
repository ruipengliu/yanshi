# Yanshi

**An open-source distributed Agent Harness** — a lean, neutral, fail-closed L0 execution kernel that separates durable runtime guarantees from fast-evolving agent intelligence.

[简体中文](./README.zh-CN.md) · [Vision](docs/vision.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## Why Yanshi?

Agent frameworks, models, and orchestration loops evolve every week. Production realities do not: processes crash mid-step, network replies vanish, tasks span hours or days, and untrusted inputs can induce unintended side effects.

Yanshi draws a strict line between **what changes fast** and **what must never break**:

- **Your agent owns intelligence & domain logic** — prompts, LLM/model providers, reasoning loops, workflows, memory schemas, tools, and product UI, in any language or framework.
- **Yanshi owns durable & safe execution** — fault-tolerant state progression, honest side-effect governance, non-bypassable approval/execution proofs and disclosure boundaries, multi-device node execution, and zero-PII observability.

Read [docs/vision.md](docs/vision.md) for the long-term vision, boundary philosophy, and guiding principles.

## Architecture at a Glance

```mermaid
flowchart LR
  Clients["Apps / Clients / Device Nodes"] --> Gateway["Gateway (HTTP / WS / SSE / Outbox)"]
  Gateway --> Kernel["L0 Kernel & Store (Durable Log / Policy / Proofs)"]
  Kernel --> Workers["Workers / Reconciler / Janitor (Leases / Fencing)"]
  Workers --> Deciders["External v1 Deciders (Your Agent)"]
  Workers --> Adapters["Controlled Effect Adapters (HTTP)"]
```

- **Fail-closed by default**: missing keys, unknown mandatory constraints, unavailable external policy checks, or incompatible protocol negotiations halt execution before side effects occur.
- **Zero-PII observability**: operational logs, metrics, and traces record controlled error codes rather than raw user payloads or error strings.
- **Single binary, separable roles**: run all roles together locally or split `gateway`, `worker`, `reconciler`, and `janitor` across processes using the same binary and YAML v1 config.

## 60-Second Quickstart

Build the single binary and start the zero-config local runtime (in-memory storage, loopback `auth=none`, filesystem blobs, and a built-in `assistant` v1 echo Decider when no `targets/` directory is present):

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi --help

# Terminal 1: start the local runtime (zero-config defaults to the local Profile)
./bin/yanshi serve

# Terminal 2: verify a custom Decider against the kernel conformance suite
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

CLI subcommands cover operational essentials only: `init`, `serve`, `migrate`, `outbox`, `keygen`, `token`, `conformance`, and `inspect`.

Self-hosted and custom cloud deployments use the layered **YAML v1** schema (`yanshi serve -config yanshi.yaml [-profile selfhost|<custom>] [-roles ...]`). Run `yanshi migrate -config yanshi.yaml` ahead of rollout, configure `sources` (`targets`, `businesslines` via local files or custom `spi/config` providers) and `strategies` (`storage`, `blob`, `auth`, `kms`, `secrets`, `policy`, `ratelimit`, `admission`, `livebus`, `observability`). External `spi/storage` backends never silently fall back to in-memory stores: omitting optional stores returns HTTP `501 Not Implemented`. Dynamic `spi/config` sources atomically hot-reload `targets` and `businesslines` without dropping in-flight sessions. Run `yanshi outbox rotate-epoch -config yanshi.yaml -yes` after PITR recovery before reopening traffic. See the [operations and verification guide](docs/operations.md) (Chinese).

Custom distributions can keep this repository open-source and neutral by importing `spi/` and `server/` in an external Go module, registering custom strategies and a custom `Profile` onto `server.Registry`, and invoking `server.Main`.

### Limiting the backlog during traffic spikes

Configure the same `strategies.admission.config.max_ready` on all gateways that accept input to bound ready interactive sessions per business line. At N, new executions and redos receive HTTP 503 with `overloaded` and `Retry-After`. Retry with the original `input_id` after the suggested delay. Receipts for accepted inputs, steering, and approvals remain available. One-shot timers (`WakeAt`) and expiring leases can still make work ready, so N only governs admission of new executions.

If one user fills the queue, set `strategies.admission.config.max_active_per_user`. Each user can hold up to M sessions admitted under this check per business line and priority. Claimed work still counts; completion, removal, or parking frees a slot. Both count limits default to zero (off) in `local` mode and enable safe production defaults under `production: true`. PostgreSQL uses the `0001_init.sql` baseline and the default read committed isolation level. Use the same limits and session key on all gateways, and drain existing work before enabling the user limit or rotating the key.

### Recovering a missing receipt

When a receiver supports both lookup by effect ID (`POLL_BY_EFFECT_ID`) and deduplicated retries (`KEYED_RETRY`), Yanshi looks up the receipt first. Only a successful lookup with no receipt permits a fresh authorization check and a retry within the deduplication window. Pending or unknown receipts and lookup errors defer the decision. Receivers should distinguish an empty response from an unresolved receipt or a failed lookup and deduplicate by `effect_id` for the entire advertised window.

Lookup-only receivers are never sent the command again. Retry-only receivers get the same key within the retry deadline. If reconciliation reaches its deadline without a confirmed result, Yanshi records the outcome as unknown. The action may have taken effect — check the original action before compensating or retrying manually.

## Contracts & SDKs

Explore the repository directly — code, protocol definitions, and tests are the single source of truth:

| Path | Purpose |
| --- | --- |
| `proto/` | Wire protocol definitions (source of truth for `yanshi.v1` execution, events, control-plane HTTP API, sealed archives, and adapters) |
| `api/` | Generated Go contract types (`api/yanshi/v1`), OpenAPI 3.1 spec (`api/openapi/yanshi.v1.yaml`), and RFC 8785 JCS canonicalization helpers |
| `spi/` | Neutral public strategy and dynamic config-source contracts (stdlib + `api/` only; unified `spi/storage` without built-in backdoors) |
| `server/` | Embeddable `Registry`, built-in `local` & `selfhost` profiles (`postgres`, `pg-live`, `s3`, `otlp-http`), YAML v1 loader, Fail-Closed preflight, and CLI runner |
| `sdk/go/` | Go SDK for v1 Deciders (`DeciderHandler`, `ProposalBuilder`, optional `orchestrator.Workflow`), control-plane clients & `SimpleAgent`, guarded adapters (`adapter.NewProtectedHandler`), device nodes (`sdk/go/node`), and outbox consumers |
| `sdk/python/` | Python SDK for async v1 Deciders (`DeciderApp`, `SimpleAgent`, `ProposalBuilder`), control-plane clients, zero-dependency device nodes (`NodeClient`), guarded adapters, and outbox consumers |
| `sdk/web/` | TypeScript SDK for browsers/Node.js v1 clients, Fetch-standard v1 Deciders (`DeciderApp`, `SimpleAgent`, `ProposalBuilder`), device nodes (`NodeAgent`), guarded adapters, and outbox consumers |
| `examples/` | CI-guarded runnable examples: minimal Python agent, Go controlled approval workflow, TypeScript device node, and pure open-source `selfhost` Docker Compose stack |
| `deploy/` | Distroless multi-stage `Dockerfile` for building the `yanshi` binary |

**Recovering an outbox subscription.** Keep a separate checkpoint for each subscriber, business line, and event filter. Use [Go’s transactional store](sdk/go/outbox/checkpoint.go) or supply `OutboxRecovery` in [Python](sdk/python/src/yanshi/outbox.py) or [TypeScript](sdk/web/src/outbox.ts). Include retired accounts and previously known sessions in recovery. A missing listing alone cannot confirm deletion. Deduplicate live events by envelope ID. Complete handlers, recovery writes, and checkpoint saves before returning. Return `None` in Python or `undefined` in TypeScript. Signal failures by raising or rejecting. See the [shared recovery cases](testdata/outbox/recovery.json) for gaps, retries, and deletion.

## Verification

Use [Makefile](Makefile) to run repository checks and tests:

```bash
go run ./scripts/docrefs          # Validate docs links, paths, and Go references
go run ./scripts/archlint         # Enforce layer boundaries and zero-PII logging
make lint                         # Full lint suite (Go, proto, Web SDK)
make check-modules                # Verify standalone Go SDK/API modules (GOWORK=off)
make test-examples                # Verify all runnable examples (Python, Go, TS, selfhost)
make fuzz-smoke                   # Bounded fuzz smoke pass across core boundaries
make bench-gate                   # Run allocation and RTT regression gates
make test                         # Race tests and deterministic simulation suite
```

## Documentation & Source of Truth

Yanshi keeps documentation intentionally minimal so it never restricts evolution or drifts from implementation:

- [Project Vision & Direction](docs/vision.md) — long-term goals, boundaries, and decision principles.
- [Operations & Verification Guide](docs/operations.md) — PostgreSQL baseline, outbox PITR recovery, and regression gates (Chinese).
- [Contributing](CONTRIBUTING.md) & [Security Policy](SECURITY.md) — collaboration and vulnerability reporting.
- **Code, protocol definitions, and tests** are the authoritative source of truth for current behavior and APIs.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
