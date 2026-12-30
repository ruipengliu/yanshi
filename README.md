# Yanshi

**An open-source distributed Agent Harness** — a neutral, fail-closed execution substrate that separates durable runtime guarantees from fast-evolving agent intelligence.

[简体中文](./README.zh-CN.md) · [Vision](docs/vision.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## Why Yanshi?

Agent frameworks, models, and orchestration loops evolve every week. Production realities do not: processes crash mid-step, network replies vanish, tasks span hours or days, and untrusted inputs can induce unintended side effects.

Yanshi draws a strict line between **what changes fast** and **what must never break**:

- **Your agent owns intelligence & domain logic** — prompts, reasoning loops, workflows, memory schemas, tools, and user experience, in any language or framework.
- **Yanshi owns durable & safe execution** — fault-tolerant state progression, honest side-effect governance, non-bypassable approval/execution proofs and privacy boundaries, multi-surface/multimodal collaboration, and zero-PII observability.

Read [docs/vision.md](docs/vision.md) for the long-term vision, boundary philosophy, and guiding principles.

## Architecture at a Glance

```mermaid
flowchart LR
  Clients["Apps / CLI / Devices / Voice"] --> Gateway["Gateway (HTTP / WS / SSE / Outbox)"]
  Gateway --> Kernel["Kernel & Store (Durable Log / Policy / Proofs)"]
  Kernel --> Workers["Workers (Leases / Retries / Fencing)"]
  Kernel --> Sandbox["Sandbox Controller (Isolated Pods / Docker)"]
  Workers --> Deciders["External v2 Deciders (Your Agent)"]
  Workers --> Adapters["Effect Adapters (MCP / A2A / HTTP)"]
  Workers --> Models["Model Providers"]
```

- **Fail-closed by default**: missing keys, unknown constraints, or incompatible protocol negotiations halt execution before side effects occur.
- **Zero-PII observability**: operational logs, metrics, and traces record controlled error codes rather than raw user payloads or error strings.
- **Single binary, separable roles**: run every role together locally or split them across horizontally scaled Kubernetes deployments under `deploy/k8s/`.

## 60-Second Quickstart

Build the single binary and start the zero-config local runtime (in-memory storage, loopback auth, and a built-in `assistant` v2 echo Decider when no `targets/` directory is present):

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi --help

# Terminal 1: start the local runtime (zero-config defaults to the local Profile)
./bin/yanshi serve

# Terminal 2: chat over the v2 streaming protocol
./bin/yanshi chat
```

**Upgrading an existing deployment requires a write pause.** Drain outstanding work, reconcile unconfirmed effects, and stop all old writers before migration. Deploy the runtime, gateways, and SDKs together. See the [upgrade and verification guide](docs/operations.md) (Chinese).

Configure the final HTTP endpoints for chat, embeddings, transcription, and speech synthesis. These clients reject redirects. A stream can end with an authorization error after a visible prefix. Treat that reply as incomplete.

Production and custom cloud deployments use the layered **YAML v2** schema (`yanshi serve -config yanshi.yaml [-profile selfhost|<custom>] [-roles ...]`). Run `yanshi migrate -config yanshi.yaml` ahead of rollout, configure `sources` (local files or custom cloud config centers), `strategies` (storage, blob, sandbox, auth, KMS, secrets, moderation, disclosure, relay, rate limits, admission, model gateway, optional `speech`/`realtime`, notify, observability), and `runtime.features` (`schedules`, `realtime`), and deploy with the hardened manifests in `deploy/k8s/`. External `spi/storage` backends never silently fall back to in-memory stores: omitting optional stores returns HTTP `501 Not Implemented`, and custom `spi/model` gateways can plug in neutral `UsageReporter`/`QuotaChecker` callbacks without local `PriceList` or Tier tables. Dynamic `spi/config` sources atomically hot-reload `targets`, `shards` routing, `businesslines`, `pricing`, and `providers` without dropping in-flight sessions. Run `yanshi outbox rotate-epoch -config yanshi.yaml -yes` after PITR recovery before reopening traffic.

Private cloud distributions can keep this repository open-source and neutral by importing `spi/` and `server/` in an external Go module, registering cloud strategies and a custom `Profile` onto `server.Registry` (and omitting optional extensions like `dev-console` or built-in drivers as needed), and invoking `server.Main`.

### Limiting the backlog during traffic spikes

Configure the same `strategies.admission.config.max_ready` (or cluster-wide `cluster_max_ready`, scaled per shard as `ceil(N / N_shards)`) on all gateways that accept input. Each database shard checks the number of ready interactive sessions per business line. At N, new executions and redos receive HTTP 503 with `overloaded` and `Retry-After`. Retry with the original `input_id` after the suggested delay. Receipts for accepted inputs, steering and approvals remain available. Timers and expiring leases can still make work ready, so N only governs admission of new executions.

If one user fills the queue, set `strategies.admission.config.max_active_per_user` (or `cluster_max_active_per_user`). Each user can hold up to M sessions admitted under this check per shard, business line and priority. Claimed work still counts. Completion, removal or parking frees a slot. Timers and internal work for existing executions bypass this check. Choose M below N to leave space for others. This limits one user's share without guaranteeing round-robin execution.

Both count limits default to zero (off) in `local` mode and enable safe production defaults under `production: true`. Optionally set `max_wait` for the oldest waiting session. Measure queue times under your workload before choosing limits. PostgreSQL uses the squashed `0001_init.sql` baseline and the default read committed isolation level. Use the same limits and session key on all gateways. The queue identifies users by a tag derived from the key. Drain existing work before enabling the user limit or rotating the key because older work will not count against the new limit.

### Recovering a missing receipt

When a receiver supports both lookup by effect ID (`POLL_BY_EFFECT_ID`) and deduplicated retries (`KEYED_RETRY`), Yanshi looks up the receipt first. Only a successful lookup with no receipt permits a fresh authorization check and a retry within the deduplication window. Pending or unknown receipts and lookup errors defer the decision. Receivers should distinguish an empty response from an unresolved receipt or a failed lookup and deduplicate by `effect_id` for the entire advertised window.

Lookup-only receivers are never sent the command again. Retry-only receivers get the same key within the retry deadline. If reconciliation reaches its deadline without a confirmed result, Yanshi records the outcome as unknown. The action may have taken effect. Check the original action before compensating or retrying manually.

## Contracts & SDKs

Explore the repository directly — code, protocol definitions, and tests are the single source of truth:

| Path | Purpose |
| --- | --- |
| `proto/` | Wire protocol definitions (source of truth for v2 execution, events, and adapters) |
| `api/` | Generated Go contract types and RFC 8785 JCS canonicalization helpers |
| `spi/` | Neutral public strategy and dynamic config-source contracts (stdlib + `api/` only) |
| `server/` | Embeddable `Registry`, `Profile`, YAML v2 loader, dual-layer Fail-Closed preflight, and CLI runner |
| `sdk/go/` | Go SDK for v2 Deciders, full control-plane clients, guarded adapters (`adapter.NewProtectedHandler`), model gateway with `>64 KiB` snapshot spillover, and outbox consumers |
| `sdk/python/` | Python SDK for async Deciders, full v2 control-plane clients, speech/streaming model gateway, guarded adapters, and outbox consumers |
| `sdk/web/` | TypeScript SDK for browsers/Node.js v2 clients, speech/streaming model gateway, guarded adapters, and outbox consumers |
| `sdk/nodesdk/` | Go SDK for connecting desktop/device HostApps as Nodes |
| `sdk/mobile/` | Mobile bindings for iOS and Android |
| `deploy/` | Dockerfile, Kubernetes manifests (YAML v2), failover compose stack, and observability rules |

**Recovering an outbox subscription.** Keep a separate checkpoint for each subscriber, business line, and event filter. Use [Go’s transactional store](sdk/go/outbox/checkpoint.go) or supply `OutboxRecovery` in [Python](sdk/python/src/yanshi/outbox.py) or [TypeScript](sdk/web/src/outbox.ts). Include retired accounts and previously known sessions in recovery. A missing listing alone cannot confirm deletion. Deduplicate live events by envelope ID. Complete handlers, recovery writes, and checkpoint saves before returning. Return `None` in Python or `undefined` in TypeScript. Signal failures by raising or rejecting. See the [shared recovery cases](testdata/outbox/recovery.json) for gaps, retries, and deletion.

## Verification

Use [Makefile](Makefile) to run repository checks and tests:

```bash
go run ./scripts/docrefs          # Validate docs links, paths, and Go references
go run ./scripts/archlint         # Enforce layer boundaries and zero-PII logging
make lint                         # Full lint suite (Go, proto, Web SDK)
make check-modules                # Verify standalone Go SDK/API modules (GOWORK=off)
make check-observability          # Validate metrics, alerts, and dashboard queries
make fuzz-smoke                   # Bounded fuzz smoke pass across core boundaries
make bench-gate                   # Run allocation and RTT regression gates
make test                         # Race tests and deterministic simulation suite
```

## Documentation & Source of Truth

Yanshi keeps documentation intentionally minimal so it never restricts evolution or drifts from implementation:

- [Project Vision & Direction](docs/vision.md) — long-term goals, boundaries, and decision principles.
- [Contributing](CONTRIBUTING.md) & [Security Policy](SECURITY.md) — collaboration and vulnerability reporting.
- **Code, protocol definitions, and tests** are the authoritative source of truth for current behavior and APIs.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
