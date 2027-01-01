# Yanshi

**An open-source distributed Agent Harness** — a lean, neutral, fail-closed L0 execution kernel that separates durable runtime guarantees from fast-evolving agent intelligence.

[简体中文](./README.zh-CN.md) · [Vision](docs/vision.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## The 10-minute golden path

**The bank debited the account. The worker crashed before the receipt arrived. Should the agent send the command again?**

Run the [controlled approval example](examples/02-controlled-approval-go/README.md) from the repository root with Go 1.27.1+. It uses the real kernel, an in-memory store, a fake clock and a simulated bank. It needs no database, model key or external account.

```bash
go test -count=1 -v ./examples/02-controlled-approval-go -run '^TestControlledApprovalWorkflow$/^crash$'
```

1. **Submit** the same request twice with one `input_id`. Check that the second submission returns the original execution.
2. **Approve** the high-risk proposal. The test acts as the human approver and first checks that the kernel blocks dispatch.
3. **Lose the receipt** after the first debit by stopping the worker context. The kernel still reports `PENDING`.
4. **Recover** over the same stores. The receiver supports lookup only. The reconciler uses `POLL_BY_EFFECT_ID` to retrieve the original receipt. The test counts **one debit, one lookup, zero resends**.
5. **Inspect** the evidence. The Decider checks the receipt before proposing the final output. The test verifies the log through its head and prints the CLI tree. Here is an abbreviated view.

```text
Execution [done]
├─ Input accepted
├─ Proposal WAIT_EFFECTS
│  └─ Effect
│     ├─ Approval requested
│     ├─ Approval approved
│     ├─ Dispatch #1
│     ├─ Receipt sha256:…  SUCCEEDED
│     └─ Outcome SUCCEEDED
└─ Proposal DONE
   └─ Effect
      └─ Output delivered
```

The demo simulates a worker failure in process. Its `log_contiguous` label covers the in-memory event sequence. The test observes the crash and the lookup separately. A dispatch record alone cannot prove external success.

For a running gateway, set `YANSHI_TOKEN` to a service token and run `go run ./cmd/yanshi inspect -session "$SESSION_ID"`. Online inspection checks the redacted `audit.v1` view through a fixed watermark. Offline `-file` coverage remains `unverified`. Use `-json` for full fingerprints. Both views omit user content, tool arguments and approval text.

Run `make test-public-example` to try the [transfer proposal and receipt check](examples/02-controlled-approval-go/transfer.go) in a separate Go module using the local public SDK. Replace `crash` with `expired` above to see the kernel record `UNKNOWN` when recovery comes too late.

Use the kernel-assigned `effect_id` with Go `kernel.SuccessfulInlineResult(req, id)` / `kernel.MatchEffectOutcome`, Python `ctx.successful_inline_result(id)` / `match_effect_outcome`, or TypeScript `ctx.successfulInlineResult(id)` / `matchEffectOutcome`. Each matches the latest evidence in this decision to a complete inline result by reference and digest fields. Check the business meaning of the body. If absent, verify the original action before considering another submission. Typed capabilities (`kernel.DefineCapability` / `define_capability` / `defineCapability`) automatically bind canonical JCS params and `SafetyProjection`.

## How to read the tree

**Session → Execution → Proposal → Effect → Evidence**

| Concept | Question it answers |
| --- | --- |
| Session | Which durable history contains this input? |
| Execution | Which run accepted it, and which worker epoch owns the attempt? |
| Proposal | What next step did the Decider propose against the facts it consumed? |
| Effect | Which action did the kernel authorize and dispatch under a stable `effect_id`? |
| Evidence | Which facts support the recorded outcome? If confirmation is unavailable at the deadline, the outcome remains `UNKNOWN`. |

Three mechanisms connect these concepts. **Projection** reconstructs current state from history. **Transition** checks whether a proposed change is legal. **Transaction** commits the accepted facts and related ledger changes together. External actions happen outside that transaction, which is why the receipt matters.

## Choose an SDK

A session client submits input and observes results. A Decider serves negotiation and decision requests and returns proposals. Follow the SDK links for installation and examples. Run the checks below from the repository root.

| SDK | Session client | Decider | Local setup and check |
| --- | --- | --- | --- |
| [Go](sdk/go/README.md) | `kernel.Client`, `AgentClient` | `SimpleDecider`, `orchestrator.Workflow`, `DeciderHandler` | `go test ./sdk/go/kernel` |
| [Python 3.12+](sdk/python/README.md) | `KernelClient` | `SimpleAgent`, `Workflow`, ASGI `DeciderApp` | `cd sdk/python && uv run pytest tests` |
| [TypeScript / Node 22+](sdk/web/README.md) | `Client` | `SimpleAgent`, `Workflow`, Fetch `DeciderApp` | `make web` |

See the [Go release notes](sdk/go/README.md#publishing-the-two-modules) for module tags and the checkout's local API replacement.

Save one opaque input key before sending. After a timeout, look up that key in the same session. A hit proves acceptance only. A miss is bounded by `asOfSeq`. For a retry, reuse the original key and unchanged content. Match protocol codes and optional reasons. WebSocket errors carry only a code.

| SDK | Generate key | Submit with key | Query | Match rejection |
| --- | --- | --- | --- | --- |
| Go | `kernel.NewInputID()` | `SubmitTextWithID` | `InputStatus` | `kernel.IsStatus` |
| Python | `new_input_id()` | `submit_text(..., input_id=key)` | `input_status` | `is_status` |
| TypeScript | `newInputId()` | `submitText(..., { inputId })` | `getInputStatus` | `isStatus` |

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
- **Single binary, separable roles**: run all roles together locally or split `gateway`, `worker`, and `janitor` across processes using the same binary and YAML v1 config. Effect reconciliation runs inside `worker`.

## Run the local gateway

Build the single binary and start the zero-config local runtime (in-memory storage, loopback `auth=none`, filesystem blobs, and a built-in `assistant` v1 echo Decider when no `targets/` directory is present):

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi --help

# Terminal 1: start the local runtime (zero-config defaults to the local Profile)
./bin/yanshi serve

# Terminal 2: with a Decider running on port 9090, verify it against the kernel conformance suite
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

CLI subcommands cover operational essentials only: `init`, `serve`, `doctor`, `migrate`, `outbox`, `healthcheck`, `version`, `keygen`, `token`, `conformance`, `inspect`, and `explain`. Online inspection and explanation require a service token and check every page of the redacted audit view through a fixed sequence number. `yanshi explain` summarizes barrier lags, blocked outputs, `UNKNOWN`/reconciled effects, and mandatory constraint/digest coverage with strict zero-PII redaction (`-proposal` filters by raw or hashed ID). Offline files have unverified coverage.

For single-node durable restarts without PostgreSQL, run `yanshi serve -storage file -data-dir ./yanshi-data` backed by the stdlib-only `spi/memstore` Snapshot + CRC32C WAL engine.

Self-hosted and custom cloud deployments use the layered **YAML v1** schema (`yanshi serve -config yanshi.yaml [-profile selfhost|<custom>] [-roles ...]`). Run `yanshi migrate -config yanshi.yaml` ahead of rollout, configure `sources` (`targets`, `businesslines`, `adapter_catalog` via local files or custom `spi/config` providers) and `strategies` (`storage`, `eventbus`, `livebus`, `blob`, `auth`, `kms`, `secrets`, `policy`, `ratelimit`, `admission`, `adapters`, `observability`). Business-line retention policies support automatic sealed cold archive compaction (`archive_after_idle`, `archive_after_close`, `archive_hot_tail`) enforced by `janitor` with `yanshi_archive_compaction*` metrics and fail-closed startup/hot-reload/doctor validation. External `spi/storage` backends never silently fall back to in-memory stores: omitting optional stores returns HTTP `501 Not Implemented`. Dynamic `spi/config` sources atomically hot-reload `targets` and `businesslines` (including `janitor` retention rules) without dropping in-flight sessions. Run `yanshi outbox rotate-epoch -config yanshi.yaml -yes` after PITR recovery before reopening traffic. See the [operations and verification guide](docs/operations.md) (Chinese).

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
| `proto/` | Wire protocol definitions (source of truth for `yanshi.v1` execution, events, control-plane HTTP API and `control_routes.proto` route table, sealed archives, and adapters) |
| `api/` | Generated Go contract types (`api/yanshi/v1`), OpenAPI 3.1 spec (`api/openapi/yanshi.v1.yaml`), and RFC 8785 JCS canonicalization helpers |
| `spi/` | Neutral public strategy and dynamic config-source contracts (stdlib + `api/` only; unified `spi/storage` without built-in backdoors and canonical `spi/memstore` in-memory/WAL engine) |
| `server/` | Embeddable `Registry`, built-in `local` & `selfhost` profiles (`postgres`, `pg-listen`, `pg-live`, `s3`, optional `otlp-http`), YAML v1 loader, Fail-Closed preflight, and CLI runner |
| `sdk/go/` | Go SDK for v1 Deciders (`DeciderHandler`, `ProposalBuilder`, optional `orchestrator.Workflow`), `Client`, `AgentClient`, `SimpleDecider`, guarded adapters (`adapter.NewProtectedHandler`), device nodes (`sdk/go/node`), and outbox consumers |
| `sdk/python/` | Python SDK for async v1 Deciders (`DeciderApp`, `SimpleAgent`, `ProposalBuilder`), control-plane clients, zero-dependency device nodes (`NodeClient`), guarded adapters, and outbox consumers |
| `sdk/web/` | TypeScript SDK for browsers/Node.js v1 clients, Fetch-standard v1 Deciders (`DeciderApp`, `SimpleAgent`, `ProposalBuilder`), device nodes (`NodeAgent`), guarded adapters, and outbox consumers |
| `examples/` | CI-guarded runnable examples: minimal Python agent, Go controlled approval workflow, TypeScript device node, and preflight checks for the `selfhost` Docker Compose example |
| `deploy/` | Distroless multi-stage `Dockerfile` and CI-verified Prometheus alert rules & Grafana dashboard (`deploy/observability/`) |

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
make specs                        # Run TLC model checking on all TLA+ formal specs
make trace-validate               # Replay real Go/PG kernel traces against all 5 TLA+ specs in TLC
make test                         # Race tests and deterministic simulation suite
```

## Documentation & Source of Truth

Yanshi keeps documentation intentionally minimal so it never restricts evolution or drifts from implementation:

- [Project Vision & Direction](docs/vision.md) — long-term goals, boundaries, and decision principles.
- [Domain Glossary](docs/glossary.md) — canonical L0 terminology and boundaries (Chinese).
- [Formal Verification Specs](docs/specs/README.md) — TLA+ models verified by TLC in CI.
- [Operations & Verification Guide](docs/operations.md) — PostgreSQL baseline, outbox PITR recovery, and regression gates (Chinese).
- [Changelog](CHANGELOG.md), [Contributing](CONTRIBUTING.md) & [Security Policy](SECURITY.md) — release notes, collaboration, and vulnerability reporting.
- **Code, protocol definitions, and tests** are the authoritative source of truth for current behavior and APIs.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
