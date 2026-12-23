# Yanshi

**A pure-L0 open-source distributed agent harness** — combining deterministic fault simulation, formal protocol verification (Quint/Apalache), durable execution with 3-state side-effect reconciliation, device/sandbox node mesh, and full-duplex realtime media streaming underneath *any* Go, Python, or TypeScript agent loop.

[简体中文](./README.zh-CN.md) · [Architecture](docs/architecture.md) · [ADR-0080](docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md) · [Formal Verification](docs/formal-verification/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## Why Yanshi?

Most agent frameworks conflate **orchestration & prompts** with **durable infrastructure**. When a worker crashes mid-payment, a network reply drops, or an indirect prompt injection reaches a tool call, framework retries either double-execute side effects or silently drop progress.

Yanshi draws a hard **L0 / L1 boundary**:

- **Your code owns the loop, prompts, tools, memory schema, and UI** — in Python, TypeScript, or Go.
- **Yanshi owns the guarantees that cannot be bypassed**: atomic event-sourced commits, execution epochs, 3-state side-effect reconciliation (`Pending` / `Succeeded` / `FailedConfirmed` / `Outcome Unknown`), Ed25519 parameter-bound approval proofs, taint-gated capability policies, sandbox isolation, physical erasure, and zero-PII W3C tracing.

## Architecture (5-Layer Unidirectional DAG)

```mermaid
flowchart TD
    subgraph External["External Agent & Client Ecosystem (Zero internal/* deps)"]
        PY["Python SDK (sdk/python)<br/>Async @tool, NDJSON streaming, ModelGateway"]
        TS["TypeScript SDK (sdk/web)<br/>@yanshi/client streaming, approvals, voice"]
        GO["Go SDK (sdk/go)<br/>kernel, orchestrator, ProofGuard, outbox"]
        NODE["Edge Nodes (sdk/nodesdk, sdk/mobile)<br/>Idempotent call ledger & device mesh"]
    end

    subgraph Core["Unified Pure-L0 Binary (cmd/yanshi)"]
        EXT["L3: internal/extensions<br/>console (-console L0 Inspector) | mcp | a2a | cli"]
        GW["L2: internal/gateway<br/>httpapi (/v2/*) | wsgateway (/v2/connect) | modelapi | call | speech"]
        KRN["L1: internal/kernel<br/>session | effect | runtime | service | decider | target | grant<br/>auth | policy | consent | lifecycle | janitor | outbox | sandbox"]
        PLAT["L0: internal/platform<br/>clock | ids | shard | pg | metrics | tracing (OTel) | model | realtime"]
    end

    PY & TS & GO & NODE <-->|"proto/yanshi/v2 + /v2/* HTTP/SSE/WS/NDJSON"| GW
    EXT --> GW --> KRN --> PLAT
```

Unidirectional imports across `internal/` are enforced on every build by `scripts/archlint`.

## Core L0 Guarantees

| Guarantee | How Yanshi Enforces It |
|---|---|
| **Single source of truth** | Append-only `Event` log (`internal/kernel/eventlog`) with optimistic concurrency & pure `session.Reduce` projections |
| **3-state side-effect ledger** | Writes `dispatch_started` before sending; reconciles via idempotent retry or query; exposes explicit `Outcome Unknown` when receipts drop |
| **Fail-closed authorization** | L0 issues Ed25519 `step_token` and parameter-bound `approval_proof` JWTs + RFC 8785 (JCS) digests, with a standalone RFC 8037 JWKS verifier library (`sdk/go/adapter.ProofGuard`) for external capability adapters |
| **Prompt-injection defense** | Trusted provenance separation, conservative `data_labels` taint propagation, and mandatory `SafetyProjection` on outbound payloads |
| **Physical erasure & zero PII** | Tombstone-supreme session deletion (`internal/kernel/lifecycle`); logs, metrics, and W3C `traceparent` spans carry only IDs, enums, counts, and durations |
| **Deterministic verification** | Seed-reproducible fault simulator (`internal/testkit/sim`) across memory, single PG, and sharded PG + 5 Quint/Apalache specs (`docs/formal-verification/`) |

## 60-Second Quickstart

### Prerequisites

- Go 1.27+ (or use `go install github.com/ruipengliu/yanshi/cmd/yanshi@latest`)
- Optional: Docker Compose (PostgreSQL 16 + S3-compatible object storage), Node.js 22 + pnpm, Python 3.12 + uv

### 1. Run the Pure-L0 Server with Chaos Console

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi serve -console -faults -auth none
```

The server listens on `127.0.0.1:8080` exposing the unified `/v2/*` API and `/v2/connect` WebSocket channel, plus the domain-neutral L0 Execution / Effect / Chaos Inspector (`-console`).

### 2. Run the Flagship ProofGuard & Zero Double-Execution Demo

```bash
go test -v ./examples/showcase-chaos/...
```

Or start the standalone streaming v2 Decider and verify it with `yanshi conformance`:

```bash
go run ./examples/showcase-chaos -addr 127.0.0.1:9090
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

### 3. Try Python & TypeScript Examples

- **Python streaming Decider**: `PYTHONPATH=../../sdk/python/src uvicorn agent:app --host 127.0.0.1 --port 9090` inside `examples/python-streaming-agent/`
- **TypeScript client**: `examples/ts-web-assistant/` using `@yanshi/client` (`sdk/web`)
- **20-step durable Go workflow**: `examples/go-claims-workflow/`
- **Vector memory adapter + Outbox erasure cascade**: `examples/adapters/memory-pgvector/` (in-memory reference implementation)

## Repository Layout

```text
yanshi/
├── proto/yanshi/v2/       # Single canonical Buf contract (event, execution, call, adapter, node, outbox, snapshot)
├── api/                   # Standalone Go module: generated v2 protos + RFC 8785 JCS (protobuf-only dep)
├── sdk/
│   ├── go/                # Standalone Go module: kernel, orchestrator, adapter (standalone ProofGuard SDK), outbox
│   ├── nodesdk/           # Standalone Go module: edge node runtime & idempotent call ledger
│   ├── mobile/            # Standalone Go module: gomobile iOS/Android bindings
│   ├── python/            # Async Python SDK (yanshi) + reference loop adapters (yanshi_loop)
│   └── web/               # TypeScript client SDK (@yanshi/client)
├── cmd/yanshi/            # Unified CLI: serve, migrate, keygen, token, node, chat, conformance, bench
├── internal/
│   ├── platform/          # L0: clock, ids, shard, pg, metrics, tracing (W3C OTel), model, realtime
│   ├── kernel/            # L1: session, effect, runtime, service, decider, target, grant, sandbox, outbox, ...
│   ├── gateway/           # L2: httpapi (/v2/*), channel, wsgateway (/v2/connect), modelapi, call, speech
│   ├── extensions/        # L3: console (-console), mcp, a2a, cli
│   └── testkit/           # L4: sim, conformance, e2e, deploytest
├── examples/              # 5 runnable examples (zero internal/* imports)
├── deploy/                # Distroless Dockerfile, K8s manifests, Prometheus rules & dashboard
├── scripts/               # archlint, docrefs, checkaffected, observability & benchmark scripts
└── docs/                  # Charter, architecture, ADRs (through ADR-0080), guides, operations, formal specs
```

## Model Providers & Observability

- **Built-in providers** (`internal/platform/model`): `openai` (`OPENAI_API_KEY`), `anthropic` (`ANTHROPIC_API_KEY`), `gemini` (`GEMINI_API_KEY`), `ollama` (`OLLAMA_HOST`, local zero-key), `ark` (`ARK_API_KEY`, OpenAI-compatible / Volcengine Ark), plus `local` and `echo`.
- **Zero-PII OpenTelemetry** (`internal/platform/tracing`): Propagates W3C `traceparent` across gateway → worker → remote decider → model provider / MCP / A2A, with optional OTLP/HTTP export via `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT` / `YANSHI_OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS`, and `OTEL_SERVICE_NAME`.

## Verification & Quality Gates

```bash
make lint                  # docrefs, gofmt, go vet (root + sub-modules), archlint, buf lint & breaking, web lint
make check-modules         # GOWORK=off -race tests + dependency-isolation check on api, sdk/*, examples
make check-observability   # Prometheus config, alert rules, and Grafana query verification
make web                   # TypeScript SDK tests + bundle check
make test-race             # Full -race suite against PostgreSQL 16, S3, and Docker sandbox
make sim-quick             # Deterministic fault simulation (memory + single/sharded PG parity)
make verify                # Quint + Apalache formal verification suites
```

## Documentation

- [Project Charter](docs/charter.md) & [Architecture Overview](docs/architecture.md)
- [ADR Index](docs/adr/README.md) (see [ADR-0080](docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md))
- Guides: [API](docs/guides/api.md) · [SDK](docs/guides/sdk.md) · [Configuration](docs/guides/configuration.md) · [Console](docs/guides/console.md) · [Conformance & Replay](docs/guides/evaluation.md) · [A2A](docs/guides/a2a.md) · [Speech](docs/guides/speech.md)
- Operations: [Deployment](docs/operations/deployment.md) · [Benchmarks](docs/operations/benchmarks.md)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
