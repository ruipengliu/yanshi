# Changelog

All notable changes to Yanshi are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### v0.3 Kernel Slimming & Purity Convergence
- Added surface-area budget ratchet (`scripts/archlint/budget.json`) and pure-core/pure-memstore/optional-capability import guards in `scripts/archlint`.
- Extracted the zero-I/O, zero-`context` pure functional core (`internal/kernel/core`, 4,672 LOC), removed redundant `transition` and `capname` packages, and inverted `session`/`policy` to depend strictly downward on `core`.
- Eliminated all 9 duplicated internal `mem*` store implementations (~3,200 LOC removed), unifying all unit and contract tests onto `spi/memstore` (fixing 6 real semantic drift bugs) and splitting single-directory WAL persistence into `spi/memstore/filestore`.
- Split oversized `internal/kernel/service` files (`effect_dispatch.go`, `session_lifecycle.go`, `proposals.go`) into single-responsibility modules, added `server.CapabilityModule` to `server.Registry`, and verified the zero-optional-module minimal kernel profile (`minimal_profile_test.go`).
- Added SSOT golden contracts `testdata/effects/outcomes.json`, `testdata/errors/codes.json`, and `testdata/workflow/transitions.json` verified across Go, Python, and TypeScript SDKs, trimmed root READMEs to <= 6 KB, and added [docs/architecture.md](docs/architecture.md).

### Security & Reliability
- Enforced Fail-Closed production preflight checks across PostgreSQL storage (`postgres`), live bus (`pg-live`), event bus (`pg-listen`), file-source polling, and remote KMS JWKS (`HTTP 503` instead of empty key sets).
- Wired backend `IsUnavailable` classification into HTTP/WS error handling and SSE graceful drain (`DisconnectAll`) on shutdown, while keeping `/readyz` and all operational errors strictly zero-PII.
- Hardened binary and ProtoJSON contract decoding across Go (`api/yanshi/v1`), Python (`_proto_wire.py`), and TypeScript (`DeciderApp`, `NodeAgent`), including duplicate binary map-key rejection, proto3 optional field presence preservation, JWKS `keyset_sha256` verification, and atomic monotonic `(dispatch_epoch, delivery_no)` `MemoryNodeLedger` fencing.
- Expanded cross-language golden contract tests with `testdata/adapter/vectors.json` verified identically across Go, Python, and TypeScript, and aligned `EffectLifecycle.tla` and `SealedArchive.tla` specs verified via TLC.

### Architecture & Extensibility
- Converged `spi/storage` onto declarative single-session transactions (`SessionView`, `SessionCommit`, `SessionTx`) with backend-neutral `outbox.Position`, unified `wiring.FromCoreStores` across `memory`/`postgres`/external backends, and extracted the zero-I/O pure functional core `internal/kernel/core` (projection, barrier, effect lifecycle, taint lattice, and intent disclosure helpers).
- Unified the HTTP v1 control plane onto canonical ProtoJSON with proto3 `optional` fail-closed presence on `InputStatusResponse` and `DeletionRequestResponse`, removed legacy deprecated proto fields (`waiting`, `writes_backgrounded`) and Go's deprecated client alias, and centralized the 39 control-plane HTTP routes in `api/yanshi/v1.ControlRoutes` driving both `httpapi.ClassifyClientRoute` and `openapigen`.
- Added exhaustive algebraic outcome dispatch and typed capability `SafetyProjection` auto-derivation across Go (`kernel.MatchEffectOutcome`, `kernel.DefineCapability`), TypeScript (`matchEffectOutcome`, `defineCapability`), and Python (`match_effect_outcome`, `define_capability`).
- Eliminated kernel layering inversions (`authority` no longer imports `runtime`; `runtime` no longer imports `internal/platform/pg`) and enforced both via `scripts/archlint`.
- Extracted shared `policy.AuthorityLease` deduplicating streaming authority lease logic across `feed` and `runtime`, and unified pure `InputIndex` / `InteractionIndex` event-projection helpers in `spi/storage`.
- Eliminated `BlobStore` double-wrapping adapters by unifying `artifact.BlobStore` directly onto `spi/blob.Store`, wired `LifecycleManager.StartAll` in `server.App.ServeConfig`, and enabled dynamic `janitor` retention hot-reload on `businesslines` updates.
- Expanded `spi/storagetest` to verify `InputIndexStore`, `InteractionIndexStore`, `JanitorQueue`, and `ArchiveStore`.
- Converged the microkernel package graph (merged `schedule` into `transition`, folded `inputindex`/`interaction` into `eventlog`, extracted pure zero-I/O transition helpers, returned explicit `*session.State` snapshots, and consolidated `internal/kernel/service` into 14 domain files).
- Narrowed `spi/storage` with mandatory atomic tombstone serialization, introduced the canonical stdlib-only `spi/memstore` engine supporting both pure in-memory and durable Snapshot + CRC32C WAL (`-storage file -data-dir`), and aligned PG/memstore queue lease expiry & `ReturnedClass` parity.
- Enabled PostgreSQL pool sharing between `postgres` and `pg-live`, and added policy-driven automatic sealed cold archive compaction in `janitor` (`archive_after_idle`, `archive_after_close`, `archive_hot_tail`) with Prometheus metrics and fail-closed startup/hot-reload/doctor validation.
- Moved all 39 control-plane HTTP routes into `proto/yanshi/v1/control_routes.proto` (`FileOptions` extension) as the single source of truth, and deduplicated/aligned Go, Python, and TypeScript SDKs (`parseJsonRejectingDuplicateKeys`, shared `_http.py`/`_bytes.ts`, lazy `DecideContext` JSON views, and `exactSnapshotSpill` symmetry).
- Completed 5/5 TLA+ trace validation (`EventLogTombstoneTrace`, `OutboxWatermarkTrace`) with negative tampered-trace checks, added `SealedArchive` + L2 HTTP/SSE/WS gateway fault simulations in `internal/testkit/sim`, and added the zero-PII `yanshi explain` diagnostic CLI backed by closed-allowlist `feed.AuditCode`.

### SDKs, CLI & Tooling
- **TypeScript (`@yanshi/client` 0.2.0)**: real incremental NDJSON `ReadableStream` flushing in `DeciderApp`, subpath exports + `"sideEffects": false`, runtime-neutral `tsconfig.build.json`, and `sessionClosed` cleanup in `PendingTracker`.
- **Python (`yanshi-sdk` 0.2.0)**: true zero-dependency core package (`starlette`/`uvicorn` moved to optional `[decider]` extra), faster chunked WebSocket masking + IPv6/RFC 6455 control frame checks, and aligned `__version__`.
- **Go (`sdk/go`)**: context-aware `JWKSVerifier.Verify*Context`, flat `SnapshotError` decoding re-exported in `sdk/go/kernel`, and `Schedule.NextDue`.
- **CLI & Ops**: added `yanshi version` (`-json`) and `yanshi healthcheck`, `App.SetBinaryName` for custom distros, top-level `signal.NotifyContext`, workspace-wide `golangci-lint` across root/`api`/`sdk/go`, and release/Dependabot automation.
