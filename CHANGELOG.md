# Changelog

All notable changes to Yanshi are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Security & Reliability
- Enforced Fail-Closed production preflight checks across PostgreSQL storage (`postgres`), live bus (`pg-live`), event bus (`pg-listen`), file-source polling, and remote KMS JWKS (`HTTP 503` instead of empty key sets).
- Wired backend `IsUnavailable` classification into HTTP/WS error handling and SSE graceful drain (`DisconnectAll`) on shutdown, while keeping `/readyz` and all operational errors strictly zero-PII.
- Hardened binary and ProtoJSON contract decoding across Go (`api/yanshi/v1`), Python (`_proto_wire.py`), and TypeScript (`DeciderApp`, `NodeAgent`), including duplicate binary map-key rejection, proto3 optional field presence preservation, JWKS `keyset_sha256` verification, and atomic monotonic `(dispatch_epoch, delivery_no)` `MemoryNodeLedger` fencing.
- Expanded cross-language golden contract tests with `testdata/adapter/vectors.json` verified identically across Go, Python, and TypeScript, and aligned `EffectLifecycle.tla` and `SealedArchive.tla` specs verified via TLC.

### Architecture & Extensibility
- Eliminated kernel layering inversions (`authority` no longer imports `runtime`; `runtime` no longer imports `internal/platform/pg`) and enforced both via `scripts/archlint`.
- Extracted shared `policy.AuthorityLease` deduplicating streaming authority lease logic across `feed` and `runtime`, and unified pure `InputIndex` / `InteractionIndex` event-projection helpers in `spi/storage`.
- Eliminated `BlobStore` double-wrapping adapters by unifying `artifact.BlobStore` directly onto `spi/blob.Store`, wired `LifecycleManager.StartAll` in `server.App.ServeConfig`, and enabled dynamic `janitor` retention hot-reload on `businesslines` updates.
- Expanded `spi/storagetest` to verify `InputIndexStore`, `InteractionIndexStore`, `JanitorQueue`, and `ArchiveStore`.

### SDKs, CLI & Tooling
- **TypeScript (`@yanshi/client` 0.2.0)**: real incremental NDJSON `ReadableStream` flushing in `DeciderApp`, subpath exports + `"sideEffects": false`, runtime-neutral `tsconfig.build.json`, and `sessionClosed` cleanup in `PendingTracker`.
- **Python (`yanshi-sdk` 0.2.0)**: true zero-dependency core package (`starlette`/`uvicorn` moved to optional `[decider]` extra), faster chunked WebSocket masking + IPv6/RFC 6455 control frame checks, and aligned `__version__`.
- **Go (`sdk/go`)**: context-aware `JWKSVerifier.Verify*Context`, flat `SnapshotError` decoding re-exported in `sdk/go/kernel`, and `Schedule.NextDue`.
- **CLI & Ops**: added `yanshi version` (`-json`) and `yanshi healthcheck`, `App.SetBinaryName` for custom distros, top-level `signal.NotifyContext`, workspace-wide `golangci-lint` across root/`api`/`sdk/go`, and release/Dependabot automation.
