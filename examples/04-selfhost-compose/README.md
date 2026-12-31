# Example 04: Pure Open-Source Self-Hosted Production Stack

Deploys a multi-instance Yanshi cluster using only open-source built-in providers (`profile: selfhost`):

- **Storage**: PostgreSQL 16 (`postgres`)
- **Cross-instance Live Streaming**: PostgreSQL `LISTEN/NOTIFY` (`pg-live`)
- **Artifact & Cold Archive Blobs**: S3-compatible object storage via pure-stdlib SigV4 (`s3`)
- **Distributed Tracing**: Zero-PII OTLP/HTTP JSON exporter (`otlp-http`)

## Quick Start

```bash
# 1. Generate a fresh selfhost config (or customize yanshi.selfhost.yaml)
yanshi init -profile selfhost

# 2. Bring up PostgreSQL, MinIO, Jaeger, Gateway, and Worker/Janitor
docker compose -f examples/04-selfhost-compose/docker-compose.selfhost.yaml up -d
```

## Verify Config Preflight (CI-guarded)

```bash
go test -race -v ./examples/04-selfhost-compose/...
```
