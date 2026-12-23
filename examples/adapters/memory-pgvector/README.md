# Standalone Memory Adapter (`memory-pgvector`)

Demonstrates how to keep domain memory schemas, vector indexes (`migrations/0001_memory_vector.sql`), and privacy cascades **outside** the pure-L0 kernel:

- Guards privileged memory writes with `sdk/go/adapter.ProofGuard`.
- Applies `end_user_deleted` and `consent_revoked` envelopes from Outbox v2 (`sdk/go/outbox`).

```bash
go test -race -v ./adapters/memory-pgvector
```
