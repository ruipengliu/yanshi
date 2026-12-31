# Example 02: Controlled High-Risk Approval Workflow (Go)

Demonstrates building a Go Decider with `sdk/go/orchestrator` and `api/jcs` that:

1. Canonicalizes high-risk transfer parameters with RFC 8785 JCS and binds `params_sha256`;
2. Suspends with `COMMIT_BARRIER_ALL` for human approval and kernel-enforced execution;
3. Resumes with the settled effect receipt and emits the final output.

## Verify (CI-guarded)

```bash
go test -race -v ./examples/02-controlled-approval-go/...
```
