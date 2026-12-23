# Showcase: Fail-Closed Approvals & Zero Double-Execution

Run this standalone example using only public `github.com/ruipengliu/yanshi/api` and `sdk/go` modules (zero `internal/*` imports):

```bash
go test -race -v ./showcase-chaos
```

It demonstrates:
1. External streaming `yanshi.v2` Decider (`sdk/go/kernel.DeciderHandler`).
2. High-risk payment dispatch protected by `sdk/go/adapter.ProofGuard` with Ed25519 JWKS verification.
3. Fail-closed rejection when an approval proof is missing or tampered.
4. Simulated transport drop (`Outcome Unknown`) followed by keyed retry reconciliation with **zero double-execution**.
