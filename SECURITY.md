# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `v2` / `main` | Yes |
| `v1` (retired) | No |

## Reporting a Vulnerability

**Please do not report exploitable security vulnerabilities through public GitHub issues.**

Report security issues privately using **GitHub Private Vulnerability Reporting** on this repository (Security tab -> *Report a vulnerability*).

Include as much of the following as possible:
- A clear description of the vulnerability and its potential impact.
- Exact steps to reproduce (or a deterministic simulation seed if reproducible via `internal/testkit/sim`).
- The affected component, commit SHA, and deployment configuration.

We aim to acknowledge reports within 72 hours and provide an initial triage assessment within 7 days.

## L0 Security Boundary Scope

Yanshi's core security guarantees are designed to defend against compromised or untrusted L1 decision processes, prompt injection, and replay attacks:

- **Ed25519 capability & step tokens**: Short-lived `step_token` and parameter-bound `approval_proof` JWTs issued by L0 and exposed with RFC 8037 JWKS (`/.well-known/yanshi-jwks.json`). `sdk/go/adapter.ProofGuard` is provided as a standalone verification library for external adapters; the L0 kernel does not currently auto-dispatch to `/v2/adapter/*`, and adapter operators must enforce caller authentication and supply full binding fields when verifying proofs.
- **Fail-closed `SafetyProjection`**: Outbound outputs, interactions, and capability intents must carry a bound projection and RFC 8785 (JCS) digest; unknown mandatory constraints or invalid bindings fail closed.
- **Taint-gated capability policy**: Untrusted provenance labels propagate conservatively and only tighten permissions monotonically.
- **Sandbox trust boundary**: No trusted credentials or control-plane keys enter untrusted sandboxes (production baseline uses Kubernetes with gVisor/RuntimeClass).
- **Physical erasure & zero-PII observability**: Session deletion physically removes data under tombstone supremacy; logs, metrics, and W3C OTel traces carry only IDs, enums, counts, and durations.

Out-of-scope issues include vulnerabilities strictly inside third-party model providers, external capability adapters deployed without caller authentication or bypassing `ProofGuard`, or deployments running with `-auth none` / `-faults` exposed to untrusted networks.
