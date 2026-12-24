# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `main` (active development) | Yes |

## Reporting a Vulnerability

**Please do not report exploitable security vulnerabilities through public GitHub issues.**

Report security issues privately using **GitHub Private Vulnerability Reporting** on this repository (Security tab -> *Report a vulnerability*).

Include as much of the following as possible:
- A clear description of the vulnerability and its potential impact.
- Exact steps to reproduce (or a reproducible test/simulation seed if applicable).
- The affected component, commit SHA, and deployment configuration.

We aim to acknowledge reports within 72 hours and provide an initial triage assessment within 7 days.

## Security Boundary Scope

Yanshi aims to provide non-bypassable execution and safety boundaries between untrusted inputs or decision logic and real-world side effects (see [docs/vision.md](docs/vision.md)):

- **Authorization & intent integrity**: High-risk actions must not bypass explicit authorization, parameter/intent binding, or replay protection.
- **Provenance & data-flow isolation**: Untrusted external content must not escalate privileges or trigger unauthorized data exfiltration.
- **Execution & credential isolation**: Untrusted code execution environments must remain isolated from control-plane keys and sensitive credentials.
- **Privacy lifecycle & zero-PII observability**: Deletion, revocation, and consent boundaries must be enforced; operational logs, metrics, and traces must not leak sensitive user payloads.

Out-of-scope issues include vulnerabilities strictly inside third-party model providers or external services, custom adapters that bypass caller authentication or verification, and local development or fault-injection configurations intentionally exposed without authentication to untrusted networks.
