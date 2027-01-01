# Example 04 · Self-hosted Compose wiring

This example uses the production `selfhost` profile. It requires an existing Decider, signing keys and tenant configuration. The single-host demo uses plaintext PostgreSQL and plaintext upstreams inside the Compose network. Protect those links before deploying across hosts. Replace the demo credentials and pin image versions for deployments.

## Prepare the workspace

Work inside this directory. Set `YANSHI_PG_PASSWORD`, `YANSHI_SESSION_KEY_SECRET` (32+ bytes, identical across gateway replicas), `YANSHI_S3_ACCESS_KEY_ID` and `YANSHI_S3_SECRET_ACCESS_KEY` in your deployment environment. The two Yanshi processes use the same PostgreSQL password via `PGPASSWORD`, and `SSL_CERT_DIR` appends `/etc/yanshi/certs` to `/etc/ssl/certs` so public root CAs remain trusted alongside the local Compose certificate.

- Mount your JWT business-line definitions under `businesslines/`, targets pointing to the reachable Decider under `targets/`, and domain signing keys under `keys/{step,approval,execution}/`. Use `yanshi init -profile selfhost -dir /path/to/new/workspace` to inspect the template. Supply your own keys.
- Provide a TLS certificate for both Compose aliases `minio-tls` and `jaeger-tls`. For local testing with OpenSSL 3, create a short-lived self-signed certificate in a new directory.

```sh
mkdir -m 700 tls
openssl req -x509 -newkey rsa:3072 -nodes -days 7 -subj /CN=minio-tls \
  -addext 'subjectAltName=DNS:minio-tls,DNS:jaeger-tls' \
  -keyout tls/tls.key -out tls/tls.crt
export COMPOSE_FILE=docker-compose.selfhost.yaml
docker compose up -d --wait postgres minio jaeger telemetry-storage-tls
```

Create the private bucket `yanshi-artifacts` through the MinIO console at `http://127.0.0.1:9001`. The TLS proxy preserves the signed S3 Host header and forwards OTLP traces to Jaeger. Run migrations before starting the gateway and worker.

```sh
docker compose run --rm --build yanshi-gateway migrate -config /etc/yanshi/yanshi.selfhost.yaml
docker compose up -d --build yanshi-gateway yanshi-worker
```

The worker also runs reconciliation and, in this example, the Janitor role. Jaeger's UI is available at `http://127.0.0.1:16686`.

## Verify configuration

Run `docker compose config --quiet` with the above `COMPOSE_FILE` and `go test -race -v .` in this directory. These checks cover Compose syntax, endpoint wiring and production preflight. They do not start the deployment or validate your keys.
