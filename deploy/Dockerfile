# yanshi 纯 L0 内核镜像：docker build -f deploy/Dockerfile -t yanshi:<版本> .
FROM golang:1.27.5 AS build
ARG VERSION=dev
ARG COMMIT=unknown
WORKDIR /src
COPY go.work go.work.sum go.mod go.sum ./
COPY api/go.mod api/go.sum ./api/
COPY sdk/go/go.mod sdk/go/go.sum ./sdk/go/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags="-s -w -X github.com/ruipengliu/yanshi/server.BuildVersion=${VERSION} -X github.com/ruipengliu/yanshi/server.BuildCommit=${COMMIT}" \
    -o /out/yanshi ./cmd/yanshi

FROM gcr.io/distroless/static-debian12:nonroot AS runtime
LABEL org.opencontainers.image.title="yanshi" \
      org.opencontainers.image.description="Lean, neutral, fail-closed L0 distributed Agent Harness" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/yanshi /yanshi
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/yanshi"]
