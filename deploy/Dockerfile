# yanshi 镜像：提供纯 L0 独立内核镜像（target=kernel）与单进程开发/演示镜像（target=dev，默认）。
# 构建纯 L0 内核镜像：docker build -f deploy/Dockerfile --target kernel -t yanshi-kernel:<版本> .
# 构建一体化开发镜像：docker build -f deploy/Dockerfile --target dev -t yanshi:<版本> .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.work go.mod go.sum ./
COPY api/go.mod api/go.sum ./api/
COPY sdk/go/go.mod sdk/go/go.sum ./sdk/go/
COPY sdk/nodesdk/go.mod sdk/nodesdk/go.sum ./sdk/nodesdk/
COPY sdk/mobile/go.mod sdk/mobile/go.sum ./sdk/mobile/
COPY examples/go.mod examples/go.sum ./examples/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/yanshi-kernel ./cmd/yanshi-kernel
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/yanshi ./cmd/yanshi

FROM gcr.io/distroless/static-debian12:nonroot AS kernel
COPY --from=build /out/yanshi-kernel /yanshi-kernel
USER nonroot:nonroot
ENTRYPOINT ["/yanshi-kernel"]

FROM gcr.io/distroless/static-debian12:nonroot AS dev
COPY --from=build /out/yanshi /yanshi
USER nonroot:nonroot
ENTRYPOINT ["/yanshi"]
