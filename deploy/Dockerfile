# yanshi 纯 L0 内核镜像：docker build -f deploy/Dockerfile -t yanshi:<版本> .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.work go.mod go.sum ./
COPY api/go.mod api/go.sum ./api/
COPY sdk/go/go.mod sdk/go/go.sum ./sdk/go/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/yanshi ./cmd/yanshi

FROM gcr.io/distroless/static-debian12:nonroot AS runtime
COPY --from=build /out/yanshi /yanshi
USER nonroot:nonroot
ENTRYPOINT ["/yanshi"]
