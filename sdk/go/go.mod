module github.com/ruipengliu/yanshi/sdk/go

go 1.24.0

require (
	github.com/coder/websocket v1.8.12
	github.com/ruipengliu/yanshi/api v0.0.0
	golang.org/x/sys v0.41.0
	google.golang.org/protobuf v1.36.12
)

replace github.com/ruipengliu/yanshi/api => ../../api
