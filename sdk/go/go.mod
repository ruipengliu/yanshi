module github.com/ruipengliu/yanshi/sdk/go

go 1.26.0

require (
	github.com/coder/websocket v1.8.17
	github.com/ruipengliu/yanshi/api v0.0.0
	golang.org/x/sys v0.51.0
	google.golang.org/protobuf v1.36.12
)

replace github.com/ruipengliu/yanshi/api => ../../api
