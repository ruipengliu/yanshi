module github.com/ruipengliu/yanshi/sdk/nodesdk

go 1.25.0

require (
	github.com/coder/websocket v1.8.12
	github.com/modelcontextprotocol/go-sdk v1.8.0
	github.com/ruipengliu/yanshi/api v0.0.0
	github.com/ruipengliu/yanshi/sdk/go v0.0.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/google/jsonschema-go v0.4.3 // indirect
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.4 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	golang.org/x/oauth2 v0.35.0 // indirect
	golang.org/x/sync v0.20.0 // indirect
	golang.org/x/sys v0.41.0 // indirect
	golang.org/x/time v0.15.0 // indirect
)

replace github.com/ruipengliu/yanshi/api => ../../api

replace github.com/ruipengliu/yanshi/sdk/go => ../go
