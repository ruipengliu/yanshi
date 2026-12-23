module github.com/ruipengliu/yanshi/sdk/mobile

go 1.26.0

require (
	github.com/coder/websocket v1.8.12
	github.com/ruipengliu/yanshi/api v0.0.0
	github.com/ruipengliu/yanshi/sdk/go v0.0.0
	github.com/ruipengliu/yanshi/sdk/nodesdk v0.0.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/google/jsonschema-go v0.4.3 // indirect
	github.com/modelcontextprotocol/go-sdk v1.8.0 // indirect
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.4 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	golang.org/x/mobile v0.0.0-20261210021432-8278c22f72ca // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/oauth2 v0.35.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/time v0.15.0 // indirect
	golang.org/x/tools v0.54.0 // indirect
)

replace (
	github.com/ruipengliu/yanshi/api => ../../api
	github.com/ruipengliu/yanshi/sdk/go => ../go
	github.com/ruipengliu/yanshi/sdk/nodesdk => ../nodesdk
)

tool (
	golang.org/x/mobile/cmd/gobind
	golang.org/x/mobile/cmd/gomobile
)
