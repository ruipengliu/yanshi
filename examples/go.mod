module github.com/ruipengliu/yanshi/examples

go 1.24

require (
	github.com/ruipengliu/yanshi/api v0.0.0
	github.com/ruipengliu/yanshi/sdk/go v0.0.0
	google.golang.org/protobuf v1.36.12
)

replace (
	github.com/ruipengliu/yanshi/api => ../api
	github.com/ruipengliu/yanshi/sdk/go => ../sdk/go
)
