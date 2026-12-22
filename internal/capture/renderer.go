package capture

import (
	"encoding/json"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// PageRenderer 读取旧接入格式的排版信息，预算和分页元数据对内核不透明。
type PageRenderer interface {
	DecodePage(raw json.RawMessage, maxToolResult int) (Layout, error)
}

// Layout 只接收通过内核校验与审核的片段。
type Layout func([]*v1.CaptureSegment) ([]*v1.ContentBlock, error)
