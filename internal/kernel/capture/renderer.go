package capture

import (
	"encoding/json"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// PageRenderer 读取旧接入格式的排版信息，预算和分页元数据对内核不透明。
type PageRenderer interface {
	DecodePage(raw json.RawMessage, maxToolResult int) (Layout, error)
}

// Layout 只接收通过内核校验与审核的片段。
type Layout func([]*v2.AttestedSegment) ([]*v2.ContentBlock, error)
