package transition

import (
	"encoding/json"
	"fmt"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// CheckClientInput 在传输层解码事件级字段后拒绝平台保留的定时与重答标记。
func CheckClientInput(input []*v1.ContentBlock, mark *v1.ScheduleMark, redoOf ...string) error {
	for _, id := range redoOf {
		if id != "" {
			return fmt.Errorf("%w: redo_of is written by the platform", ErrInvalid)
		}
	}
	if mark != nil {
		return fmt.Errorf("%w: schedule mark is written by the platform", ErrInvalid)
	}
	_ = input
	return nil
}

// WithDevice 返回注明了用户所在设备的输入（返回新切片，不修改调用方输入）。
func WithDevice(input []*v1.ContentBlock, device string, override bool) []*v1.ContentBlock {
	out := slices.Clone(input)
	for i, b := range out {
		if c := b.GetContext(); c != nil {
			if c.GetSchemaUri() == session.DeviceContextSchemaURI && !override {
				return out
			}
			if c.GetSchemaUri() == session.DeviceContextSchemaURI {
				raw, _ := json.Marshal(struct {
					Device string `json:"device"`
				}{Device: device})
				out[i] = &v1.ContentBlock{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
					SchemaUri: session.DeviceContextSchemaURI,
					MediaType: "application/json",
					Data:      raw,
				}}}
			}
			return out
		}
	}
	raw, _ := json.Marshal(struct {
		Device string `json:"device"`
	}{Device: device})
	return append([]*v1.ContentBlock{{Kind: &v1.ContentBlock_Context{Context: &v1.StructuredContext{
		SchemaUri: session.DeviceContextSchemaURI,
		MediaType: "application/json",
		Data:      raw,
	}}}}, out...)
}
