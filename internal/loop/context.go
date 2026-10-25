package loop

import (
	"google.golang.org/protobuf/types/known/structpb"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/model"
)

// SetContext 使用内置循环相同的上下文视图，状态独立于消息，不进入模型上下文。
func SetContext(out *v1.LoopStepRequest, in *model.Request) error {
	out.System = in.System
	for _, m := range in.Messages {
		out.Messages = append(out.Messages, &v1.LoopMessage{Role: string(m.Role), Content: m.Content, ToolCalls: m.ToolCalls, ToolCallId: m.ToolCallID})
	}
	for _, t := range in.Tools {
		schema := &structpb.Struct{}
		if len(t.InputSchema) > 0 {
			if err := schema.UnmarshalJSON(t.InputSchema); err != nil {
				return err
			}
		}
		out.Tools = append(out.Tools, &v1.ToolSpec{Name: t.Name, Description: t.Description, InputSchema: schema})
	}
	return nil
}

// ModelRequest 供参考循环把收到的上下文交给自己的模型；平台不会为这次调用计量。
func ModelRequest(in *v1.LoopStepRequest, modelRef string) (*model.Request, error) {
	out := &model.Request{Model: modelRef, System: in.GetSystem()}
	for _, m := range in.GetMessages() {
		out.Messages = append(out.Messages, model.Message{Role: model.Role(m.GetRole()), Content: m.GetContent(), ToolCalls: m.GetToolCalls(), ToolCallID: m.GetToolCallId()})
	}
	for _, t := range in.GetTools() {
		b, err := t.GetInputSchema().MarshalJSON()
		if err != nil {
			return nil, err
		}
		out.Tools = append(out.Tools, model.ToolSpec{Name: t.GetName(), Description: t.GetDescription(), InputSchema: b})
	}
	return out, nil
}
