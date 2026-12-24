// Package mcp 将受信的 MCP 连接留在适配器进程，并为 Worker 提供工具访问。
package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

// Spec 声明效果契约。MCP 工具注记只供既有调用路径使用，无法证明按效果键去重、对账或取消。
func Spec(server mcpcap.Server, toolName string) *v2.AdapterCapabilitySpec {
	return mcpcap.EffectSpec(capability.Tool{Spec: capability.Spec{Name: mcpcap.ToolName(server.Name, toolName)}})
}

// ControlledSource 在持有上游凭据的进程中验证并执行受控信封。
type ControlledSource interface {
	InvokeControlled(context.Context, *v2.ControlledDispatch) (capability.Result, error)
}

// HasExternalCredentials 判定登记是否包含自定义请求头或 URL 用户凭据。
// 无凭据的 MCP 登记仍需由 Adapter 角色负责建立外部连接。
func HasExternalCredentials(servers []mcpcap.Server) bool {
	for _, server := range servers {
		if len(server.Headers) != 0 {
			return true
		}
		if endpoint, err := url.Parse(server.URL); err == nil && endpoint.User != nil {
			return true
		}
	}
	return false
}

type toolsRequest struct {
	BusinessLine string   `json:"business_line"`
	Patterns     []string `json:"patterns"`
}

type toolSpec struct {
	Spec       capability.Spec           `json:"spec"`
	EffectSpec *v2.AdapterCapabilitySpec `json:"effect_spec"`
	TaintGated bool                      `json:"taint_gated,omitempty"`
}

type invokeRequest struct {
	BusinessLine  string `json:"business_line"`
	Server        string `json:"server"`
	Tool          string `json:"tool"`
	EndUser       string `json:"end_user"`
	SessionID     string `json:"session_id"`
	RunID         string `json:"run_id"`
	CallID        string `json:"call_id"`
	Arguments     string `json:"arguments"`
	SessionSeq    uint64 `json:"session_seq,omitempty"`
	MaxToolResult int    `json:"max_tool_result,omitempty"`
}

type invokeResponse struct {
	Content     []json.RawMessage `json:"content,omitempty"`
	Page        json.RawMessage   `json:"page,omitempty"`
	Error       *string           `json:"error,omitempty"`
	IsToolError bool              `json:"is_tool_error,omitempty"`
}

type remoteTool struct {
	mcpcap.PageValidator
	toolSpec
	source       *RemoteSource
	businessLine string
}

var (
	_ capability.Capability         = remoteTool{}
	_ capability.ResultInvoker      = remoteTool{}
	_ capability.ApprovalSummarizer = remoteTool{}
)

func (t remoteTool) Spec() capability.Spec { return t.toolSpec.Spec }

func (t remoteTool) ApprovalSummary(inv capability.Invocation) string {
	if !t.TaintGated {
		return ""
	}
	// 与 mcpcap 中的本地调用共用相同的摘要与截断规则。
	args, cut := model.Truncate(inv.Arguments, 200)
	if cut {
		args += "…"
	}
	return fmt.Sprintf("在云端上执行 %s，参数 %s（这次对话包含不是你直接说的内容，需要你确认）", t.Spec().Name, args)
}

func (t remoteTool) Invoke(ctx context.Context, inv capability.Invocation) ([]*v2.ContentBlock, error) {
	result, err := t.InvokeResult(ctx, inv)
	return result.Content, err
}

func (t remoteTool) InvokeResult(ctx context.Context, inv capability.Invocation) (capability.Result, error) {
	if inv.BusinessLine != t.businessLine {
		return capability.Result{}, fmt.Errorf("MCP tool belongs to a different business line")
	}
	label, tool, _ := capname.CutRouted(t.Spec().Name)
	request := invokeRequest{
		BusinessLine: inv.BusinessLine, Server: strings.TrimPrefix(label, capname.MCPToolPrefix), Tool: tool,
		EndUser: inv.EndUser, SessionID: inv.SessionID, RunID: inv.RunID, CallID: inv.CallID, Arguments: inv.Arguments,
	}
	if inv.State != nil {
		request.SessionSeq = inv.State.Seq
	}
	return t.source.invoke(ctx, request)
}

func (t remoteTool) InvokeControlled(ctx context.Context, d *v2.ControlledDispatch) (capability.Result, error) {
	if d.GetCommand().GetBusinessLine() != t.businessLine || d.GetRequest().GetCapabilityId() != t.Spec().Name {
		return capability.Result{}, mcpcap.ErrControlledDispatchRejected
	}
	return t.source.invokeControlled(ctx, d)
}
