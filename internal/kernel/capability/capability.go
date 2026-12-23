// Package capability 定义 Agent 可调用的能力及其执行约束。
package capability

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// ToolError 表示接收方或工具自身明确返回的功能错误（如 MCP CallToolResult.IsError），区别于网络或解码失败。
type ToolError struct {
	Message string
}

func (e *ToolError) Error() string { return e.Message }

// IsToolError 报告错误是否为接收方明确返回的结果错误。
func IsToolError(err error) bool {
	var te *ToolError
	return errors.As(err, &te)
}

type Spec struct {
	// Name 须匹配 ^[a-zA-Z0-9_-]+$（模型工具名约束）。
	Name        string
	Description string
	InputSchema json.RawMessage
	// Idempotent 为 true 时，执行结果未知的调用可在故障恢复后重新执行。
	Idempotent bool
	// ReadOnly 表示调用不改变任何业务或平台状态；读取的元数据更新（如分页读取位置）不算写。
	// false 表示写入或未知，不能从风险或幂等性推导只读证据。
	ReadOnly bool
	// TaintGated 标记低风险写入在不可信或敏感来源下仍须审批。
	TaintGated bool
	// Risk 仅显式声明 RISK_LOW 时免审。RISK_HIGH、RISK_UNSPECIFIED 与未知枚举均须 EndUser 审批。
	Risk v2.Risk
	// ApprovalParams 是受信能力明确要求核对且可公开的顶层标量字段。
	ApprovalParams []string
	// OptionalApprovalParams 缺省时允许省略，命令中出现时必须一并展示和核对。
	OptionalApprovalParams []string
	// ApprovalRecipient 非空时固定审批目的端。
	ApprovalRecipient string
}

// Invocation 是一次调用的输入。CallID 在 Session 内唯一，跨重试不变，
// 可作为下游的幂等键。
type Invocation struct {
	SessionID string
	RunID     string
	CallID    string
	Arguments string
	// BusinessLine 与 EndUser 是 Session 的所属方，供按用户隔离数据的能力使用（如 Memory）。
	BusinessLine string
	EndUser      string
	// State 是调用时的只读投影，测试可为空。
	State *session.State
}

// Result 是一次进程内调用的完整结果，可信页由平台审核和渲染。
type Result struct {
	Content []*v2.ContentBlock
	// Page 是经同业务线登记筛选的结构化页，Worker 校验、审核并渲染。
	Page json.RawMessage
}

// ResultInvoker 是可选的 Capability 能力：除内容外还给出只由平台写入 ToolResult 的字段。Worker 优先调用它。
type ResultInvoker interface {
	InvokeResult(ctx context.Context, inv Invocation) (Result, error)
}

// ControlledInvoker 由支持 ADR-0082 受控派发信封的能力提供方实现。
type ControlledInvoker interface {
	InvokeControlled(ctx context.Context, dispatch *v2.ControlledDispatch) (Result, error)
}

type Capability interface {
	Spec() Spec
	// Invoke 执行调用；返回的 error 会作为错误结果交给模型。
	Invoke(ctx context.Context, inv Invocation) ([]*v2.ContentBlock, error)
}

// Checker 是可选的 Capability 能力：执行之前、没有副作用的检查。Worker 在审批与 Memory 写入闸门之前
// 调用它：注定被拒绝的调用不去打扰用户（与参数 JSON 的检查同理），返回的 error 作为错误结果交还模型。
// 检查只读少量有缓存的状态（如 Memory 的健康信息同意）；读失败时不下结论、返回 nil，由执行时再判断。
type Checker interface {
	Check(ctx context.Context, inv Invocation) error
}

// ApprovalSummarizer 为受写入闸门约束的本地能力提供用户可读的动作摘要。
// 摘要只供展示，审批策略由 Spec 声明。
type ApprovalSummarizer interface {
	ApprovalSummary(inv Invocation) string
}

type Registry struct {
	caps map[string]Capability
}

func NewRegistry(caps ...Capability) *Registry {
	r := &Registry{caps: map[string]Capability{}}
	for _, c := range caps {
		r.caps[c.Spec().Name] = c
	}
	return r
}

func (r *Registry) Get(name string) (Capability, bool) {
	c, ok := r.caps[name]
	return c, ok
}

// Specs 返回 names 对应的 Spec，按名称排序；未知名称返回错误。
func (r *Registry) Specs(names []string) ([]Spec, error) {
	out := make([]Spec, 0, len(names))
	for _, n := range names {
		c, ok := r.caps[n]
		if !ok {
			return nil, fmt.Errorf("unknown capability %q", n)
		}
		out = append(out, c.Spec())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Func 用函数实现 Capability。Pre 非空时是执行之前的检查（Checker）。
type Func struct {
	S   Spec
	Fn  func(ctx context.Context, inv Invocation) ([]*v2.ContentBlock, error)
	Pre func(ctx context.Context, inv Invocation) error
}

func (f Func) Spec() Spec { return f.S }

func (f Func) Check(ctx context.Context, inv Invocation) error {
	if f.Pre == nil {
		return nil
	}
	return f.Pre(ctx, inv)
}
func (f Func) Invoke(ctx context.Context, inv Invocation) ([]*v2.ContentBlock, error) {
	return f.Fn(ctx, inv)
}
