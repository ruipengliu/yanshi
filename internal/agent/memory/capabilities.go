package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability"
	"yanshi/internal/capability/capname"
	kernel "yanshi/internal/memory"
)

func text(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

// categoryHelp 返回 JSON Schema 的枚举值与给模型看的类别说明。
func categoryHelp() (enum, help string) {
	var names, lines []string
	for _, c := range Categories {
		names = append(names, fmt.Sprintf("%q", c.Category))
		lines = append(lines, fmt.Sprintf("%s：%s", c.Category, c.Description))
	}
	return strings.Join(names, ","), strings.Join(lines, "；")
}

// relatedLimit 是 memory_save 写入后列出的同类别已有记忆的条数。
const relatedLimit = 5

// Capabilities 返回 Agent 读写 Memory 的进程内能力（ADR-0016）。
// 三者都是幂等的：memory_save 的 Memory ID 由调用 ID 派生，重复执行不会写入两条。
func Capabilities(s *Service) []capability.Capability {
	enum, help := categoryHelp()
	return []capability.Capability{
		capability.Func{
			S: capability.Spec{
				Name:                   capname.MemorySaveCapability,
				ApprovalParams:         []string{"category", "content"},
				OptionalApprovalParams: []string{"replaces", "valid_until"},
				Description: "记住关于用户的一条长期有用的信息，供以后的对话使用。一条只写一个事实，用简短的陈述句。" +
					"类别：" + help + "。过敏、饮食禁忌、慢性病与用药等健康信息关系到安全，用户提到时用类别 health 记住" +
					"（业务线未开启时会被拒绝，此时告诉用户无法记住）。不得保存金融账户、证件号码、精确位置等其他敏感个人信息，" +
					"也不要保存一次性的对话内容。" +
					"与已有信息冲突时，用 replaces 指定被替换的旧记忆 ID（旧的作为历史保留）。" +
					"带日期的计划或临时状态（如\"下周三去杭州出差\"）用 valid_until 写明有效期的最后一天，过了那天就不再提供。",
				InputSchema: json.RawMessage(`{"type":"object","properties":{"category":{"type":"string","enum":[` + enum + `]},` +
					`"content":{"type":"string"},"replaces":{"type":"string","description":"被替换的旧记忆 ID（可选）"},` +
					`"valid_until":{"type":"string","description":"有效期的最后一天 YYYY-MM-DD（可选，用于带日期的计划）"}},"required":["category","content"]}`),
				Idempotent: true,
			},
			// 写入闸门可能要求审批（ADR-0023）：注定被拒绝的写入（如未开启的健康信息）先拒绝，不让用户批准一次无用的调用。
			Pre: func(ctx context.Context, inv capability.Invocation) error {
				req, err := saveRequest(inv)
				if err != nil {
					return err
				}
				return s.Check(ctx, req)
			},
			Fn: func(ctx context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
				req, err := saveRequest(inv)
				if err != nil {
					return nil, err
				}
				m, err := s.Save(ctx, req)
				if err != nil {
					return nil, err
				}
				expected, err := CallMemoryID(req)
				if err != nil {
					return nil, err
				}
				if m.ID != expected {
					if req.Replaces != "" {
						return text("已删除 " + req.Replaces + "；" + m.Content + " 已经记着（" + m.ID + "）"), nil
					}
					return text("已有相同的记忆（" + m.ID + "）：" + m.Content + "。没有重复写入"), nil
				}
				var b strings.Builder
				b.WriteString("已记住（" + m.ID + "）")
				if req.Replaces == "" {
					related, err := s.Related(ctx, m, relatedLimit)
					if err != nil {
						return nil, err
					}
					if len(related) > 0 {
						fmt.Fprintf(&b, "。同类别（%s）中已有：\n", m.Category)
						for _, h := range related {
							fmt.Fprintf(&b, "- %s（%s，%s 记）\n", h.Content, h.ID, s.Date(h.CreatedAt))
						}
						b.WriteString("如果刚记住的这条取代了其中某条（例如搬了家、换了工作、改了计划），再调用一次 memory_save：content 不变，replaces 填旧的那条的 ID。")
					}
				}
				return text(b.String()), nil
			},
		},
		capability.Func{
			S: capability.Spec{
				Name:        "memory_forget",
				Description: "删除一条关于用户的记忆（只能删除本业务线写入的）。用户要求忘记某件事，或信息已经错误时使用。",
				InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`),
				Idempotent:  true,
			},
			Fn: func(ctx context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
				id, err := ForgetTarget(inv.Arguments)
				if err != nil {
					return nil, err
				}
				forget := kernel.ForgetterFromContext(ctx)
				if forget == nil {
					return nil, ErrRejected
				}
				if err := forget.Forget(id); err != nil {
					return nil, err
				}
				return text("已删除 " + id), nil
			},
		},
		capability.Func{
			S: capability.Spec{
				Name: "memory_search",
				Description: "检索关于用户的记忆（含用户授权给本业务线读取的）。对话开始时已自动提供最相关的若干条，需要更多时再使用。" +
					"history 为 true 时同时返回已被取代或已过期的旧记忆，用于回答\"以前\"\"上次\"一类的问题。",
				InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},` +
					`"history":{"type":"boolean","description":"是否包含已被取代或已过期的旧记忆"}},"required":["query"]}`),
				Idempotent: true,
				ReadOnly:   true,
			},
			Fn: func(ctx context.Context, inv capability.Invocation) ([]*v1.ContentBlock, error) {
				var in struct {
					Query   string `json:"query"`
					History bool   `json:"history"`
				}
				if err := json.Unmarshal([]byte(inv.Arguments), &in); err != nil {
					return nil, fmt.Errorf("invalid arguments: %w", err)
				}
				hits, err := s.Search(ctx, in.Query, 10, in.History)
				if err != nil {
					return nil, err
				}
				if len(hits) == 0 {
					return text("没有相关记忆"), nil
				}
				var b strings.Builder
				for _, h := range hits {
					src := ""
					if h.BusinessLine != inv.BusinessLine {
						src = "，来自业务线 " + h.BusinessLine
					}
					fmt.Fprintf(&b, "- [%s%s] %s（%s，%s 记%s）\n", h.Category, src, h.Content, h.ID, h.Recorded, s.status(h.Memory))
				}
				return text(b.String()), nil
			},
		},
	}
}

// SaveCommand 从受理的工具参数提取内核需要绑定的写入字段。
func (s *Service) SaveCommand(ctx context.Context, inv capability.Invocation) (kernel.WriteRequest, kernel.WriteOptions, error) {
	r, err := saveRequest(inv)
	if err != nil {
		return kernel.WriteRequest{}, kernel.WriteOptions{}, err
	}
	content, until, err := s.normalizeWrite(r, kernel.BoundSourceWrite(ctx))
	w := r.writeRequest()
	w.Content = content
	return w, kernel.WriteOptions{Replaces: r.Replaces, ValidUntil: until}, err
}

func ForgetTarget(args string) (string, error) {
	var in struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(args), &in); err != nil {
		return "", fmt.Errorf("invalid arguments: %w", err)
	}
	return in.ID, nil
}

// saveRequest 解析 memory_save 的参数。
func saveRequest(inv capability.Invocation) (SaveRequest, error) {
	var in struct {
		Category   Category `json:"category"`
		Content    string   `json:"content"`
		Replaces   string   `json:"replaces"`
		ValidUntil string   `json:"valid_until"`
	}
	if err := json.Unmarshal([]byte(inv.Arguments), &in); err != nil {
		return SaveRequest{}, fmt.Errorf("invalid arguments: %w", err)
	}
	return SaveRequest{BusinessLine: inv.BusinessLine, EndUser: inv.EndUser, SessionID: inv.SessionID,
		CallID: inv.CallID, Category: in.Category, Content: in.Content, Replaces: in.Replaces, ValidUntil: in.ValidUntil}, nil
}
