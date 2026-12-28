package modelapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/model"
)

const sseWriteTimeout = 30 * time.Second

type responder struct {
	w               http.ResponseWriter
	rc              *http.ResponseController
	abort           context.CancelFunc
	writeErr        error
	model           string
	id              string
	created         int64
	stream          bool
	usage           bool
	started         bool
	text, reasoning string
}

type outMessage struct {
	Role             string         `json:"role,omitempty"`
	Content          *string        `json:"content,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	ToolCalls        []chatToolCall `json:"tool_calls,omitempty"`
}

type outChoice struct {
	Index        int         `json:"index"`
	Message      *outMessage `json:"message,omitempty"`
	Delta        *outMessage `json:"delta,omitempty"`
	FinishReason *string     `json:"finish_reason"`
}

type outUsage struct {
	PromptTokens        uint64 `json:"prompt_tokens"`
	CompletionTokens    uint64 `json:"completion_tokens"`
	TotalTokens         uint64 `json:"total_tokens"`
	PromptTokensDetails struct {
		CachedTokens uint64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

type outResponse struct {
	ID      string      `json:"id"`
	Object  string      `json:"object"`
	Created int64       `json:"created"`
	Model   string      `json:"model"`
	Choices []outChoice `json:"choices"`
	Usage   *outUsage   `json:"usage,omitempty"`
}

func (o *responder) appendChunk(buf []byte, choices []outChoice, u *outUsage) []byte {
	b, _ := json.Marshal(outResponse{ID: o.id, Object: "chat.completion.chunk", Created: o.created, Model: o.model, Choices: choices, Usage: u})
	buf = append(buf, "data: "...)
	buf = append(buf, b...)
	return append(buf, '\n', '\n')
}

func (o *responder) setWriteDeadline() {
	if o.rc != nil {
		_ = o.rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout))
	}
}

func (o *responder) send(data []byte) {
	if o.writeErr != nil {
		return
	}
	if !o.started {
		o.started = true
		o.w.Header().Set("Content-Type", "text/event-stream")
		o.w.Header().Set("Cache-Control", "no-cache")
		o.w.WriteHeader(http.StatusOK)
	}
	o.setWriteDeadline()
	if _, err := o.w.Write(data); err != nil {
		o.writeErr = err
		if o.abort != nil {
			o.abort()
		}
		return
	}
	if f, ok := o.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (o *responder) delta(d model.Delta) {
	if o.writeErr != nil {
		return
	}
	o.text += d.Text
	o.reasoning += d.Reasoning
	m := &outMessage{ReasoningContent: d.Reasoning}
	if !o.started {
		m.Role = "assistant"
	}
	if d.Text != "" {
		m.Content = &d.Text
	}
	o.send(o.appendChunk(nil, []outChoice{{Delta: m}}, nil))
}

func (o *responder) finish(resp *model.Response) {
	if o.writeErr != nil {
		return
	}
	reason := resp.FinishReason
	if reason == "" {
		reason = "stop"
		if len(resp.ToolCalls) > 0 {
			reason = "tool_calls"
		}
	}
	var calls []chatToolCall
	for i, c := range resp.ToolCalls {
		tc := chatToolCall{ID: c.GetCallId(), Type: "function"}
		tc.Function.Name, tc.Function.Arguments = c.GetCapability(), c.GetArgumentsJson()
		if o.stream {
			tc.Index = &i
		}
		calls = append(calls, tc)
	}
	u := &outUsage{PromptTokens: resp.Usage.GetInputTokens(), CompletionTokens: resp.Usage.GetOutputTokens(),
		TotalTokens: resp.Usage.GetInputTokens() + resp.Usage.GetOutputTokens()}
	u.PromptTokensDetails.CachedTokens = resp.Usage.GetCachedInputTokens()
	if !o.stream {
		m := &outMessage{Role: "assistant", ReasoningContent: resp.Reasoning, ToolCalls: calls}
		if text := model.Text(resp.Content); text != "" || len(calls) == 0 {
			m.Content = &text
		}
		o.w.Header().Set("Content-Type", "application/json")
		o.setWriteDeadline()
		_ = json.NewEncoder(o.w).Encode(outResponse{ID: o.id, Object: "chat.completion", Created: o.created, Model: o.model,
			Choices: []outChoice{{Message: m, FinishReason: &reason}}, Usage: u})
		return
	}
	// 终态只取得一次交付许可。保留 SSE 分帧，在同一次写入中交付余文、工具参数与用量。
	var tail []byte
	if rest, rr := remainder(model.Text(resp.Content), o.text), remainder(resp.Reasoning, o.reasoning); rest != "" || rr != "" {
		m := &outMessage{ReasoningContent: rr}
		if rest != "" {
			m.Content = &rest
		}
		if !o.started && len(tail) == 0 {
			m.Role = "assistant"
		}
		tail = o.appendChunk(tail, []outChoice{{Delta: m}}, nil)
	}
	if len(calls) > 0 {
		m := &outMessage{ToolCalls: calls}
		if !o.started && len(tail) == 0 {
			m.Role = "assistant"
		}
		tail = o.appendChunk(tail, []outChoice{{Delta: m}}, nil)
	}
	tail = o.appendChunk(tail, []outChoice{{Delta: &outMessage{}, FinishReason: &reason}}, nil)
	if o.usage {
		tail = o.appendChunk(tail, []outChoice{}, u)
	}
	o.send(append(tail, "data: [DONE]\n\n"...))
}

func remainder(full, sent string) string {
	if rest, ok := strings.CutPrefix(full, sent); ok {
		return rest
	}
	return full
}

func (o *responder) fail(status int, code string) {
	if o.writeErr != nil {
		return
	}
	o.setWriteDeadline()
	if !o.started {
		writeError(o.w, status, code, "the model call failed")
		return
	}
	b, _ := json.Marshal(errorBody(code, "the model call failed"))
	_, _ = fmt.Fprintf(o.w, "data: %s\n\n", b)
}

func errorBody(code, msg string) map[string]any {
	return map[string]any{"error": map[string]string{"message": msg, "type": code, "code": code}}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody(code, msg))
}
