package modelapi

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type chatRequest struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	Tools         []chatTool    `json:"tools"`
	Stream        bool          `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	MaxTokens           int             `json:"max_tokens"`
	MaxCompletionTokens int             `json:"max_completion_tokens"`
	N                   int             `json:"n"`
	Temperature         *float64        `json:"temperature,omitempty"`
	TopP                *float64        `json:"top_p,omitempty"`
	Stop                json.RawMessage `json:"stop,omitempty"`
	ToolChoice          json.RawMessage `json:"tool_choice,omitempty"`
	ResponseFormat      json.RawMessage `json:"response_format,omitempty"`
	Seed                *int64          `json:"seed,omitempty"`
}

type chatMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	ToolCalls  []chatToolCall  `json:"tool_calls"`
	ToolCallID string          `json:"tool_call_id"`
}

type chatPart struct {
	Type     string `json:"type"`
	Text     string `json:"text"`
	ImageURL *struct {
		URL string `json:"url"`
	} `json:"image_url"`
	InputAudio *struct {
		Data   string `json:"data"`
		Format string `json:"format"`
	} `json:"input_audio"`
}

type chatToolCall struct {
	Index    *int   `json:"index,omitempty"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type chatTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

const maxStopSequences = 16

func (r *chatRequest) decode() (*model.Request, error) {
	if r.N > 1 {
		return nil, errors.New("n > 1 is not supported")
	}
	out := &model.Request{Model: r.Model, MaxTokens: r.MaxCompletionTokens, Seed: r.Seed}
	if out.MaxTokens == 0 {
		out.MaxTokens = r.MaxTokens
	}
	if r.Temperature != nil {
		if math.IsNaN(*r.Temperature) || math.IsInf(*r.Temperature, 0) || *r.Temperature < 0 || *r.Temperature > 2 {
			return nil, errors.New("temperature must be between 0 and 2")
		}
		v := *r.Temperature
		out.Temperature = &v
	}
	if r.TopP != nil {
		if math.IsNaN(*r.TopP) || math.IsInf(*r.TopP, 0) || *r.TopP < 0 || *r.TopP > 1 {
			return nil, errors.New("top_p must be between 0 and 1")
		}
		v := *r.TopP
		out.TopP = &v
	}
	if stop, err := decodeStop(r.Stop); err != nil {
		return nil, err
	} else if len(stop) > 0 {
		out.Stop = stop
	}
	if tc, err := decodeToolChoice(r.ToolChoice); err != nil {
		return nil, err
	} else if len(tc) > 0 {
		out.ToolChoice = tc
	}
	if rf, err := decodeResponseFormat(r.ResponseFormat); err != nil {
		return nil, err
	} else if len(rf) > 0 {
		out.ResponseFormat = rf
	}
	var system []string
	for i, m := range r.Messages {
		blocks, err := contentBlocks(m.Content, m.Role == "user")
		if err != nil {
			return nil, fmt.Errorf("messages[%d]: %w", i, err)
		}
		switch m.Role {
		case "system", "developer":
			system = append(system, model.Text(blocks))
		case "user":
			out.Messages = append(out.Messages, model.Message{Role: model.RoleUser, Content: blocks})
		case "assistant":
			msg := model.Message{Role: model.RoleAssistant, Content: blocks}
			for _, c := range m.ToolCalls {
				msg.ToolCalls = append(msg.ToolCalls, &model.ToolCall{CallId: c.ID, Capability: c.Function.Name, ArgumentsJson: c.Function.Arguments})
			}
			out.Messages = append(out.Messages, msg)
		case "tool":
			if m.ToolCallID == "" {
				return nil, fmt.Errorf("messages[%d]: tool_call_id is required", i)
			}
			out.Messages = append(out.Messages, model.Message{Role: model.RoleTool, Content: blocks, ToolCallID: m.ToolCallID})
		default:
			return nil, fmt.Errorf("messages[%d]: unsupported role", i)
		}
	}
	out.System = strings.Join(system, "\n\n")
	for i, t := range r.Tools {
		if t.Type != "function" || t.Function.Name == "" {
			return nil, fmt.Errorf("tools[%d]: only named function tools are supported", i)
		}
		out.Tools = append(out.Tools, model.ToolSpec{Name: t.Function.Name, Description: t.Function.Description, InputSchema: t.Function.Parameters})
	}
	return out, nil
}

func decodeStop(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var single string
	if json.Unmarshal(trimmed, &single) == nil {
		if single == "" {
			return nil, errors.New("stop sequence must not be empty")
		}
		return []string{single}, nil
	}
	var many []string
	if err := json.Unmarshal(trimmed, &many); err != nil {
		return nil, errors.New("stop must be a string or an array of strings")
	}
	if len(many) > maxStopSequences {
		return nil, fmt.Errorf("stop supports at most %d sequences", maxStopSequences)
	}
	for _, s := range many {
		if s == "" {
			return nil, errors.New("stop sequence must not be empty")
		}
	}
	return many, nil
}

func decodeToolChoice(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var mode string
	if json.Unmarshal(trimmed, &mode) == nil {
		switch mode {
		case "none", "auto", "required":
			return trimmed, nil
		default:
			return nil, errors.New("tool_choice string must be none, auto, or required")
		}
	}
	var obj struct {
		Type     string `json:"type"`
		Function *struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj.Type != "function" || obj.Function == nil || obj.Function.Name == "" {
		return nil, errors.New("tool_choice must be none/auto/required or a named function selector")
	}
	return trimmed, nil
}

func decodeResponseFormat(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var obj struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj.Type == "" {
		return nil, errors.New("response_format must be a JSON object with a non-empty type")
	}
	return trimmed, nil
}

func contentBlocks(raw json.RawMessage, allowMedia bool) ([]*v2.ContentBlock, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return model.TextBlocks(text), nil
	}
	var parts []chatPart
	if json.Unmarshal(raw, &parts) != nil {
		return nil, errors.New("content must be a string or an array of parts")
	}
	var out []*v2.ContentBlock
	for _, p := range parts {
		switch {
		case p.Type == "text":
			out = append(out, model.TextBlocks(p.Text)...)
		case p.Type == "image_url" && allowMedia && p.ImageURL != nil:
			mt, data, ok := dataURL(p.ImageURL.URL)
			if !ok || !imageTypes[mt] {
				return nil, errors.New("image_url must be a base64 data: URL of a png, jpeg, webp or gif image")
			}
			out = append(out, &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: mt, Data: data}}})
		case p.Type == "input_audio" && allowMedia && p.InputAudio != nil:
			data, err := base64.StdEncoding.DecodeString(p.InputAudio.Data)
			mt := audioTypes[p.InputAudio.Format]
			if err != nil || mt == "" {
				return nil, errors.New("input_audio must carry base64 data in wav, mp3 or m4a")
			}
			out = append(out, &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: mt, Data: data}}})
		default:
			return nil, errors.New("unsupported content part")
		}
	}
	return out, nil
}

var (
	imageTypes = map[string]bool{"image/png": true, "image/jpeg": true, "image/webp": true, "image/gif": true}
	audioTypes = map[string]string{"wav": "audio/wav", "mp3": "audio/mpeg", "m4a": "audio/mp4"}
)

func dataURL(u string) (mimeType string, data []byte, ok bool) {
	rest, ok := strings.CutPrefix(u, "data:")
	if !ok {
		return "", nil, false
	}
	meta, enc, ok := strings.Cut(rest, ",")
	mimeType, isBase64 := strings.CutSuffix(meta, ";base64")
	if !ok || !isBase64 {
		return "", nil, false
	}
	data, err := base64.StdEncoding.DecodeString(enc)
	return mimeType, data, err == nil
}
