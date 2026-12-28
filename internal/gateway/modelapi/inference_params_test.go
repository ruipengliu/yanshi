package modelapi

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/model/openaicompat"
)

func TestChatRequestInferenceParamsDecodeAndForward(t *testing.T) {
	raw := `{
		"model": "gpt-4o",
		"messages": [{"role": "user", "content": "hi"}],
		"temperature": 0.25,
		"top_p": 0.9,
		"stop": ["END", "STOP"],
		"tool_choice": {"type": "function", "function": {"name": "search"}},
		"response_format": {"type": "json_object"},
		"seed": 42
	}`
	var req chatRequest
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatal(err)
	}
	mreq, err := req.decode()
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if mreq.Temperature == nil || *mreq.Temperature != 0.25 {
		t.Fatalf("Temperature = %v, want 0.25", mreq.Temperature)
	}
	if mreq.TopP == nil || *mreq.TopP != 0.9 {
		t.Fatalf("TopP = %v, want 0.9", mreq.TopP)
	}
	if len(mreq.Stop) != 2 || mreq.Stop[0] != "END" || mreq.Stop[1] != "STOP" {
		t.Fatalf("Stop = %v", mreq.Stop)
	}
	if mreq.Seed == nil || *mreq.Seed != 42 {
		t.Fatalf("Seed = %v, want 42", mreq.Seed)
	}

	wire, err := openaicompat.EncodeRequest(mreq)
	if err != nil {
		t.Fatalf("openaicompat.EncodeRequest: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(wire, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["temperature"] != 0.25 || decoded["top_p"] != 0.9 || decoded["seed"] != float64(42) {
		t.Fatalf("encoded wire missing scalar params: %s", wire)
	}
	if decoded["tool_choice"] == nil || decoded["response_format"] == nil || decoded["stop"] == nil {
		t.Fatalf("encoded wire missing structured params: %s", wire)
	}
}

func TestChatRequestInferenceParamsValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"temp-high", `{"model":"m","messages":[],"temperature":2.5}`, "temperature"},
		{"temp-low", `{"model":"m","messages":[],"temperature":-0.1}`, "temperature"},
		{"top-p-high", `{"model":"m","messages":[],"top_p":1.1}`, "top_p"},
		{"stop-empty", `{"model":"m","messages":[],"stop":""}`, "stop"},
		{"tool-choice-bad", `{"model":"m","messages":[],"tool_choice":"maybe"}`, "tool_choice"},
		{"tool-choice-unnamed", `{"model":"m","messages":[],"tool_choice":{"type":"function","function":{"name":""}}}`, "tool_choice"},
		{"response-format-bad", `{"model":"m","messages":[],"response_format":{}}`, "response_format"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req chatRequest
			if err := json.Unmarshal([]byte(tc.body), &req); err != nil {
				t.Fatal(err)
			}
			if _, err := req.decode(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
}
