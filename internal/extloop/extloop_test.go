package extloop

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/card"
	"yanshi/internal/model"
	"yanshi/internal/runtime"
)

func step() runtime.LoopStep {
	return runtime.LoopStep{
		Request: &model.Request{System: "指令", Messages: []model.Message{
			{Role: model.RoleUser, Content: card.ModelBlocks([]*v1.ContentBlock{
				{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "你好"}}},
				{Kind: &v1.ContentBlock_CardAction{CardAction: &v1.CardAction{CardId: "k", Action: "ok", Label: "好"}}},
				{Kind: &v1.ContentBlock_Card{Card: &v1.Card{}}},
			})},
		}, Tools: []model.ToolSpec{{Name: "note", InputSchema: []byte(`{"type":"object"}`)}}},
		SessionID: "s", RunID: "r", Attempt: 2, Turn: 3, State: []byte{0, 1, 2}, StateVersion: "v1",
		Previous: []runtime.PreviousCall{{Call: &v1.ToolCall{CallId: "call_x", Capability: "note"}, IsError: true}},
	}
}

func client(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	r := NewRegistry([]Server{{Name: "plan", BusinessLine: "bl", URL: srv.URL, Headers: map[string]string{"Authorization": "Bearer t"}, Timeout: DefaultTimeout}}, nil)
	l, err := r.Loop("bl", "plan")
	if err != nil {
		t.Fatal(err)
	}
	return l.(*Client)
}

func TestDecideJSON(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer t" {
			t.Error("missing header")
		}
		b, _ := io.ReadAll(r.Body)
		var req v1.LoopStepRequest
		if err := protojson.Unmarshal(b, &req); err != nil {
			t.Error(err)
		}
		// 卡片不发送，卡片动作呈现为文本；"上一步"按位置给出改写后的 ID 与 is_error。
		blocks := req.GetMessages()[0].GetContent()
		if req.GetTurn() != 3 || string(req.GetState()) != "\x00\x01\x02" || len(blocks) != 2 || blocks[1].GetText() == nil ||
			req.GetPrevious().GetResults()[0].GetCallId() != "call_x" || !req.GetPrevious().GetResults()[0].GetIsError() ||
			req.GetTools()[0].GetInputSchemaJson() != `{"type":"object"}` {
			t.Errorf("request: %v", &req)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"content":[{"text":{"text":"好"}}],"toolCalls":[{"capability":"note","argumentsJson":"{}"}],` +
			`"state":"AQI=","stateVersion":"v2","reportedUsage":[{"model":"x/y","usage":{"inputTokens":"5"}}],"futureField":1}`))
	})
	got, err := c.Decide(context.Background(), step(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if model.Text(got.Content) != "好" || len(got.ToolCalls) != 1 || string(got.State) != "\x01\x02" || got.StateVersion != "v2" ||
		len(got.Reported) != 1 || got.Reported[0].Usage.GetInputTokens() != 5 {
		t.Fatalf("reply %+v", got)
	}
}

func TestDecideNDJSON(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte(`{"delta":{"text":"好"}}` + "\n" + `{"delta":{"reasoning":"想"}}` + "\n\n" +
			`{"response":{"content":[{"text":{"text":"好的"}}]}}` + "\n"))
	})
	var deltas []model.Delta
	got, err := c.Decide(context.Background(), step(), func(d model.Delta) { deltas = append(deltas, d) })
	if err != nil {
		t.Fatal(err)
	}
	if model.Text(got.Content) != "好的" || len(deltas) != 2 || deltas[0].Text != "好" || deltas[1].Reasoning != "想" {
		t.Fatalf("reply %+v deltas %+v", got, deltas)
	}
}

// 流式缺少最后一行、最后一行之后还有内容、状态码不是 200、无法解析：这一步失败（ADR-0056、ADR-0062 第 4 条）。
// 错误信息不含回答内容。
func TestDecideFailures(t *testing.T) {
	for name, h := range map[string]http.HandlerFunc{
		"no response line": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"delta":{"text":"秘密"}}` + "\n"))
		},
		"line after response": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(`{"response":{}}` + "\n" + `{"delta":{"text":"秘密"}}` + "\n"))
		},
		"status": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "秘密", http.StatusBadGateway) },
		"unparsable": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"content":"秘密"}`))
		},
		"redirect": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://example.invalid/", http.StatusFound)
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := client(t, h).Decide(context.Background(), step(), nil)
			if err == nil || strings.Contains(err.Error(), "秘密") {
				t.Fatalf("err %v", err)
			}
		})
	}
}

func TestRegistry(t *testing.T) {
	r := NewRegistry([]Server{{Name: "plan", BusinessLine: "bl", URL: "http://x"}}, nil)
	if _, err := r.Loop("other", "plan"); !errors.Is(err, runtime.ErrLoopNotRegistered) {
		t.Fatalf("other business line: %v", err)
	}
	if _, err := r.Loop("bl", "plan"); err != nil {
		t.Fatal(err)
	}
}

func TestLoadDir(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("LOOP_TOKEN", "secret")
	write("a.yaml", "name: plan\nbusiness_line: bl\nurl: https://loop.example\nheaders: {Authorization: \"Bearer ${LOOP_TOKEN}\"}\n")
	write("b.yaml", "name: plan\nbusiness_line: other\nurl: https://loop.example\n")
	got, err := LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Headers["Authorization"] != "Bearer secret" || got[0].Timeout != DefaultTimeout {
		t.Fatalf("servers %+v", got)
	}
	write("c.yaml", "name: plan\nbusiness_line: bl\nurl: https://dup.example\n")
	if _, err := LoadDir(dir); err == nil {
		t.Fatal("duplicate (business_line, name) accepted")
	}
	if _, err := parse([]byte("name: plan\nbusiness_line: bl\nurl: https://x\nheaders: {A: \"${UNSET_LOOP_VAR}\"}\n"), os.Getenv); err == nil {
		t.Fatal("unset header variable accepted")
	}
	if _, err := parse([]byte("name: plan\nbusiness_line: bl\nurl: https://x\nmodel: m\n"), os.Getenv); err == nil {
		t.Fatal("unknown field accepted")
	}
}

// 超过上限的流式回答报错，而不是截断后照常解析；请求失败的错误不含登记的地址（会进入 RunFailed 原因）。
func TestDecideLimitsAndErrors(t *testing.T) {
	big := client(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
		line := []byte(`{"delta":{"text":"` + strings.Repeat("x", 1<<20) + `"}}` + "\n")
		for range 5 {
			_, _ = w.Write(line)
		}
		_, _ = w.Write([]byte(`{"response":{}}` + "\n"))
	})
	if _, err := big.Decide(context.Background(), step(), nil); !errors.Is(err, errTooLarge) {
		t.Fatalf("oversized stream: %v", err)
	}
	r := NewRegistry([]Server{{Name: "plan", BusinessLine: "bl", URL: "http://127.0.0.1:1/secret-path"}}, nil)
	l, _ := r.Loop("bl", "plan")
	if l.(*Client).Server.Timeout != DefaultTimeout {
		t.Fatal("registry left a zero timeout")
	}
	_, err := l.Decide(context.Background(), step(), nil)
	if err == nil || strings.Contains(err.Error(), "secret-path") || strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("request failure: %v", err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("superseded")
	cancel(cause)
	if _, err := l.Decide(ctx, step(), nil); !errors.Is(err, cause) {
		t.Fatalf("cancel cause lost: %v", err)
	}
}

type wireTransport func(*http.Request) (*http.Response, error)

func (f wireTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDecideWireInProcess(t *testing.T) {
	c := &Client{Server: Server{URL: "http://loop.test", Headers: map[string]string{"Authorization": "Bearer transport"}},
		HTTP: &http.Client{Transport: wireTransport(func(req *http.Request) (*http.Response, error) {
			raw, err := io.ReadAll(req.Body)
			step := &v1.LoopStepRequest{}
			if err != nil || protojson.Unmarshal(raw, step) != nil || step.GetStepToken() != "bound-token" ||
				req.Header.Get("Authorization") != "Bearer transport" {
				t.Fatalf("unexpected v1 wire request: %v", err)
			}
			w := httptest.NewRecorder()
			w.Header().Set("Content-Type", ndjson)
			_, _ = w.WriteString("{\"delta\":{\"text\":\"draft\"}}\n{\"response\":{\"content\":[{\"text\":{\"text\":\"done\"}}]}}\n")
			return w.Result(), nil
		})}}
	var draft string
	p, err := c.DecideWire(t.Context(), &v1.LoopStepRequest{StepToken: "bound-token"}, func(d model.Delta) { draft += d.Text })
	if err != nil || draft != "draft" || model.Text(p.GetContent()) != "done" {
		t.Fatalf("v1 response = %v, delta = %q, err = %v", p, draft, err)
	}
}

func TestProtocolV2ParsingAndRegistry(t *testing.T) {
	srv, err := parse([]byte("name: companion\nbusiness_line: biz\nprotocol: v2\nurl: https://v2.example\ndebounce: 25ms\n"), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if !srv.IsV2() || srv.MaxBarrierRetries != DefaultMaxBarrierRetries || srv.Debounce != 25*time.Millisecond {
		t.Fatalf("unexpected v2 server: %+v", srv)
	}

	v1Srv, err := parse([]byte("name: legacy\nbusiness_line: biz\nurl: https://v1.example\n"), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if v1Srv.IsV2() || v1Srv.Protocol != ProtocolV1 {
		t.Fatalf("expected v1 default, got %+v", v1Srv)
	}

	for _, bad := range []string{
		"name: bad\nbusiness_line: biz\nprotocol: v3\nurl: https://x\n",
		"name: bad\nbusiness_line: biz\nprotocol: v2\nmax_barrier_retries: -1\nurl: https://x\n",
		"name: bad\nbusiness_line: biz\nprotocol: v2\ndebounce: -5ms\nurl: https://x\n",
	} {
		if _, err := parse([]byte(bad), os.Getenv); err == nil {
			t.Fatalf("accepted invalid config:\n%s", bad)
		}
	}

	reg := NewRegistry([]Server{srv, v1Srv}, nil)
	if _, err := reg.Loop("biz", "companion"); !errors.Is(err, runtime.ErrLoopNotRegistered) {
		t.Fatalf("expected v1 Loop() to reject v2 registration, got %v", err)
	}
	if _, err := reg.Loop("biz", "legacy"); err != nil {
		t.Fatalf("v1 Loop() rejected legacy registration: %v", err)
	}
	if len(reg.Servers()) != 2 {
		t.Fatalf("expected both servers returned from Servers(), got %d", len(reg.Servers()))
	}
}

func TestLoadDirExpandsLoopURL(t *testing.T) {
	t.Setenv("YANSHI_TEST_LOOP_ORIGIN", "https://internal.example")
	t.Setenv("YANSHI_TEST_LOOP_PATH", "decide")
	t.Setenv("YANSHI_TEST_LOOP_BAD_ORIGIN", "https://bad host/x")
	t.Setenv("YANSHI_TEST_LOOP_EMPTY", "")
	for _, tc := range []struct {
		name, input, want, problem string
	}{
		{name: "expanded", input: "${YANSHI_TEST_LOOP_ORIGIN}/${YANSHI_TEST_LOOP_PATH}", want: "https://internal.example/decide"},
		{name: "missing", input: "${YANSHI_TEST_LOOP_ORIGIN}/${YANSHI_TEST_LOOP_UNSET}", problem: "YANSHI_TEST_LOOP_UNSET"},
		{name: "empty", input: "${YANSHI_TEST_LOOP_ORIGIN}/${YANSHI_TEST_LOOP_EMPTY}", problem: "YANSHI_TEST_LOOP_EMPTY"},
		{name: "invalid expanded host", input: "${YANSHI_TEST_LOOP_BAD_ORIGIN}", problem: "YANSHI_TEST_LOOP_BAD_ORIGIN"},
		{name: "unchanged static host validation", input: "https://bad host/x", want: "https://bad host/x"},
		{name: "literal", input: "https://literal.example/$YANSHI_TEST_LOOP_PATH", want: "https://literal.example/$YANSHI_TEST_LOOP_PATH"},
		{name: "default syntax", input: "${YANSHI_TEST_LOOP_ORIGIN}/${YANSHI_TEST_LOOP_PATH:-backup}", problem: "invalid"},
		{name: "nested syntax", input: "${YANSHI_TEST_LOOP_ORIGIN}/${${YANSHI_TEST_LOOP_PATH}}", problem: "invalid"},
		{name: "original URL validation", input: "${YANSHI_TEST_LOOP_PATH}", problem: "http(s) url"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, "loop.yaml")
			input := "name: plan\nbusiness_line: demo\nurl: '" + tc.input + "'\n"
			if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := LoadDir(dir)
			if tc.problem != "" {
				if err == nil || !strings.Contains(err.Error(), tc.problem) || !strings.Contains(err.Error(), file) || (strings.Contains(err.Error(), "internal.example") || strings.Contains(err.Error(), "bad host")) {
					t.Fatalf("LoadDir error = %v, want %q and the file path without expanded values", err, tc.problem)
				}
				return
			}
			if err != nil || len(got) != 1 || got[0].URL != tc.want {
				t.Fatalf("LoadDir = %+v, %v, want URL %q", got, err, tc.want)
			}
		})
	}
}

func TestDeviceResultsRegistration(t *testing.T) {
	const base = "name: plan\nbusiness_line: bl\nurl: https://loop.example\n"
	for _, invalid := range []string{"device_results: ['pc__*']", "device_results: [agent__work]", "device_results: [sandbox__work]", "device_results: [mcp_crm__work]", "device_results: [read_file]", "protocol: v2\ndevice_results: [pc__work]"} {
		if _, err := parse([]byte(base+invalid), os.Getenv); err == nil {
			t.Errorf("接受无效配置 %q", invalid)
		}
	}
	s, err := parse([]byte(base+"device_results: [pc__read_file]"), os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry([]Server{s}, nil)
	if len(registry.DeviceResults("other", "plan")) != 0 || len(registry.DeviceResults("bl", "other")) != 0 {
		t.Fatal("授权跨登记生效")
	}
	s.DeviceResults[0] = "changed"
	registry.Servers()[0].DeviceResults[0] = "changed"
	registry.DeviceResults("bl", "plan")[0] = "changed"
	if got := registry.DeviceResults("bl", "plan"); len(got) != 1 || got[0] != "pc__read_file" {
		t.Fatalf("登记被更改 %q", got)
	}
}
