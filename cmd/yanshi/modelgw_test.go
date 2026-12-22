package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/app"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/extloop"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/model/openaicompat"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

type modelGatewayFixture struct {
	core   *app.Core
	agents *agentdef.Registry
	st     *session.State
	clk    *clock.Fake
	h      http.Handler
}

func newModelGatewayFixture(t *testing.T, provider model.Provider) *modelGatewayFixture {
	t.Helper()
	return newModelGatewayFixtureForRef(t, provider, "test/chat")
}

func newModelGatewayFixtureForRef(t *testing.T, provider model.Provider, ref string) *modelGatewayFixture {
	t.Helper()
	clk := clock.NewFake(time.Now())
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.GenerateKey(auth.PurposeStepToken, "biz", "test-step"); err != nil {
		t.Fatal(err)
	}
	def := &agentdef.Def{Name: "agent", Version: "1", Model: ref, Context: agentdef.Context{SummaryModel: "test/summary"}}
	agents, err := agentdef.NewRegistry(def)
	if err != nil {
		t.Fatal(err)
	}
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{Clock: clk, IDs: ids.Sequential, KernelKeys: keys, Agents: agents, Model: provider,
		ASRModel: "test/asr", TTSModel: "test/tts", Moderator: moderation.Mock{},
		Meter: &usage.Meter{Store: stores.Usage, Prices: &usage.PriceList{}}})
	sid, err := core.Store.IDs.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	st := &session.State{SessionID: sid}
	if err := core.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user", Agent: def.Ref()}}},
		executionEpoch(1)); err != nil {
		t.Fatal(err)
	}
	return &modelGatewayFixture{core: core, agents: agents, st: st, clk: clk,
		h: (&httpapi.Server{ModelEndpoint: core.LoopModels, LoopModels: core.LoopModels}).Handler()}
}

func executionEpoch(epoch uint64) *v1.Event {
	return &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: epoch, BizVersion: "1"}}}
}

func (f *modelGatewayFixture) token(t *testing.T) string {
	t.Helper()
	req, err := f.core.Service.BuildDecideRequest(t.Context(), f.st, "exec")
	if err != nil {
		t.Fatal(err)
	}
	return req.GetStepToken()
}

func (f *modelGatewayFixture) post(ctx context.Context, path, token, body, generation string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	if generation != "" {
		req.Header.Set(extloop.StreamGenerationHeader, generation)
	}
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

const modelChat = "/v1/model/chat/completions"

type testModel func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error)

func (f testModel) Generate(ctx context.Context, r *model.Request, delta func(model.Delta)) (*model.Response, error) {
	return f(ctx, r, delta)
}

type modelDeadlineDeletions struct{ lifecycle.Deletions }

func (d modelDeadlineDeletions) Get(ctx context.Context, id string) (*lifecycle.Tombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d.Deletions.Get(ctx, id)
}

type modelMeterStore struct {
	usage.Store
	record func(context.Context, *usage.Entry) error
}

func (s modelMeterStore) Record(ctx context.Context, entry *usage.Entry) error {
	return s.record(ctx, entry)
}

func TestModelGatewayStepDeadlineDuringMeteringReturnsTimeout(t *testing.T) {
	// 提供商成功返回，或连同用量返回模型超时；两种情况下步令牌都在计量期间到期，端点保持基线的 504。
	for _, tc := range []struct {
		name string
		err  error
	}{{"provider_ok", nil}, {"provider_timeout_with_usage", model.ErrTimeout}} {
		t.Run(tc.name, func(t *testing.T) { testStepDeadlineDuringMetering(t, tc.err) })
	}
}

func testStepDeadlineDuringMetering(t *testing.T, providerErr error) {
	var callCtx context.Context
	f := newModelGatewayFixture(t, testModel(func(ctx context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		if err := ctx.Err(); err != nil {
			t.Fatalf("提供商返回前调用已到期：%v", err)
		}
		callCtx = ctx
		return &model.Response{Content: model.TextBlocks("模型正文"), Usage: &v1.Usage{InputTokens: 3}}, providerErr
	}))
	g := f.core.ModelGateway
	g.Deletions = modelDeadlineDeletions{g.Deletions}
	store := g.Meter.Store
	metered := false
	g.Meter.Store = modelMeterStore{Store: store, record: func(ctx context.Context, entry *usage.Entry) error {
		select {
		case <-callCtx.Done():
			if callCtx.Err() != context.DeadlineExceeded || ctx.Err() != nil {
				t.Fatalf("调用期限 %v，计量期限 %v", callCtx.Err(), ctx.Err())
			}
		case <-ctx.Done():
			t.Fatalf("步令牌未在计量时到期：%v", ctx.Err())
		}
		metered = true
		return store.Record(ctx, entry)
	}}
	token, err := f.core.Service.KernelKeys.SignStepToken("biz", auth.StepTokenBinding{
		Audience: service.ExecutionModelAudience, SessionID: f.st.SessionID, BusinessLine: "biz", EndUser: "user", ExecID: "exec", ExecEpoch: 1,
	}, auth.KernelTokenLifetime{JTI: "short-step", IssuedAt: f.clk.Now(), ExpiresAt: time.Now().Truncate(time.Second).Add(2 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	w := f.post(t.Context(), modelChat, token, `{"model":"test/chat","messages":[{"role":"user","content":"问"}]}`, "")
	const want = `{"error":{"code":"timeout","message":"the model call failed","type":"timeout"}}` + "\n"
	if !metered || w.Code != http.StatusGatewayTimeout || w.Body.String() != want || w.Header().Get("Content-Type") != "application/json" ||
		w.Header().Get("Retry-After") != "" || w.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("计量 %v，响应 %d %s，头 %v", metered, w.Code, w.Body, w.Header())
	}
}

func TestModelGatewayPrefixBytes(t *testing.T) {
	upstreamBodies := make(chan []byte, 4)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil || r.URL.Path != "/chat/completions" {
			t.Errorf("提供商请求 %s: %v", r.URL.Path, err)
		}
		upstreamBodies <- b
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"答\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()
	provider := model.NewGateway()
	provider.Register("test", &openaicompat.Provider{BaseURL: upstream.URL, Client: upstream.Client()})
	f := newModelGatewayFixture(t, provider)
	msgs := []model.Message{
		{Role: model.RoleUser, Content: model.TextBlocks("请查")},
		{Role: model.RoleAssistant, ToolCalls: []*v1.ToolCall{{CallId: "id", Capability: "z", ArgumentsJson: "{}"}}},
		{Role: model.RoleTool, ToolCallID: "id", Content: model.TextBlocks("结果")},
	}
	tools := []model.ToolSpec{{Name: "z", Description: "最后", InputSchema: []byte(`{"type":"object"}`)}, {Name: "a", InputSchema: []byte(`{}`)}}
	req := &model.Request{Model: "test/chat", System: "系统\n指令", Messages: msgs, Tools: tools, MaxTokens: 50}
	if _, err := provider.Generate(t.Context(), req, nil); err != nil {
		t.Fatal(err)
	}
	grant := modelgw.Admission{Scope: usage.Scope{BusinessLine: "biz", EndUser: "user", SessionID: f.st.SessionID},
		AllowedModels: []string{"test/chat"}, Stream: modelgw.Stream{Key: "other", Generation: 9}}
	if _, err := f.core.ModelGateway.Generate(t.Context(), grant, req, nil); err != nil {
		t.Fatal(err)
	}
	body := `{"model":"test/chat","max_completion_tokens":50,"messages":[
		{"role":"system","content":"系统\n指令"},{"role":"user","content":"请查"},
		{"role":"assistant","tool_calls":[{"id":"id","type":"function","function":{"name":"z","arguments":"{}"}}]},
		{"role":"tool","tool_call_id":"id","content":"结果"}],
		"tools":[{"type":"function","function":{"name":"z","description":"最后","parameters":{"type":"object"}}},
			{"type":"function","function":{"name":"a","parameters":{}}}]}`
	if w := f.post(t.Context(), modelChat, f.token(t), body, "10"); w.Code != http.StatusOK {
		t.Fatalf("模型 HTTP %d: %s", w.Code, w.Body)
	}
	if len(upstreamBodies) != 3 {
		t.Fatalf("提供商收到 %d 次请求", len(upstreamBodies))
	}
	direct, local, remote := <-upstreamBodies, <-upstreamBodies, <-upstreamBodies
	if !bytes.Equal(direct, local) || !bytes.Equal(direct, remote) {
		t.Fatalf("请求有差异\n直连 %s\n同进程 %s\nHTTP %s", direct, local, remote)
	}
	checkModelUsage(t, f, map[string]int64{"test/chat": 2})
}

func checkModelUsage(t *testing.T, f *modelGatewayFixture, want map[string]int64) {
	t.Helper()
	rows, err := f.core.Stores.Usage.Report(t.Context(), usage.Query{
		BusinessLine: "biz", GroupBy: usage.ByModel, From: f.clk.Now().Add(-time.Hour), To: f.clk.Now().Add(time.Hour),
	})
	if err != nil || len(rows) != len(want) {
		t.Fatalf("计量 %v，错误 %v", rows, err)
	}
	for _, row := range rows {
		if row.Calls != want[row.Key] {
			t.Fatalf("计量 %v，预期 %v", rows, want)
		}
	}
}

func TestModelGatewayExecutionRejections(t *testing.T) {
	f := newModelGatewayFixture(t, testModel(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
		t.Error("被拒绝的请求到达提供商")
		return nil, nil
	}))
	body := `{"model":"test/chat","messages":[{"role":"user","content":"输入"}]}`
	token := f.token(t)
	legacyKeys := []extloop.TokenKey{{KID: "legacy", Secret: strings.Repeat("a", 32)}}
	f.core.LoopModels.Keys = func(string, string) ([]extloop.TokenKey, time.Duration) { return legacyKeys, time.Minute }
	legacy, err := extloop.SignStep(legacyKeys, extloop.StepClaims{
		BusinessLine: "biz", Loop: "step", SessionID: f.st.SessionID, RunID: "exec", EndUser: "user", AgentName: "agent", AgentVersion: "1",
	}, f.clk.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	expect := func(path, key, body string, code int) {
		t.Helper()
		if w := f.post(t.Context(), path, key, body, "1"); w.Code != code {
			t.Fatalf("%s HTTP %d，预期 %d: %s", path, w.Code, code, w.Body)
		}
	}
	signer, err := auth.GenerateDevKey("biz", "service")
	if err != nil {
		t.Fatal(err)
	}
	serviceToken, err := signer.Sign("yanshi", "", time.Minute, f.clk.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{modelChat, "/v1/model/speech/transcribe", "/v1/model/speech/synthesize", "/v1/model/streams/exec/cancel"} {
		expect(path, legacy, body, http.StatusUnauthorized)
		expect(path, serviceToken, body, http.StatusUnauthorized)
	}
	expect(modelChat, token, strings.Replace(body, "test/chat", "test/unlisted", 1), http.StatusBadRequest)
	if err := f.core.Store.Commit(t.Context(), f.st, executionEpoch(2)); err != nil {
		t.Fatal(err)
	}
	expect(modelChat, token, body, http.StatusUnauthorized)
	token = f.token(t)
	f.clk.Advance(time.Hour)
	expect(modelChat, token, body, http.StatusUnauthorized)
	token = f.token(t)
	if err := f.core.Service.Delete(t.Context(), f.st.SessionID, "test", ""); err != nil {
		t.Fatal(err)
	}
	expect(modelChat, token, body, http.StatusUnauthorized)
	checkModelUsage(t, f, nil)
}

type modelSpeechProvider struct{ asr, tts int }

func (p *modelSpeechProvider) Recognize(context.Context, []byte) (string, time.Duration, error) {
	p.asr++
	return "  识别  ", 1500 * time.Millisecond, nil
}

func (p *modelSpeechProvider) Synthesize(context.Context, string) ([]byte, int, error) {
	p.tts++
	return []byte{0, 0}, 24000, nil
}

func TestModelGatewayMissingGateway(t *testing.T) {
	f := newModelGatewayFixture(t, nil)
	f.core.LoopModels.Gateway = nil
	token := f.token(t)
	for _, path := range []string{
		"/v1/model/speech/transcribe", "/v1/model/speech/synthesize", "/v1/model/streams/exec/cancel",
	} {
		t.Run(path, func(t *testing.T) {
			w := f.post(t.Context(), path, token, "RIFF", "1")
			var body struct{ Code string }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusUnauthorized || body.Code != "invalid_api_key" {
				t.Fatalf("缺少网关时返回 HTTP %d: %s", w.Code, w.Body)
			}
		})
	}
}

func TestModelGatewaySpeechAndCancel(t *testing.T) {
	started := make(chan struct{})
	f := newModelGatewayFixture(t, testModel(func(ctx context.Context, _ *model.Request, _ func(model.Delta)) (*model.Response, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	speech := &modelSpeechProvider{}
	f.core.ModelGateway.Speech = speech
	f.core.ModelGateway.StreamLease = 300 * time.Millisecond
	token := f.token(t)
	w := f.post(t.Context(), "/v1/model/speech/transcribe", token, "RIFF", "1")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "识别") {
		t.Fatalf("识别 HTTP %d: %s", w.Code, w.Body)
	}
	w = f.post(t.Context(), "/v1/model/speech/synthesize", token, `{"text":"【违规测试】"}`, "1")
	if w.Code != http.StatusUnprocessableEntity || speech.tts != 0 {
		t.Fatalf("审核 HTTP %d: %s，合成调用 %d", w.Code, w.Body, speech.tts)
	}
	moderator := f.core.ModelGateway.Moderator
	f.core.ModelGateway.Moderator = nil
	w = f.post(t.Context(), "/v1/model/speech/synthesize", token, `{"text":"播报"}`, "2")
	if w.Code != http.StatusServiceUnavailable || speech.tts != 0 {
		t.Fatalf("审核不可用 HTTP %d: %s，合成调用 %d", w.Code, w.Body, speech.tts)
	}
	f.core.ModelGateway.Moderator = moderator
	w = f.post(t.Context(), "/v1/model/speech/synthesize", token, `{"text":"播报"}`, "2")
	if w.Code != http.StatusOK || !bytes.HasPrefix(w.Body.Bytes(), []byte("RIFF")) || speech.asr != 1 || speech.tts != 1 {
		t.Fatalf("合成 HTTP %d，识别 %d 次，合成 %d 次", w.Code, speech.asr, speech.tts)
	}
	checkModelUsage(t, f, map[string]int64{"test/asr": 1, "test/tts": 1})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan int, 1)
	go func() {
		w := f.post(ctx, modelChat, token, `{"model":"test/chat"}`, "3")
		done <- w.Code
	}()
	select {
	case <-started:
	case code := <-done:
		t.Fatalf("请求提前退出 %d", code)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// 请求已进入第一个网关。取消经同一 HTTP 路由交给无活跃调用、无通知的第二个网关。
	cancelEndpoint := &extloop.Endpoint{AuthorizeExecution: f.core.LoopModels.AuthorizeExecution,
		Gateway: &modelgw.Gateway{Streams: f.core.Stores.ModelStreams, Deletions: f.core.Stores.Deletions}}
	canceller := &modelGatewayFixture{h: (&httpapi.Server{ModelEndpoint: cancelEndpoint}).Handler()}
	for _, tc := range []struct {
		key, gen string
		want     int
	}{
		{"other", "3", http.StatusNotFound}, {"exec", "2", http.StatusNotFound}, {"exec", "3", http.StatusNoContent},
		{"exec", "3", http.StatusNoContent}, {"exec", "invalid", http.StatusBadRequest},
	} {
		if w := canceller.post(t.Context(), "/v1/model/streams/"+tc.key+"/cancel", token, "", tc.gen); w.Code != tc.want {
			t.Fatalf("取消 HTTP %d，预期 %d", w.Code, tc.want)
		}
	}
	select {
	case code := <-done:
		if code != http.StatusGatewayTimeout || ctx.Err() != nil {
			t.Fatalf("取消返回 HTTP %d，ctx %v", code, ctx.Err())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestL1CallsModelGateway(t *testing.T) {
	for _, ref := range []string{"test/chat", "openrouter/vendor/chat:low"} {
		t.Run(ref, func(t *testing.T) { testL1CallsModelGateway(t, ref) })
	}
}

func testL1CallsModelGateway(t *testing.T, ref string) {
	t.Helper()
	f := newModelGatewayFixtureForRef(t, testModel(func(_ context.Context, req *model.Request, _ func(model.Delta)) (*model.Response, error) {
		if req.Model != ref {
			t.Errorf("L1 模型引用 %q，期望 %q", req.Model, ref)
		}
		return &model.Response{Content: model.TextBlocks("远端"), Usage: &v1.Usage{InputTokens: 2}}, nil
	}), ref)
	requests := make(chan string, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.Path
		f.h.ServeHTTP(w, r)
	}))
	defer upstream.Close()
	logger, err := serveLogger(io.Discard, "text")
	if err != nil {
		t.Fatal(err)
	}
	mux, err := l1Mux(f.agents, upstream.URL, "", "", logger)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := f.core.ExecutionOptions(t.Context(), f.st)
	if err != nil {
		t.Fatal(err)
	}
	req, err := f.core.Service.BuildDecideRequest(t.Context(), f.st, "exec", opts)
	if err != nil {
		t.Fatal(err)
	}
	client := bridge.Client{URL: "http://l1.test", NegotiatePath: "/v1/l1/negotiate", DecidePath: "/v1/l1/decide",
		HTTP: &http.Client{Transport: l1TestTransport{mux}}, Profile: bridge.StandardProfile(bridge.TierL0Mediated)}
	p, err := client.HandleDecide(t.Context(), req)
	if err != nil || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE || len(requests) != 1 {
		t.Fatalf("L1 提案 %v，错误 %v，模型 HTTP 请求 %d 次", p, err, len(requests))
	}
	if got := <-requests; got != modelChat {
		t.Fatalf("L1 模型路径 %s", got)
	}
	checkModelUsage(t, f, map[string]int64{ref: 1})
}
