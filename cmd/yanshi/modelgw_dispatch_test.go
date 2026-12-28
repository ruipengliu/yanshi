package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

const privateChat = `{"model":"test/chat","messages":[{"role":"user","content":"private-request"}]}`
const privateChatStream = `{"model":"test/chat","stream":true,"messages":[{"role":"user","content":"private-request"}]}`

func (f *modelGatewayFixture) streamRecord(t *testing.T) modelstream.Record {
	t.Helper()
	key := modelstream.Key{Key: "exec", SessionID: f.st.SessionID, ExecID: "exec", Epoch: 1, Generation: 1}
	row, err := f.kernel.Stores.ModelStreams.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func (f *modelGatewayFixture) denyModelHistory() {
	f.kernel.Service.Policy.Hooks = []policy.RiskHook{stepRiskCheck(func() error {
		return errors.New("private-authority")
	})}
}

func TestModelGatewayRechecksExactSnapshot(t *testing.T) {
	for _, phase := range []string{"before_body", "during_body"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			f := newModelGatewayFixture(t, testModel(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
				t.Error("provider called with withdrawn snapshot")
				return &model.Response{}, nil
			}))
			f.kernel.Artifacts.Blobs = artifact.NewMemBlobs()
			sid := f.st.SessionID
			snapshot, err := f.kernel.Artifacts.PutExactSnapshot(ctx, sid, []byte("private-checkpoint"))
			if err != nil {
				t.Fatal(err)
			}
			if err := f.kernel.Store.Commit(ctx, f.st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
				ExecId: "exec", InputId: "steer", Input: model.TextBlocks("input"), Steered: true,
			}}}, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: "exec", ExecEpoch: 1, StateRev: 1, ProposalId: "checkpoint", ConsumedSeq: f.st.Seq, ExactSnapshotArtifactRef: snapshot,
			}}}); err != nil {
				t.Fatal(err)
			}
			token := f.token(t)
			revoke := func() {
				id, valid := artifact.ParseURI(snapshot)
				if !valid {
					t.Fatal("invalid snapshot URI")
				}
				if _, err := f.kernel.Stores.Revocations.Revoke(ctx, revocation.Record{
					Key:       revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "artifact", ID: id},
					SessionID: sid, MinValidEpoch: 1, RevokedAt: f.clk.Now(), UpdatedAt: f.clk.Now(),
				}); err != nil {
					t.Fatal(err)
				}
			}
			if phase == "before_body" {
				revoke()
			}
			body := &modelRequestBody{Reader: strings.NewReader(privateChat), onRead: func() {
				if phase == "during_body" {
					revoke()
				}
			}}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, modelChat, body)
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set(modelapi.StreamGenerationHeader, "1")
			rec := httptest.NewRecorder()
			f.h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized || (body.onRead == nil) != (phase == "during_body") || strings.Contains(rec.Body.String(), "private-") {
				t.Errorf("withdrawn snapshot: status=%d read=%v", rec.Code, body.onRead == nil)
			}
			if phase == "during_body" && f.streamRecord(t).Evidence != modelstream.NotStarted {
				t.Error("missing not-started evidence")
			}
			checkModelUsage(t, f, nil)
		})
	}
}

func TestModelGatewayRechecksOnRetry(t *testing.T) {
	gateway := model.NewGateway()
	f := newModelGatewayFixture(t, gateway)
	var attempts int
	gateway.Register("test", &model.Guard{Name: "test", Limits: model.Limits{Retries: 2, Backoff: time.Nanosecond}, Provider: testModel(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
		attempts++
		f.denyModelHistory()
		return nil, &model.ProviderError{Status: http.StatusTooManyRequests}
	})})
	rec := f.post(t.Context(), modelChat, f.token(t), privateChat, "1")
	if rec.Code != http.StatusUnauthorized || attempts != 1 || strings.Contains(rec.Body.String(), "private-") {
		t.Errorf("revoked retry: status=%d attempts=%d", rec.Code, attempts)
	}
	row := f.streamRecord(t)
	if row.Evidence != "" || row.Status != modelstream.Unknown || row.Usage != nil {
		t.Errorf("failed attempt evidence=%v has usage=%t", row.Evidence, row.Usage != nil)
	}
	checkModelUsage(t, f, nil)
}

func TestModelGatewayRechecksDelivery(t *testing.T) {
	for _, phase := range []string{"first_delta", "next_delta", "stream_tail", "non_stream"} {
		t.Run(phase, func(t *testing.T) {
			gateway := model.NewGateway()
			f := newModelGatewayFixture(t, gateway)
			const prefix = "permitted"
			stream := phase != "non_stream"
			hasPrefix := phase == "next_delta" || phase == "stream_tail"
			gateway.Register("test", testModel(func(ctx context.Context, _ *model.Request, send func(model.Delta)) (*model.Response, error) {
				if hasPrefix {
					send(model.Delta{Text: prefix})
				}
				f.denyModelHistory()
				if stream && phase != "stream_tail" {
					send(model.Delta{Text: "private-delta", Reasoning: "private-reasoning"})
					if ctx.Err() == nil {
						t.Error("denial did not cancel upstream")
					}
					// 提供商可忽略取消继续返回；恢复授权也不能让已中断的流重新交付。
					f.kernel.Service.Policy.Hooks = nil
					send(model.Delta{Text: "private-late"})
				}
				return &model.Response{Content: model.TextBlocks("private-final"), Usage: &v2.Usage{InputTokens: 9, OutputTokens: 3}}, nil
			}))
			body := privateChat
			if stream {
				body = privateChatStream
			}
			rec := f.post(t.Context(), modelChat, f.token(t), body, "1")
			want := http.StatusUnauthorized
			if hasPrefix {
				want = http.StatusOK
			}
			wire := rec.Body.String()
			if rec.Code != want || strings.Contains(wire, prefix) != hasPrefix || strings.Contains(wire, "private-") || strings.Contains(wire, "[DONE]") || !strings.Contains(wire, "invalid_api_key") {
				t.Errorf("delivery after revocation: status=%d prefix=%t leaked=%t", rec.Code, strings.Contains(wire, prefix), strings.Contains(wire, "private-"))
			}
			row := f.streamRecord(t)
			if row.Status != modelstream.Ended || row.Evidence != modelstream.ProviderCompleted || row.Usage != nil {
				t.Errorf("completed provider evidence=%v has usage=%t", row.Evidence, row.Usage != nil)
			}
			checkModelUsage(t, f, map[string]int64{"test/chat": 1})
		})
	}
}

type revokedSpeech struct{ revoke func() }

func (p revokedSpeech) Recognize(context.Context, []byte) (string, time.Duration, error) {
	p.revoke()
	return "private-transcript", time.Second, nil
}

func (p revokedSpeech) Synthesize(context.Context, string) ([]byte, int, error) {
	p.revoke()
	return []byte("private-audio"), 24000, nil
}

func TestModelSpeechRechecksDelivery(t *testing.T) {
	for _, tc := range []struct{ op, body, model string }{
		{"transcribe", "private-audio", "test/asr"},
		{"synthesize", `{"text":"private-text"}`, "test/tts"},
	} {
		t.Run(tc.op, func(t *testing.T) {
			f := newModelGatewayFixture(t, nil)
			f.kernel.ModelGateway.Speech = revokedSpeech{revoke: f.denyModelHistory}
			rec := f.post(t.Context(), "/v2/model/speech/"+tc.op, f.token(t), tc.body, "1")
			if rec.Code != http.StatusUnauthorized || strings.Contains(rec.Body.String(), "private-") {
				t.Errorf("response after revocation: status=%d", rec.Code)
			}
			row := f.streamRecord(t)
			if row.Status != modelstream.Ended || row.Evidence != modelstream.ProviderCompleted || row.Usage != nil {
				t.Errorf("expected settled usage, evidence=%v", row.Evidence)
			}
			checkModelUsage(t, f, map[string]int64{tc.model: 1})
		})
	}
}

func TestModelGatewayLeasesStreamingDeltasAndPreDBRateLimit(t *testing.T) {
	f := newModelGatewayFixture(t, testModel(func(_ context.Context, _ *model.Request, send func(model.Delta)) (*model.Response, error) {
		for range 200 {
			send(model.Delta{Text: "x"})
		}
		return &model.Response{Content: model.TextBlocks("done"), Usage: &v2.Usage{InputTokens: 5, OutputTokens: 200}}, nil
	}))
	origAuth := f.rt.Models.AuthorizeExecution
	var authCalls int
	f.rt.Models.AuthorizeExecution = func(ctx context.Context, token string) (modelapi.ExecutionModelGrant, error) {
		authCalls++
		return origAuth(ctx, token)
	}
	token := f.token(t)
	rec := f.post(t.Context(), modelChat, token, privateChatStream, "1")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("streaming failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	// 入口 1 次 + startProvider 1 次 + 结束 1 次 = 3 次，绝不能随 200 个 token 线性膨胀。
	if authCalls > 3 {
		t.Fatalf("AuthorizeExecution called %d times over 200 streamed tokens, want <= 3", authCalls)
	}

	// 验证限流在读库鉴权前拦截（AuthorizeExecution 0 次额外调用）。
	beforeLimit := authCalls
	f.rt.Models.AllowRequest = func(string, string) bool { return false }
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, modelChat, strings.NewReader(privateChat))
	req.Header.Set("Authorization", "Bearer "+token)
	limitRec := httptest.NewRecorder()
	f.rt.Models.ServeExecutionChat(limitRec, req)
	if limitRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on rate limit, got %d %s", limitRec.Code, limitRec.Body.String())
	}
	if authCalls != beforeLimit {
		t.Fatalf("rate-limited request invoked AuthorizeExecution %d times, want 0", authCalls-beforeLimit)
	}
}

