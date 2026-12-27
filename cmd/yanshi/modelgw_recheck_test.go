package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type modelRequestBody struct {
	*strings.Reader
	onRead func()
}

func (r *modelRequestBody) Read(p []byte) (int, error) {
	if fn := r.onRead; fn != nil {
		r.onRead = nil
		fn()
	}
	return r.Reader.Read(p)
}

type stepRiskCheck func() error

func (check stepRiskCheck) TightenDisclosure(_ context.Context, _ policy.DisclosureRequest, current policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return current, check()
}

type stepModerator func()

func (m stepModerator) Check(context.Context, moderation.Request) (moderation.Verdict, error) {
	m()
	return moderation.Verdict{}, nil
}

func TestModelGatewayRechecksBeforeDisclosure(t *testing.T) {
	for _, route := range []struct{ path, body string }{
		{modelChat, `{"model":"test/chat","stream":true,"messages":[{"role":"user","content":"private-body"}]}`},
		{"/v2/model/speech/transcribe", "private-body"},
		{"/v2/model/speech/synthesize", `{"text":"private-body"}`},
	} {
		for _, mode := range []string{"epoch", "denied", "during_check", "changed_view"} {
			t.Run(strings.TrimPrefix(route.path, "/v2/model/")+"/"+mode, func(t *testing.T) {
				ctx := t.Context()
				var provider, moderator int
				f := newModelGatewayFixture(t, testModel(func(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
					provider++
					return &model.Response{Content: model.TextBlocks("reply")}, nil
				}))
				voice := &modelSpeechProvider{}
				f.kernel.ModelGateway.Speech = voice
				f.kernel.ModelGateway.Moderator = stepModerator(func() { moderator++ })
				changeEpoch := func() {
					if err := f.kernel.Store.Commit(ctx, f.st, executionEpoch(2)); err != nil {
						t.Fatal(err)
					}
				}
				reader := &modelRequestBody{Reader: strings.NewReader(route.body), onRead: func() {
					// 入口验签已通过。读正文时换代、权限源不可用，或风控复查期间发生换代。
					if mode == "epoch" {
						changeEpoch()
						return
					}
					if mode == "changed_view" {
						input := &v2.InputAccepted{ExecId: "exec", InputId: "new", Steered: true}
						if err := f.kernel.Store.Commit(ctx, f.st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: input}}); err != nil {
							t.Fatal(err)
						}
						return
					}
					f.kernel.Service.Policy.Hooks = []policy.RiskHook{stepRiskCheck(func() error {
						if mode == "denied" {
							return errors.New("private-authority")
						}
						changeEpoch()
						return nil
					})}
				}}
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, route.path, reader)
				req.Header.Set("Authorization", "Bearer "+f.token(t))
				req.Header.Set(modelapi.StreamGenerationHeader, "1")
				w := httptest.NewRecorder()
				f.h.ServeHTTP(w, req)
				if reader.onRead != nil || w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), "private-") {
					t.Errorf("recheck returned HTTP %d", w.Code)
				}
				if provider+moderator+voice.asr+voice.tts != 0 {
					t.Errorf("disclosed after losing authority: chat=%d moderator=%d asr=%d tts=%d", provider, moderator, voice.asr, voice.tts)
				}
				checkModelUsage(t, f, nil)
			})
		}
	}
}

func TestModelGatewayRechecksAfterModeration(t *testing.T) {
	f := newModelGatewayFixture(t, nil)
	ctx := t.Context()
	voice := &modelSpeechProvider{}
	f.kernel.ModelGateway.Speech = voice
	var calls int
	f.kernel.ModelGateway.Moderator = stepModerator(func() {
		calls++
		if err := f.kernel.Store.Commit(ctx, f.st, executionEpoch(2)); err != nil {
			t.Fatal(err)
		}
	})
	rec := f.post(ctx, "/v2/model/speech/synthesize", f.token(t), `{"text":"private-body"}`, "1")
	if calls != 1 || rec.Code != http.StatusUnauthorized || voice.tts != 0 {
		t.Errorf("moderator=%d status=%d tts=%d", calls, rec.Code, voice.tts)
	}
	key := modelstream.Key{Key: "exec", SessionID: f.st.SessionID, ExecID: "exec", Epoch: 1, Generation: 1}
	row, err := f.kernel.Stores.ModelStreams.Get(ctx, key)
	if err != nil || row.Evidence != modelstream.NotStarted || row.Usage != nil {
		t.Fatalf("unexpected provider evidence: %v, %v", row.Evidence, err)
	}
	checkModelUsage(t, f, nil)
}
