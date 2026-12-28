package speech_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

// fakeProvider 记录合成的文字。
type fakeProvider struct{ text string }

func (*fakeProvider) Recognize(_ context.Context, audio []byte) (string, time.Duration, error) {
	if string(audio) == "silence" {
		return "", 1500 * time.Millisecond, nil
	}
	return " 明早七点叫我起床。 ", 2100 * time.Millisecond, nil
}

func (p *fakeProvider) Synthesize(_ context.Context, text string) ([]byte, int, error) {
	p.text = text
	return make([]byte, 480), 24000, nil
}

func delivered(id, execID, speechText, paramsJSON string) *v2.Event {
	return &v2.Event{
		Id: id,
		Payload: &v2.Event_OutputDelivered{
			OutputDelivered: &v2.OutputDelivered{
				ExecId:     execID,
				ProposalId: "prop_" + id,
				EffectId:   "eff_" + id,
				SpeechText: speechText,
				ParamsJson: []byte(paramsJSON),
			},
		},
	}
}

type speechSelection func([]*v2.Event, string) (string, string)

func (f speechSelection) SelectSpeech(events []*v2.Event, execID string) (string, string) {
	return f(events, execID)
}

func TestTranscribeAndSpeak(t *testing.T) {
	ctx := context.Background()
	clk := clock.Real{}
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine:  "demo",
		ID:            "t1",
		Version:       "1",
		Default:       true,
		AllowedModels: []string{"echo/any"},
		Decider:       target.DeciderEndpoint{URL: "http://decider.test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	uses := usage.NewMem()
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Targets: targets,
		Limits: wiring.LimitOptions{
			Meter: &usage.Meter{
				Store:  uses,
				Prices: &usage.PriceList{Models: map[string]usage.Price{"p/asr": {Input: 1}, "p/tts": {Output: 1}}},
			},
		},
	})
	svc := k.Service
	store := k.Store
	prov := &fakeProvider{}
	sp := &speech.Service{
		Sessions: svc,
		Gateway: &modelgw.Gateway{
			Speech:    prov,
			ASRModel:  "p/asr",
			TTSModel:  "p/tts",
			IDs:       ids.Random(),
			Clock:     clk,
			Deletions: svc.Deletions,
			Meter: &usage.Meter{
				Store:  uses,
				Prices: &usage.PriceList{Models: map[string]usage.Price{"p/asr": {Input: 1}, "p/tts": {Output: 1}}},
			},
		},
	}

	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "demo", EndUser: "u1", TargetID: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Submit(ctx, sid, []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "hi"}}}})
	if err != nil {
		t.Fatal(err)
	}
	st, _ := svc.Load(ctx, sid)
	if err := store.Commit(ctx, st,
		&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "eff_out-1", AdapterId: "output", CapabilityVersion: "1"}}},
		delivered("out-1", res.ExecID, "已设好明早七点闹钟", `{}`),
		&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "eff_out-2", AdapterId: "output", CapabilityVersion: "1"}}},
		delivered("out-2", res.ExecID, "", `{}`),
	); err != nil {
		t.Fatal(err)
	}
	st, _ = svc.Load(ctx, sid)

	if text, err := sp.Transcribe(ctx, st, []byte("RIFF")); err != nil || text != "明早七点叫我起床。" {
		t.Fatalf("transcribe = %q, %v", text, err)
	}
	if text, err := sp.Transcribe(ctx, st, []byte("silence")); err != nil || text != "" {
		t.Fatalf("transcribe silence = %q, %v", text, err)
	}
	wav, err := sp.Speak(ctx, st, res.ExecID)
	if err != nil || string(wav[:4]) != "RIFF" || len(wav) != 44+480 {
		t.Fatalf("speak = %d bytes, %v", len(wav), err)
	}
	if prov.text != "已设好明早七点闹钟" {
		t.Fatalf("synthesized %q", prov.text)
	}
	if _, err := sp.Speak(ctx, st, "nope"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("speak unknown execution: %v", err)
	}
	sum, err := uses.Report(ctx, usage.Query{BusinessLine: "demo", GroupBy: usage.ByModel, From: time.Now().Add(-time.Hour), To: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	cost := map[string]int64{}
	for _, r := range sum {
		cost[r.Key] = r.Cost
	}
	// 2.1 秒与 1.5 秒各计 3、2 秒；播报 "已设好明早七点闹钟" 共 9 字。
	if cost["p/asr"] != 5 || cost["p/tts"] != 9 {
		t.Fatalf("usage = %v", cost)
	}

	limits := usage.Limits{EndUserDaily: 0.00001}
	if err := limits.Prepare(); err != nil {
		t.Fatal(err)
	}
	sp.Gateway.Quotas = &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"demo": limits}}
	prov.text = ""
	if _, err := sp.Transcribe(ctx, st, []byte("RIFF")); !errors.Is(err, usage.ErrExceeded) {
		t.Fatalf("transcribe over quota: %v", err)
	}
	if _, err := sp.Speak(ctx, st, res.ExecID); !errors.Is(err, usage.ErrExceeded) || prov.text != "" {
		t.Fatalf("speak over quota: %v", err)
	}
	if _, err := (&speech.Service{}).Transcribe(ctx, st, []byte("x")); !errors.Is(err, speech.ErrNotConfigured) {
		t.Fatalf("unconfigured: %v", err)
	}
	sp.Gateway.Quotas = nil
	sp.Selector = speechSelection(func([]*v2.Event, string) (string, string) {
		return "foreign-event", "其他会话的回复"
	})
	if _, err := sp.Speak(ctx, st, res.ExecID); !errors.Is(err, service.ErrNotFound) || prov.text != "" {
		t.Fatalf("外部来源通过复核：%v", err)
	}

	sp.Gateway.Moderator = moderation.Mock{Terms: []string{"未审核的变换"}}
	sp.Selector = speechSelection(func(events []*v2.Event, execID string) (string, string) {
		eventID, _ := (speech.DefaultSelector{}).SelectSpeech(events, execID)
		return eventID, "未审核的变换"
	})
	if _, err := sp.Speak(ctx, st, res.ExecID); !errors.Is(err, moderation.ErrRejected) || prov.text != "" {
		t.Fatalf("变换文本绕过审核：%v", err)
	}
}

func withHistory(t *testing.T, st *session.State, events ...*v2.Event) *service.Service {
	t.Helper()
	log := memlog.New()
	seq, err := log.Append(t.Context(), lifecycle.SessionOnly(st.SessionID), 0, nil, events...)
	if err != nil {
		t.Fatal(err)
	}
	st.Seq = seq
	return &service.Service{Store: &session.Store{Log: log}}
}

func TestSpeakSelectsOnlyDeliveredSpeechText(t *testing.T) {
	const execID = "exec_1"
	e := delivered("out-1", execID, "", `{"speech_text":"只读朗读字段","text":"普通文本","extra":"private"}`)
	e.SessionId = "private"
	e.Envelope = &v2.EventEnvelope{BusinessLine: "private"}
	st := &session.State{
		SessionID:  "private",
		Created:    &v2.SessionCreated{BusinessLine: "private", EndUser: "user"},
		Executions: session.NewExecutionIndex(session.Execution{ExecID: execID}),
	}
	provider := &fakeProvider{}
	sp := &speech.Service{
		Sessions: withHistory(t, st, e),
		Gateway:  &modelgw.Gateway{Speech: provider, TTSModel: "p/tts"},
		Selector: speechSelection(func(events []*v2.Event, exec string) (string, string) {
			want := &v2.Event{
				Id: "out-1",
				Payload: &v2.Event_OutputDelivered{
					OutputDelivered: &v2.OutputDelivered{ExecId: execID, SpeechText: "只读朗读字段"},
				},
			}
			if exec != execID || len(events) != 1 || !proto.Equal(events[0], want) {
				t.Error("朗读选择器收到了事件 ID、Exec ID、SpeechText 以外的数据")
			}
			return (speech.DefaultSelector{}).SelectSpeech(events, exec)
		}),
	}
	if _, err := sp.Speak(t.Context(), st, execID); err != nil || provider.text != "只读朗读字段" {
		t.Fatalf("朗读文本 = %q，错误 %v", provider.text, err)
	}
}

func TestSpeakRejectsSupersededExecution(t *testing.T) {
	const execID = "original"
	input := []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "redo test"}}}}
	events := []*v2.Event{
		{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{Target: &v2.TargetRef{TargetId: "t1", Version: "1"}}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: execID, Input: input}}},
		{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: "eff_old-out", AdapterId: "output", CapabilityVersion: "1"}}},
		delivered("old-out", execID, "旧回复", `{}`),
		{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{ExecId: execID, ProposalId: "prop_done", StateRev: 1, ConsumedSeq: 2, ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "replacement", RedoOf: execID, Input: input}}},
	}
	for i, e := range events {
		e.Seq, e.Time = uint64(i+1), timestamppb.New(time.Unix(int64(i), 0))
	}
	st, err := session.Reduce(events)
	if err != nil {
		t.Fatal(err)
	}
	provider := &fakeProvider{}
	selected := false
	sp := &speech.Service{
		Gateway: &modelgw.Gateway{Speech: provider, TTSModel: "p/tts"},
		Selector: speechSelection(func(events []*v2.Event, exec string) (string, string) {
			selected = true
			return (speech.DefaultSelector{}).SelectSpeech(events, exec)
		}),
	}
	if _, err := sp.Speak(t.Context(), st, execID); !errors.Is(err, service.ErrConflict) || selected || provider.text != "" {
		t.Fatalf("被替代执行应在朗读选择前返回冲突，错误 %v，选择器已调用 %t，提供商已调用 %t",
			err, selected, provider.text != "")
	}
}

func TestSpeakDeliveredTextFallback(t *testing.T) {
	provider := &fakeProvider{}
	sp := &speech.Service{
		Gateway: &modelgw.Gateway{Speech: provider, TTSModel: "p/tts", Moderator: moderation.Mock{}},
	}
	st := &session.State{
		SessionID:  "s",
		Created:    &v2.SessionCreated{BusinessLine: "biz", EndUser: "u"},
		Executions: session.NewExecutionIndex(session.Execution{ExecID: "e"}),
	}
	sp.Sessions = withHistory(t, st, delivered("delivered", "e", "", `{"text":"已交付","extra":"不可朗读"}`),
		&v2.Event{Id: "blocked", Payload: &v2.Event_OutputBlocked{OutputBlocked: &v2.OutputBlocked{ExecId: "e", Reason: "blocked"}}})
	if _, err := sp.Speak(t.Context(), st, "e"); err != nil || provider.text != "已交付" {
		t.Fatalf("text=%q err=%v", provider.text, err)
	}
}

type changeDuringReview func() error

func (f changeDuringReview) Check(context.Context, moderation.Request) (moderation.Verdict, error) {
	return moderation.Verdict{}, f()
}

func TestSpeakRechecksAfterReview(t *testing.T) {
	ctx := t.Context()
	provider := &fakeProvider{}
	st := &session.State{
		SessionID:  "s",
		Created:    &v2.SessionCreated{BusinessLine: "biz", EndUser: "u"},
		Executions: session.NewExecutionIndex(session.Execution{ExecID: "e"}),
	}
	svc := withHistory(t, st, delivered("delivered", "e", "allowed", `{}`))
	svc.Deletions = lifecycle.NewMemDeletions()
	sp := &speech.Service{Sessions: svc, Gateway: &modelgw.Gateway{Speech: provider, TTSModel: "p/tts", Deletions: svc.Deletions,
		Moderator: changeDuringReview(func() error {
			_, err := svc.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "gone", RequestedAt: time.Now()})
			return err
		})}}
	if _, err := sp.Speak(ctx, st, "e"); !errors.Is(err, service.ErrNotFound) || provider.text != "" {
		t.Fatalf("speech after erasure: sent=%t, err=%v", provider.text != "", err)
	}
}

func TestSpeakRejectsBeforeReview(t *testing.T) {
	provider := &fakeProvider{}
	st := &session.State{
		SessionID:       "s",
		Created:         &v2.SessionCreated{BusinessLine: "biz", EndUser: "u"},
		CreatedEnvelope: &v2.EventEnvelope{DataLabels: []string{"sensitivity:private"}},
		Executions:      session.NewExecutionIndex(session.Execution{ExecID: "e"}),
	}
	svc := withHistory(t, st, delivered("delivered", "e", "private", `{}`))
	svc.AcceptRelay = func(context.Context, string, string) (bool, error) { return true, nil }
	reviewed := false
	sp := &speech.Service{Sessions: svc, Gateway: &modelgw.Gateway{Speech: provider, TTSModel: "p/tts",
		Moderator: changeDuringReview(func() error { reviewed = true; return nil })}}
	if _, err := sp.Speak(t.Context(), st, "e"); !errors.Is(err, policy.ErrDenied) || reviewed || provider.text != "" {
		t.Fatalf("protected speech: reviewed=%t sent=%t, err=%v", reviewed, provider.text != "", err)
	}
}
