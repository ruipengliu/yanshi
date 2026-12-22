package speech_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/readaloud"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/moderation"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/speech"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue/memqueue"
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

func reply(run, text string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: run, Attempt: 1, Content: model.TextBlocks(text)}}}
}

type speechSelection func([]*v1.Event, string) (string, string)

func (f speechSelection) SelectSpeech(events []*v1.Event, runID string) (string, string) {
	return f(events, runID)
}

// 识别返回去掉首尾空白的文字、按秒（向上取整）计量；播报读 Run 最后一条有文字的输出，去掉 Markdown 记号、按字计量。
// 配额用尽时两者都拒绝，且不调用提供商。
func TestTranscribeAndSpeak(t *testing.T) {
	ctx := context.Background()
	clk := clock.Real{}
	agents, _ := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	mlog, mq := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Random(), Clock: clk}
	svc := &service.Service{Store: store, Agents: agents, Index: lifecycle.NewMemIndex(), Deletions: lifecycle.NewMemDeletions(), Janitor: memqueue.New(clk)}
	uses := usage.NewMem()
	prov := &fakeProvider{}
	sp := &speech.Service{Selector: readaloud.Policy{}, Gateway: &modelgw.Gateway{Speech: prov, ASRModel: "p/asr", TTSModel: "p/tts", IDs: ids.Random(), Clock: clk, Deletions: svc.Deletions,
		Meter: &usage.Meter{Store: uses, Prices: &usage.PriceList{Models: map[string]usage.Price{"p/asr": {Input: 1}, "p/tts": {Output: 1}}}}}}

	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "demo", EndUser: "u1", Agent: "a"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Submit(ctx, sid, model.TextBlocks("hi"))
	if err != nil {
		t.Fatal(err)
	}
	st, _ := svc.Load(ctx, sid)
	started := &v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: res.RunID, Attempt: 1}}}
	if err := store.Commit(ctx, st, started, reply(res.RunID, "## 已设好\n- **明早 7:00** 的闹钟"), reply(res.RunID, "")); err != nil {
		t.Fatal(err)
	}
	st, _ = svc.Load(ctx, sid)

	if text, err := sp.Transcribe(ctx, st, []byte("RIFF")); err != nil || text != "明早七点叫我起床。" {
		t.Fatalf("transcribe = %q, %v", text, err)
	}
	if text, err := sp.Transcribe(ctx, st, []byte("silence")); err != nil || text != "" {
		t.Fatalf("transcribe silence = %q, %v", text, err)
	}
	wav, err := sp.Speak(ctx, st, res.RunID)
	if err != nil || string(wav[:4]) != "RIFF" || len(wav) != 44+480 {
		t.Fatalf("speak = %d bytes, %v", len(wav), err)
	}
	if prov.text != "已设好\n明早 7:00 的闹钟" {
		t.Fatalf("synthesized %q", prov.text)
	}
	if _, err := sp.Speak(ctx, st, "nope"); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("speak unknown run: %v", err)
	}
	sum, err := uses.Report(ctx, usage.Query{BusinessLine: "demo", GroupBy: usage.ByModel, From: time.Now().Add(-time.Hour), To: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	cost := map[string]int64{}
	for _, r := range sum {
		cost[r.Key] = r.Cost
	}
	// 2.1 秒与 1.5 秒各计 3、2 秒；播报 "已设好\n明早 7:00 的闹钟" 共 15 字。
	if cost["p/asr"] != 5 || cost["p/tts"] != 15 {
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
	if _, err := sp.Speak(ctx, st, res.RunID); !errors.Is(err, usage.ErrExceeded) || prov.text != "" {
		t.Fatalf("speak over quota: %v", err)
	}
	if _, err := (&speech.Service{}).Transcribe(ctx, st, []byte("x")); !errors.Is(err, speech.ErrNotConfigured) {
		t.Fatalf("unconfigured: %v", err)
	}
	sp.Gateway.Quotas = nil
	sp.Selector = speechSelection(func([]*v1.Event, string) (string, string) {
		return "foreign-event", "其他会话的回复"
	})
	if _, err := sp.Speak(ctx, st, res.RunID); !errors.Is(err, service.ErrNotFound) || prov.text != "" {
		t.Fatalf("外部来源通过复核：%v", err)
	}

	sp.Gateway.Moderator = moderation.Mock{Terms: []string{"未审核的变换"}}
	sp.Selector = speechSelection(func(events []*v1.Event, runID string) (string, string) {
		eventID, _ := readaloud.Reply(events, runID)
		return eventID, "未审核的变换"
	})
	if _, err := sp.Speak(ctx, st, res.RunID); !errors.Is(err, moderation.ErrRejected) || prov.text != "" {
		t.Fatalf("变换文本绕过审核：%v", err)
	}

}

func TestSpeakable(t *testing.T) {
	if got := readaloud.Speakable("看[这里](https://x.y)。\n1. `a` | b\n> 引用"); got != "看这里。\na ， b\n引用" {
		t.Fatalf("speakable = %q", got)
	}
	long := strings.Repeat("一二三四五六七八九。", 100)
	if got := []rune(readaloud.Speakable(long)); len(got) != readaloud.MaxSpeakRunes || got[len(got)-1] != '。' {
		t.Fatalf("clipped to %d runes", len(got))
	}
}

func TestSpeakSelectsOnlyReplyText(t *testing.T) {
	const runID = "run"
	e := reply(runID, "原始")
	e.Id = "reply"
	e.SessionId = "private"
	e.Envelope = &v1.EventEnvelope{BusinessLine: "private"}
	m := e.GetAssistantMessage()
	m.Content = append(m.Content, &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: &v1.Media{}}})
	m.Content = append(m.Content, model.TextBlocks("文本 ")...)
	m.LoopState, m.LoopStateVersion = []byte("private"), "private"
	m.ToolCalls = []*v1.ToolCall{{Capability: "read_file", ArgumentsJson: `{"path":"private"}`}}
	st := &session.State{Runs: []*session.Run{{ID: runID}}, History: []*v1.Event{e}}
	provider := &fakeProvider{}
	sp := &speech.Service{
		Gateway: &modelgw.Gateway{Speech: provider, TTSModel: "p/tts"},
		Selector: speechSelection(func(events []*v1.Event, run string) (string, string) {
			want := &v1.Event{Id: "reply", Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{
				RunId: runID, Content: model.TextBlocks("原始文本 "),
			}}}
			if run != runID || len(events) != 1 || !proto.Equal(events[0], want) {
				t.Error("朗读选择器收到了事件 ID、Run ID、纯文本以外的数据")
			}
			return (readaloud.Policy{}).SelectSpeech(events, run)
		}),
	}
	if _, err := sp.Speak(t.Context(), st, runID); err != nil || provider.text != "原始文本" {
		t.Fatalf("朗读文本 = %q，错误 %v", provider.text, err)
	}
}

func TestSpeakRejectsSupersededRun(t *testing.T) {
	const runID = "original"
	events := []*v1.Event{
		{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{}}},
		{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: runID, Input: model.TextBlocks("重答测试")}}},
		{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: runID, Attempt: 1}}},
		reply(runID, "旧回复"),
		{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: runID, Attempt: 1}}},
		{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "replacement", RedoOf: runID, Input: model.TextBlocks("重答测试")}}},
	}
	events[3].Id = "old-reply"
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
		Selector: speechSelection(func(events []*v1.Event, run string) (string, string) {
			selected = true
			return (readaloud.Policy{}).SelectSpeech(events, run)
		}),
	}
	if _, err := sp.Speak(t.Context(), st, runID); !errors.Is(err, service.ErrConflict) || selected || provider.text != "" {
		t.Fatalf("被替代 Run 应在朗读选择前返回冲突，错误 %v，选择器已调用 %t，提供商已调用 %t",
			err, selected, provider.text != "")
	}
}

func TestSpeakDeliveredText(t *testing.T) {
	provider := &fakeProvider{}
	core := app.NewCore(app.Memory(clock.Real{}), app.Options{Speech: provider, TTSModel: "p/tts", Moderator: moderation.Mock{}})
	st := &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "biz", EndUser: "u"}, Runs: []*session.Run{{ID: "r"}}, History: []*v1.Event{
		{Id: "delivered", Payload: &v1.Event_OutputDelivered{OutputDelivered: &v1.OutputDelivered{RunId: "r", ParamsJson: []byte(`{"text":"**已交付**","extra":"不可朗读"}`)}}},
		{Id: "blocked", Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{RunId: "r", Reason: "blocked"}}},
	}}
	if _, err := core.Speech.Speak(t.Context(), st, "r"); err != nil || provider.text != "已交付" {
		t.Fatalf("text=%q err=%v", provider.text, err)
	}
}
