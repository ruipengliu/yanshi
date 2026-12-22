package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
)

// 固定 1ff6fe4 的 HTTP、SSE 与 WS 行为，包括动作替提问作答后的去重和用户可见标签。
func TestLegacyInteractionTransportMatches1ff6fe4(t *testing.T) {
	t.Parallel()
	e := setup(t)
	ctx := t.Context()
	ws := e.startClient("phone", userToken, nil)
	sid, err := ws.CreateSession(ctx, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var record recorder
	ws.Subscribe(sid, 0, &record)
	_, sse := e.subscribe(sid)
	sessionPath := "/v1/sessions/" + sid
	const show = `{"card_id":"alarm","title":"闹钟","buttons":[{"id":"ok","label":"好的"}]}`
	if status := e.do(http.MethodPost, sessionPath+"/inputs", map[string]string{
		"text": "call show_card " + show + "\ncall ask_user " + roomQuestion,
	}, nil); status != http.StatusAccepted {
		t.Fatalf("submit HTTP %d", status)
	}
	view := e.until(sid, func(v sessionView) bool {
		return len(v.Runs) > 0 && v.Runs[0].Status == "suspended" && v.Runs[0].Waiting != nil && v.Runs[0].Waiting.Kind == "question"
	})
	question := view.Runs[0].Waiting.CallID
	answerPath := sessionPath + "/answers/" + question
	var bad struct{ Code string }
	if status := e.do(http.MethodPost, answerPath, map[string][]string{"selected": {"missing"}}, &bad); status != http.StatusBadRequest || bad.Code != "invalid_argument" {
		t.Fatalf("invalid answer HTTP %d %s", status, bad.Code)
	}
	var cardEvent *v1.Event
	eventually(t, "card over WS", 5*time.Second, func() bool {
		events, _, _ := record.snapshot()
		for _, event := range events {
			if nodesdk.CardOf(event) != nil {
				cardEvent = event
				return true
			}
		}
		return false
	})
	card := nodesdk.CardOf(cardEvent)
	if text := model.Text(cardEvent.GetToolResult().GetContent()); text != "已展示卡片 alarm（闹钟）" {
		t.Fatalf("show_card result = %q", text)
	}
	action := &v1.CardAction{CardId: card.GetCardId(), CallId: card.GetCallId(), Seq: cardEvent.GetSeq(), Action: "missing"}
	var requestError *nodesdk.RequestError
	if _, err := ws.SubmitCardAction(ctx, sid, action); !errors.As(err, &requestError) || requestError.Code != "invalid" {
		t.Fatalf("invalid action WS: %v", err)
	}
	action.Action, action.Label = "ok", "忽略客户端标签"
	first, err := ws.SubmitCardAction(ctx, sid, action)
	if err != nil || first.GetAnswered() != question || first.GetDuplicate() || !first.GetSteered() {
		t.Fatalf("accept WS: %v %v", first, err)
	}
	body, err := protojson.Marshal(&v1.ContentBlock{Kind: &v1.ContentBlock_CardAction{CardAction: action}})
	if err != nil {
		t.Fatal(err)
	}
	var retry struct {
		RunID     string `json:"run_id"`
		Answered  string
		Duplicate bool
		Steered   bool
	}
	if status := e.do(http.MethodPost, sessionPath+"/inputs", map[string][]json.RawMessage{"content": {body}}, &retry); status != http.StatusAccepted ||
		!retry.Duplicate || retry.Answered != question || !retry.Steered || retry.RunID != first.GetRunId() {
		t.Fatalf("duplicate HTTP %d %+v", status, retry)
	}
	if status := e.do(http.MethodPost, answerPath, map[string]string{"text": "迟到回答"}, &bad); status != http.StatusConflict || bad.Code != "conflict" {
		t.Fatalf("answered HTTP %d %s", status, bad.Code)
	}

	eventually(t, "answer over WS", 5*time.Second, func() bool { return record.completed(1) })
	var wsAnswer *v1.Event
	events, _, _ := record.snapshot()
	for _, event := range events {
		if event.GetToolResult().GetCallId() == question {
			wsAnswer = event
			break
		}
	}
	if got := nodesdk.CardActionOf(wsAnswer); got.GetLabel() != "好的" || got.GetAction() != "ok" {
		t.Fatalf("WS action = %v", got)
	}
	const answer = `{"text":"[卡片动作] 用户在卡片 alarm 上选择了「好的」（动作 ok）"}`
	if got := model.Text(wsAnswer.GetToolResult().GetContent()); got != answer {
		t.Fatalf("answer bytes = %q, want %q", got, answer)
	}
	// 样本由 1ff6fe4 的 SSE 实测采集，规范化动态标识与时间，保留原始序号和载荷。
	rawBaseline, err := os.ReadFile("testdata/p4_1ff6fe4_sse.json")
	if err != nil {
		t.Fatal(err)
	}
	var baseline []json.RawMessage
	if err := json.Unmarshal(rawBaseline, &baseline); err != nil || len(baseline) != 2 {
		t.Fatalf("invalid SSE baseline: %v", err)
	}
	matched := 0
	for timeout := time.After(5 * time.Second); matched < len(baseline); {
		select {
		case raw := <-sse:
			event := &v1.Event{}
			if err := protojson.Unmarshal([]byte(raw), event); err != nil {
				t.Fatal(err)
			}
			if event.GetInteractionOpened() != nil || event.GetInteractionResponded() != nil {
				t.Fatalf("旧 SSE 收到通用交互事件: %v", event)
			}
			result := event.GetToolResult()
			if result.GetCallId() != card.GetCallId() && result.GetCallId() != question {
				continue
			}
			normalizeLegacySSE(t, event, sid, first.GetRunId(), card.GetCallId(), matched)
			want := &v1.Event{}
			if err := protojson.Unmarshal(baseline[matched], want); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(event, want) {
				t.Fatalf("SSE 与 1ff6fe4 样本不同: got %v, want %v", event, want)
			}
			matched++
		case <-timeout:
			t.Fatal("SSE 未送达两条结果")
		}
	}
}

func normalizeLegacySSE(t *testing.T, event *v1.Event, sid, runID, cardCallID string, index int) {
	t.Helper()
	result := event.GetToolResult()
	if event.GetSessionId() != sid || result.GetRunId() != runID || event.GetId() == "" || !event.GetTime().IsValid() {
		t.Fatalf("SSE event has invalid dynamic fields: %v", event)
	}
	event.SessionId, result.RunId = "session", "run"
	event.Time = timestamppb.New(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
	if index == 0 {
		view := nodesdk.CardOf(event)
		if result.GetCallId() != cardCallID || view.GetCallId() != cardCallID {
			t.Fatalf("card result has wrong call reference: %v", result)
		}
		event.Id, result.CallId, view.CallId = "event-1", "show_card_call", "show_card_call"
		return
	}
	action := result.GetCardAction()
	if action.GetCallId() != cardCallID || result.GetInputId() != legacyCardInputID(cardCallID, action.GetAction()) {
		t.Fatalf("answer result has wrong action reference: %v", result)
	}
	event.Id, result.CallId, action.CallId = "event-2", "ask_user_call", "show_card_call"
	result.InputId = legacyCardInputID(action.GetCallId(), action.GetAction())
}

func legacyCardInputID(callID, action string) string {
	sum := sha256.Sum256([]byte(callID + "\x00" + action))
	return "card_" + hex.EncodeToString(sum[:8])
}

func TestEscapedQuestionTextNeverPublished(t *testing.T) {
	t.Parallel()
	st := memStores()
	st.moderator = moderation.Mock{Terms: []string{"封禁"}}
	e := &env{t: t, srv: instance(t, st, 1, true)}
	ws := e.startClient("phone", userToken, nil)
	sid, err := ws.CreateSession(t.Context(), "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	var rec recorder
	ws.Subscribe(sid, 0, &rec)
	if _, _, err := ws.SubmitText(t.Context(), sid, `call ask_user {"question":"请选择","options":[{"id":"x","label":"\u5c01\u7981"},{"id":"y","label":"安全"}]}`); err != nil {
		t.Fatal(err)
	}
	eventually(t, "moderated run completes", 5*time.Second, func() bool { return rec.completed(1) })
	events, _, _ := rec.snapshot()
	var blocked bool
	for _, event := range events {
		if len(event.GetAssistantMessage().GetToolCalls()) != 0 || event.GetToolCallStarted() != nil {
			t.Fatalf("escaped question reached the public feed: %v", event)
		}
		blocked = blocked || event.GetContentModerated() != nil
	}
	if !blocked {
		t.Fatal("decoded option did not trigger output review")
	}
}

const answerProviderDiagnostic = "private answer moderation diagnostic"

type unavailableAnswerModerator struct{}

func (unavailableAnswerModerator) Check(_ context.Context, req moderation.Request) (moderation.Verdict, error) {
	if req.Stage == moderation.Output && strings.HasPrefix(req.Text, `{"selected":[{"id":"b","label":"B302"}]}`) {
		return moderation.Verdict{}, errors.New(answerProviderDiagnostic)
	}
	return moderation.Verdict{}, nil
}

func TestAnswerModerationOutageKeepsProviderErrorPrivate(t *testing.T) {
	t.Parallel()
	st := memStores()
	st.moderator = unavailableAnswerModerator{}
	e := &env{t: t, srv: instance(t, st, 1, true)}
	sid := e.newSession()
	path := "/v1/sessions/" + sid
	if status := e.do(http.MethodPost, path+"/inputs", map[string]string{"text": "call ask_user " + roomQuestion}, nil); status != http.StatusAccepted {
		t.Fatalf("submit HTTP %d", status)
	}
	view := e.until(sid, func(v sessionView) bool {
		return len(v.Runs) > 0 && v.Runs[0].Status == "suspended" && v.Runs[0].Waiting != nil && v.Runs[0].Waiting.Kind == "question"
	})
	call := view.Runs[0].Waiting.CallID
	var raw json.RawMessage
	status := e.do(http.MethodPost, path+"/answers/"+call, map[string][]string{"selected": {"b"}}, &raw)
	var body struct{ Code, Error string }
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusServiceUnavailable || body.Code != "moderation_unavailable" || body.Error != "moderation unavailable" ||
		strings.Contains(string(raw), answerProviderDiagnostic) {
		t.Fatalf("answer HTTP %d %s", status, raw)
	}
	ws := e.startClient("phone", userToken, nil)
	var clientError *nodesdk.RequestError
	if err := ws.Answer(t.Context(), sid, call, []string{"b"}, nil, ""); !errors.As(err, &clientError) ||
		clientError.Code != "unavailable" || clientError.Message != "moderation unavailable" {
		t.Fatalf("answer WS: %v", err)
	}
}

func TestInteractionToolFailuresOnPublicFeed(t *testing.T) {
	t.Parallel()
	st := memStores()
	st.moderator = moderation.Mock{Terms: []string{"封禁"}}
	e := &env{t: t, srv: instance(t, st, 1, true)}
	ws := e.startClient("phone", userToken, nil)
	for _, tc := range []struct{ name, input, want string }{
		{"safe card error", `call show_card {"title":"卡片","image":"bad"}`,
			`card: invalid: image "bad": only artifact://<id> of this session or icon:<name> are allowed`},
		{"unsafe card error", `call show_card {"title":"卡片","image":"\u5c01\u7981"}`, moderation.Refusal},
		{"safe question error", `call ask_user {"question":"请选择","options":[{"id":"x","label":"一","image":"bad"},{"id":"y","label":"二"}]}`,
			"askuser: invalid: option x: image must be artifact://<id> or icon:<name>"},
		{"unsafe question error", `call ask_user {"question":"请选择","options":[{"id":"\u5c01\u7981","label":"一","image":"bad"},{"id":"y","label":"二"}]}`,
			moderation.Refusal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sid, err := ws.CreateSession(t.Context(), "dev", "")
			if err != nil {
				t.Fatal(err)
			}
			var rec recorder
			unsub := ws.Subscribe(sid, 0, &rec)
			defer unsub()
			if _, _, err := ws.SubmitText(t.Context(), sid, tc.input); err != nil {
				t.Fatal(err)
			}
			eventually(t, "call failure committed", 5*time.Second, func() bool { return rec.completed(1) })
			var result *v1.ToolResult
			events, _, _ := rec.snapshot()
			for _, event := range events {
				if event.GetToolResult() != nil {
					result = event.GetToolResult()
				}
			}
			if got := model.Text(result.GetContent()); !result.GetIsError() || got != tc.want {
				t.Fatalf("published failure = %q, want %q", got, tc.want)
			}
		})
	}
}
