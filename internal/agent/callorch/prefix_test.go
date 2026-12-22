package callorch

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/call/callapi"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/realtime"
	"yanshi/internal/realtime/fake"
)

// voiceHistoryFixture 覆盖裁剪、摘要、语音转写、打断证据与派生输入过滤。
func voiceHistoryFixture() ([]*v1.Event, *v1.ContextCompacted) {
	var events []*v1.Event
	for i := range 19 {
		events = append(events, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{Input: model.TextBlocks(fmt.Sprintf("历史 %02d", i))}}})
	}
	events = append(events,
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{FromCall: "call", Input: model.TextBlocks("派生的任务")}}},
		&v1.Event{Payload: &v1.Event_Steered{Steered: &v1.Steered{Input: model.TextBlocks(" 插话 ")}}},
		&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{Content: model.TextBlocks(" " + strings.Repeat("甲", 301) + " ")}}},
		&v1.Event{Payload: &v1.Event_CallTranscript{CallTranscript: &v1.CallTranscript{Role: "user", Text: "用户语音"}}},
		&v1.Event{Payload: &v1.Event_CallTranscript{CallTranscript: &v1.CallTranscript{Role: "assistant", Text: "播出的内容", Playback: v1.CallTranscript_PLAYBACK_CONFIRMED}}},
		&v1.Event{Payload: &v1.Event_StreamEvidenceRecorded{StreamEvidenceRecorded: &v1.StreamEvidenceRecorded{EvidenceVersion: 1, EndReason: "interrupted", UpperUnknown: true}}},
	)
	return events, &v1.ContextCompacted{Summary: model.TextBlocks(" 一段摘要 ")}
}

func TestVoicePrefixMatchesFDA2D62(t *testing.T) {
	events, summary := voiceHistoryFixture()
	def := &agentdef.Def{Name: "voice", Version: "1", Model: "fake/text",
		Call: agentdef.CallConfig{Model: "fake/voice", Voice: "voice-1", Instructions: " 你是语音助手。\n"}}
	agents, err := agentdef.NewRegistry(def)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := (Orchestrator{Agents: agents}).Prepare(callapi.CallView{Agent: def.Ref(), History: events, Compaction: summary})
	if err != nil {
		t.Fatal(err)
	}
	provider := &fake.Provider{}
	rt := realtime.NewGateway()
	rt.Register("fake", provider)
	gateway := &modelgw.Gateway{Realtime: rt}
	s, err := gateway.OpenRealtime(t.Context(), modelgw.Admission{AllowedModels: []string{plan.Model}}, plan.Model, plan.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := json.Marshal(provider.Sessions()[0].Config)
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("testdata/fda2d62-realtime-prefix.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.TrimSuffix(want, []byte("\n"))) {
		t.Fatalf("实时模型请求前缀与 fda2d62 不同\ngot:  %s\nwant: %s", got, want)
	}
}
