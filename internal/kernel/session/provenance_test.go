package session

import (
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func textBlocks(s string) []*v2.ContentBlock {
	return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: s}}}}
}

// 来源由平台从纯 v2 InputAccepted、AttestedSegment 与通话转写推导（ADR-0052）。
func TestPieces(t *testing.T) {
	seg := func(role v2.ParticipantRole, key, text string, redacted bool) *v2.ContentBlock {
		return &v2.ContentBlock{Kind: &v2.ContentBlock_Attested{Attested: &v2.AttestedSegment{SourceRef: "57.0", Role: role, ParticipantKey: key, Text: text, Redacted: redacted}}}
	}
	ui := &v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: &v2.UIContext{Screen: "网页", Content: "第三方"}}}
	deviceOnly := &v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: &v2.UIContext{Device: "phone"}}}
	st := &State{Created: &v2.SessionCreated{}, History: []*v2.Event{
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1", Input: append(textBlocks("我不吃香菜"), ui, deviceOnly)}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1", Steered: true, Input: textBlocks("转述的任务"), FromCall: "vc1"}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1", Steered: true, Input: []*v2.ContentBlock{
			seg(v2.ParticipantRole_PARTICIPANT_ROLE_END_USER, "", "明天发报价", false),
			seg(v2.ParticipantRole_PARTICIPANT_ROLE_OTHER, "other-1", "好的", false),
			seg(v2.ParticipantRole_PARTICIPANT_ROLE_OTHER, "other-2", "", true),
		}}}},
		{Payload: &v2.Event_CallTranscript{CallTranscript: &v2.CallTranscript{Role: "user", Text: "通话里说的"}}},
		{Payload: &v2.Event_CallTranscript{CallTranscript: &v2.CallTranscript{Role: "assistant", Text: "助手说的"}}},
	}}
	type want struct {
		from Provenance
		text string
	}
	wants := []want{
		{FromUser, "我不吃香菜"},
		{FromExternal, "网页\n\n第三方"},
		{FromRelay, "转述的任务"},
		{FromUser, "明天发报价"},
		{FromOther, "好的"},
		{FromUser, "通话里说的"},
	}
	got := st.Pieces()
	if len(got) != len(wants) {
		t.Fatalf("pieces = %+v", got)
	}
	for i, w := range wants {
		if got[i].From != w.from || got[i].Text != w.text {
			t.Errorf("piece %d = {%v %q}, want %+v", i, got[i].From, got[i].Text, w)
		}
	}
}

// 委托派生的子 Session：委托的任务由父执行写成，是转述；子 Session 中用户之后的输入仍是本人的话。
func TestPiecesDelegatedTask(t *testing.T) {
	st := &State{Created: &v2.SessionCreated{Parent: &v2.ParentRef{EffectId: "pc1"}}, History: []*v2.Event{
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1", InputId: DelegatedInputID("pc1"), Input: textBlocks("任务")}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r2", Input: textBlocks("用户补充")}}},
	}}
	got := st.Pieces()
	if len(got) != 2 || got[0].From != FromRelay || got[1].From != FromUser {
		t.Fatalf("pieces = %+v", got)
	}
}
