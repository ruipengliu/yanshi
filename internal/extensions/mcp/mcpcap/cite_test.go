package mcpcap_test

import (
	"context"
	"encoding/json"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
)

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestAttestedCitationsLatestAndSnapshotPrefix(t *testing.T) {
	ctx := context.Background()
	log := citationNamespaceLog(t)
	for _, seq := range []uint64{0, 2, 3, 4} {
		got, err := mcpcap.AttestedCitations(ctx, log, "ses_v1_000_000_s", seq, json.RawMessage(`["#2.0","#2.1","#999.0"]`))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 3 || got[0].Missing != (seq == 2) || !got[1].Missing || !got[2].Missing {
			t.Fatalf("citations = %+v", got)
		}
		if seq == 3 && got[0].Speaker != "wearer" || (seq == 4 || seq == 0) && (got[0].Speaker != "other" || !got[0].Redacted || got[0].SpeakerKey != "other-1" || got[0].SpeakerRef != "P-0012") {
			t.Fatal("wrong latest citation")
		}
	}
}

// 第 2 条是普通输入：引用只在 attested 片段中查找，查到第 2 条为止时编号不存在。
func citationNamespaceLog(t *testing.T) *memlog.Log {
	t.Helper()
	ctx := context.Background()
	log := memlog.New()
	result := func(who v2.ParticipantRole, redacted bool) *v2.Event {
		g := &v2.AttestedSegment{SourceRef: "2.0", Role: who, Redacted: redacted}
		if who == v2.ParticipantRole_PARTICIPANT_ROLE_OTHER {
			g.ParticipantKey, g.ExternalPartyRef = "other-1", "P-0012"
		}
		return &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
			ExecId: "r1", Steered: true,
			Input: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Attested{Attested: g}}},
		}}}
	}
	events := []*v2.Event{
		{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", Target: &v2.TargetRef{TargetId: "t", Version: "1"}}}},
		{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1", Input: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "#2.0"}}}}}}},
		result(v2.ParticipantRole_PARTICIPANT_ROLE_END_USER, false),
		result(v2.ParticipantRole_PARTICIPANT_ROLE_OTHER, true),
	}
	for i, e := range events {
		e.SessionId = "ses_v1_000_000_s"
		e.Seq = uint64(i + 1)
	}
	if _, err := log.Append(ctx, "ses_v1_000_000_s", 0, nil, events...); err != nil {
		t.Fatal(err)
	}
	return log
}

func TestCitationWithoutSpeakerRefJSON(t *testing.T) {
	for _, c := range []mcpcap.Citation{
		{Ref: "#1.0", Speaker: "wearer"},
		{Ref: "#1.0", Speaker: "other", SpeakerKey: "other-1"},
	} {
		var wire map[string]any
		if err := json.Unmarshal([]byte(mustJSON(t, c)), &wire); err != nil {
			t.Fatal(err)
		}
		if _, ok := wire["speaker_ref"]; ok {
			t.Fatal("empty speaker ref was serialized")
		}
	}
}
