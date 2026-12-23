package capture

import (
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestSegmentEvidenceRequiresBoundAndLiveOriginal(t *testing.T) {
	scope := Scope{BusinessLine: "bl", EndUser: "u", SessionID: "s"}
	now := time.Unix(1, 0)
	ev, err := LegacyEvidence([]byte(`{"segments":[{"ref":"0.0","speaker":"wearer","text":"原话"}]}`), scope, now.Add(time.Second))
	if err != nil || len(ev) != 1 {
		t.Fatalf("证据 = %v, %v", ev, err)
	}
	proof := ev[0]
	if err := proof.Validate(scope, now, false); err != nil {
		t.Fatal(err)
	}
	foreign := scope
	foreign.BusinessLine = "other"
	if proof.Validate(foreign, now, false) == nil || proof.Validate(scope, now, true) == nil ||
		proof.Validate(scope, proof.DeleteAt, false) == nil {
		t.Fatal("跨业务线、已撤回或过期的证据被采信")
	}
	proof.Original.Text = "替换"
	if proof.Validate(scope, now, false) == nil {
		t.Fatal("与原文摘要不符的证据被采信")
	}
}

func TestBindLayoutRejectsMismatchedBlocks(t *testing.T) {
	segment := &v2.AttestedSegment{SourceRef: "0.0", Role: v2.ParticipantRole_PARTICIPANT_ROLE_END_USER, Text: "原话"}
	block := &v2.ContentBlock{Kind: &v2.ContentBlock_Attested{Attested: segment}}
	for _, tc := range []struct {
		name   string
		layout []*v2.ContentBlock
	}{
		{name: "extra", layout: []*v2.ContentBlock{block, block}},
		{name: "missing", layout: nil},
		{name: "non-text", layout: []*v2.ContentBlock{{Kind: &v2.ContentBlock_Media{Media: &v2.Media{Uri: "artifact://file"}}}, block}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if out, err := BindLayout(tc.layout, []*v2.AttestedSegment{segment}); err == nil || out != nil {
				t.Fatalf("错误的排版得到 %v，错误为 %v", out, err)
			}
		})
	}
}
