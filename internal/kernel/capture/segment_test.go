package capture

import (
	"crypto/sha256"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestSegmentEvidenceRequiresBoundAndLiveOriginal(t *testing.T) {
	scope := Scope{BusinessLine: "bl", EndUser: "u", SessionID: "s"}
	now := time.Unix(1, 0)
	proof := SegmentEvidence{
		Source:         scope,
		Original:       &v2.AttestedSegment{SourceRef: "0.0", Role: v2.ParticipantRole_PARTICIPANT_ROLE_END_USER, Text: "原话"},
		DeleteAt:       now.Add(time.Second),
		OriginalSHA256: sha256.Sum256([]byte("原话")),
	}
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
