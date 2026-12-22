package capture

import (
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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
	segment := &v1.CaptureSegment{Ref: "0.0", Speaker: v1.Speaker_SPEAKER_WEARER, Text: "原话"}
	block := &v1.ContentBlock{Kind: &v1.ContentBlock_Capture{Capture: segment}}
	for _, tc := range []struct {
		name   string
		layout []*v1.ContentBlock
	}{
		{name: "extra", layout: []*v1.ContentBlock{block, block}},
		{name: "missing", layout: nil},
		{name: "non-text", layout: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Media{Media: &v1.Media{Uri: "artifact://file"}}}, block}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if out, err := BindLayout(tc.layout, []*v1.CaptureSegment{segment}); err == nil || out != nil {
				t.Fatalf("错误的排版得到 %v，错误为 %v", out, err)
			}
		})
	}
}
