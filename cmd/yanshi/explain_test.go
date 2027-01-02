package main

import (
	"bytes"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
)

func TestWriteExplainJSONAndText(t *testing.T) {
	report := cli.BuildExplainReport([]*v1.Event{
		{
			SessionId: "ses-1",
			Seq:       1,
			Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
				EffectId: "e-1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, ExecId: "exec-1", ProposalId: "p-1", Reason: "moderation_blocked",
			}},
		},
	}, "")
	var textBuf, jsonBuf bytes.Buffer
	if err := writeExplain(&textBuf, report, false); err != nil {
		t.Fatal(err)
	}
	if err := writeExplain(&jsonBuf, report, true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(textBuf.String(), "moderation_blocked") || !strings.Contains(jsonBuf.String(), `"blocked_outputs"`) {
		t.Fatalf("unexpected explain output:\ntext=%s\njson=%s", textBuf.String(), jsonBuf.String())
	}
}
