package moderation_test

import (
	"reflect"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func TestForInput(t *testing.T) {
	input := append(model.TextBlocks("看看这个"),
		&v2.ContentBlock{Kind: &v2.ContentBlock_Attested{Attested: &v2.AttestedSegment{
			SourceRef: "1.0", Role: v2.ParticipantRole_PARTICIPANT_ROLE_END_USER, Text: "verified text",
		}}},
		&v2.ContentBlock{Kind: &v2.ContentBlock_UiContext{UiContext: &v2.UIContext{Screen: "订单详情", Ref: "order://A1", Selection: "选中", Content: "可见", Device: "phone"}}},
		&v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "image/png", Uri: "artifact://art_img"}}},
		&v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "audio/wav", Uri: "artifact://art_voice"}}},
		&v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "application/pdf", Uri: "artifact://art_doc"}}},
	)
	got := moderation.ForInput("bl", "ses_v1_000_000_s1", input)
	want := moderation.Request{
		Stage: moderation.Input, BusinessLine: "bl", SessionID: "ses_v1_000_000_s1",
		// 设备标签由平台填写，不是用户提交的内容，不送检。
		Text:   "看看这个\nverified text\n订单详情\norder://A1\n选中\n可见",
		Images: []moderation.Image{{ArtifactID: "art_img", MimeType: "image/png"}},
		Audio:  []moderation.Audio{{ArtifactID: "art_voice", MimeType: "audio/wav"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ForInput:\n got %+v\nwant %+v", got, want)
	}
}

func TestForOutputAndTranscript(t *testing.T) {
	if got := moderation.ForOutput("bl", "ses_v1_000_000_s1", "好的"); !reflect.DeepEqual(got, moderation.Request{Stage: moderation.Output, BusinessLine: "bl", SessionID: "ses_v1_000_000_s1", Text: "好的"}) {
		t.Fatalf("ForOutput: %+v", got)
	}
	for role, stage := range map[string]moderation.Stage{"assistant": moderation.Output, "user": moderation.Input} {
		got := moderation.ForTranscript("bl", "ses_v1_000_000_s1", role, "你好")
		if got.Stage != stage || got.BusinessLine != "bl" || got.SessionID != "ses_v1_000_000_s1" || got.Text != "你好" {
			t.Fatalf("ForTranscript(%s): %+v", role, got)
		}
	}
}
