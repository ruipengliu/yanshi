package eval

import (
	"slices"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestCallRecorderWaitsForMatchingResponseDone(t *testing.T) {
	assistant := func(id string, gen uint64, text string) *v1.CallEvent {
		return &v1.CallEvent{Kind: &v1.CallEvent_Text{Text: &v1.CallText{Role: "assistant", ResponseId: id, Generation: gen, Final: true, Text: text}}}
	}
	done := func(id string, gen uint64) *v1.CallEvent {
		return &v1.CallEvent{Kind: &v1.CallEvent_ResponseDone{ResponseDone: &v1.CallResponseDone{ResponseId: id, Generation: gen}}}
	}
	interrupt := &v1.CallEvent{Kind: &v1.CallEvent_Speech{Speech: &v1.CallSpeech{}}}
	audio := &v1.CallEvent{Kind: &v1.CallEvent_Audio{Audio: &v1.CallOutputAudio{ResponseId: "a", Generation: 1}}}
	a, b := assistant("a", 1, "旧回答"), assistant("b", 2, "新回答")
	for _, tc := range []struct {
		name    string
		events  []*v1.CallEvent
		busy    bool
		replies []string
	}{
		{"pending", []*v1.CallEvent{a}, true, nil},
		{"interrupted-text", []*v1.CallEvent{a, interrupt, done("a", 1)}, false, nil},
		{"interrupted-audio", []*v1.CallEvent{audio, interrupt}, false, nil},
		{"stale-end", []*v1.CallEvent{a, interrupt, b, done("a", 1)}, true, nil},
		{"wrong-id", []*v1.CallEvent{a, done("b", 1)}, true, nil},
		{"wrong-generation", []*v1.CallEvent{a, done("a", 2)}, true, nil},
		{"replaced", []*v1.CallEvent{a, interrupt, b, done("b", 2)}, false, []string{"新回答"}},
		{"late-audio", []*v1.CallEvent{a, interrupt, audio, a, done("a", 1)}, false, nil},
		{"normal", []*v1.CallEvent{a, audio, done("a", 1), interrupt, b, done("b", 2)}, false, []string{"旧回答", "新回答"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &callRecorder{}
			for _, event := range tc.events {
				if err := rec.out(event); err != nil {
					t.Fatal(err)
				}
			}
			if (rec.pending != nil) != tc.busy || !slices.Equal(rec.replies, tc.replies) {
				t.Fatalf("busy=%t replies=%v", rec.pending != nil, rec.replies)
			}
		})
	}
}
