package memory

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/runtime/decisionstep"
	"yanshi/internal/session"
)

func TestVerifySourceWrite(t *testing.T) {
	verifier := SourceVerifier{Classify: func(category Category, _ string) ([]string, bool) { return nil, category == "preference" }}
	const source = "  我喜欢无糖茶。\n"
	const runID = "run"
	sourceEvent := func() *v1.Event {
		return &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: runID, InputId: "input", Input: model.TextBlocks(source),
		}}}
	}
	answer := func(free bool) *v1.Event {
		r := &v1.ToolResult{RunId: runID, CallId: "question",
			Content: model.TextBlocks(`{"selected":[{"id":"tea","label":"  我喜欢无糖茶。\n"}]}`)}
		if free {
			r.DirectAnswerText = []string{source}
		}
		return &v1.Event{Payload: &v1.Event_ToolResult{ToolResult: r}}
	}
	for _, tc := range []struct {
		name   string
		change func(*v1.Event, *session.State, *SourceWrite)
		allow  bool
	}{
		{"whole block", nil, true},
		{"another run", func(_ *v1.Event, _ *session.State, w *SourceWrite) { w.RunID = "other" }, false},
		{"unconsumed", func(_ *v1.Event, _ *session.State, w *SourceWrite) { w.ConsumedSeq = 0 }, false},
		{"external result", func(e *v1.Event, _ *session.State, _ *SourceWrite) {
			e.Payload = &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: runID, CallId: "device", Content: model.TextBlocks(source)}}
		}, false},
		{"scheduled", func(e *v1.Event, _ *session.State, _ *SourceWrite) {
			e.GetRunRequested().Schedule = &v1.ScheduleMark{ScheduleId: "scheduled"}
		}, false},
		{"delegated", func(e *v1.Event, st *session.State, _ *SourceWrite) {
			st.Created.Parent = &v1.ParentRef{CallId: "parent"}
			e.GetRunRequested().InputId = session.DelegatedInputID("parent")
		}, false},
		{"UI context", func(e *v1.Event, _ *session.State, _ *SourceWrite) {
			e.GetRunRequested().Input = []*v1.ContentBlock{{Kind: &v1.ContentBlock_UiContext{UiContext: &v1.UIContext{Content: source}}}}
		}, false},
		{"redo", func(e *v1.Event, _ *session.State, _ *SourceWrite) { e.GetRunRequested().RedoOf = "old" }, false},
		{"call relay", func(e *v1.Event, _ *session.State, _ *SourceWrite) { e.GetRunRequested().FromCall = "voice" }, false},
		{"wrong hash", func(_ *v1.Event, _ *session.State, w *SourceWrite) { w.Binding.SourceSha256 = "other" }, false},
		{"unknown rule", func(_ *v1.Event, _ *session.State, w *SourceWrite) { w.Binding.RuleVersion++ }, false},
		{"changed content", func(_ *v1.Event, _ *session.State, w *SourceWrite) {
			w.Params = []byte(`{"category":"preference","content":"我喜欢无糖茶。"}`)
		}, false},
		{"changed category", func(_ *v1.Event, _ *session.State, w *SourceWrite) {
			w.ModelParams = []byte(`{"category":"fact","content":"我喜欢茶"}`)
		}, false},
		{"replaces present", func(_ *v1.Event, _ *session.State, w *SourceWrite) {
			w.ModelParams = []byte(`{"category":"preference","content":"茶","replaces":""}`)
		}, false},
		{"valid until present", func(_ *v1.Event, _ *session.State, w *SourceWrite) {
			w.ModelParams = []byte(`{"category":"preference","content":"茶","valid_until":null}`)
		}, false},
		{"unknown field", func(_ *v1.Event, _ *session.State, w *SourceWrite) {
			w.ModelParams = []byte(`{"category":"preference","content":"茶","extra":""}`)
		}, false},
		{"free answer", func(e *v1.Event, _ *session.State, w *SourceWrite) {
			e.Payload = answer(true).Payload
			w.Binding.Selector = "answer.text:0"
		}, true},
		{"answer option", func(e *v1.Event, _ *session.State, w *SourceWrite) {
			e.Payload = answer(false).Payload
			w.Binding.Selector = "answer.text:0"
		}, false},
		{"card answer", func(e *v1.Event, _ *session.State, w *SourceWrite) {
			e.Payload = answer(true).Payload
			e.GetToolResult().CardAction = &v1.CardAction{}
			w.Binding.Selector = "answer.text:0"
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			log := memlog.New()
			st := &session.State{SessionID: "session", Seq: 1, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "user"}}
			params, _ := json.Marshal(decisionstep.SourceWriteParams{Category: "preference", Content: source})
			w := SourceWrite{RunID: runID, Destination: "memory", CommandID: "cmd", ConsumedSeq: 1,
				Capability:  &v1.CapabilityVersion{CapabilityId: "memory_save", CapabilityVersion: "v1"},
				Binding:     &v1.SourceBinding{RuleVersion: 1, EventSeq: 1, Selector: "text:0", SourceSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(source)))},
				ModelParams: []byte(`{"category":"preference","content":"用户喝无糖茶"}`), Params: params}
			e := sourceEvent()
			if tc.change != nil {
				tc.change(e, st, &w)
			}
			if _, err := log.Append(ctx, st.SessionID, 0, nil, e); err != nil {
				t.Fatal(err)
			}
			store := &session.Store{Log: log}
			if _, _, err := (SourceVerifier{}).VerifySourceWrite(ctx, store, st, w); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("source binding without classifier: %v", err)
			}
			_, digest, err := verifier.VerifySourceWrite(ctx, store, st, w)
			if !tc.allow {
				if !errors.Is(err, policy.ErrDenied) {
					t.Fatalf("invalid binding: %v", err)
				}
				return
			}
			if err != nil || digest == "" {
				t.Fatalf("valid binding: digest %q, %v", digest, err)
			}
			w.Digest = digest
			w.CommandID = "another command"
			if _, _, err := verifier.VerifySourceWrite(ctx, store, st, w); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("reused digest on another command: %v", err)
			}
		})
	}
}
