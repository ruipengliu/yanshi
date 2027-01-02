package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func sseEventFrame(t *testing.T, ev *v1.Event) string {
	t.Helper()
	raw, err := protojson.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return fmt.Sprintf("id: %d\nevent: event\ndata: %s\n\n", ev.GetSeq(), raw)
}

func publicOutputEvent(sessionID string, seq uint64, execID, proposalID, effectID, text string) *v1.Event {
	params, _ := json.Marshal(map[string]string{"text": text})
	return &v1.Event{
		SessionId: sessionID,
		Seq:       seq,
		Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: effectID,
			Kind:     v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ExecId:     execID,
				ProposalId: proposalID,
				ParamsJson: params,
			}},
		}},
	}
}

func TestSimpleAgentAsk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"sessionId": "s-simple"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions/s-simple/inputs":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"execId": "e-1", "steered": false})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/s-simple/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: delta\ndata: {\"sessionId\":\"s-simple\",\"execId\":\"e-1\",\"text\":\"hi \"}\n\n"))
			_, _ = w.Write([]byte(sseEventFrame(t, &v1.Event{
				SessionId: "s-simple",
				Seq:       1,
				Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId:      "e-1",
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
					HasOutput:   true,
				}},
			})))
			_, _ = w.Write([]byte(sseEventFrame(t, publicOutputEvent("s-simple", 2, "e-1", "p-1", "eff-1", "hi world"))))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	agent := NewAgentClient(&Client{BaseURL: srv.URL, Token: "tok"}, "assistant")
	sid, reply, err := agent.Ask(context.Background(), "acme", "alice", "hello")
	if err != nil {
		t.Fatalf("Ask: %v", err)
	}
	if sid != "s-simple" || reply != "hi world" {
		t.Fatalf("Ask = (%q, %q), want (s-simple, hi world)", sid, reply)
	}

	var deltas []string
	got, err := agent.WaitReply(context.Background(), "s-simple", "e-1", 0, func(chunk string) {
		deltas = append(deltas, chunk)
	})
	if err != nil || got != "hi world" || strings.Join(deltas, "") != "hi " {
		t.Fatalf("WaitReply = (%q, %v, %v)", got, deltas, err)
	}
}

type draftText struct{ strings.Builder }

func (d *draftText) SendDelta(text, _ string) error {
	_, err := d.WriteString(text)
	return err
}

func TestSimpleDecider(t *testing.T) {
	client := NewAgentClient(&Client{}, "bot")
	if client.TargetID != "bot" {
		t.Fatal("agent client target mismatch")
	}
	handler := SimpleDecider(func(_ context.Context, text string, draft DraftWriter) (string, error) {
		return "echo:" + text, draft.SendDelta("working", "")
	})
	input := &v1.InputAccepted{ExecId: "e1", Input: []*v1.ContentBlock{
		{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "he"}}},
		{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "llo"}}},
	}}
	req := &v1.DecideRequest{
		ExecId: "e1", ExecEpoch: 1, FactsThrough: 1,
		NewFacts: []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: input}}},
	}
	var draft draftText
	proposal, err := handler.Decide(t.Context(), req, &draft)
	if draft.String() != "working" {
		t.Fatal("draft not streamed")
	}
	if err != nil || len(proposal.GetIntents()) != 1 || proposal.Control.Kind != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatal("expected one output and DONE", err)
	}
	out := proposal.Intents[0]
	if out.Kind != v1.EffectKind_EFFECT_KIND_OUTPUT || out.Recipient != "end_user" || strings.Join(out.SafetyProjection.Texts, "") != "echo:he\nllo" {
		t.Fatal("wrong output")
	}
	if _, err := SimpleDecider(nil).Decide(t.Context(), req, nil); err == nil {
		t.Fatal("missing handler")
	}
}

func TestAgentClientWaitReplyTerminalStates(t *testing.T) {
	cases := []struct {
		name      string
		events    []*v1.Event
		wantReply string
		wantErr   string
	}{
		{
			name: "done_with_output_waits_for_effect_dispatched",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId:      "e1",
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
						HasOutput:   true,
					}},
				},
				publicOutputEvent("s1", 2, "e1", "p1", "eff-1", "final answer"),
			},
			wantReply: "final answer",
		},
		{
			name: "done_with_output_blocked_by_policy",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId:      "e1",
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
						HasOutput:   true,
					}},
				},
				{
					SessionId: "s1",
					Seq:       2,
					Payload: &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{
						EffectId:   "eff-1",
						Reason:     "policy_denied",
						Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
						ExecId:     "e1",
						ExecEpoch:  1,
						ProposalId: "p1",
					}},
				},
			},
			wantErr: "output blocked by policy",
		},
		{
			name: "done_without_effects_returns_empty_without_hanging",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId:      "e1",
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
						HasOutput:   false,
					}},
				},
			},
			wantReply: "",
		},
		{
			name: "done_with_non_output_effects_only_returns_empty_without_hanging",
			events: []*v1.Event{
				// Schedule-only DONE proposals project HasOutput=false on the end-user public stream.
				{
					SessionId: "s1",
					Seq:       1,
					Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId:      "e1",
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
						HasOutput:   false,
					}},
				},
			},
			wantReply: "",
		},
		{
			name: "proposal_accepted_fail_returns_failure_code",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId:      "e1",
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
						FailureCode: "budget_exceeded",
					}},
				},
			},
			wantErr: "budget_exceeded",
		},
		{
			name: "proposal_accepted_fail_without_code_returns_unspecified",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId:      "e1",
						ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
					}},
				},
			},
			wantErr: "unspecified",
		},
		{
			name: "execution_interrupted_returns_error",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload:   &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "e-other"}},
				},
				{
					SessionId: "s1",
					Seq:       2,
					Payload:   &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "e1"}},
				},
			},
			wantErr: "execution interrupted",
		},
		{
			name: "session_closed_returns_error",
			events: []*v1.Event{
				{
					SessionId: "s1",
					Seq:       1,
					Payload:   &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{Reason: "user_closed"}},
				},
			},
			wantErr: "session closed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/sessions/s1/stream" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				for _, ev := range tc.events {
					_, _ = w.Write([]byte(sseEventFrame(t, ev)))
				}
			}))
			defer srv.Close()

			agent := NewAgentClient(&Client{BaseURL: srv.URL, Token: "tok", HTTP: srv.Client()}, "bot")
			got, err := agent.WaitReply(t.Context(), "s1", "e1", 0, nil)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("WaitReply err = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.wantReply {
				t.Fatalf("WaitReply = (%q, %v), want (%q, nil)", got, err, tc.wantReply)
			}
		})
	}
}
