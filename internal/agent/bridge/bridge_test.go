package bridge_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	"yanshi/internal/agent/bridge"
	"yanshi/internal/model"
)

type handlerTransport struct{ handler http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	t.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestBridgeNegotiationAndStrictProposal(t *testing.T) {
	profile := bridge.StandardProfile(bridge.TierStepCheckpoint)
	mux := http.NewServeMux()
	mux.Handle("/negotiate", profile.HTTPHandler())
	mux.Handle("/decide", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		return &v1.Proposal{
			ProposalId: "p", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(), ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq: req.GetFactsThrough(), Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE}, OptionalMeta: map[string]string{"future": "ok"},
		}, nil
	}), nil))
	var audit bridge.Audit
	c := bridge.Client{URL: "http://bridge.test", HTTP: &http.Client{Transport: handlerTransport{mux}}, Profile: profile,
		Audit: func(_ context.Context, a bridge.Audit) { audit = a }}
	c.Profile.Required = []string{bridge.StrictProposalJSON}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "b", ExecEpoch: 1}
	p, err := c.HandleDecide(t.Context(), req)
	if err != nil || p.GetOptionalMeta()[bridge.UnmanagedEffects] != "true" || p.GetOptionalMeta()["future"] != "ok" ||
		!audit.UnmanagedSideEffectsPossible || audit.ExecID != "e" {
		t.Fatalf("decision = %v, audit = %+v, err = %v", p, audit, err)
	}
	bad := c
	bad.Profile.Required = []string{"unknown"}
	if _, err := bad.Negotiate(t.Context()); err == nil {
		t.Fatal("unknown required semantic was accepted")
	}
	bad = c
	bad.Profile.Mandatory = []string{"unknown"}
	if _, err := bad.Negotiate(t.Context()); err == nil {
		t.Fatal("unknown mandatory kind was accepted")
	}

	bad = c
	bad.HTTP = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/negotiate" {
			profile.HTTPHandler().ServeHTTP(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"proposalId":"p","execId":"e","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"WAIT_OR_DONE_KIND_DONE"},"future":true}`))
	})}}
	var contract *v1.ContractDecodeError
	if _, err := bad.HandleDecide(t.Context(), req); !errors.As(err, &contract) {
		t.Fatalf("unknown proposal field: %v", err)
	}
}

func TestBridgeV1FallbackIsExplicit(t *testing.T) {
	var steps int
	c := bridge.Client{URL: "http://legacy.test", HTTP: &http.Client{Transport: handlerTransport{http.NotFoundHandler()}},
		Profile: bridge.StandardProfile(""), Legacy: func(_ context.Context, req *v1.LoopStepRequest, _ func(model.Delta)) (*v1.LoopStepResponse, error) {
			steps++
			if req.GetRunId() != "e" || req.GetTurn() != 1 || req.GetSystem() != "system" || req.GetEndUser() != "user" ||
				!strings.Contains(model.Text(req.GetMessages()[0].GetContent()), "input") {
				t.Fatalf("translated v1 request = %v", req)
			}
			return &v1.LoopStepResponse{Content: model.TextBlocks("answer")}, nil
		}}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "b", ExecEpoch: 1, FactsThrough: 2,
		OptionalMeta: map[string]string{"system": "system"},
		NewFacts: []*v1.Event{
			{SessionId: "s", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{EndUser: "user"}}},
			{SessionId: "s", Seq: 2, Payload: &v1.Event_RunRequested{
				RunRequested: &v1.RunRequested{RunId: "e", Input: model.TextBlocks("input")},
			}},
		},
	}
	p, err := c.HandleDecide(t.Context(), req)
	if err != nil || p.GetOptionalMeta()[bridge.UnmanagedEffects] != "true" || len(p.GetIntents()) != 1 ||
		p.GetIntents()[0].GetRecipient() != "user" {
		t.Fatalf("v1 proposal = %v, %v", p, err)
	}
	c.Profile.Tier = bridge.TierL0Mediated
	if _, err := c.HandleDecide(t.Context(), req); err == nil || steps != 1 {
		t.Fatalf("required tier was downgraded: %v, %d v1 calls", err, steps)
	}
}

func TestBridgeRejectsUnknownPeerRequirements(t *testing.T) {
	c := bridge.Client{URL: "http://bridge.test", Profile: bridge.StandardProfile(bridge.TierL0Mediated),
		HTTP: &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"protocolMajor":2,"guaranteeTier":"TIER_L0_MEDIATED","requiredSemantics":["unknown"]}`))
		})}}}
	if _, err := c.Negotiate(t.Context()); err == nil {
		t.Fatal("unknown peer semantic was accepted")
	}
}

func TestBridgeV1CheckpointRestoresOpaqueStateAndToolPairing(t *testing.T) {
	c := bridge.Client{URL: "http://legacy.test", HTTP: &http.Client{Transport: handlerTransport{http.NotFoundHandler()}},
		Profile: bridge.StandardProfile(""), Legacy: func(_ context.Context, step *v1.LoopStepRequest, _ func(model.Delta)) (*v1.LoopStepResponse, error) {
			if step.GetTurn() == 1 {
				return &v1.LoopStepResponse{State: []byte{1, 2}, StateVersion: "legacy-v3",
					ToolCalls: []*v1.ToolCall{{Capability: "lookup", ArgumentsJson: "{}"}}}, nil
			}
			if step.GetStateVersion() != "legacy-v3" || string(step.GetState()) != "\x01\x02" {
				t.Fatalf("legacy state was not restored: %v", step)
			}
			msg := step.GetMessages()
			if len(msg) != 2 || msg[0].GetToolCalls()[0].GetCallId() != msg[1].GetToolCallId() ||
				!strings.Contains(model.Text(msg[1].GetContent()), "OUTCOME_KNOWLEDGE_SUCCEEDED") {
				t.Fatalf("legacy tool pairing = %v", msg)
			}
			return &v1.LoopStepResponse{}, nil
		}}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", BizVersion: "v1", ExecEpoch: 1,
		Capabilities: []*v1.CapabilitySummary{{CapabilityId: "lookup", CapabilityVersion: "v1", ParamsSchemaJson: []byte("{}")}},
		OptionalMeta: map[string]string{"recipient.lookup": "service", "resource.lookup": "records"}}
	first, err := c.HandleDecide(t.Context(), req)
	if err != nil || first.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS {
		t.Fatalf("first decision = %v, %v", first, err)
	}
	req.StateRev, req.FactsThrough = 1, 2
	req.BizStateVersion, req.ExactSnapshot = first.GetBizStateVersion(), first.GetNewExactSnapshot()
	req.NewFacts = []*v1.Event{
		{SessionId: "s", Seq: 1, Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "e", ProposalId: first.GetProposalId(), WaitEffectIds: []string{"accepted-effect"},
		}}},
		{SessionId: "s", Seq: 2, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "accepted-effect", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	}
	last, err := c.HandleDecide(t.Context(), req)
	if err != nil || last.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE {
		t.Fatalf("final decision = %v, %v", last, err)
	}
}
