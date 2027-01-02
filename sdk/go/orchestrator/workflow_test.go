package orchestrator_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

func TestParallelBranchTimerAndRestore(t *testing.T) {
	target := orchestrator.EffectTarget{Recipient: "operator", Resource: "records", Texts: []string{"lookup"}}
	lookup := func(name string) orchestrator.StepFunc {
		return func(step *orchestrator.StepContext) error {
			id, err := step.Capability("lookup", "lookup", "v1", target, []byte(`{"name":"`+name+`"}`))
			if err != nil {
				return err
			}
			return step.Set(name, id)
		}
	}
	at := time.Unix(1700000000, 0)
	workflow := (&orchestrator.Workflow{BizVersion: "business/v1", BizStateVersion: "state/v1"}).
		Parallel("lookup", map[string]orchestrator.StepFunc{"b": lookup("b"), "a": lookup("a")}).
		Branch("branch", func(step *orchestrator.StepContext) (string, error) {
			var id string
			ok, err := step.Get("a", &id)
			if err != nil || !ok || step.EffectID(id) != "effect-a" || !step.Completed("lookup") {
				return "", errors.New("missing pending intent mapping")
			}
			return "timer", nil
		}).
		Step("skip", func(*orchestrator.StepContext) error { return errors.New("wrong branch") }).
		Step("timer", func(step *orchestrator.StepContext) error { return step.WaitTimer(at) }).
		Step("done", func(step *orchestrator.StepContext) error { return step.Done() })
	run := orchestrator.Runner{Workflow: workflow}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", ExecEpoch: 1, BizVersion: workflow.BizVersion}
	p := decide(t, run, req)
	retry := decide(t, run, proto.CloneOf(req))
	enc := proto.MarshalOptions{Deterministic: true}
	before, _ := enc.Marshal(p)
	after, _ := enc.Marshal(retry)
	if !bytes.Equal(before, after) || p.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS ||
		len(p.GetIntents()) != 2 || string(p.GetIntents()[0].GetParamsJson()) != `{"name":"a"}` {
		t.Fatalf("parallel proposal = %v", p)
	}

	advance(req, p, "effect-a", "effect-b")
	branch := decide(t, run, req)
	advance(req, branch)
	timer := decide(t, run, req)
	if timer.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER || !timer.GetControl().GetResumeAt().AsTime().Equal(at) {
		t.Fatalf("timer proposal = %v", timer)
	}
	advance(req, timer)
	if done := decide(t, run, req); done.GetControl().GetKind() != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatalf("terminal proposal = %v", done)
	}
	req.BizStateVersion = "unknown"
	if _, err := run.HandleDecide(t.Context(), req); err == nil {
		t.Fatal("unsupported state version was accepted")
	}
}

func advance(req *v1.DecideRequest, p *v1.Proposal, effects ...string) {
	req.StateRev++
	req.ExactSnapshot, req.ExactSnapshotArtifactRef = p.GetNewExactSnapshot(), p.GetNewExactSnapshotArtifactRef()
	req.BizStateVersion = p.GetBizStateVersion()
	req.ConsumedSeq = p.GetConsumedSeq()
	req.FactsThrough = req.GetConsumedSeq() + 1
	req.NewFacts = []*v1.Event{{SessionId: req.GetSessionId(), Seq: req.GetFactsThrough(),
		Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: req.GetExecId(), StateRev: req.GetStateRev(), ProposalId: p.GetProposalId(), EffectIds: effects,
		}}}}
}

func decide(t *testing.T, run orchestrator.Runner, req *v1.DecideRequest) *v1.Proposal {
	t.Helper()
	p, err := run.HandleDecide(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

type snapshots map[string][]byte

func (s snapshots) Upload(_ context.Context, sid, id string, data []byte) (string, error) {
	ref := "artifact://" + sid + "-" + id
	if old := s[ref]; old != nil && !bytes.Equal(old, data) {
		return "", errors.New("different snapshot for the same proposal")
	}
	s[ref] = bytes.Clone(data)
	return ref, nil
}

func (s snapshots) Read(_ context.Context, _, ref string) ([]byte, error) {
	return s[ref], nil
}

func TestSnapshotSpill(t *testing.T) {
	workflow := (&orchestrator.Workflow{BizVersion: "business", BizStateVersion: "state"}).
		Step("spill", func(s *orchestrator.StepContext) error {
			return s.Set("data", strings.Repeat("a", orchestrator.MaxExactSnapshotBytes))
		}).
		Step("restore", func(s *orchestrator.StepContext) error {
			var data string
			if ok, err := s.Get("data", &data); err != nil || !ok || len(data) != orchestrator.MaxExactSnapshotBytes {
				return errors.New("lost artifact-backed state")
			}
			return s.Fail("business_error")
		})
	run := orchestrator.Runner{Workflow: workflow}
	req := &v1.DecideRequest{SessionId: "s", ExecId: "e", ExecEpoch: 1, BizVersion: "business"}
	if _, err := run.HandleDecide(t.Context(), req); err == nil {
		t.Fatal("oversize snapshot accepted without artifact access")
	}
	store := snapshots{}
	run.Reader, run.Uploader = store, store
	first := decide(t, run, req)
	second := decide(t, run, req)
	if first.GetNewExactSnapshotArtifactRef() == "" || len(first.GetNewExactSnapshot()) != 0 || !proto.Equal(first, second) || len(store) != 1 {
		t.Fatalf("spill refs %q vs %q", first.GetNewExactSnapshotArtifactRef(), second.GetNewExactSnapshotArtifactRef())
	}
	advance(req, first)
	if p := decide(t, run, req); p.GetControl().GetFailureCode() != "business_error" {
		t.Fatalf("restored control = %v", p.GetControl())
	}
}

func TestHTTPRejectsUnknownFieldsAndMandatory(t *testing.T) {
	run := orchestrator.Runner{Workflow: (&orchestrator.Workflow{BizVersion: "business", BizStateVersion: "state"}).
		Step("done", func(s *orchestrator.StepContext) error { return s.Done() })}
	handler := orchestrator.HTTPHandler(run, nil)
	for _, test := range []struct {
		body string
		code int
	}{
		{`{"sessionId":"s","execId":"e","execEpoch":"1","bizVersion":"business","unknown":true}`, http.StatusBadRequest},
		{`{"sessionId":"s","execId":"e","execEpoch":"1","bizVersion":"business","optionalMeta":{"future":"ok"}}`, http.StatusOK},
		{`{"sessionId":"s","execId":"e","execEpoch":"1","bizVersion":"business","factsThrough":"1","newFacts":[{"seq":"1","sessionId":"s","envelope":{"mandatory":[{"kind":"unknown","version":1}]}}]}`, http.StatusUnprocessableEntity},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", "/decide", strings.NewReader(test.body)))
		if w.Code != test.code {
			t.Fatalf("HTTP %d, want %d", w.Code, test.code)
		}
		if test.code == http.StatusOK {
			if _, err := v1.DecodeProposalJSON(w.Body.Bytes(), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestNegotiateHandler(t *testing.T) {
	handler := orchestrator.NegotiateHandler(orchestrator.TierL0Mediated, "constraint")
	for _, tc := range []struct {
		name, body, rejection string
		status                int
	}{
		{"accepted", `{"protocolMajor":1,"protocolMinor":3,"guaranteeTier":"TIER_L0_MEDIATED","supportedMandatoryKinds":["constraint"],"requiredSemantics":["durable_control"]}`, "", 200},
		{"version", `{"protocolMajor":2}`, "unsupported_protocol", 422},
		{"tier", `{"protocolMajor":1,"guaranteeTier":"TIER_STEP_CHECKPOINT"}`, "unsupported_guarantee_tier", 422},
		{"unknown mandatory", `{"protocolMajor":1,"supportedMandatoryKinds":["constraint","unknown"]}`, "unsupported_mandatory_kinds", 422},
		{"missing mandatory", `{"protocolMajor":1}`, "unsupported_mandatory_kinds", 422},
		{"duplicate mandatory", `{"protocolMajor":1,"supportedMandatoryKinds":["constraint","constraint"]}`, "unsupported_mandatory_kinds", 422},
		{"unknown semantics", `{"protocolMajor":1,"requiredSemantics":["unknown"]}`, "unsupported_required_semantics", 422},
		{"unknown field", `{"protocolMajor":1,"unknown":true}`, "", 400},
		{"ambiguous major", `{"protocolMajor":1,"protocol_major":2}`, "", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest("POST", "/negotiate", strings.NewReader(tc.body)))
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d", w.Code, tc.status)
			}
			if tc.status == 400 {
				return
			}
			var out v1.NegotiateResponse
			if err := protojson.Unmarshal(w.Body.Bytes(), &out); err != nil || out.GetRejectionCode() != tc.rejection ||
				out.GetProtocolMajor() != 1 || out.GetProtocolMinor() != 0 || out.GetGuaranteeTier() != orchestrator.TierL0Mediated {
				t.Fatalf("negotiation = %v, %v", &out, err)
			}
			if tc.status == 200 && (!slices.Equal(out.GetSupportedMandatoryKinds(), []string{"constraint"}) ||
				!slices.Equal(out.GetRequiredSemantics(), []string{"durable_control"})) {
				t.Fatalf("accepted profile = %v", &out)
			}
		})
	}
}

func TestServerMux(t *testing.T) {
	run := orchestrator.Runner{Workflow: (&orchestrator.Workflow{BizVersion: "business", BizStateVersion: "state"}).
		Step("done", func(s *orchestrator.StepContext) error { return s.Done() })}
	for _, tc := range []struct {
		method, path, token, body string
		status                    int
	}{
		{"GET", "/readyz", "", "", 200},
		{"GET", "/negotiate", "", "", 405},
		{"POST", "/negotiate", "", `{"protocolMajor":1}`, 401},
		{"POST", "/negotiate", "secret", `{"protocolMajor":1,"guaranteeTier":"TIER_L0_MEDIATED"}`, 200},
		{"POST", "/decide", "SECRET", "", 401},
		{"POST", "/decide", "secret", `{"sessionId":"s","execId":"e","execEpoch":"1","bizVersion":"business"}`, 200},
		{"POST", "/decide", "secret", `{"sessionId":"s","execId":"e","execEpoch":"1","bizVersion":"business","unknown":true}`, 400},
		{"POST", "/unknown", "secret", "", 404},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		orchestrator.NewServerMux(run, "secret", nil).ServeHTTP(w, r)
		if w.Code != tc.status || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s = %d, want %d; headers=%v", tc.method, tc.path, w.Code, tc.status, w.Header())
		}
	}
}

func TestBuiltInEffectsReplyAndWorkflowHandler(t *testing.T) {
	t.Run("builtin_effect_capabilities_and_cancel_defaults", func(t *testing.T) {
		wf := (&orchestrator.Workflow{BizVersion: "v1", BizStateVersion: "s1"}).
			Step("emit", func(s *orchestrator.StepContext) error {
				if _, err := s.Output("out", orchestrator.EffectTarget{Recipient: "end_user", Resource: "output://end_user/out", Texts: []string{"hi"}}, []byte(`{"text":"hi"}`)); err != nil {
					return err
				}
				if _, err := s.Interaction("ask", orchestrator.EffectTarget{Recipient: "end_user", Resource: "interaction://ask"}, []byte(`{"q":"ok"}`)); err != nil {
					return err
				}
				if _, err := s.Schedule("sched", orchestrator.EffectTarget{Recipient: "schedule", Resource: "schedule://s"}, []byte(`{"at":"later"}`)); err != nil {
					return err
				}
				if _, err := s.SpawnChild("child", orchestrator.EffectTarget{Recipient: "worker", Resource: "worker"}, []byte(`{"task":"x"}`)); err != nil {
					return err
				}
				if _, err := s.Cancel("cancel", "eff_target_1", orchestrator.EffectTarget{}); err != nil {
					return err
				}
				return s.Done()
			})
		req := &v1.DecideRequest{SessionId: "s", ExecId: "e", ExecEpoch: 1, BizVersion: "v1"}
		prop := decide(t, orchestrator.Runner{Workflow: wf}, req)
		want := []struct {
			kind      v1.EffectKind
			capID     string
			capVer    string
			recipient string
			resource  string
		}{
			{v1.EffectKind_EFFECT_KIND_OUTPUT, "output", "v1", "end_user", "output://end_user/out"},
			{v1.EffectKind_EFFECT_KIND_INTERACTION, "interaction", "v1", "end_user", "interaction://ask"},
			{v1.EffectKind_EFFECT_KIND_SCHEDULE, "schedule", "v1", "schedule", "schedule://s"},
			{v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, "child_execution", "v1", "worker", "worker"},
			{v1.EffectKind_EFFECT_KIND_CANCEL, "cancel", "v1", "cancel", "eff_target_1"},
		}
		if len(prop.GetIntents()) != len(want) {
			t.Fatalf("got %d intents, want %d", len(prop.GetIntents()), len(want))
		}
		for i, w := range want {
			got := prop.GetIntents()[i]
			if got.GetKind() != w.kind || got.GetCapabilityId() != w.capID || got.GetCapabilityVersion() != w.capVer ||
				got.GetRecipient() != w.recipient || got.GetResource() != w.resource || got.GetSafetyProjection().GetPayloadSha256() == "" {
				t.Fatalf("intent[%d] = %+v, want %+v", i, got, w)
			}
		}
	})

	t.Run("reply_and_workflow_handler", func(t *testing.T) {
		wf := (&orchestrator.Workflow{BizVersion: "v1", BizStateVersion: "s1"}).
			Step("reply", func(s *orchestrator.StepContext) error {
				if _, err := s.Reply(""); err == nil {
					return errors.New("empty reply must fail closed")
				}
				if _, err := s.Reply("hello " + s.LastUserText()); err != nil {
					return err
				}
				return s.Done()
			})
		h := wf.Handler()

		neg := httptest.NewRecorder()
		h.ServeHTTP(neg, httptest.NewRequest(http.MethodPost, "/negotiate", strings.NewReader(`{"protocolMajor":1,"guaranteeTier":"TIER_L0_MEDIATED"}`)))
		if neg.Code != http.StatusOK {
			t.Fatalf("negotiate default tier status=%d body=%s", neg.Code, neg.Body.String())
		}
		var negResp v1.NegotiateResponse
		if err := protojson.Unmarshal(neg.Body.Bytes(), &negResp); err != nil || negResp.GetGuaranteeTier() != orchestrator.TierL0Mediated {
			t.Fatalf("negotiate default resp = %+v err=%v", &negResp, err)
		}

		// Explicit GuaranteeTier override must be honored by Workflow.Handler.
		cpWF := (&orchestrator.Workflow{
			BizVersion:      "v1",
			BizStateVersion: "s1",
			GuaranteeTier:   orchestrator.TierStepCheckpoint,
		}).Step("done", func(s *orchestrator.StepContext) error { return s.Done() })
		cpNeg := httptest.NewRecorder()
		cpWF.Handler().ServeHTTP(cpNeg, httptest.NewRequest(http.MethodPost, "/negotiate", strings.NewReader(`{"protocolMajor":1,"guaranteeTier":"TIER_STEP_CHECKPOINT"}`)))
		if cpNeg.Code != http.StatusOK {
			t.Fatalf("negotiate override tier status=%d body=%s", cpNeg.Code, cpNeg.Body.String())
		}
		var cpNegResp v1.NegotiateResponse
		if err := protojson.Unmarshal(cpNeg.Body.Bytes(), &cpNegResp); err != nil || cpNegResp.GetGuaranteeTier() != orchestrator.TierStepCheckpoint {
			t.Fatalf("negotiate override resp = %+v err=%v", &cpNegResp, err)
		}

		decBody, _ := protojson.Marshal(&v1.DecideRequest{
			SessionId: "s1", ExecId: "e1", BizVersion: "v1", ExecEpoch: 1, FactsThrough: 1,
			NewFacts: []*v1.Event{{SessionId: "s1", Seq: 1, Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: "e1",
				Input:  []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "world"}}}},
			}}}},
		})
		dec := httptest.NewRecorder()
		h.ServeHTTP(dec, httptest.NewRequest(http.MethodPost, "/decide", bytes.NewReader(decBody)))
		if dec.Code != http.StatusOK {
			t.Fatalf("decide status=%d body=%s", dec.Code, dec.Body.String())
		}
		prop, err := v1.DecodeProposalJSON(dec.Body.Bytes(), nil)
		if err != nil {
			t.Fatalf("DecodeProposalJSON: %v", err)
		}
		if len(prop.GetIntents()) != 1 {
			t.Fatalf("expected 1 reply intent, got %d", len(prop.GetIntents()))
		}
		intent := prop.GetIntents()[0]
		if intent.GetKind() != v1.EffectKind_EFFECT_KIND_OUTPUT || intent.GetCapabilityId() != "output" ||
			intent.GetCapabilityVersion() != "v1" || intent.GetRecipient() != "end_user" ||
			intent.GetResource() != "output://end_user/reply" || !slices.Equal(intent.GetSafetyProjection().GetTexts(), []string{"hello world"}) {
			t.Fatalf("unexpected reply intent: %+v", intent)
		}
	})
}
