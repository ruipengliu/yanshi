package e2e

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type extPolicyFunc func(context.Context, spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error)

func (f extPolicyFunc) Evaluate(ctx context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return f(ctx, req, base)
}

func TestDecideDisclosureParity(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int
	}{
		{"restricted_destination", http.StatusForbidden},
		{"restricted_label", http.StatusForbidden},
		{"blocked_history", http.StatusForbidden},
		{"evidence", http.StatusOK},
		{"evidence_blocked", http.StatusOK},
		{"base_unavailable", http.StatusServiceUnavailable},
		{"evidence_unavailable", http.StatusServiceUnavailable},
		{"snapshot", http.StatusOK},
		{"snapshot_blocked", http.StatusGone},
		{"snapshot_foreign", http.StatusGone},
		{"snapshot_policy_denied", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			reg, err := target.NewRegistry(&target.Target{BusinessLine: "biz", ID: "companion", Version: "1",
				Decider: target.DeciderEndpoint{URL: "http://decider.test"}})
			executionMust(t, err)
			var sent *v1.DecideRequest
			decider := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
				sent = req
				return &v1.Proposal{
					ExecId: req.ExecId, ExecEpoch: req.ExecEpoch, ProposalId: "done",
					ExpectedStateRev: req.StateRev, ConsumedSeq: req.FactsThrough,
					Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				}, nil
			})
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				decider.ServeHTTP(rec, r)
				return rec.Result(), nil
			})}
			var denied, policyErr, snapshot string
			extPol := extPolicyFunc(func(_ context.Context, req spipolicy.Request, d spipolicy.Decision) (spipolicy.Decision, error) {
				if req.Stage == spipolicy.StageRelay {
					return spipolicy.Decision{Allow: req.Tenant.BusinessLine == "biz" && req.Destination == "biz/companion"}, nil
				}
				if req.ExitKind != policy.ExitExternalLoop.String() {
					return d, nil
				}
				if tc.name == "base_unavailable" {
					return spipolicy.Decision{}, spipolicy.ErrUnavailable
				}
				if tc.name == "snapshot_policy_denied" && snapshot != "" {
					d.Allow = false
					return d, nil
				}
				if denied != "" && req.Resource == denied {
					d.Allow = false
					return d, nil
				}
				if policyErr != "" && req.Resource == policyErr {
					if tc.name == "evidence_unavailable" {
						return spipolicy.Decision{}, spipolicy.ErrUnavailable
					}
					return spipolicy.Decision{}, errors.New("evidence check unavailable")
				}
				return d, nil
			})
			k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: reg,
				Blobs: artifact.NewMemBlobs(), HTTPClient: client, Security: wiring.SecurityOptions{
					ExternalPolicy: extPol,
				}})
			handler := gateway.New(k, gateway.Options{}).Handler()
			gen := ids.Sequential("disclosure")
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, k.Store, sid)
			st, err := k.Service.Load(ctx, sid)
			executionMust(t, err)
			taint := policy.TaintContext{Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY, Labels: []string{policy.UntrustedExternal}}
			var events []*v1.Event
			switch tc.name {
			case "restricted_destination":
				taint.RestrictDestinations, taint.Destinations = true, []string{"biz/other"}
			case "restricted_label":
				taint.Labels = []string{policy.ThirdParty}
			case "blocked_history":
				meta, err := k.Artifacts.PutImmutable(ctx, sid, "history", "text/plain", []byte("history"))
				executionMust(t, err)
				executionMust(t, k.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
					ExecId: "exec", InputId: "history", Steered: true, Input: []*v1.ContentBlock{meta.Block()},
				}}}))
				executionMust(t, k.Artifacts.BlockSession(ctx, sid))
			case "base_unavailable", "evidence_unavailable":
				policyErr = appendDecideEvidence(t, k, sid, &events, "hook")
			case "evidence_blocked":
				appendDecideEvidence(t, k, sid, &events, "blocked")
				executionMust(t, k.Artifacts.BlockSession(ctx, sid))
			case "evidence":
				denied = appendDecideEvidence(t, k, sid, &events, "denied")
				policyErr = appendDecideEvidence(t, k, sid, &events, "hook-error")
				missingID, _ := artifact.ParseURI(appendDecideEvidence(t, k, sid, &events, "missing"))
				executionMust(t, k.Artifacts.Blobs.Delete(ctx, missingID))
				appendDecideEvidence(t, k, sid, &events, "allowed")
			default:
				owner := sid
				if tc.name == "snapshot_foreign" {
					owner, err = gen.Session("user")
					executionMust(t, err)
				}
				snapshot, err = k.Artifacts.PutExactSnapshot(ctx, owner, []byte("checkpoint"))
				executionMust(t, err)
				id, _ := artifact.ParseURI(snapshot)
				if _, err := k.Artifacts.Stat(ctx, owner, id); !errors.Is(err, artifact.ErrNotFound) {
					t.Fatalf("reserved snapshot visible as attachment: %v", err)
				}
				if tc.name == "snapshot_blocked" {
					executionMust(t, k.Artifacts.BlockSession(ctx, sid))
				}
			}
			events = append(events, &v1.Event{Envelope: session.TaintEnvelope(st, taint), Payload: &v1.Event_InputAccepted{
				InputAccepted: &v1.InputAccepted{ExecId: "exec", InputId: "steer", Input: textBlocks("input"), Steered: true},
			}}, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: "exec", ExecEpoch: 1, StateRev: 1, ProposalId: "checkpoint", ConsumedSeq: st.Seq, ExactSnapshotArtifactRef: snapshot,
			}}})
			executionMust(t, k.Store.CommitAndWake(ctx, st, events...))
			cfg := k.WorkerConfig("worker", workqueue.Pool{}, nil)
			switch tc.name {
			case "base_unavailable":
				cfg.Targets = nil
			case "restricted_label":
				cfg.Targets, cfg.Policy = nil, nil
			}
			worker := runtime.New(cfg)
			_, err = worker.Step(ctx)
			executionMust(t, err)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/sessions/"+sid+"/executions/exec/decide", nil))
			if rec.Code != tc.want {
				t.Fatalf("HTTP = %d, want %d: %s", rec.Code, tc.want, rec.Body)
			}
			_, err = worker.Step(ctx)
			if tc.want == http.StatusServiceUnavailable {
				if sent != nil || !errors.Is(err, policy.ErrCheckUnavailable) {
					t.Fatalf("disclosed=%t, worker error=%v, want policy.ErrCheckUnavailable", sent != nil, err)
				}
				return
			}
			if tc.want == http.StatusGone {
				if sent != nil || !errors.Is(err, service.ErrSourceErased) {
					t.Fatalf("snapshot disclosed=%t, worker error=%v", sent != nil, err)
				}
				return
			}
			executionMust(t, err)
			if tc.want == http.StatusForbidden {
				st, err := k.Service.Load(ctx, sid)
				executionMust(t, err)
				if sent != nil || st.Executions.Get("exec").FailureCode != "disclosure_denied" {
					t.Fatalf("disclosed=%t, failure=%q", sent != nil, st.Executions.Get("exec").FailureCode)
				}
				return
			}
			var pulled v1.DecideRequest
			executionMust(t, protojson.Unmarshal(rec.Body.Bytes(), &pulled))
			if !proto.Equal(&pulled, sent) || pulled.ExactSnapshotArtifactRef != snapshot {
				t.Fatalf("decision views differ: HTTP=%v worker=%v", &pulled, sent)
			}
			if tc.name == "evidence" || tc.name == "evidence_blocked" {
				wantItems := 4
				if tc.name == "evidence_blocked" {
					wantItems = 1
				}
				if len(sent.EffectResults) != wantItems {
					t.Fatalf("got %d evidence items", len(sent.EffectResults))
				}
				for _, view := range sent.EffectResults {
					omit := view.EffectId != "allowed"
					if view.EvidenceRef == "" || view.InlineOmitted != omit || (view.InlineBody == nil) != omit {
						t.Fatalf("unexpected evidence disclosure: %v", view)
					}
				}
			}
		})
	}
}

func appendDecideEvidence(t *testing.T, k *wiring.Kernel, sid string, events *[]*v1.Event, id string) string {
	t.Helper()
	ref, digest, media, err := k.Service.StoreEffectResultArtifact(t.Context(), sid, id, 1, &v1.EffectResultBody{Content: textBlocks(id)})
	executionMust(t, err)
	*events = append(*events,
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: id, AdapterId: "local", CapabilityVersion: "1"}}},
		&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: id, FactId: "fact-" + id, EvidenceRef: ref, EvidenceSha256: digest, EvidenceMediaType: media,
			OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	)
	return ref
}

func TestDecideDisclosureInterruptions(t *testing.T) {
	st := &session.State{SessionID: "s", Created: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user"},
		Target: &v1.TargetRef{TargetId: "companion", Version: "1"}}
	for _, tc := range []struct {
		name     string
		evidence bool
		hookErr  error
		want     error
	}{
		{"cancel during base", false, nil, context.Canceled},
		{"cancel during evidence", true, nil, context.Canceled},
		{"internal cancellation", true, context.Canceled, context.Canceled},
		{"internal timeout", false, context.DeadlineExceeded, context.DeadlineExceeded},
		{"connection lost", true, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
		{"redact hook error", false, errors.New("internal detail"), policy.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			view := &v1.EffectResultView{EvidenceRef: artifact.URI("proof"), InlineBody: &v1.EffectResultBody{}}
			req := &v1.DecideRequest{SessionId: st.SessionID, EffectResults: []*v1.EffectResultView{view}}
			ext := extPolicyFunc(func(_ context.Context, r spipolicy.Request, d spipolicy.Decision) (spipolicy.Decision, error) {
				if r.Stage == spipolicy.StageRelay {
					return spipolicy.Decision{Allow: true}, nil
				}
				if tc.evidence != (r.Resource == view.EvidenceRef) {
					return d, nil
				}
				if tc.hookErr == nil {
					cancel()
				}
				return spipolicy.Decision{}, tc.hookErr
			})
			e := &policy.Evaluator{External: ext}
			if err := runtime.AuthorizeDecideRequest(ctx, st, req, e); !errors.Is(err, tc.want) || view.InlineBody == nil || view.InlineOmitted {
				t.Fatalf("err=%v, want %v without omission, view=%v", err, tc.want, view)
			}
		})
	}
}
