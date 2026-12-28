package e2e

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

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
		{"source_unavailable", http.StatusServiceUnavailable},
		{"snapshot", http.StatusOK},
		{"snapshot_blocked", http.StatusGone},
		{"snapshot_revoked", http.StatusGone},
		{"snapshot_foreign", http.StatusGone},
		{"snapshot_hook_denied", http.StatusForbidden},
		{"snapshot_revoked_during_evidence", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			reg, err := target.NewRegistry(&target.Target{BusinessLine: "biz", ID: "companion", Version: "1",
				Decider: target.DeciderEndpoint{URL: "http://decider.test"}})
			executionMust(t, err)
			var sent *v2.DecideRequest
			decider := v2DecideMux(func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
				sent = req
				return &v2.Proposal{
					ExecId: req.ExecId, ExecEpoch: req.ExecEpoch, ProposalId: "done",
					ExpectedStateRev: req.StateRev, ConsumedSeq: req.FactsThrough,
					Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
					Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				}, nil
			})
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				decider.ServeHTTP(rec, r)
				return rec.Result(), nil
			})}
			var denied, hookError, snapshot, sourceErrorID, revokeOnEvidence string
			outage := shard.Unavailable(7)
			var revokedID string
			hook := riskHookFunc(func(_ context.Context, req policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
				if req.Exit != policy.ExitExternalLoop {
					return d, nil
				}
				if req.Destination != "biz/companion" || req.BusinessLine != "biz" {
					t.Errorf("unexpected destination %q for %q", req.Destination, req.BusinessLine)
				}
				if revokeOnEvidence != "" && slices.Contains(req.ArtifactRefs, revokeOnEvidence) {
					revokedID, _ = artifact.ParseURI(snapshot)
				}
				if slices.Contains(req.ArtifactRefs, denied) {
					d.Decision = policy.Deny
				}
				if tc.name == "base_unavailable" {
					return d, outage
				}
				if slices.Contains(req.ArtifactRefs, hookError) {
					if tc.name == "evidence_unavailable" {
						return d, outage
					}
					return d, errors.New("evidence check unavailable")
				}
				return d, nil
			})
			k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: reg,
				Blobs: artifact.NewMemBlobs(), HTTPClient: client, Security: wiring.SecurityOptions{
					DisclosureHooks: []policy.RiskHook{hook},
					Revocations: summaryRevocation(func(_ context.Context, _, _ string, sources []summary.SourceVersion) (bool, string, error) {
						for _, src := range sources {
							if src.Kind == "artifact" && src.ID == revokedID {
								return true, "erasure", nil
							}
							if src.Kind == "artifact" && src.ID == sourceErrorID {
								return false, "", outage
							}
						}
						return false, "", nil
					}),
					AcceptRelay: func(_ context.Context, bl, dest string) (bool, error) {
						return bl == "biz" && dest == "biz/companion", nil
					},
				}})
			handler := gateway.New(k, gateway.Options{}).Handler()
			gen := ids.Sequential("disclosure")
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, k.Store, sid)
			st, err := k.Service.Load(ctx, sid)
			executionMust(t, err)
			taint := policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY, Labels: []string{policy.UntrustedExternal}}
			var events []*v2.Event
			switch tc.name {
			case "restricted_destination":
				taint.RestrictDestinations, taint.Destinations = true, []string{"biz/other"}
			case "restricted_label":
				taint.Labels = []string{policy.ThirdParty}
			case "blocked_history":
				// 已消费的附件仍受历史披露约束。
				meta, err := k.Artifacts.PutImmutable(ctx, sid, "history", "text/plain", []byte("history"))
				executionMust(t, err)
				executionMust(t, k.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{
					ExecId: "exec", InputId: "history", Steered: true, Input: []*v2.ContentBlock{meta.Block()},
				}}}))
				executionMust(t, k.Artifacts.BlockSession(ctx, sid))
			case "base_unavailable", "evidence_unavailable":
				hookError = appendDecideEvidence(t, k, sid, &events, "hook")
			case "source_unavailable":
				sourceErrorID, _ = artifact.ParseURI(appendDecideEvidence(t, k, sid, &events, "source-error"))
			case "evidence_blocked":
				appendDecideEvidence(t, k, sid, &events, "blocked")
				executionMust(t, k.Artifacts.BlockSession(ctx, sid))
			case "evidence":
				denied = appendDecideEvidence(t, k, sid, &events, "denied")
				hookError = appendDecideEvidence(t, k, sid, &events, "hook-error")
				revokedID, _ = artifact.ParseURI(appendDecideEvidence(t, k, sid, &events, "revoked"))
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
				switch tc.name {
				case "snapshot_blocked":
					executionMust(t, k.Artifacts.BlockSession(ctx, sid))
				case "snapshot_revoked":
					_, err = k.Stores.Revocations.Revoke(ctx, revocation.Record{
						Key:       revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "artifact", ID: id},
						SessionID: sid, MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
					})
					executionMust(t, err)
				case "snapshot_hook_denied":
					denied = snapshot
				case "snapshot_revoked_during_evidence":
					revokeOnEvidence = appendDecideEvidence(t, k, sid, &events, "trigger")
				}
			}
			// 直接重放已接受事实，跨会话用例也能验证读取时的独立防线。
			events = append(events, &v2.Event{Envelope: session.TaintEnvelope(st, taint), Payload: &v2.Event_InputAccepted{
				InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: "steer", Input: model.TextBlocks("input"), Steered: true},
			}}, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: "exec", ExecEpoch: 1, StateRev: 1, ProposalId: "checkpoint", ConsumedSeq: st.Seq, ExactSnapshotArtifactRef: snapshot,
			}}})
			executionMust(t, k.Store.CommitAndWake(ctx, st, events...))
			cfg := k.WorkerConfig("worker", workqueue.Pool{}, nil)
			// 未装配目标目录时，显式策略或会话约束都应触发披露检查。
			switch tc.name {
			case "base_unavailable":
				cfg.Targets = nil
			case "restricted_label":
				cfg.Targets, cfg.Policy = nil, nil
			}
			worker := runtime.New(cfg)
			_, err = worker.Step(ctx) // 先接管，再比较同一代次和事实水位下的两份视图。
			executionMust(t, err)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v2/sessions/"+sid+"/executions/exec/decide", nil))
			if rec.Code != tc.want {
				t.Fatalf("HTTP = %d, want %d: %s", rec.Code, tc.want, rec.Body)
			}
			if revokeOnEvidence != "" {
				revokedID = "" // 在 Worker 的同一裁决点重复注入撤回。
			}
			_, err = worker.Step(ctx)
			if tc.want == http.StatusServiceUnavailable {
				if sent != nil || !errors.Is(err, outage) || !errors.Is(err, shard.ErrUnavailable) {
					t.Fatalf("disclosed=%t, worker error=%v, want original shard error", sent != nil, err)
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
			var pulled v2.DecideRequest
			executionMust(t, protojson.Unmarshal(rec.Body.Bytes(), &pulled))
			if !proto.Equal(&pulled, sent) || pulled.ExactSnapshotArtifactRef != snapshot {
				t.Fatalf("decision views differ: HTTP=%v worker=%v", &pulled, sent)
			}
			if tc.name == "evidence" || tc.name == "evidence_blocked" {
				wantItems := 5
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

func appendDecideEvidence(t *testing.T, k *wiring.Kernel, sid string, events *[]*v2.Event, id string) string {
	t.Helper()
	ref, digest, media, err := k.Service.StoreEffectResultArtifact(t.Context(), sid, id, 1, &v2.EffectResultBody{Content: model.TextBlocks(id)})
	executionMust(t, err)
	*events = append(*events,
		&v2.Event{Payload: &v2.Event_EffectDispatched{EffectDispatched: &v2.EffectDispatched{EffectId: id, AdapterId: "local", CapabilityVersion: "1"}}},
		&v2.Event{Payload: &v2.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v2.EffectEvidenceRecorded{
			EffectId: id, FactId: "fact-" + id, EvidenceRef: ref, EvidenceSha256: digest, EvidenceMediaType: media,
			OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	)
	return ref
}

func TestDecideDisclosureInterruptions(t *testing.T) {
	st := &session.State{SessionID: "s", Created: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user"},
		Target: &v2.TargetRef{TargetId: "companion", Version: "1"}}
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
			view := &v2.EffectResultView{EvidenceRef: artifact.URI("proof"), InlineBody: &v2.EffectResultBody{}}
			req := &v2.DecideRequest{SessionId: st.SessionID, EffectResults: []*v2.EffectResultView{view}}
			hook := riskHookFunc(func(_ context.Context, r policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
				if tc.evidence != slices.Contains(r.ArtifactRefs, view.EvidenceRef) {
					return d, nil
				}
				if tc.hookErr == nil {
					cancel()
				}
				return d, tc.hookErr
			})
			e := &policy.Evaluator{Hooks: []policy.RiskHook{hook}}
			if err := runtime.AuthorizeDecideRequest(ctx, st, req, e, nil); !errors.Is(err, tc.want) || view.InlineBody == nil || view.InlineOmitted {
				t.Fatalf("err=%v, want %v without omission, view=%v", err, tc.want, view)
			}
		})
	}
}
