package service_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
)

type prepareRisk func(policy.DisclosureRequest) policy.DisclosureDecision

func (f prepareRisk) TightenDisclosure(_ context.Context, r policy.DisclosureRequest, _ policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return f(r), nil
}

type prepareFixture struct {
	s            *service.Service
	sid          string
	proposal     *v2.Proposal
	requests     []*v2.PrepareRequest
	response     *v2.PrepareResponse
	transportErr error
}

func newPrepareFixture(t *testing.T) *prepareFixture {
	t.Helper()
	s, sid, _ := executionService(t)
	payload := []byte(`{"value":1}`)
	hash, err := jcs.ParamsSHA256(payload)
	if err != nil {
		t.Fatal(err)
	}
	f := &prepareFixture{s: s, sid: sid, proposal: baseProposal(), response: &v2.PrepareResponse{
		ImmutableCommand: payload, DisplayManifestJcs: payload, ResourceVersion: "rev1",
		SafetyProjection: &v2.SafetyProjection{Recipient: "rec", PayloadSha256: hash, Texts: []string{"1"}},
	}}
	cat, err := authority.NewStaticAdapterCatalog(authority.AdapterRegistration{
		AdapterID: "testadapter", ReceiverID: "receiver", BusinessLine: "biz", TargetID: "t", TargetVersion: "1",
		Recipient: "rec", Resource: "res", PolicyVersion: "p1", Risk: v2.Risk_RISK_LOW, ApprovalMode: authority.ApprovalModeExempt,
		Preparer: func(_ context.Context, r *v2.PrepareRequest) (*v2.PrepareResponse, error) {
			f.requests = append(f.requests, proto.CloneOf(r))
			if len(r.ParamsJson) == 0 {
				return nil, errors.New("empty prepare request")
			}
			return f.response, f.transportErr
		},
		Spec: &v2.AdapterCapabilitySpec{
			CapabilityId: "tool", CapabilityVersion: "1", CanonicalizerVersion: "jcs", RequiresPrepare: true,
			IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, IdempotencyWindowSeconds: 60,
			ReconcileMode: v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID, CancelMode: v2.CancelMode_CANCEL_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	resolver := &authority.Resolver{Clock: s.Store.Clock, AdapterCatalog: cat, Effects: s.Effects,
		CurrentScope: func(context.Context, *session.State) (policy.CapabilityScope, error) {
			return policy.CapabilityScope{}, nil
		}}
	s.ResolveEffect = resolver.ResolveEffect
	s.Policy = &policy.Evaluator{}
	f.proposal.Intents = []*v2.EffectIntent{{
		IntentId: "one", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "tool", CapabilityVersion: "1",
		Recipient: "rec", Resource: "res", ParamsJson: slices.Clone(payload),
	}}
	return f
}

func TestPrepareRequiresAuthorizedProposal(t *testing.T) {
	for _, reason := range []string{"denied", "requires_disclosure_approval", "unsupported_sibling", "invalid_params", "stale_projection"} {
		t.Run(reason, func(t *testing.T) {
			ctx := t.Context()
			f := newPrepareFixture(t)
			known, err := f.s.Load(ctx, f.sid)
			if err != nil {
				t.Fatal(err)
			}
			want := service.ErrInvalid
			switch reason {
			case "denied", "requires_disclosure_approval":
				f.s.Policy.Hooks = []policy.RiskHook{prepareRisk(func(policy.DisclosureRequest) policy.DisclosureDecision {
					if reason == "denied" {
						return policy.DisclosureDecision{Decision: policy.Deny}
					}
					return policy.DisclosureDecision{Decision: policy.RequireApproval, RequiredApproval: true}
				})}
				want = policy.ErrDenied
			case "unsupported_sibling":
				sibling := proto.CloneOf(f.proposal.Intents[0])
				sibling.IntentId, sibling.ModelParamsJson = "two", []byte("{}")
				f.proposal.Intents = append(f.proposal.Intents, sibling)
			case "invalid_params":
				f.proposal.Intents[0].ParamsJson = nil
			case "stale_projection":
				other := known.Clone()
				if err := f.s.Store.Commit(ctx, other, &v2.Event{Payload: &v2.Event_InputAccepted{
					InputAccepted: &v2.InputAccepted{ExecId: "exec", Steered: true},
				}}); err != nil {
					t.Fatal(err)
				}
				want = service.ErrConflict
			}
			_, _, err = f.s.SubmitProposalWithState(ctx, known, f.proposal, nil)
			if !errors.Is(err, want) || len(f.requests) != 0 {
				t.Fatalf("err=%v, prepare calls=%d, want %v before disclosure", err, len(f.requests), want)
			}
		})
	}
}

func TestPreparedEffectReusesCommittedCommand(t *testing.T) {
	ctx := t.Context()
	f := newPrepareFixture(t)
	response, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := effect.Key{SessionID: f.sid, EffectID: response.GetEffectIdsByIntent()["one"]}
	if len(f.requests) != 1 || key.EffectID == "" || f.requests[0].EffectId != key.EffectID ||
		!slices.Equal(f.requests[0].ParamsJson, f.proposal.Intents[0].ParamsJson) {
		t.Fatal("prepare must bind the committed effect ID and original parameters")
	}
	replay, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
	if err != nil || !proto.Equal(replay, response) {
		t.Fatalf("receipt replay failed: %v", err)
	}
	st, err := f.s.Load(ctx, f.sid)
	if err != nil {
		t.Fatal(err)
	}
	row, err := f.s.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	want := proto.CloneOf(f.response)
	f.response.ResourceVersion = "changed"
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil || row.ParamsJSON != "" || !cmd.RequiresPrepare || !proto.Equal(cmd.Prepared, want) {
		t.Fatalf("prepared command was not durably bound: %v", err)
	}
	var calls int
	adapter := service.EffectDispatchAdapter{ID: row.AdapterID, Command: cmd,
		Dispatch: func(_ context.Context, sent effect.Effect, in effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			calls++
			if sent.Key != key || len(in.ParamsJSON) != 0 || !proto.Equal(in.Prepared, want) {
				t.Fatal("dispatch changed the prepared command")
			}
			return nil, nil
		}}
	if err := f.s.DispatchEffect(ctx, f.sid, key.EffectID, adapter, effect.ApprovalProof{}); err != nil {
		t.Fatal(err)
	}
	sent, err := f.s.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.RecheckEffectRetry(ctx, sent); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(f.requests) != 1 {
		t.Fatalf("dispatch=%d prepare=%d", calls, len(f.requests))
	}
	resolve := f.s.ResolveEffect
	f.s.ResolveEffect = func(ctx context.Context, st *session.State, intent *v2.EffectIntent) (service.EffectPolicy, error) {
		r, err := resolve(ctx, st, intent)
		r.Capability.RequiresPrepare = false
		return r, err
	}
	if err := f.s.RecheckEffectRetry(ctx, sent); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("retry after changing command mode: %v", err)
	}
}

func TestPrepareFailureLeavesProposalUncommitted(t *testing.T) {
	for _, mode := range []string{"rejected", "missing", "unauthorized_artifact", "altered_command"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f := newPrepareFixture(t)
			want := service.ErrInvalid
			switch mode {
			case "rejected":
				f.response.RejectionCode = "declined"
			case "missing":
				f.response = nil
			case "unauthorized_artifact":
				f.response.SafetyProjection.ArtifactRefs = []string{"not-an-authorized-reference"}
				want = policy.ErrDenied
			case "altered_command":
				f.response.ImmutableCommand = []byte("{}")
				want = effect.ErrInvalid
			}
			if _, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil); !errors.Is(err, want) || len(f.requests) != 1 {
				t.Fatalf("prepare calls=%d err=%v want %v", len(f.requests), err, want)
			}
			st, err := f.s.Load(ctx, f.sid)
			if err != nil || st.Seq != 2 {
				t.Fatalf("failed proposal changed the log: %v", err)
			}
			key := effect.Key{SessionID: f.sid, EffectID: f.requests[0].EffectId}
			if _, err := f.s.Effects.Get(ctx, key); !errors.Is(err, effect.ErrNotFound) {
				t.Fatalf("failed proposal left an effect: %v", err)
			}
		})
	}
}

func TestProposalBindsContentOnceOutsideCommit(t *testing.T) {
	f := newPrepareFixture(t)
	f.s.Budgets = usage.NewMemBudgets()
	inTx := false
	transaction := f.s.ExecutionTransaction
	f.s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
		inTx = true
		defer func() { inTx = false }()
		return transaction(ctx, scope, fn)
	}
	var calls int
	f.s.EffectApproval.CheckContent = func(context.Context, *v2.SafetyProjection) error {
		calls++
		if inTx {
			t.Error("external content check ran inside the session transaction")
		}
		return nil
	}
	if _, err := f.s.SubmitProposal(t.Context(), f.sid, f.proposal, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("ran %d content checks for the same proposal", calls)
	}
}

func TestPrepareRechecksAfterPolicyWait(t *testing.T) {
	for _, phase := range []struct {
		name     string
		at, want int
	}{{"before_prepare", 2, 0}, {"after_prepare", 3, 1}} {
		for _, change := range []string{"new_input", "account_erased", "session_erased"} {
			t.Run(phase.name+"/"+change, func(t *testing.T) {
				f := newPrepareFixture(t)
				ctx := t.Context()
				st, err := f.s.Load(ctx, f.sid)
				if err != nil {
					t.Fatal(err)
				}
				checks := 0
				f.s.Policy.Hooks = []policy.RiskHook{prepareRisk(func(policy.DisclosureRequest) policy.DisclosureDecision {
					checks++
					// 第二次是发送给适配器前的策略检查，第三次复查返回的工件。
					if checks == phase.at {
						var err error
						switch change {
						case "new_input":
							err = f.s.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", Steered: true}}})
						case "account_erased":
							_, err = f.s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: st.Created.BusinessLine, EndUser: st.Created.EndUser, RequestID: "erase", RequestedAt: f.s.Store.Clock.Now()})
						case "session_erased":
							_, err = f.s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: f.sid, BusinessLine: st.Created.BusinessLine, Reason: "end_user", RequestedAt: f.s.Store.Clock.Now()})
						}
						if err != nil {
							t.Fatal(err)
						}
					}
					return policy.DisclosureDecision{Decision: policy.Allow}
				})}
				_, err = f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
				if checks < phase.at || err == nil || len(f.requests) != phase.want {
					t.Fatalf("checks=%d prepare=%d err=%v", checks, len(f.requests), err)
				}
			})
		}
	}

}
func TestPrepareOutageIsRetryableWithSameIdentity(t *testing.T) {
	f := newPrepareFixture(t)
	ctx := t.Context()
	f.transportErr = errors.New("private-synthetic-marker")
	_, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
	if !errors.Is(err, service.ErrPrepareUnavailable) || errors.Is(err, service.ErrInvalid) || strings.Contains(err.Error(), "private-synthetic-marker") {
		t.Fatal("transient preparation failure misclassified or exposed")
	}
	f.transportErr = nil
	if _, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil); err != nil {
		t.Fatal(err)
	}
	if len(f.requests) != 2 || !proto.Equal(f.requests[0], f.requests[1]) {
		t.Fatal("prepare retry changed command identity")
	}
}

func TestProposalAccessCheckedOnCommitAndReplay(t *testing.T) {
	for _, variant := range []string{"direct", "known", "replay", "known_replay"} {
		for _, change := range []string{"access_denied", "erased"} {
			t.Run(variant+"/"+change, func(t *testing.T) {
				s, sid, _ := executionService(t)
				ctx := t.Context()
				known, err := s.Load(ctx, sid)
				if err != nil {
					t.Fatal(err)
				}
				prop := baseProposal()
				if strings.HasSuffix(variant, "replay") {
					if _, err = s.SubmitProposal(ctx, sid, prop, nil); err != nil {
						t.Fatal(err)
					}
				}
				if change == "access_denied" {
					ctx = service.WithAccess(ctx, func(string, string) bool { return false })
				} else {
					_, err = s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "user", RequestID: "erase", RequestedAt: s.Store.Clock.Now()})
					if err != nil {
						t.Fatal(err)
					}
				}
				var result *v2.SubmitProposalResponse
				if strings.HasPrefix(variant, "known") {
					result, _, err = s.SubmitProposalWithState(ctx, known, prop, nil)
				} else {
					result, err = s.SubmitProposal(ctx, sid, prop, nil)
				}
				if result != nil || !errors.Is(err, service.ErrNotFound) && !errors.Is(err, session.ErrGone) {
					t.Fatalf("returned result=%v err=%v", result != nil, err)
				}
			})
		}
	}
}

func TestPrepareStopsAtExistingProposalID(t *testing.T) {
	ctx := t.Context()
	f := newPrepareFixture(t)
	first, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
	if err != nil {
		t.Fatal(err)
	}
	reuse := proto.CloneOf(f.proposal)
	reuse.ExpectedStateRev = first.StateRev
	reuse.ConsumedSeq = first.AcceptedSeq
	reuse.Intents[0].ParamsJson = []byte(`{"value":2}`)
	resp, err := f.s.SubmitProposal(ctx, f.sid, reuse, nil)
	if !errors.Is(err, service.ErrProposalConflict) || resp != nil || len(f.requests) != 1 {
		t.Fatalf("reused proposal ID prepared %d command(s), reply=%v err=%v", len(f.requests), resp != nil, err)
	}
}

func TestDispatchRechecksAfterDisclosure(t *testing.T) {
	for _, phase := range []string{"before_commit", "before_send", "poll", "retry"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			f := newPrepareFixture(t)
			res, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
			if err != nil {
				t.Fatal(err)
			}
			key := effect.Key{SessionID: f.sid, EffectID: res.GetEffectIdsByIntent()["one"]}
			row, err := f.s.Effects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			st, err := f.s.Load(ctx, f.sid)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err := service.ApprovalInputFromEffect(st, row)
			if err != nil {
				t.Fatal(err)
			}
			sends, checks := 0, 0
			adapter := service.EffectDispatchAdapter{ID: row.AdapterID, Command: cmd, Dispatch: func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error) {
				sends++
				return nil, nil
			}}
			send := func() error { return f.s.DispatchEffect(ctx, f.sid, key.EffectID, adapter, effect.ApprovalProof{}) }
			if phase == "poll" || phase == "retry" {
				if err := send(); err != nil || sends != 1 {
					t.Fatalf("initial send=%d err=%v", sends, err)
				}
				sends = 0
			}
			at := 1
			if phase == "before_send" {
				at = 2
			}
			f.s.Policy.Hooks = []policy.RiskHook{prepareRisk(func(policy.DisclosureRequest) policy.DisclosureDecision {
				checks++
				if checks == at {
					if _, err := f.s.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: st.Created.BusinessLine, EndUser: st.Created.EndUser, RequestID: "erase", RequestedAt: f.s.Store.Clock.Now()}); err != nil {
						t.Fatal(err)
					}
				}
				return policy.DisclosureDecision{Decision: policy.Allow}
			})}
			switch phase {
			case "poll":
				err = f.s.CheckEffectBeforePoll(ctx, key)
			case "retry":
				sent, getErr := f.s.Effects.Get(ctx, key)
				if getErr != nil {
					t.Fatal(getErr)
				}
				err = f.s.RecheckEffectRetry(ctx, sent)
			default:
				err = send()
			}
			if checks < at || err == nil || sends != 0 {
				t.Fatalf("disclosure checks=%d sends=%d err=%v", checks, sends, err)
			}
			if phase == "before_commit" {
				loaded, err := f.s.Store.Load(ctx, f.sid)
				if err != nil || loaded.EffectStates.Get(key.EffectID).Dispatched {
					t.Fatalf("started despite erasure, err=%v", err)
				}
			}
		})
	}
}

// 并发结果可以恰好落在派发标记和交给适配器之间。此时只能重做交付前的审核，
// 不得再次准备、递增派发次数，或依赖未曾发生的外部调用返回结果。
func TestDispatchReauthorizesBeforeHandoff(t *testing.T) {
	for _, action := range []string{"sibling", "deny", "cancel", "interrupted", "continuous", "new_delivery", "new_epoch", "cancel_context", "ambiguous_send"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := newPrepareFixture(t)
			res, err := f.s.SubmitProposal(ctx, f.sid, f.proposal, nil)
			if err != nil {
				t.Fatal(err)
			}
			key := effect.Key{SessionID: f.sid, EffectID: res.GetEffectIdsByIntent()["one"]}
			row, err := f.s.Effects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			st, err := f.s.Load(ctx, f.sid)
			if err != nil {
				t.Fatal(err)
			}
			cmd, err := service.ApprovalInputFromEffect(st, row)
			if err != nil {
				t.Fatal(err)
			}
			original := f.s.Effects
			sends, checks := 0, 0
			f.s.Policy.Hooks = []policy.RiskHook{prepareRisk(func(policy.DisclosureRequest) policy.DisclosureDecision {
				checks++
				if checks == 2 || action == "continuous" && checks > 2 {
					current, err := f.s.Load(ctx, f.sid)
					if err != nil {
						t.Fatal(err)
					}
					event := &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", Steered: true}}}
					switch action {
					case "new_delivery", "new_epoch":
						f.s.Effects = changedDispatchLedger{Effects: original, epoch: action == "new_epoch"}
						return policy.DisclosureDecision{Decision: policy.Allow}
					case "cancel":
						if err := f.s.CancelEffect(ctx, f.sid, key.EffectID); err != nil {
							t.Fatal(err)
						}
						return policy.DisclosureDecision{Decision: policy.Allow}
					case "cancel_context":
						cancel()
						return policy.DisclosureDecision{Decision: policy.Allow}
					case "interrupted":
						event = &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "exec", By: "user"}}}
					}
					if checks > 20 {
						t.Fatal("unbounded re-authorization loop")
					}
					if err := f.s.Store.Commit(ctx, current, event); err != nil {
						t.Fatal(err)
					}
				}
				if checks > 2 && action == "deny" {
					return policy.DisclosureDecision{Decision: policy.Deny}
				}
				return policy.DisclosureDecision{Decision: policy.Allow}
			})}
			lost := errors.New("lost response")
			adapter := service.EffectDispatchAdapter{ID: row.AdapterID, Command: cmd, Dispatch: func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error) {
				sends++
				if action == "ambiguous_send" {
					return nil, lost
				}
				return nil, nil
			}}
			got := f.s.DispatchEffect(ctx, f.sid, key.EffectID, adapter, effect.ApprovalProof{})
			persisted, err := original.Get(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			if persisted.DeliveryNo != 1 || persisted.DispatchEpoch != 1 || len(f.requests) != 1 {
				t.Errorf("prepared=%d delivery=%d epoch=%d", len(f.requests), persisted.DeliveryNo, persisted.DispatchEpoch)
			}
			switch action {
			case "sibling", "ambiguous_send":
				var want error
				if action == "ambiguous_send" {
					want = lost
				}
				if !errors.Is(got, want) || checks != 3 || sends != 1 {
					t.Errorf("checks=%d sends=%d err=%v", checks, sends, got)
				}
			case "deny":
				if !errors.Is(got, policy.ErrDenied) || checks != 3 || sends != 0 {
					t.Errorf("checks=%d sends=%d err=%v", checks, sends, got)
				}
			default:
				if got == nil || sends != 0 {
					t.Errorf("checks=%d sends=%d err=%v", checks, sends, got)
				}
			}
		})
	}
}

type changedDispatchLedger struct {
	effect.Effects
	epoch bool
}

func (l changedDispatchLedger) Get(ctx context.Context, key effect.Key) (effect.Effect, error) {
	row, err := l.Effects.Get(ctx, key)
	if l.epoch {
		row.AuthorizationEpoch++
	} else {
		row.DeliveryNo++
	}
	return row, err
}
