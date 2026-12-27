package service_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

type controlledFixture struct {
	s      *service.Service
	key    effect.Key
	spec   *v2.AdapterCapabilitySpec
	caller service.ExecutionCaller
}

func mustControlled(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func planControlled(t *testing.T, adapterID string, approved, prepared bool) *controlledFixture {
	t.Helper()
	ctx := t.Context()
	s, sid, _ := executionService(t)
	ring, err := auth.NewKernelKeyring(s.Store.Clock, 0)
	mustControlled(t, err)
	for _, purpose := range []auth.Purpose{auth.PurposeApprovalProof, auth.PurposeExecutionProof} {
		mustControlled(t, ring.GenerateKey(purpose, "biz", string(purpose)))
	}
	s.KernelKeys = ring
	s.Consents, s.Revocations = consent.NewMem(), revocation.NewMem()
	mustControlled(t, s.Consents.Put(ctx, "biz", "user", consent.Kind("health"), s.Store.Clock.Now()))
	spec := &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "1", CanonicalizerVersion: "jcs",
		RequiresPrepare: prepared, AllowedDataLabels: []string{"sensitivity:private", "consent:health"},
		IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, IdempotencyWindowSeconds: 360}
	rules := service.EffectPolicy{AdapterID: adapterID, Capability: spec, AllowWithoutApproval: !approved,
		ReconcileUntil: s.Store.Clock.Now().Add(time.Hour), Operation: "deliver", ReceiverID: "receiver", PolicyVersion: "p2"}
	p := baseProposal()
	params := []byte("{}")
	hash, err := jcs.ParamsSHA256(params)
	mustControlled(t, err)
	intent := &v2.EffectIntent{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "1", Recipient: "node", Resource: "resource",
		ParamsJson: params, SafetyProjection: &v2.SafetyProjection{Recipient: "node", PayloadSha256: hash},
		DataLabels:         []string{"sensitivity:private", "consent:health", "sensitivity:private"},
		SourceDependencies: []*v2.SourceVersion{{SourceKind: "biz.input", SourceId: "source", SourceEpoch: 1}}}
	if prepared {
		immutable := []byte{0, 1, 255}
		rules.Preparer = func(context.Context, *v2.PrepareRequest) (*v2.PrepareResponse, error) {
			return &v2.PrepareResponse{ImmutableCommand: immutable, ResourceVersion: "r1", DisplayManifestJcs: []byte(`{"item":"x"}`),
				SafetyProjection: &v2.SafetyProjection{Recipient: "node", PayloadSha256: fmt.Sprintf("%x", sha256.Sum256(immutable))}}, nil
		}
	}
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return rules, nil
	}
	p.Intents = []*v2.EffectIntent{intent}
	result, err := s.SubmitProposal(ctx, sid, p, nil)
	mustControlled(t, err)
	rules.Preparer = nil
	key := effect.Key{SessionID: sid, EffectID: result.GetEffectIdsByIntent()["send"]}
	return &controlledFixture{s: s, key: key, spec: spec, caller: service.ExecutionCaller{Kind: service.CallerAdapter, BusinessLine: "biz", ReceiverID: "receiver"}}
}

func startControlled(t *testing.T, approved, prepared bool) *controlledFixture {
	t.Helper()
	f := planControlled(t, effect.CapabilityAdapterID, approved, prepared)
	f.dispatch(t, approved)
	return f
}

func (f *controlledFixture) dispatch(t *testing.T, approved bool) {
	t.Helper()
	ctx, s, key := t.Context(), f.s, f.key
	sid := key.SessionID
	if approved {
		mustControlled(t, s.Decide(ctx, sid, key.EffectID, true, "user"))
	}
	st, err := s.Load(ctx, sid)
	mustControlled(t, err)
	row, err := s.Effects.Get(ctx, key)
	mustControlled(t, err)
	if approved && (row.ApprovalRevocationEpoch == 0 || row.ApprovalRevocationEpoch != row.AuthorizationEpoch) {
		t.Fatal("审批未绑定授权代次")
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	mustControlled(t, err)
	cmd.RevocationEpoch = 0
	mustControlled(t, s.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{
		ID: row.AdapterID, Command: cmd, Dispatch: func(_ context.Context, _ effect.Effect, in effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			if in.RevocationEpoch != row.AuthorizationEpoch {
				t.Fatal("派发未恢复审批代次")
			}
			return nil, nil
		},
	}, service.ApprovalProofFromEffect(row)))
}

func (f *controlledFixture) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	return f.s.CheckExecution(ctx, req, f.caller)
}

func (f *controlledFixture) build(t *testing.T) *v2.ControlledDispatch {
	t.Helper()
	d, err := f.s.BuildControlledDispatch(t.Context(), f.key, service.ControlledDispatchOptions{})
	mustControlled(t, err)
	return d
}

func checkRequest(d *v2.ControlledDispatch) *v2.ExecutionCheckRequest {
	return &v2.ExecutionCheckRequest{RequestId: "check", SessionId: d.Command.SessionId, EffectId: d.Request.EffectId,
		DispatchEpoch: d.Request.DispatchEpoch, DeliveryNo: d.Request.DeliveryNo, ExecutionProof: d.Authorization.ExecutionProof}
}

func TestControlledProofGuard(t *testing.T) {
	for _, tc := range []struct {
		name               string
		approved, prepared bool
	}{
		{"approved", true, false}, {"exempt", false, false}, {"prepared", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := startControlled(t, tc.approved, tc.prepared)
			ctx, s := t.Context(), f.s
			raw, err := json.Marshal(s.KernelKeys.JWKS())
			mustControlled(t, err)
			var set adapter.JWKS
			mustControlled(t, json.Unmarshal(raw, &set))
			verifier, err := adapter.NewVerifierFromJWKS(s.Store.Clock.Now, 0, set)
			mustControlled(t, err)
			guard := adapter.ProofGuard{Verifier: verifier, Checker: f, Now: s.Store.Clock.Now}
			expected := adapter.ControlledExpectation{Domain: "biz", Audience: effect.CapabilityAdapterID, AdapterID: effect.CapabilityAdapterID, ReceiverID: "receiver",
				ExpectedOperation: "deliver", PolicyVersion: "p2", ExpectedRecipient: "node", Spec: f.spec, RequireApproval: tc.approved}
			var first adapter.ControlledDecision
			for n := uint64(1); n <= 2; n++ {
				d := f.build(t)
				row, err := s.Effects.Get(ctx, f.key)
				mustControlled(t, err)
				deadline := row.ReconcileUntil
				if n == 2 {
					deadline = row.RetryDeadline()
				}
				if d.Request.DeliveryNo != n || !d.Request.Deadline.AsTime().Equal(deadline) || d.Command.SessionSeq != 2 ||
					!slices.Equal(d.Command.DataLabels, []string{"consent:health", "sensitivity:private"}) ||
					(d.Authorization.GetApproved() != nil) != tc.approved || (d.Authorization.GetExempt() != nil) == tc.approved {
					t.Fatal("信封绑定错误")
				}
				decision, err := guard.AuthorizeControlled(ctx, d, expected)
				mustControlled(t, err)
				if decision.RevocationEpoch != row.AuthorizationEpoch || decision.ExecutionJTI == "" || decision.ApprovalJTI != row.ApprovalProofID ||
					!decision.ValidUntil.Equal(s.Store.Clock.Now().Add(service.DefaultExecutionCheckWindow)) {
					t.Fatalf("decision=%+v", decision)
				}
				if n == 2 {
					if first.ExecutionJTI == decision.ExecutionJTI || first.ApprovalJTI != decision.ApprovalJTI {
						t.Fatal("重投凭证标识错误")
					}
					break
				}
				first = decision
				s.Store.Clock.(*clock.Fake).Advance(6 * time.Second)
				claims, err := s.Effects.ClaimDueReconciles(ctx, time.Minute, 1)
				mustControlled(t, err)
				if len(claims) != 1 {
					t.Fatal("未能认领重投")
				}
				proof, err := s.AuthorizeEffectDispatch(ctx, claims[0])
				mustControlled(t, err)
				_, err = s.Effects.MarkDispatchStarted(ctx, f.key, effect.Dispatch{Claim: claims[0].ReconcileClaim, Proof: proof})
				mustControlled(t, err)
			}
		})
	}
}

func TestControlledConcurrentConsumption(t *testing.T) {
	f := startControlled(t, true, false)
	req := checkRequest(f.build(t))
	var wg sync.WaitGroup
	codes := make([]string, 2)
	for i := range codes {
		wg.Go(func() {
			resp, err := f.CheckExecution(t.Context(), req)
			if err != nil || resp.GetRequestId() != req.RequestId || resp.Authorized != (resp.RejectionCode == "") {
				t.Errorf("response=%v err=%v", resp, err)
				return
			}
			codes[i] = resp.RejectionCode
		})
	}
	wg.Wait()
	slices.Sort(codes)
	if !slices.Equal(codes, []string{"", "delivery_already_consumed"}) {
		t.Fatal(codes)
	}
}

func TestControlledDenials(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"cancel", "effect_not_dispatchable"}, {"close", "session_closed"}, {"interrupt", "execution_closed"}, {"delete", "session_deleted"},
		{"consent", "policy_denied"}, {"source", "policy_denied"}, {"epoch", "invalid_proof"}, {"proof", "invalid_proof"},
		{"delivery", "delivery_mismatch"}, {"expired", "execution_proof_expired"}, {"approval", "approval_proof_expired"},
		{"line", "caller_forbidden"}, {"receiver", "caller_forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := startControlled(t, true, false)
			s, key := f.s, f.key
			req := checkRequest(f.build(t))
			clk := s.Store.Clock.(*clock.Fake)
			var err error
			switch tc.name {
			case "cancel":
				err = s.CancelEffect(ctx, key.SessionID, key.EffectID)
			case "close":
				err = s.Close(ctx, key.SessionID, "user", "test")
			case "interrupt":
				err = s.Interrupt(ctx, key.SessionID, "exec")
			case "delete":
				_, err = s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: key.SessionID, BusinessLine: "biz", RequestedAt: clk.Now(), Reason: lifecycle.ReasonErasure})
			case "consent":
				err = s.Consents.Delete(ctx, "biz", "user", consent.Kind("health"))
			case "source":
				_, err = s.RevokeSource(ctx, service.RevokeSourceRequest{BusinessLine: "biz", EndUser: "user", Kind: "biz.input", ID: "source", MinValidEpoch: 2})
			case "epoch":
				_, err = s.Effects.BumpAuthorizationEpoch(ctx, key)
			case "proof":
				req.ExecutionProof += "x"
			case "delivery":
				req.DeliveryNo++
			case "expired":
				clk.Advance(auth.DefaultExecutionProofMaxTTL)
			case "approval":
				clk.Advance(effect.MaxApprovalTTL)
				if d, e := s.BuildControlledDispatch(ctx, key, service.ControlledDispatchOptions{}); d != nil || !errors.Is(e, auth.ErrApprovalExpired) {
					t.Fatalf("过期审批被续签或错误不符: %v", e)
				}
			case "line":
				f.caller.BusinessLine = "other"
			case "receiver":
				f.caller.ReceiverID = "other"
			}
			mustControlled(t, err)
			resp, err := f.CheckExecution(ctx, req)
			mustControlled(t, err)
			if resp.Authorized || resp.RejectionCode != tc.want || resp.RequestId != req.RequestId {
				t.Fatalf("response=%v want %s", resp, tc.want)
			}
		})
	}
}

func TestControlledIncompletePrepare(t *testing.T) {
	f := startControlled(t, false, true)
	st, err := f.s.Load(t.Context(), f.key.SessionID)
	mustControlled(t, err)
	row, err := f.s.Effects.Get(t.Context(), f.key)
	mustControlled(t, err)
	for i := range 4 {
		broken := row
		fields := []*string{&broken.PreparedCommand, &broken.DisplayManifestJCS, &broken.ResourceVersion, &broken.SafetyProjectionProto}
		*fields[i] = ""
		if cmd, err := service.ApprovalInputFromEffect(st, broken); err == nil || cmd.Prepared != nil {
			t.Fatalf("接受残缺命令 %d", i)
		}
	}
}

type unavailableConsumption struct {
	effect.Effects
	err error
}

func (u unavailableConsumption) ConsumeExecution(context.Context, effect.Key, effect.VerifiedExecution) (effect.Effect, error) {
	return effect.Effect{}, u.err
}

func TestControlledUnavailable(t *testing.T) {
	f := startControlled(t, false, false)
	req := checkRequest(f.build(t))
	ledger := f.s.Effects
	for _, fault := range []error{shard.ErrUnavailable, io.ErrUnexpectedEOF, context.DeadlineExceeded, errors.New("driver failure"), errors.Join(effect.ErrReplay, errors.New("cleanup failed"))} {
		f.s.Effects = unavailableConsumption{ledger, fault}
		if resp, err := f.CheckExecution(t.Context(), req); resp != nil || !errors.Is(err, fault) {
			t.Fatalf("response=%v err=%v", resp, err)
		}
	}
	f.s.Effects = ledger
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if resp, err := f.CheckExecution(ctx, req); resp != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("response=%v err=%v", resp, err)
	}
	if resp, err := f.CheckExecution(t.Context(), proto.CloneOf(req)); err != nil || !resp.GetAuthorized() {
		t.Fatalf("response=%v err=%v", resp, err)
	}
}

func TestControlledNodeCaller(t *testing.T) {
	f := planControlled(t, effect.NodeAdapterID, true, false)
	f.dispatch(t, true)
	req := checkRequest(f.build(t))
	ctx := t.Context()
	nodeCaller := service.ExecutionCaller{Kind: service.CallerNode, BusinessLine: "biz", EndUser: "user", NodeID: "node"}
	for _, caller := range []service.ExecutionCaller{
		f.caller,
		{Kind: service.CallerAdapter, Unrestricted: true, ReceiverID: "receiver"},
		{Kind: service.CallerNode, BusinessLine: "other", EndUser: "user", NodeID: "node"},
		{Kind: service.CallerNode, BusinessLine: "biz", EndUser: "other", NodeID: "node"},
		{Kind: service.CallerNode, BusinessLine: "biz", EndUser: "user", NodeID: "other"},
	} {
		resp, err := f.s.CheckExecution(ctx, req, caller)
		mustControlled(t, err)
		if resp.GetAuthorized() || resp.GetRejectionCode() != "caller_forbidden" {
			t.Fatalf("caller=%+v response=%v", caller, resp)
		}
	}
	resp, err := f.s.CheckExecution(ctx, req, nodeCaller)
	mustControlled(t, err)
	if !resp.GetAuthorized() {
		t.Fatalf("合法节点未能消费投递: %v", resp)
	}
}

func TestControlledDispatchEpoch(t *testing.T) {
	for _, stage := range []string{"before_precheck", "after_precheck", "awaiting_approval"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			f := planControlled(t, effect.CapabilityAdapterID, true, false)
			s, key := f.s, f.key
			st, err := s.Load(ctx, key.SessionID)
			mustControlled(t, err)
			row, err := s.Effects.Get(ctx, key)
			mustControlled(t, err)
			cmd, err := service.ApprovalInputFromEffect(st, row)
			mustControlled(t, err)
			cmd.Approver = "user"
			cmd.RevocationEpoch = row.AuthorizationEpoch + 1
			if _, err := s.ApproveEffect(ctx, key.SessionID, key.EffectID, "user", cmd, time.Minute); !errors.Is(err, service.ErrInvalid) {
				t.Fatalf("接受了错误的审批代次: %v", err)
			}
			cmd.RevocationEpoch = 0
			var sent bool
			a := service.EffectDispatchAdapter{ID: row.AdapterID, Command: cmd, Dispatch: func(_ context.Context, started effect.Effect, in effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
				sent = true
				if in.RevocationEpoch != row.AuthorizationEpoch || started.ApprovalRevocationEpoch != row.AuthorizationEpoch {
					t.Fatal("直接派发未绑定当前授权代次")
				}
				return nil, nil
			}}
			if stage == "awaiting_approval" {
				legacy, err := s.EffectApproval.Sign(ctx, s.KernelKeys, cmd, time.Minute)
				mustControlled(t, err)
				if err := s.DispatchEffect(ctx, key.SessionID, key.EffectID, a, legacy); !errors.Is(err, auth.ErrInvalidKernelToken) || sent {
					t.Fatalf("零代次审批被接受: %v", err)
				}
				cmd.RevocationEpoch = row.AuthorizationEpoch
				proof, err := s.EffectApproval.Sign(ctx, s.KernelKeys, cmd, time.Minute)
				mustControlled(t, err)
				mustControlled(t, s.DispatchEffect(ctx, key.SessionID, key.EffectID, a, proof))
				if !sent {
					t.Fatal("直接派发未执行")
				}
				return
			}
			proof, err := s.ApproveEffect(ctx, key.SessionID, key.EffectID, "user", cmd, time.Minute)
			mustControlled(t, err)
			revoke := func() {
				updated, err := s.Effects.BumpAuthorizationEpoch(ctx, key)
				mustControlled(t, err)
				if updated.ApprovalRevocationEpoch != row.AuthorizationEpoch {
					t.Fatal("审批未使用原授权代次")
				}
			}
			if stage == "before_precheck" {
				revoke()
			} else {
				tx := s.ExecutionTransaction
				s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, apply func(context.Context, service.ExecutionStores) error) error {
					revoke()
					return tx(ctx, scope, apply)
				}
			}
			err = s.DispatchEffect(ctx, key.SessionID, key.EffectID, a, proof)
			if !errors.Is(err, auth.ErrInvalidKernelToken) || sent {
				t.Fatalf("撤回后派发: sent=%v err=%v", sent, err)
			}
			current, err := s.Effects.Get(ctx, key)
			mustControlled(t, err)
			st, err = s.Load(ctx, key.SessionID)
			mustControlled(t, err)
			if current.DispatchStage != effect.Ready || current.DeliveryNo != 0 || st.EffectStates.Get(key.EffectID).Dispatched {
				t.Fatal("撤回后已落盘派发")
			}
		})
	}
}

func TestControlledDispatchAuthority(t *testing.T) {
	ctx := t.Context()
	f := startControlled(t, false, false)
	s := f.s
	d := f.build(t)
	opts := service.ControlledDispatchOptions{Audience: effect.CapabilityAdapterID, ReceiverID: "receiver", Operation: "deliver", PolicyVersion: "p2"}
	matched, err := s.BuildControlledDispatch(ctx, f.key, opts)
	mustControlled(t, err)
	if !proto.Equal(matched, d) {
		t.Fatal("一致的选项改变了许可")
	}
	for _, wrong := range []service.ControlledDispatchOptions{{Audience: "other"}, {ReceiverID: "other"}, {Operation: "other"}, {PolicyVersion: "other"}} {
		if got, err := s.BuildControlledDispatch(ctx, f.key, wrong); got != nil || !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("选项覆盖了固化值: %+v err=%v", wrong, err)
		}
	}
	st, err := s.Load(ctx, f.key.SessionID)
	mustControlled(t, err)
	// 只写中断事件，确保测试不依赖后续的效果取消。
	mustControlled(t, s.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionInterrupted{ExecutionInterrupted: &v2.ExecutionInterrupted{ExecId: "exec", By: "user"}}}))
	if got, err := s.BuildControlledDispatch(ctx, f.key, opts); got != nil || !errors.Is(err, effect.ErrTransition) {
		t.Fatalf("中断后仍可签发: %v", err)
	}
}

type failedRevocations struct {
	revocation.Store
	fault error
}

func (r failedRevocations) Get(context.Context, revocation.Key) (revocation.Record, bool, error) {
	return revocation.Record{}, false, r.fault
}

func (r failedRevocations) Barriers(context.Context, string, string, []revocation.Ref, lifecycle.EndUserDeletions) (revocation.BarrierSet, error) {
	return revocation.BarrierSet{}, r.fault
}

type failedDeletionCheck struct {
	lifecycle.Deletions
	fault error
}

func (d failedDeletionCheck) Get(context.Context, string) (*lifecycle.Tombstone, error) {
	return nil, d.fault
}

func TestControlledCheckFailures(t *testing.T) {
	ctx := t.Context()
	f := startControlled(t, true, false)
	req := checkRequest(f.build(t))
	s := f.s
	expectError := func(want error) {
		t.Helper()
		if resp, err := f.CheckExecution(ctx, req); resp != nil || !errors.Is(err, want) {
			t.Fatalf("response=%v err=%v want %v", resp, err, want)
		}
	}
	clk := s.Store.Clock
	s.Store.Clock = nil
	expectError(service.ErrExecutionConfiguration)
	if d, err := s.BuildControlledDispatch(ctx, f.key, service.ControlledDispatchOptions{}); d != nil || !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Fatalf("未配置时钟: %v", err)
	}
	s.Store.Clock = clk
	resolve := s.ResolveEffect
	s.ResolveEffect = nil
	expectError(service.ErrExecutionConfiguration)
	fault := errors.New("authority backend error")
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{}, errors.Join(policy.ErrDenied, fault)
	}
	expectError(fault)
	s.ResolveEffect = resolve
	deletions := s.Deletions
	s.Deletions = failedDeletionCheck{deletions, fault}
	expectError(fault)
	s.Deletions = deletions
	revocations := s.Revocations
	s.Revocations = failedRevocations{revocations, fault}
	expectError(fault)
	s.Revocations = revocations
	s.EffectApproval.CheckContent = func(context.Context, *v2.SafetyProjection) error { return fault }
	expectError(fault)
	s.EffectApproval.CheckContent = nil
	resp, err := f.CheckExecution(ctx, req)
	mustControlled(t, err)
	if !resp.GetAuthorized() {
		t.Fatalf("故障恢复后未放行: %v", resp)
	}
}
