package wiring

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func adapterMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func registration() AdapterRegistration {
	return AdapterRegistration{
		AdapterID: "booking", ReceiverID: "receiver", BusinessLine: "biz", TargetID: "assistant", TargetVersion: "1",
		Recipient: "travel-agent", Resource: "tickets", PolicyVersion: "p1", Risk: v2.Risk_RISK_LOW, ApprovalMode: ApprovalModeAlways,
		ApprovalParams: []string{"amount"}, OptionalApprovalParams: []string{"currency"},
		Description: "Book", ParamsSchemaJSON: []byte(`{"type":"object"}`),
		Spec: &v2.AdapterCapabilitySpec{
			CapabilityId: "book", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE, ReconcileMode: v2.ReconcileMode_RECONCILE_MODE_NONE,
			CancelMode: v2.CancelMode_CANCEL_MODE_NONE, AllowedDataLabels: []string{policy.UntrustedExternal, "sensitivity:private"},
		},
	}
}

func mustCatalog(t *testing.T, regs ...AdapterRegistration) *StaticAdapterCatalog {
	t.Helper()
	c, err := NewStaticAdapterCatalog(regs...)
	adapterMust(t, err)
	return c
}

func adapterKernel(t *testing.T, opts Options) (*Kernel, *session.State, *v2.EffectIntent) {
	t.Helper()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz", ID: "assistant", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "https://decider.invalid"}, Capabilities: []string{"clock_now"}})
	adapterMust(t, err)
	opts.Targets, opts.Clock, opts.IDs = targets, clk, ids.Sequential
	opts.Security.KernelKeys, err = auth.NewKernelKeyring(clk, 0)
	adapterMust(t, err)
	for _, p := range []auth.Purpose{auth.PurposeExecutionProof, auth.PurposeApprovalProof} {
		adapterMust(t, opts.Security.KernelKeys.GenerateKey(p, "biz", string(p)))
	}
	k := New(Memory(clk), opts)
	ctx := t.Context()
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "assistant"})
	adapterMust(t, err)
	st, err := k.Service.Load(ctx, sid)
	adapterMust(t, err)
	adapterMust(t, k.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "1"}}}))
	raw := []byte(`{"amount":1}`)
	digest, err := jcs.ParamsSHA256(raw)
	adapterMust(t, err)
	return k, st, &v2.EffectIntent{IntentId: "intent", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "book", CapabilityVersion: "v1",
		Recipient: "travel-agent", Resource: "tickets", ParamsJson: raw, SafetyProjection: &v2.SafetyProjection{Recipient: "travel-agent", PayloadSha256: digest}}
}

func submitAdapter(ctx context.Context, k *Kernel, st *session.State, in *v2.EffectIntent) (effect.Effect, error) {
	resp, err := k.Service.SubmitProposal(ctx, st.SessionID, &v2.Proposal{
		ProposalId: "proposal", ExecId: "exec", ExecEpoch: 1, ConsumedSeq: st.Seq, Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS}, Intents: []*v2.EffectIntent{in},
	}, nil)
	if err != nil {
		return effect.Effect{}, err
	}
	return k.Stores.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: resp.GetEffectIdsByIntent()[in.IntentId]})
}

func TestAdapterClientAloneRejectsProposal(t *testing.T) {
	for _, override := range []bool{false, true} {
		opts := Options{EffectAdapters: map[string]effect.AdapterClient{"travel-agent": &controlledRecorder{}}}
		if override {
			opts.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
				t.Fatal("unregistered capability reached override")
				return service.EffectPolicy{}, nil
			}
		}
		k, st, in := adapterKernel(t, opts)
		if _, err := submitAdapter(t.Context(), k, st, in); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("got %v", err)
		}
		latest, err := k.Service.Load(t.Context(), st.SessionID)
		adapterMust(t, err)
		if latest.Seq != st.Seq {
			t.Fatal("proposal changed session")
		}
	}
}

type checkAdapterWrite struct{ t *testing.T }

func (h checkAdapterWrite) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	if req.ReadOnly {
		h.t.Fatal("adapter classified as read-only")
	}
	return d, nil
}

func TestAdapterApprovalModes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   ApprovalMode
		labels []string
		want   effect.DispatchStage
	}{
		{"always", ApprovalModeAlways, nil, effect.AwaitingApproval},
		{"gated clean", ApprovalModeTaintGated, nil, effect.Ready},
		{"gated relay", ApprovalModeTaintGated, []string{policy.UntrustedExternal}, effect.AwaitingApproval},
		{"exempt clean", ApprovalModeExempt, nil, effect.Ready},
		{"exempt relay", ApprovalModeExempt, []string{policy.UntrustedExternal}, effect.Ready},
		{"exempt sensitive relay", ApprovalModeExempt, []string{policy.UntrustedExternal, "sensitivity:private"}, effect.AwaitingApproval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := registration()
			r.ApprovalMode = tc.mode
			k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r), Security: SecurityOptions{
				AcceptRelay: func(context.Context, string, string) (bool, error) { return true, nil }, DisclosureHooks: []policy.RiskHook{checkAdapterWrite{t}},
			}})
			in.DataLabels = tc.labels
			row, err := submitAdapter(t.Context(), k, st, in)
			adapterMust(t, err)
			if row.DispatchStage != tc.want {
				t.Fatalf("got %v want %v", row.DispatchStage, tc.want)
			}
		})
	}
}

func TestAdapterPolicyWithoutCatalogStillTightens(t *testing.T) {
	opts := Options{}.WithAdapterPolicy(nil, func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		t.Fatal("未登记能力不应进入附加策略")
		return service.EffectPolicy{}, nil
	})
	k, st, in := adapterKernel(t, opts)
	if _, err := k.Service.ResolveEffect(t.Context(), st, in); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("未登记能力: %v", err)
	}
}

func TestAdapterPolicyOverride(t *testing.T) {
	ctx := t.Context()
	r := registration()
	r.ApprovalMode = ApprovalModeExempt
	var override service.EffectPolicy
	k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r), ResolveEffect: func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return override, nil
	}})
	override = service.EffectPolicy{RequiredParams: []string{"amount", "extra"}, BudgetCharges: map[string]int64{"calls": 3}, ReconcileUntil: k.now().Add(time.Minute)}
	p, err := k.Service.ResolveEffect(ctx, st, in)
	adapterMust(t, err)
	if p.AdapterID != r.AdapterID || p.ReceiverID != r.ReceiverID || p.ExitKind != policy.ExitCapabilityAdapter || p.LocalDestination ||
		p.AllowWithoutApproval || p.AllowUntrusted || !proto.Equal(p.Capability, r.Spec) || !slices.Equal(p.RequiredParams, []string{"amount", "extra"}) ||
		p.BudgetCharges["calls"] != 3 || !p.ReconcileUntil.Equal(override.ReconcileUntil) {
		t.Fatalf("override %+v", p)
	}
	r.ApprovalMode = ApprovalModeAlways
	r.AllowedDestinations = []string{r.Recipient}
	k.Authority.AdapterCatalog = mustCatalog(t, r)
	for _, bad := range []service.EffectPolicy{
		{AllowWithoutApproval: true, AllowedDestinations: r.AllowedDestinations},
		{AdapterID: "other", AllowedDestinations: r.AllowedDestinations},
		{AllowedDestinations: []string{r.Recipient, "other"}},
	} {
		override = bad
		if _, err := k.Service.ResolveEffect(ctx, st, in); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

type controlledRecorder struct {
	effect.AdapterClient
	rows      []effect.Effect
	envelopes []*v2.ControlledDispatch
}

func (c *controlledRecorder) DispatchControlled(_ context.Context, row effect.Effect, d *v2.ControlledDispatch) (*effect.Evidence, error) {
	c.rows = append(c.rows, row)
	c.envelopes = append(c.envelopes, d)
	return nil, nil
}

func TestAdapterControlledDispatchAndRetry(t *testing.T) {
	ctx := t.Context()
	r := registration()
	r.Spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	r.Spec.IdempotencyWindowSeconds = 180
	client := &controlledRecorder{}
	k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r), EffectAdapters: map[string]effect.AdapterClient{r.AdapterID: client}})
	row, err := submitAdapter(ctx, k, st, in)
	adapterMust(t, err)
	adapterMust(t, k.Service.Decide(ctx, st.SessionID, row.EffectID, true, "user"))
	st, err = k.Service.Load(ctx, st.SessionID)
	adapterMust(t, err)
	handled, err := k.DispatchPendingEffect(ctx, st, row.ExecID)
	adapterMust(t, err)
	if !handled || len(client.rows) != 1 {
		t.Fatal("initial dispatch missing")
	}
	st, err = k.Service.Load(ctx, st.SessionID)
	adapterMust(t, err)
	in.IntentId = row.EffectID
	in.ParamsJson = nil
	_, err = k.ResolveEffect(ctx, st, in)
	adapterMust(t, err)
	k.Store.Clock.(*clock.Fake).Advance(time.Minute)
	adapterMust(t, k.Reconciler(nil).Step(ctx, 10))
	if len(client.rows) != 2 {
		t.Fatalf("deliveries %d", len(client.rows))
	}
	for i, sent := range client.rows {
		d := client.envelopes[i]
		adapterMust(t, v2.ValidateControlledDispatch(d))
		if sent.Key != row.Key || d.Request.DispatchEpoch != uint64(sent.DispatchEpoch) || d.Request.DeliveryNo != uint64(sent.DeliveryNo) ||
			d.Request.DeliveryNo != uint64(i+1) || d.Command.ReceiverId != r.ReceiverID || d.Command.AdapterId != r.AdapterID ||
			d.Authorization.GetApproved() == nil || d.Authorization.GetExecutionProof() == "" {
			t.Fatalf("delivery %d mismatch", i)
		}
	}
	if _, err := k.dispatchCustomAdapter(ctx, client, client.rows[0]); !errors.Is(err, effect.ErrTransition) || len(client.rows) != 2 {
		t.Fatalf("stale delivery: %v", err)
	}
}

type inconsistentCatalog struct {
	TrustedAdapterCatalog
	result AdapterRegistration
}

func (c inconsistentCatalog) Resolve(context.Context, AdapterLookup) (AdapterRegistration, error) {
	return c.result, nil
}

func TestAdapterRelayCannotExpandLabels(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   ApprovalMode
		narrow bool
	}{
		{"gated", ApprovalModeTaintGated, false},
		{"exempt", ApprovalModeExempt, false},
		{"narrowed exempt", ApprovalModeExempt, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := registration()
			r.ApprovalMode = tc.mode
			opts := Options{Security: SecurityOptions{AcceptRelay: func(context.Context, string, string) (bool, error) { return true, nil }}}
			if tc.narrow {
				opts.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
					spec := proto.CloneOf(r.Spec)
					spec.AllowedDataLabels = []string{"sensitivity:private"}
					return service.EffectPolicy{Capability: spec, AllowUntrusted: true, AllowWithoutApproval: true, LocalDestination: true}, nil
				}
			} else {
				r.Spec.AllowedDataLabels = nil
			}
			opts.AdapterCatalog = mustCatalog(t, r)
			k, st, in := adapterKernel(t, opts)
			in.DataLabels = []string{policy.UntrustedExternal}
			pol, err := k.Service.ResolveEffect(t.Context(), st, in)
			adapterMust(t, err)
			if slices.Contains(pol.Capability.AllowedDataLabels, policy.UntrustedExternal) || pol.AllowUntrusted != (tc.mode == ApprovalModeExempt) {
				t.Errorf("unexpected relay policy: %+v", pol)
			}
			if _, err := submitAdapter(t.Context(), k, st, in); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("relay: %v", err)
			}
		})
	}
}

type bareRecorder struct {
	effect.AdapterClient
	calls int
}

func (b *bareRecorder) Dispatch(context.Context, effect.Effect) (*effect.Evidence, error) {
	b.calls++
	return nil, nil
}

func TestAdapterLateClientCannotBypassCatalog(t *testing.T) {
	ctx := t.Context()
	clients := map[string]effect.AdapterClient{}
	resolve := func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{AdapterID: "x", Capability: registration().Spec, AllowWithoutApproval: true, LocalDestination: true,
			ReconcileUntil: time.Unix(1700003600, 0)}, nil
	}
	k, st, in := adapterKernel(t, Options{EffectAdapters: clients, ResolveEffect: resolve})
	client := &bareRecorder{}
	clients["x"] = client
	if _, err := submitAdapter(ctx, k, st, in); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("late client accepted: %v", err)
	}
	// 直接替换服务解析器也不能绕过派发入口的目录检查。
	k.Service.ResolveEffect = resolve
	row, err := submitAdapter(ctx, k, st, in)
	adapterMust(t, err)
	st, err = k.Service.Load(ctx, st.SessionID)
	adapterMust(t, err)
	if _, err := k.DispatchPendingEffect(ctx, st, row.ExecID); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Errorf("initial: %v", err)
	}
	if _, err := k.Reconciler(nil).Adapter.Dispatch(ctx, row); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Errorf("retry: %v", err)
	}
	if client.calls != 0 {
		t.Fatalf("unregistered deliveries: %d", client.calls)
	}
}

func TestAdapterDisclosureRejectsCatalogDrift(t *testing.T) {
	for name, change := range map[string]func(*AdapterRegistration){
		"receiver":      func(r *AdapterRegistration) { r.ReceiverID = "other" },
		"operation":     func(r *AdapterRegistration) { r.Operation = "other" },
		"policy":        func(r *AdapterRegistration) { r.PolicyVersion = "other" },
		"canonicalizer": func(r *AdapterRegistration) { r.Spec.CanonicalizerVersion = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r := registration()
			r.ApprovalMode = ApprovalModeExempt
			catalog := &inconsistentCatalog{mustCatalog(t, r), r}
			client := &bareRecorder{}
			k, st, in := adapterKernel(t, Options{AdapterCatalog: catalog, EffectAdapters: map[string]effect.AdapterClient{r.AdapterID: client}})
			row, err := submitAdapter(ctx, k, st, in)
			adapterMust(t, err)
			change(&catalog.result)
			st, err = k.Service.Load(ctx, st.SessionID)
			adapterMust(t, err)
			if _, err := k.DispatchPendingEffect(ctx, st, row.ExecID); !errors.Is(err, policy.ErrDenied) || client.calls != 0 {
				t.Fatalf("drift dispatched: calls=%d err=%v", client.calls, err)
			}
			current, err := k.Stores.Effects.Get(ctx, row.Key)
			adapterMust(t, err)
			if current.DispatchStage != effect.Ready || current.DeliveryNo != 0 {
				t.Fatal("drift consumed delivery")
			}
		})
	}
}

func TestAdapterControlledRetryNeedsBusinessLineSigner(t *testing.T) {
	ctx := t.Context()
	r := registration()
	r.ApprovalMode = ApprovalModeExempt
	r.Spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	r.Spec.IdempotencyWindowSeconds = 180
	client := &controlledRecorder{}
	k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r), EffectAdapters: map[string]effect.AdapterClient{r.AdapterID: client}})
	row, err := submitAdapter(ctx, k, st, in)
	adapterMust(t, err)
	st, err = k.Service.Load(ctx, st.SessionID)
	adapterMust(t, err)
	_, err = k.DispatchPendingEffect(ctx, st, row.ExecID)
	adapterMust(t, err)
	keys := k.opts.Security.KernelKeys
	adapterMust(t, keys.GenerateKey(auth.PurposeExecutionProof, "other", "other"))
	adapterMust(t, keys.RetireKey(auth.PurposeExecutionProof, "biz", string(auth.PurposeExecutionProof)))
	k.Store.Clock.(*clock.Fake).Advance(time.Minute)
	if err := k.Reconciler(nil).Step(ctx, 1); !errors.Is(err, service.ErrExecutionConfiguration) {
		t.Errorf("retry: %v", err)
	}
	current, err := k.Stores.Effects.Get(ctx, row.Key)
	adapterMust(t, err)
	if current.DeliveryNo != 1 || len(client.rows) != 1 {
		t.Fatalf("deliveries=%d calls=%d", current.DeliveryNo, len(client.rows))
	}
}

type retryRecorder struct {
	effect.AdapterClient
	rows []effect.Effect
}

func (r *retryRecorder) Dispatch(_ context.Context, e effect.Effect) (*effect.Evidence, error) {
	r.rows = append(r.rows, e)
	return nil, nil
}

// 对账器在预检和派发标记之后还会读取状态。此时即使接收方没有受控协议，也不能把失效的命令交给它。
func TestRetryChecksAtHandoff(t *testing.T) {
	for _, phase := range []string{"erased", "cancelled", "stale", "expired", "lost_claim"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			r := registration()
			r.Spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
			r.Spec.IdempotencyWindowSeconds = 180
			client := &retryRecorder{}
			k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r), EffectAdapters: map[string]effect.AdapterClient{r.AdapterID: client}})
			row, err := submitAdapter(ctx, k, st, in)
			adapterMust(t, err)
			adapterMust(t, k.Service.Decide(ctx, st.SessionID, row.EffectID, true, "user"))
			st, err = k.Service.Load(ctx, st.SessionID)
			adapterMust(t, err)
			handled, err := k.DispatchPendingEffect(ctx, st, row.ExecID)
			adapterMust(t, err)
			if !handled || len(client.rows) != 1 {
				t.Fatal("missing first dispatch")
			}
			clk := k.Store.Clock.(*clock.Fake)
			clk.Advance(time.Minute)
			rc := k.Reconciler(nil)
			status := rc.SessionStatus
			changed := false
			rc.SessionStatus = func(ctx context.Context, e effect.Effect) (effect.SessionStatus, error) {
				current, err := status(ctx, e)
				if err != nil || e.DeliveryNo != 2 || changed {
					return current, err
				}
				changed = true
				switch phase {
				case "erased":
					_, err = k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "user", RequestID: "remove", RequestedAt: clk.Now()})
					adapterMust(t, err)
				case "cancelled":
					adapterMust(t, k.Service.CancelEffect(ctx, e.SessionID, e.EffectID))
				}
				return current, nil
			}
			err = rc.Step(ctx, 1)
			if !changed {
				t.Fatalf("missing retry, err=%v", err)
			}
			if phase == "erased" || phase == "cancelled" {
				if len(client.rows) != 1 {
					t.Fatalf("sent after %s, err=%v", phase, err)
				}
				return
			}
			adapterMust(t, err)
			if len(client.rows) != 2 {
				t.Fatal("valid retry not delivered")
			}
			sent := client.rows[1]
			switch phase {
			case "stale":
				sent = client.rows[0]
				if _, err := rc.AuthorizeDispatch(ctx, sent); err == nil {
					t.Error("preflight accepted a superseded delivery")
				}
			case "expired":
				clk.Advance(3 * time.Minute)
			}
			if _, err := rc.Adapter.Dispatch(ctx, sent); err == nil || len(client.rows) != 2 {
				t.Fatalf("accepted old delivery, count=%d err=%v", len(client.rows), err)
			}
		})
	}
}
