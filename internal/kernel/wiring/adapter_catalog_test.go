package wiring

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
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

func TestAdapterRegistrationInvalid(t *testing.T) {
	cases := map[string]func(*AdapterRegistration){
		"receiver":                  func(r *AdapterRegistration) { r.ReceiverID = "" },
		"policy":                    func(r *AdapterRegistration) { r.PolicyVersion = "" },
		"target":                    func(r *AdapterRegistration) { r.TargetID = "" },
		"destination":               func(r *AdapterRegistration) { r.Recipient = "" },
		"empty destination":         func(r *AdapterRegistration) { r.AllowedDestinations = []string{""} },
		"duplicate destination":     func(r *AdapterRegistration) { r.AllowedDestinations = []string{r.Recipient, r.Recipient} },
		"contradictory destination": func(r *AdapterRegistration) { r.AllowedDestinations = []string{"someone-else"} },
		"blank destination":         func(r *AdapterRegistration) { r.AllowedDestinations = []string{r.Recipient, " \t"} },
		"blank param":               func(r *AdapterRegistration) { r.ApprovalParams = []string{" \t"} },
		"blank optional param":      func(r *AdapterRegistration) { r.OptionalApprovalParams = []string{" \t"} },
		"non-a2a third party exit":  func(r *AdapterRegistration) { r.ExitKind = policy.ExitThirdPartyA2A },
		"reply exit":                func(r *AdapterRegistration) { r.ExitKind = policy.ExitReplyArtifact },
		"loop exit":                 func(r *AdapterRegistration) { r.ExitKind = policy.ExitExternalLoop },
		"unknown exit":              func(r *AdapterRegistration) { r.ExitKind = 99 },
		"deadline":                  func(r *AdapterRegistration) { r.ReconcileTTL = -1 },
		"prepare":                   func(r *AdapterRegistration) { r.Spec.RequiresPrepare = true },
		"nil spec":                  func(r *AdapterRegistration) { r.Spec = nil },
		"capability":                func(r *AdapterRegistration) { r.Spec.CapabilityId = "" },
		"version":                   func(r *AdapterRegistration) { r.Spec.CapabilityVersion = "" },
		"canonicalizer":             func(r *AdapterRegistration) { r.Spec.CanonicalizerVersion = "" },
		"idempotency":               func(r *AdapterRegistration) { r.Spec.IdempotencyMode = 0 },
		"reconcile":                 func(r *AdapterRegistration) { r.Spec.ReconcileMode = 0 },
		"cancel":                    func(r *AdapterRegistration) { r.Spec.CancelMode = 0 },
		"unknown enum":              func(r *AdapterRegistration) { r.Spec.CancelMode = 99 },
		"unknown field":             func(r *AdapterRegistration) { r.Spec.ProtoReflect().SetUnknown([]byte{0x78, 1}) },
		"none window":               func(r *AdapterRegistration) { r.Spec.IdempotencyWindowSeconds = 1 },
		"retry window":              func(r *AdapterRegistration) { r.Spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY },
		"empty label":               func(r *AdapterRegistration) { r.Spec.AllowedDataLabels = []string{""} },
		"duplicate label":           func(r *AdapterRegistration) { r.Spec.AllowedDataLabels = []string{"x", "x"} },
		"empty param":               func(r *AdapterRegistration) { r.ApprovalParams = []string{""} },
		"duplicate param":           func(r *AdapterRegistration) { r.ApprovalParams = []string{"a", "A"} },
		"optional collision":        func(r *AdapterRegistration) { r.OptionalApprovalParams = []string{"Amount"} },
		"optional duplicate":        func(r *AdapterRegistration) { r.OptionalApprovalParams = []string{"x", "x"} },
		"risk":                      func(r *AdapterRegistration) { r.Risk = 0 },
		"unknown risk":              func(r *AdapterRegistration) { r.Risk = 99 },
		"mode":                      func(r *AdapterRegistration) { r.ApprovalMode = ApprovalModeUnspecified },
		"unknown mode":              func(r *AdapterRegistration) { r.ApprovalMode = 99 },
		"high exempt":               func(r *AdapterRegistration) { r.Risk = v2.Risk_RISK_HIGH; r.ApprovalMode = ApprovalModeExempt },
		"high gated":                func(r *AdapterRegistration) { r.Risk = v2.Risk_RISK_HIGH; r.ApprovalMode = ApprovalModeTaintGated },
		"a2a exempt":                func(r *AdapterRegistration) { r.AdapterID = "a2a"; r.ApprovalMode = ApprovalModeExempt },
		"a2a gated":                 func(r *AdapterRegistration) { r.AdapterID = "a2a"; r.ApprovalMode = ApprovalModeTaintGated },
		"a2a local":                 func(r *AdapterRegistration) { r.AdapterID = "a2a"; r.LocalDestination = new(true) },
		"a2a exit":                  func(r *AdapterRegistration) { r.AdapterID = "a2a"; r.ExitKind = policy.ExitCapabilityAdapter },
	}
	for _, id := range []string{"", "output", "capability", "interaction", "schedule", "child_execution", "cancel", "node", "sandbox"} {
		cases["reserved "+id] = func(r *AdapterRegistration) { r.AdapterID = id }
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			r := registration()
			change(&r)
			if _, err := NewStaticAdapterCatalog(r); !errors.Is(err, ErrInvalidAdapterRegistration) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func mustCatalog(t *testing.T, regs ...AdapterRegistration) *StaticAdapterCatalog {
	t.Helper()
	c, err := NewStaticAdapterCatalog(regs...)
	adapterMust(t, err)
	return c
}

func TestStaticAdapterCatalog(t *testing.T) {
	ctx := t.Context()
	r := registration()
	r.AllowedDestinations = []string{r.Recipient}
	r.LocalDestination = new(true)
	wildcard := registration()
	wildcard.BusinessLine, wildcard.TargetID, wildcard.TargetVersion, wildcard.Resource, wildcard.Recipient = "", "", "", "", ""
	wildcard.AllowedDestinations = []string{"other", r.Recipient}
	for _, conflict := range []AdapterRegistration{r, wildcard} {
		if _, err := NewStaticAdapterCatalog(r, conflict); !errors.Is(err, ErrAmbiguousAdapterRegistration) {
			t.Fatalf("overlap: %v", err)
		}
	}
	wildcard.AllowedDestinations = []string{"other"}
	different := registration()
	different.Resource = "another"
	c := mustCatalog(t, r, wildcard, different)
	q := AdapterLookup{"biz", "assistant", "1", "book", "v1", "travel-agent", "tickets"}
	mutate := func(x AdapterRegistration) {
		x.Spec.AllowedDataLabels[0] = "bad"
		x.ParamsSchemaJSON[0] = '!'
		x.ApprovalParams[0] = "bad"
		x.OptionalApprovalParams[0] = "bad"
		x.AllowedDestinations[0] = "bad"
		*x.LocalDestination = false
	}
	mutate(r)
	regs, err := c.List(ctx, "biz", "assistant", "1")
	adapterMust(t, err)
	if len(regs) != 3 {
		t.Fatalf("got %d registrations", len(regs))
	}
	mutate(regs[0])
	for range 2 {
		got, err := c.Resolve(ctx, q)
		adapterMust(t, err)
		if !proto.Equal(got.Spec, registration().Spec) || got.ParamsSchemaJSON[0] != '{' || got.ApprovalParams[0] != "amount" ||
			got.OptionalApprovalParams[0] != "currency" || !*got.LocalDestination || got.AllowedDestinations[0] != q.Recipient {
			t.Fatal("catalog mutated")
		}
		mutate(got)
	}
	for _, tc := range []struct {
		change func(*AdapterLookup)
		want   error
	}{
		{func(q *AdapterLookup) { q.CapabilityID = "other" }, ErrAdapterNotFound},
		{func(q *AdapterLookup) { q.CapabilityVersion = "x"; q.Recipient = "bad" }, ErrAdapterVersionMismatch},
		{func(q *AdapterLookup) { q.Resource = "bad" }, ErrAdapterDestinationMismatch},
		{func(q *AdapterLookup) { q.Recipient = "bad" }, ErrAdapterDestinationMismatch},
		{func(q *AdapterLookup) { q.Recipient = "other" }, nil},
	} {
		lookup := q
		tc.change(&lookup)
		if _, err := c.Resolve(ctx, lookup); !errors.Is(err, tc.want) {
			t.Fatalf("%+v: %v, want %v", lookup, err, tc.want)
		}
	}
	for _, scope := range [][3]string{{"other", "assistant", "1"}, {"biz", "other", "1"}, {"biz", "assistant", "2"}} {
		regs, err := c.List(ctx, scope[0], scope[1], scope[2])
		adapterMust(t, err)
		if len(regs) != 1 || regs[0].Recipient != "" {
			t.Fatalf("unexpected scope %v", scope)
		}
	}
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
		Control: &v2.WaitOrDone{Kind: v2.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS}, Intents: []*v2.EffectIntent{in},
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
				AcceptRelay: func(string, string) bool { return true }, DisclosureHooks: []policy.RiskHook{checkAdapterWrite{t}},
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

func TestAdapterApprovalFieldsAndA2A(t *testing.T) {
	for _, mode := range []ApprovalMode{ApprovalModeAlways, ApprovalModeTaintGated} {
		r := registration()
		r.ApprovalMode = mode
		if mode == ApprovalModeAlways {
			r.AdapterID = "a2a"
		}
		k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r)})
		for _, raw := range []string{"", "null", "[]", "{}", `{"amount":null}`, `{"Amount":1}`, `{"amount":1,"amount":2}`, `{"amount":1,"Amount":2}`, `{"amount":1,"Currency":"USD"}`} {
			in.ParamsJson = []byte(raw)
			if _, err := k.ResolveEffect(t.Context(), st, in); !errors.Is(err, service.ErrInvalid) {
				t.Fatalf("accepted %s: %v", raw, err)
			}
		}
		in.ParamsJson = []byte(`{"amount":1,"currency":"USD"}`)
		pol, err := k.ResolveEffect(t.Context(), st, in)
		adapterMust(t, err)
		if !slices.Equal(pol.RequiredParams, []string{"amount", "currency"}) || pol.AdapterID != r.AdapterID ||
			pol.Operation != "book" || pol.PolicyVersion != "p1" || pol.ReceiverID != "receiver" || !pol.ReconcileUntil.Equal(k.now().Add(time.Hour)) {
			t.Fatalf("policy %+v", pol)
		}
		if r.AdapterID == "a2a" && (pol.LocalDestination || pol.ExitKind != policy.ExitThirdPartyA2A || pol.AllowWithoutApproval || pol.AllowUntrusted) {
			t.Fatalf("a2a %+v", pol)
		}
	}
}

func TestAdapterScopeAndDiscovery(t *testing.T) {
	ctx := t.Context()
	r := registration()
	second := registration()
	second.Resource = "alternate"
	k, st, in := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, r, second)})
	check := func(want bool) {
		t.Helper()
		opts, err := k.ExecutionOptions(ctx, st)
		adapterMust(t, err)
		count := 0
		for _, c := range opts.Capabilities {
			if c.CapabilityId == "book" {
				count++
				if c.CapabilityVersion != "v1" || c.Description != r.Description || !slices.Equal(c.ParamsSchemaJson, r.ParamsSchemaJSON) ||
					!slices.Equal(c.AllowedDataLabels, r.Spec.AllowedDataLabels) {
					t.Fatalf("summary %v", c)
				}
			}
		}
		if count > 1 || (count == 1) != want {
			t.Fatalf("summaries %v", opts.Capabilities)
		}
		_, err = k.ResolveEffect(ctx, st, in)
		if want && err != nil || !want && !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("want allowed=%t: %v", want, err)
		}
	}
	versions, err := k.Service.CapabilityScope(ctx, st)
	adapterMust(t, err)
	if len(versions) != 2 || !r.allowed(policy.CapabilityScope{Restricted: true, Allowed: versions}) {
		t.Fatalf("versions %v", versions)
	}
	check(true)
	k.Service.CapabilityScope = func(context.Context, *session.State) ([]*v2.CapabilityVersion, error) { return nil, nil }
	check(false)
	k.Service.CapabilityScope = nil
	st.CreatedEnvelope = &v2.EventEnvelope{CapabilityScope: []*v2.CapabilityVersion{{CapabilityId: "book", CapabilityVersion: "v2"}}}
	check(false)
	st.CreatedEnvelope.CapabilityScope = []*v2.CapabilityVersion{r.version()}
	check(true)
}

func TestAdapterMismatchNeverFallsBack(t *testing.T) {
	ctx := t.Context()
	k, st, in := adapterKernel(t, Options{})
	tools, err := k.ExecutionOptions(ctx, st)
	adapterMust(t, err)
	in.CapabilityId = "clock_now"
	in.CapabilityVersion = tools.Capabilities[0].CapabilityVersion
	old, err := k.ResolveEffect(ctx, st, in)
	adapterMust(t, err)
	if !old.AllowWithoutApproval {
		t.Fatal("expected low risk tool")
	}
	for _, change := range []func(*AdapterRegistration){
		func(r *AdapterRegistration) { r.Spec.CapabilityVersion = "other" },
		func(r *AdapterRegistration) { r.Recipient = "other" },
		func(r *AdapterRegistration) { r.Resource = "other" },
	} {
		r := registration()
		r.Spec.CapabilityId = in.CapabilityId
		r.Spec.CapabilityVersion = in.CapabilityVersion
		change(&r)
		k.opts.AdapterCatalog = mustCatalog(t, r)
		// 即使实时范围仍包含同名低风险工具，解析失败也不能回退。
		k.Service.CapabilityScope = nil
		if _, err := k.ResolveEffect(ctx, st, in); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("fallback: %v", err)
		}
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
	k.opts.AdapterCatalog = mustCatalog(t, r)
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

func TestTightenEffectPolicy(t *testing.T) {
	spec := registration().Spec
	spec.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	spec.IdempotencyWindowSeconds = 30
	base := service.EffectPolicy{AdapterID: "a", ReceiverID: "receiver", Operation: "op", PolicyVersion: "p1", ExitKind: policy.ExitCapabilityAdapter,
		DestinationBusinessLine: "biz", Capability: spec, AllowedDestinations: []string{"one", "two"}, BudgetCharges: map[string]int64{"calls": 3, "other": 2}, ReconcileUntil: time.Unix(1000, 0)}
	override := service.EffectPolicy{Capability: proto.CloneOf(spec), AllowedDestinations: []string{"one"}, BudgetCharges: map[string]int64{"calls": 4, "other": 1, "new": 1}}
	override.Capability.AllowedDataLabels = []string{policy.UntrustedExternal}
	override.Capability.IdempotencyWindowSeconds = 10
	got, err := tightenEffectPolicy(base, override)
	adapterMust(t, err)
	if !maps.Equal(got.BudgetCharges, map[string]int64{"calls": 4, "other": 2, "new": 1}) || base.BudgetCharges["calls"] != 3 ||
		!proto.Equal(got.Capability, override.Capability) || !slices.Equal(got.AllowedDestinations, override.AllowedDestinations) {
		t.Fatalf("got %+v", got)
	}
	for name, change := range map[string]func(*service.EffectPolicy){
		"adapter":       func(p *service.EffectPolicy) { p.AdapterID = "other" },
		"exit":          func(p *service.EffectPolicy) { p.ExitKind = policy.ExitReplyArtifact },
		"business":      func(p *service.EffectPolicy) { p.DestinationBusinessLine = "other" },
		"receiver":      func(p *service.EffectPolicy) { p.ReceiverID = "other" },
		"operation":     func(p *service.EffectPolicy) { p.Operation = "other" },
		"policy":        func(p *service.EffectPolicy) { p.PolicyVersion = "other" },
		"id":            func(p *service.EffectPolicy) { p.Capability.CapabilityId = "other" },
		"version":       func(p *service.EffectPolicy) { p.Capability.CapabilityVersion = "other" },
		"canonicalizer": func(p *service.EffectPolicy) { p.Capability.CanonicalizerVersion = "other" },
		"idempotency":   func(p *service.EffectPolicy) { p.Capability.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE },
		"reconcile": func(p *service.EffectPolicy) {
			p.Capability.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
		},
		"cancel":          func(p *service.EffectPolicy) { p.Capability.CancelMode = v2.CancelMode_CANCEL_MODE_REQUEST },
		"prepare":         func(p *service.EffectPolicy) { p.Capability.RequiresPrepare = true },
		"window":          func(p *service.EffectPolicy) { p.Capability.IdempotencyWindowSeconds = 31 },
		"labels":          func(p *service.EffectPolicy) { p.Capability.AllowedDataLabels = []string{"extra"} },
		"destination":     func(p *service.EffectPolicy) { p.AllowedDestinations = []string{"other"} },
		"unrestricted":    func(p *service.EffectPolicy) { p.AllowedDestinations = nil },
		"deadline":        func(p *service.EffectPolicy) { p.ReconcileUntil = base.ReconcileUntil.Add(time.Second) },
		"approval":        func(p *service.EffectPolicy) { p.AllowWithoutApproval = true },
		"relay":           func(p *service.EffectPolicy) { p.AllowUntrusted = true },
		"local":           func(p *service.EffectPolicy) { p.LocalDestination = true },
		"zero charge":     func(p *service.EffectPolicy) { p.BudgetCharges = map[string]int64{"calls": 0} },
		"negative charge": func(p *service.EffectPolicy) { p.BudgetCharges = map[string]int64{"calls": -1} },
	} {
		t.Run(name, func(t *testing.T) {
			bad := override
			bad.Capability = proto.CloneOf(override.Capability)
			change(&bad)
			if _, err := tightenEffectPolicy(base, bad); !errors.Is(err, service.ErrInvalid) {
				t.Fatalf("accepted %+v", bad)
			}
		})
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

func TestAdapterCatalogDefensiveValidation(t *testing.T) {
	for _, change := range []func(*AdapterRegistration){
		func(r *AdapterRegistration) { r.Spec = nil },
		func(r *AdapterRegistration) { r.TargetID = "other" },
		func(r *AdapterRegistration) { r.Recipient = "other" },
		func(r *AdapterRegistration) { r.Spec.CapabilityVersion = "other" },
		func(r *AdapterRegistration) { r.ApprovalMode = ApprovalModeUnspecified },
	} {
		r := registration()
		change(&r)
		k, st, in := adapterKernel(t, Options{AdapterCatalog: inconsistentCatalog{mustCatalog(t, registration()), r}})
		if _, err := k.ResolveEffect(t.Context(), st, in); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("accepted %+v", r)
		}
	}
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
			opts := Options{Security: SecurityOptions{AcceptRelay: func(string, string) bool { return true }}}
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

func TestAdapterRelayPrecedesBuiltInOverride(t *testing.T) {
	var override service.EffectPolicy
	k, st, _ := adapterKernel(t, Options{AdapterCatalog: mustCatalog(t, registration()),
		Security: SecurityOptions{AcceptRelay: func(string, string) bool { return true }},
		ResolveEffect: func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
			return override, nil
		},
	})
	in := &v2.EffectIntent{Kind: v2.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "reply", SafetyProjection: &v2.SafetyProjection{Texts: []string{"reply"}}}
	base, err := k.ResolveEffect(t.Context(), st, in)
	adapterMust(t, err)
	if !slices.Contains(base.Capability.AllowedDataLabels, policy.UntrustedExternal) {
		t.Fatal("built-in relay not enabled")
	}
	override = base
	override.Capability = proto.CloneOf(base.Capability)
	override.Capability.AllowedDataLabels = nil
	got, err := k.Service.ResolveEffect(t.Context(), st, in)
	adapterMust(t, err)
	if !got.AllowUntrusted || len(got.Capability.AllowedDataLabels) != 0 {
		t.Fatal("override lost")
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

func TestAdapterShadowingBeforeScopeFilter(t *testing.T) {
	ctx := t.Context()
	k, st, _ := adapterKernel(t, Options{})
	versions, err := k.Service.CapabilityScope(ctx, st)
	adapterMust(t, err)
	if len(versions) != 1 || versions[0].CapabilityId != "clock_now" || versions[0].CapabilityVersion == "v1" {
		t.Fatalf("tools: %v", versions)
	}
	r := registration()
	r.Spec.CapabilityId = "clock_now"
	k.opts.AdapterCatalog = mustCatalog(t, r)
	k.Service.CapabilityScope = func(context.Context, *session.State) ([]*v2.CapabilityVersion, error) { return versions, nil }
	opts, err := k.ExecutionOptions(ctx, st)
	adapterMust(t, err)
	if len(opts.Capabilities) != 0 {
		t.Fatalf("shadowed tool: %v", opts.Capabilities)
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

func TestTightenEffectPolicyParamsAndBudgetIsolation(t *testing.T) {
	base := service.EffectPolicy{RequiredParams: []string{"amount"}, BudgetCharges: map[string]int64{"calls": 2}}
	for _, names := range [][]string{{" "}, {"amount", "Amount"}, {"currency", "CURRENCY"}} {
		if _, err := tightenEffectPolicy(base, service.EffectPolicy{RequiredParams: names}); !errors.Is(err, service.ErrInvalid) {
			t.Errorf("accepted %q: %v", names, err)
		}
	}
	got, err := tightenEffectPolicy(base, service.EffectPolicy{RequiredParams: []string{"amount", "currency", "currency"}})
	adapterMust(t, err)
	if !slices.Equal(got.RequiredParams, []string{"amount", "currency"}) {
		t.Fatalf("params %v", got.RequiredParams)
	}
	got.BudgetCharges["calls"] = 9
	if base.BudgetCharges["calls"] != 2 {
		t.Fatal("budget alias")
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
