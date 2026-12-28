package authority

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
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

type targetLookup struct{ target.Registry }

func (d targetLookup) Resolve(bl string, ref *v2.TargetRef) (*target.Target, error) {
	return d.Registry.Resolve(bl, ref.GetTargetId(), ref.GetVersion())
}

func testResolver(t *testing.T, catalog TrustedAdapterCatalog) (*Resolver, *session.State, *v2.EffectIntent) {
	t.Helper()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz", ID: "assistant", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "https://decider.invalid"}, Capabilities: []string{"clock_now"}})
	adapterMust(t, err)
	st := &session.State{SessionID: "s", Created: &v2.SessionCreated{BusinessLine: "biz", EndUser: "user"}, Target: &v2.TargetRef{TargetId: "assistant", Version: "1"}}
	r := &Resolver{Clock: clk, Catalog: &capability.Catalog{Local: capability.NewRegistry(capability.ClockNow(clk))},
		AdapterCatalog: catalog, Targets: targetLookup{targets}, TargetRegistry: targets}
	svc := &service.Service{CapabilityScope: r.CapabilityScope}
	r.CurrentScope = svc.CurrentCapabilityScope
	return r, st, &v2.EffectIntent{IntentId: "intent", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "book", CapabilityVersion: "v1", Recipient: "travel-agent", Resource: "tickets", ParamsJson: []byte(`{"amount":1}`)}
}

func discover(t *testing.T, r *Resolver, st *session.State) []*v2.CapabilitySummary {
	t.Helper()
	tgt, err := r.Targets.Resolve(st.Created.BusinessLine, st.Target)
	adapterMust(t, err)
	caps, err := r.ExecutionCapabilities(t.Context(), st, tgt)
	adapterMust(t, err)
	return caps
}

func TestApprovalModesAndRelayIsolation(t *testing.T) {
	for _, tc := range []struct {
		mode                 ApprovalMode
		automatic, untrusted bool
	}{
		{ApprovalModeAlways, false, false}, {ApprovalModeTaintGated, true, false}, {ApprovalModeExempt, true, true},
	} {
		reg := registration()
		reg.ApprovalMode = tc.mode
		reg.Spec.AllowedDataLabels = nil
		k, st, in := testResolver(t, mustCatalog(t, reg))
		k.AcceptRelay = func(context.Context, string, string) (bool, error) {
			t.Fatal("目录适配器不应请求转发许可")
			return true, nil
		}
		got, err := k.ResolveEffect(t.Context(), st, in)
		adapterMust(t, err)
		if got.AllowWithoutApproval != tc.automatic || got.AllowUntrusted != tc.untrusted || len(got.Capability.AllowedDataLabels) != 0 {
			t.Fatalf("mode %d: %+v", tc.mode, got)
		}
	}
}

func TestToolGateWithoutSummary(t *testing.T) {
	k, st, in := testResolver(t, nil)
	for _, gated := range []bool{false, true} {
		spec := capability.Spec{Name: "clock_now", Risk: v2.Risk_RISK_LOW, TaintGated: gated}
		k.Catalog.Local = capability.NewRegistry(capability.Func{S: spec})
		tool := discover(t, k, st)[0]
		in.CapabilityId, in.CapabilityVersion = tool.CapabilityId, tool.CapabilityVersion
		got, err := k.ResolveEffect(t.Context(), st, in)
		adapterMust(t, err)
		if !got.AllowWithoutApproval || got.AllowUntrusted == gated {
			t.Fatalf("gated=%t: %+v", gated, got)
		}
	}
}

func TestAdapterApprovalFieldsAndA2A(t *testing.T) {
	for _, mode := range []ApprovalMode{ApprovalModeAlways, ApprovalModeTaintGated} {
		r := registration()
		r.ApprovalMode = mode
		if mode == ApprovalModeAlways {
			r.AdapterID = "a2a"
		}
		k, st, in := testResolver(t, mustCatalog(t, r))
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
			pol.Operation != "book" || pol.PolicyVersion != "p1" || pol.ReceiverID != "receiver" || !pol.ReconcileUntil.Equal(k.Clock.Now().Add(time.Hour)) {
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
	k, st, in := testResolver(t, mustCatalog(t, r, second))
	check := func(want bool) {
		t.Helper()
		caps := discover(t, k, st)
		count := 0
		for _, c := range caps {
			if c.CapabilityId == "book" {
				count++
				if c.CapabilityVersion != "v1" || c.Description != r.Description || !slices.Equal(c.ParamsSchemaJson, r.ParamsSchemaJSON) ||
					!slices.Equal(c.AllowedDataLabels, r.Spec.AllowedDataLabels) {
					t.Fatalf("summary %v", c)
				}
			}
		}
		if count > 1 || (count == 1) != want {
			t.Fatalf("summaries %v", caps)
		}
		_, err := k.ResolveEffect(ctx, st, in)
		if want && err != nil || !want && !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("want allowed=%t: %v", want, err)
		}
	}
	versions, err := k.CapabilityScope(ctx, st)
	adapterMust(t, err)
	if len(versions) != 2 || !r.allowed(policy.CapabilityScope{Restricted: true, Allowed: versions}) {
		t.Fatalf("versions %v", versions)
	}
	check(true)
	k.CurrentScope = func(context.Context, *session.State) (policy.CapabilityScope, error) {
		return policy.CapabilityScope{Restricted: true}, nil
	}
	check(false)
	k.CurrentScope = (&service.Service{}).CurrentCapabilityScope
	st.CreatedEnvelope = &v2.EventEnvelope{CapabilityScope: []*v2.CapabilityVersion{{CapabilityId: "book", CapabilityVersion: "v2"}}}
	check(false)
	st.CreatedEnvelope.CapabilityScope = []*v2.CapabilityVersion{r.version()}
	check(true)
}

func TestAdapterMismatchNeverFallsBack(t *testing.T) {
	ctx := t.Context()
	k, st, in := testResolver(t, nil)
	tools := discover(t, k, st)
	in.CapabilityId = "clock_now"
	in.CapabilityVersion = tools[0].CapabilityVersion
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
		k.AdapterCatalog = mustCatalog(t, r)
		// 即使实时范围仍包含同名低风险工具，解析失败也不能回退。
		k.CurrentScope = (&service.Service{}).CurrentCapabilityScope
		if _, err := k.ResolveEffect(ctx, st, in); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("fallback: %v", err)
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
	got, err := (&Resolver{}).TightenEffectPolicy(base, override)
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
			if _, err := (&Resolver{}).TightenEffectPolicy(base, bad); !errors.Is(err, service.ErrInvalid) {
				t.Fatalf("accepted %+v", bad)
			}
		})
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
		k, st, in := testResolver(t, inconsistentCatalog{mustCatalog(t, registration()), r})
		if _, err := k.ResolveEffect(t.Context(), st, in); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("accepted %+v", r)
		}
	}
}

func TestAdapterRelayPrecedesBuiltInOverride(t *testing.T) {
	var override service.EffectPolicy
	k, st, _ := testResolver(t, mustCatalog(t, registration()))
	k.AcceptRelay = func(context.Context, string, string) (bool, error) { return true, nil }
	resolve := k.WrapEffectPolicyResolver(func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return override, nil
	}, false)
	in := &v2.EffectIntent{Kind: v2.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "reply", SafetyProjection: &v2.SafetyProjection{Texts: []string{"reply"}}}
	base, err := k.ResolveEffect(t.Context(), st, in)
	adapterMust(t, err)
	if !slices.Contains(base.Capability.AllowedDataLabels, policy.UntrustedExternal) {
		t.Fatal("built-in relay not enabled")
	}
	override = base
	override.Capability = proto.CloneOf(base.Capability)
	override.Capability.AllowedDataLabels = nil
	got, err := resolve(t.Context(), st, in)
	adapterMust(t, err)
	if !got.AllowUntrusted || len(got.Capability.AllowedDataLabels) != 0 {
		t.Fatal("override lost")
	}
}

func TestAdapterShadowingBeforeScopeFilter(t *testing.T) {
	ctx := t.Context()
	k, st, _ := testResolver(t, nil)
	versions, err := k.CapabilityScope(ctx, st)
	adapterMust(t, err)
	if len(versions) != 1 || versions[0].CapabilityId != "clock_now" || versions[0].CapabilityVersion == "v1" {
		t.Fatalf("tools: %v", versions)
	}
	r := registration()
	r.Spec.CapabilityId = "clock_now"
	k.AdapterCatalog = mustCatalog(t, r)
	updated, err := k.CapabilityScope(ctx, st)
	adapterMust(t, err)
	if len(updated) != 1 || !proto.Equal(updated[0], r.version()) {
		t.Fatalf("范围中仍可见旧工具 %v", updated)
	}
	k.CurrentScope = func(context.Context, *session.State) (policy.CapabilityScope, error) {
		return policy.CapabilityScope{Restricted: true, Allowed: versions}, nil
	}
	caps := discover(t, k, st)
	if len(caps) != 0 {
		t.Fatalf("shadowed tool: %v", caps)
	}
}

func TestTightenEffectPolicyParamsAndBudgetIsolation(t *testing.T) {
	base := service.EffectPolicy{RequiredParams: []string{"amount"}, BudgetCharges: map[string]int64{"calls": 2}}
	for _, names := range [][]string{{" "}, {"amount", "Amount"}, {"currency", "CURRENCY"}} {
		if _, err := (&Resolver{}).TightenEffectPolicy(base, service.EffectPolicy{RequiredParams: names}); !errors.Is(err, service.ErrInvalid) {
			t.Errorf("accepted %q: %v", names, err)
		}
	}
	got, err := (&Resolver{}).TightenEffectPolicy(base, service.EffectPolicy{RequiredParams: []string{"amount", "currency", "currency"}})
	adapterMust(t, err)
	if !slices.Equal(got.RequiredParams, []string{"amount", "currency"}) {
		t.Fatalf("params %v", got.RequiredParams)
	}
	got.BudgetCharges["calls"] = 9
	if base.BudgetCharges["calls"] != 2 {
		t.Fatal("budget alias")
	}
}

type childEffects struct{ effect.Effects }

func (childEffects) Get(_ context.Context, key effect.Key) (effect.Effect, error) {
	return effect.Effect{Key: key, AdapterID: effect.ChildExecutionAdapterID}, nil
}

func TestBuiltinPoliciesAndChildLimits(t *testing.T) {
	r, st, _ := testResolver(t, nil)
	for kind, id := range map[v2.EffectKind]string{
		v2.EffectKind_EFFECT_KIND_OUTPUT:          effect.OutputAdapterID,
		v2.EffectKind_EFFECT_KIND_INTERACTION:     effect.InteractionAdapterID,
		v2.EffectKind_EFFECT_KIND_SCHEDULE:        effect.ScheduleAdapterID,
		v2.EffectKind_EFFECT_KIND_CANCEL:          effect.CancelAdapterID,
		v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION: effect.ChildExecutionAdapterID,
	} {
		in := &v2.EffectIntent{Kind: kind, Recipient: "user", Resource: "resource"}
		if kind == v2.EffectKind_EFFECT_KIND_OUTPUT {
			in.SafetyProjection = &v2.SafetyProjection{Texts: []string{"reply"}}
		}
		if kind == v2.EffectKind_EFFECT_KIND_CANCEL {
			in.TargetEffectId = "prior"
		}
		got, err := r.ResolveEffect(t.Context(), st, in)
		adapterMust(t, err)
		if got.AdapterID != id || !got.AllowWithoutApproval || got.DestinationBusinessLine != "biz" {
			t.Fatalf("%v: %+v", kind, got)
		}
	}
	if _, err := r.ResolveEffect(t.Context(), st, &v2.EffectIntent{Kind: 99}); !errors.Is(err, service.ErrInvalid) {
		t.Fatal(err)
	}
	st.Created.Parent = &v2.ParentRef{Ancestors: []*v2.TargetRef{st.Target}}
	if err := r.CheckChildDelegationLimits(t.Context(), st, ""); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("超过委托深度仍放行 %v", err)
	}
	st.Created.Parent = nil
	tracks := map[string]session.EffectTrack{}
	r.Effects = childEffects{}
	for _, id := range []string{"a", "b", "c", "d"} {
		tracks[id] = session.EffectTrack{OutcomeKnowledge: v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING, CancelDisposition: v2.CancelDisposition_CANCEL_DISPOSITION_NONE}
	}
	st.EffectStates = session.NewEffectIndex(tracks)
	if err := r.CheckChildDelegationLimits(t.Context(), st, ""); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("超过并发上限仍放行 %v", err)
	}
	adapterMust(t, r.CheckChildDelegationLimits(t.Context(), st, "a"))

	storageErr := errors.New("effects store unavailable")
	r.Effects = failingEffects{err: storageErr}
	if err := r.CheckChildDelegationLimits(t.Context(), st, ""); !errors.Is(err, storageErr) {
		t.Fatalf("存储故障时应 fail-closed 返回原始错误，得到 %v", err)
	}
}

type failingEffects struct {
	effect.Effects
	err error
}

func (f failingEffects) Get(context.Context, effect.Key) (effect.Effect, error) {
	return effect.Effect{}, f.err
}
