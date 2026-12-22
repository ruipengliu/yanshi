package session_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/consent"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/session"
)

type addConsentLabel struct{}

func (addConsentLabel) TightenDisclosure(context.Context, policy.DisclosureRequest, policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return policy.DisclosureDecision{Labels: []string{"consent:joined"}}, nil
}

func TestConsentOriginsSurviveMergeAndEnvelope(t *testing.T) {
	ctx := t.Context()
	consents, barriers := consent.NewMem(), revocation.NewMem()
	now := time.Unix(100, 0).UTC()
	grant := func(line string, kind consent.Kind) {
		t.Helper()
		if err := consents.Put(ctx, line, "u", kind, now); err != nil {
			t.Fatal(err)
		}
	}
	grant("bank", "financial")
	grant("clinic", "medical")
	grant("reader", "financial")
	grant("reader", "joined")

	medical := policy.DeclareConsentLabels([]string{"consent:medical", "sensitivity:medical"}, "clinic")
	financial := policy.DeclareConsentLabels([]string{"consent:financial"}, "bank")
	taint := policy.Merge(medical, financial)
	st := &session.State{Created: &v1.SessionCreated{BusinessLine: "reader", EndUser: "u"}}
	e := &policy.Evaluator{Consents: consents, Revocations: revocation.Checker{Store: barriers}, Hooks: []policy.RiskHook{addConsentLabel{}}}
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, BusinessLine: "reader", EndUser: "u", Local: true,
		TaintContext: session.TaintFromEnvelope(session.TaintEnvelope(st, taint))}
	d, err := e.AuthorizeDisclosure(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	persisted := session.TaintFromEnvelope(session.TaintEnvelope(st, policy.TaintContext{
		Labels: d.Labels, ConsentOrigins: d.ConsentOrigins,
	}))
	want := []policy.ConsentOrigin{{Kind: "financial", BusinessLine: "bank"}, {Kind: "joined", BusinessLine: "reader"}, {Kind: "medical", BusinessLine: "clinic"}}
	if !slices.Equal(persisted.ConsentOrigins, want) {
		t.Fatalf("持久同意来源 %v，期望 %v", persisted.ConsentOrigins, want)
	}
	// 同一类别若还有本地声明，两个来源都必须有效。
	req.TaintContext = policy.Merge(persisted, policy.DeclareConsentLabels([]string{"consent:financial"}, "reader"))
	if _, err := e.AuthorizeDisclosure(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := barriers.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: "bank", EndUser: "u", Kind: "consent", ID: "financial"},
		MinValidEpoch: uint64(now.UnixMicro()) + 1, RevokedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("读取方的同意覆盖了原始声明方的撤回: %v", err)
	}
}

func TestLegacyConsentOriginInEffectAndEnvelope(t *testing.T) {
	var effectTaint policy.TaintContext
	if err := json.Unmarshal([]byte(`{"Labels":["consent:health"],"HealthOrigins":["clinic"]}`), &effectTaint); err != nil {
		t.Fatal(err)
	}
	eventTaint := session.TaintFromEnvelope(&v1.EventEnvelope{BusinessLine: "reader", DataLabels: []string{"consent:health"},
		Mandatory: []*v1.MandatoryConstraint{{Kind: "kernel.inherited_disclosure", Version: 1, Value: []byte(`{"health_origins":["clinic"]}`)}}})
	want := []policy.ConsentOrigin{{Kind: "health", BusinessLine: "clinic"}}
	if got := policy.Merge(effectTaint, eventTaint).ConsentOrigins; !slices.Equal(got, want) {
		t.Fatalf("历史同意来源 %v，期望 %v", got, want)
	}
}

func TestLegacyInteractionResponseConsentAfterWithdrawal(t *testing.T) {
	ctx := t.Context()
	cs, barriers := consent.NewMem(), revocation.NewMem()
	now := time.Unix(100, 0).UTC()
	for _, line := range []string{"actual", "reported"} {
		if err := cs.Put(ctx, line, "u", consent.Health, now); err != nil {
			t.Fatal(err)
		}
	}
	// 基线响应信封只有主体和标签，没有持久同意来源。
	st, err := session.Reduce([]*v1.Event{
		{SessionId: "s", Seq: 1, Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "actual", EndUser: "u"}}},
		{SessionId: "s", Seq: 2, Envelope: &v1.EventEnvelope{BusinessLine: "actual", EndUser: "u",
			ExecId: "exec", BizVersion: "v1", DataLabels: []string{"consent:health", "origin:bl:reported"}},
			Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{InteractionId: "i", ResponseId: "r"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	e := &policy.Evaluator{Consents: cs, Revocations: revocation.Checker{Store: barriers}}
	taint := st.SessionTaintContext()
	req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, BusinessLine: "actual", EndUser: "u", Local: true,
		AllowedLabels: taint.Labels, TaintContext: taint}
	if _, err := e.AuthorizeDisclosure(ctx, req); err != nil {
		t.Fatalf("撤回前裁决：%v", err)
	}
	if _, err := barriers.Revoke(ctx, revocation.Record{
		Key:           revocation.Key{BusinessLine: "actual", EndUser: "u", Kind: "consent", ID: string(consent.Health)},
		MinValidEpoch: uint64(now.UnixMicro()) + 1, RevokedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrDenied) {
		t.Fatalf("外线同意覆盖了真实业务线撤回：%v，来源 %v", err, taint.ConsentOrigins)
	}
}

func TestV2ConsentEnvelopeRejectsIncompleteOrigins(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
	}{
		{"missing kind", `{"consent_origins":[{"kind":"health","business_line":"clinic"}]}`},
		{"empty owner", `{"consent_origins":[{"kind":"health","business_line":"clinic"},{"kind":"medical","business_line":""}]}`},
		{"unrelated origin", `{"consent_origins":[{"kind":"health","business_line":"clinic"},{"kind":"medical","business_line":"clinic"},{"kind":"other","business_line":"clinic"}]}`},
		{"legacy field", `{"health_origins":["clinic"],"consent_origins":[{"kind":"health","business_line":"clinic"},{"kind":"medical","business_line":"clinic"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taint := session.TaintFromEnvelope(&v1.EventEnvelope{BusinessLine: "reader",
				DataLabels: []string{"consent:health", "consent:medical", "origin:bl:clinic"},
				Mandatory:  []*v1.MandatoryConstraint{{Kind: "kernel.inherited_disclosure", Version: 2, Value: []byte(tc.raw)}}})
			if len(taint.ConsentOrigins) != 0 || len(taint.Mandatory) != 1 {
				t.Fatalf("不完整的 v2 来源得到推导 %v", taint)
			}
			e := &policy.Evaluator{MandatoryValidator: func(*v1.MandatoryConstraint) bool { return true }}
			req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, TaintContext: taint, BusinessLine: "reader", Local: true}
			if _, err := e.AuthorizeDisclosure(t.Context(), req); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("裁决放过不完整来源 %v", err)
			}
		})
	}
}

func TestRecallProjectionRejectsUnprovenMemory(t *testing.T) {
	for _, item := range []*v1.RecalledMemory{
		{Id: "a", BusinessLine: "reader", Category: "health", Content: "health"},
		{Id: "b", BusinessLine: "other", Category: "preference", Content: "foreign"},
	} {
		st := &session.State{SessionID: "s"}
		for _, fact := range []*v1.Event{
			{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "reader", EndUser: "u"}}},
			{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r"}}},
			{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "r", Attempt: 1}}},
		} {
			if err := applyNext(st, fact); err != nil {
				t.Fatal(err)
			}
		}
		event := &v1.Event{Envelope: &v1.EventEnvelope{BusinessLine: "reader", EndUser: "u"},
			Payload: &v1.Event_MemoryRecalled{MemoryRecalled: &v1.MemoryRecalled{RunId: "r", Attempt: 1, Items: []*v1.RecalledMemory{item}}}}
		if err := applyNext(st, event); err == nil || st.Run("r").Recalled || len(st.Run("r").Recall) != 0 {
			t.Fatalf("无保护信封进入投影 %s，%v", item.GetId(), err)
		}
	}
}
