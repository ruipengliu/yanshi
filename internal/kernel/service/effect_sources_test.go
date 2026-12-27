package service_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 一份效果授权按提案当时的输入前缀绑定。回放和重试都要重新检查实际来源，
// 包括已离开近期输入窗口的记录、显式版本与接受提案后才追加的输入。
func TestEffectInputEvidence(t *testing.T) {
	for _, withdrawn := range []string{"early", "declared", "after"} {
		t.Run(withdrawn, func(t *testing.T) {
			ctx := t.Context()
			s, sid, _ := executionService(t)
			revoked := revocation.NewMem()
			s.Policy = &policy.Evaluator{Clock: s.Store.Clock, Revocations: revocation.Checker{Store: revoked}}
			s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
				return service.EffectPolicy{AdapterID: effect.OutputAdapterID, AllowWithoutApproval: true, LocalDestination: true,
					Capability:     &v2.AdapterCapabilitySpec{CapabilityId: "output", CapabilityVersion: "1", CanonicalizerVersion: "jcs"},
					ReconcileUntil: s.Store.Clock.Now().Add(time.Hour)}, nil
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			input := func(id string) *v2.Event {
				return &v2.Event{Envelope: &v2.EventEnvelope{BusinessLine: "biz", EndUser: "user"}, Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec", InputId: id, Steered: true}}}
			}
			events := []*v2.Event{input("early")}
			for i := range 256 {
				events = append(events, input(fmt.Sprintf("input-%04d", i)))
			}
			if err := s.Store.Commit(ctx, st, events...); err != nil {
				t.Fatal(err)
			}
			params := []byte(`{"text":"ok"}`)
			digest, err := jcs.ParamsSHA256(params)
			if err != nil {
				t.Fatal(err)
			}
			p := baseProposal()
			p.ConsumedSeq = st.Seq
			p.Intents = []*v2.EffectIntent{{
				IntentId: "out", Kind: v2.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "reply", ParamsJson: params,
				SafetyProjection:   &v2.SafetyProjection{Recipient: "user", PayloadSha256: digest, Texts: []string{"ok"}},
				SourceDependencies: []*v2.SourceVersion{{SourceKind: "input", SourceId: "declared", SourceEpoch: 7, VersionRef: "v7"}},
			}}
			resp, err := s.SubmitProposal(ctx, sid, p, nil)
			if err != nil {
				t.Fatal(err)
			}
			key := effect.Key{SessionID: sid, EffectID: resp.GetEffectIdsByIntent()["out"]}
			st, err = s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			data, err := st.EffectDisclosure(ctx, s.Store.Log, key.EffectID)
			if err != nil {
				t.Fatal(err)
			}
			if len(data) > 2048 || bytes.Contains(data, []byte("input-0001")) || !bytes.Contains(data, []byte("declared")) {
				t.Errorf("effect evidence must preserve explicit dependencies without embedding the session input list; size=%d", len(data))
			}
			s.Store.Snapshots = session.NewMemSnapshots()
			if err := s.Store.Snapshots.Put(ctx, st.Snapshot()); err != nil {
				t.Fatal(err)
			}
			if err := s.Store.Commit(ctx, st, input("after")); err != nil {
				t.Fatal(err)
			}
			if err := s.AuthorizeEffectRetry(ctx, key); err != nil {
				t.Fatalf("before withdrawal: %v", err)
			}
			now := s.Store.Clock.Now()
			barrier := revocation.Record{Key: revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "input", ID: withdrawn}, MinValidEpoch: 8, RevokedAt: now, UpdatedAt: now, Reason: "withdrawn"}
			if _, err := revoked.Revoke(ctx, barrier); err != nil {
				t.Fatal(err)
			}
			if err := s.AuthorizeEffectRetry(ctx, key); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("retry after withdrawal: %v", err)
			}
		})
	}
}

// 解析器拿到的检查材料需要独立所有权。最后一次解析发生在账本提交之后。
func TestDispatchResolverCannotAlterCommand(t *testing.T) {
	ctx := t.Context()
	s, sid, _ := executionService(t)
	p := baseProposal()
	raw := []byte(`{"message":"ok"}`)
	hash, err := jcs.ParamsSHA256(raw)
	if err != nil {
		t.Fatal(err)
	}
	p.Intents = []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY, CapabilityId: "send", CapabilityVersion: "v1",
		Recipient: "destination", Resource: "resource", ParamsJson: raw, SafetyProjection: &v2.SafetyProjection{Recipient: "destination", PayloadSha256: hash, Texts: []string{"ok"}}}}
	var handoff bool
	s.ResolveEffect = func(_ context.Context, st *session.State, in *v2.EffectIntent) (service.EffectPolicy, error) {
		if st.EffectStates.Get(in.IntentId).Dispatched {
			handoff = true
			copy(in.ParamsJson, []byte(`{"message":"no"}`))
			in.SafetyProjection.Texts[0] = "no"
		}
		return service.EffectPolicy{AdapterID: "adapter", AllowWithoutApproval: true, LocalDestination: true, RequiredParams: []string{"message"},
			Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"}, ReconcileUntil: s.Store.Clock.Now().Add(time.Hour)}, nil
	}
	resp, err := s.SubmitProposal(ctx, sid, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := effect.Key{SessionID: sid, EffectID: resp.GetEffectIdsByIntent()["send"]}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = s.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{ID: row.AdapterID, Command: cmd, Dispatch: func(_ context.Context, _ effect.Effect, cmd effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
		calls++
		if !bytes.Equal(cmd.ParamsJSON, raw) || cmd.Projection.GetTexts()[0] != "ok" {
			t.Error("resolver changed the authorized command")
		}
		return nil, nil
	}}, effect.ApprovalProof{})
	if err != nil || calls != 1 || !handoff {
		t.Fatalf("handoff=%t calls=%d err=%v", handoff, calls, err)
	}
}
