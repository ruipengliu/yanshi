package service_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/effect"
	"yanshi/internal/jcs"
	"yanshi/internal/model"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

func TestSourceBoundEffectDisclosure(t *testing.T) {
	const raw = "我爱喝茉莉花茶。"
	for _, mode := range []string{"valid", "cross-run", "forged hash", "changed command", "withdrawn",
		"no binding", "no policy", "no revocation authority", "authority lost after acceptance"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s, sid, _ := executionService(t)
			revocations := revocation.NewMem()
			s.Policy = &policy.Evaluator{Clock: s.Store.Clock, Revocations: revocation.Checker{Store: revocations}}
			switch mode {
			case "no policy":
				s.Policy = nil
			case "no revocation authority":
				s.Policy.Revocations = nil
			}
			requiresApproval := mode == "no binding" || mode == "no policy" || mode == "no revocation authority"
			s.ResolveEffect = func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
				return service.EffectPolicy{
					AdapterID: "adapter", AllowWithoutApproval: true, LocalDestination: true, RequiredParams: []string{"category", "content"},
					ExitKind: policy.ExitMemoryScheduleWrite, ReconcileUntil: s.Store.Clock.Now().Add(time.Hour),
					Capability: &v1.AdapterCapabilitySpec{CapabilityId: "memory_save", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
						AllowedDataLabels: []string{policy.UntrustedExternal}},
				}, nil
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			prior := &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "old", Input: model.TextBlocks(raw)}}}
			source := &v1.Event{Envelope: &v1.EventEnvelope{BusinessLine: "biz", EndUser: "user", Provenance: v1.Provenance_PROVENANCE_USER_DIRECT},
				Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "run", InputId: "input", Input: model.TextBlocks(raw)}}}
			if mode == "no policy" || mode == "no revocation authority" {
				source.Envelope = nil
			}
			err = s.Store.Commit(ctx, st, prior,
				&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "old", Attempt: 1}}},
				&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: "old", Attempt: 1,
					ToolCalls: []*v1.ToolCall{{CallId: "file", Capability: "phone__read_file", ArgumentsJson: "{}"}}}}},
				&v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: "old", Attempt: 1, CallId: "file", NodeId: "phone"}}},
				session.ExternalResult("old", "file", model.TextBlocks("外部文件"), false),
				&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: "old", Attempt: 1}}},
				source, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
					ExecId: "memory-execution", RunId: "run", ExecEpoch: 1, BizVersion: "v1",
				}}},
			)
			if err != nil {
				t.Fatal(err)
			}
			params := []byte(`{"category":"preference","content":"` + raw + `"}`)
			hash, err := jcs.ParamsSHA256(params)
			if err != nil {
				t.Fatal(err)
			}
			projection := &v1.SafetyProjection{Recipient: "memory", PayloadSha256: hash}
			binding := &v1.SourceBinding{EventSeq: source.GetSeq(), Selector: "text:0", RuleVersion: 1,
				SourceSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))}
			switch mode {
			case "cross-run":
				binding.EventSeq = prior.GetSeq()
			case "forged hash":
				binding.SourceSha256 = hash
			}
			p := baseProposal()
			p.ExecId, p.ConsumedSeq = "memory-execution", st.Seq
			p.Intents = []*v1.EffectIntent{{IntentId: "save", Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY,
				CapabilityId: "memory_save", CapabilityVersion: "v1", Recipient: "memory", Resource: "user",
				ParamsJson: params, SafetyProjection: projection, SourceBinding: binding,
				ModelParamsJson: []byte(`{"category":"preference","content":"用户爱喝茉莉花茶"}`)}}
			if mode == "no binding" {
				p.Intents[0].SourceBinding, p.Intents[0].ModelParamsJson = nil, nil
			}
			resp, err := s.SubmitProposal(ctx, sid, p, nil)
			if mode == "cross-run" || mode == "forged hash" {
				if !errors.Is(err, policy.ErrDenied) {
					t.Fatalf("invalid source accepted: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			key := effect.Key{SessionID: sid, EffectID: resp.GetEffectIdsByIntent()["save"]}
			row, err := s.Effects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			wantStage := effect.Ready
			if requiresApproval {
				wantStage = effect.AwaitingApproval
				s.KernelKeys, err = auth.NewKernelKeyring(s.Store.Clock, 0)
				if err != nil {
					t.Fatal(err)
				}
			}
			if row.DispatchStage != wantStage || row.ApprovalProofID != "" {
				t.Fatalf("effect did not reach stage %v: %+v", wantStage, row)
			}
			// 重投没有请求体，必须用接受时固化的命令和账本摘要共同核验。
			if err := s.AuthorizeEffectRetry(ctx, key); (requiresApproval && !errors.Is(err, policy.ErrDenied)) || (!requiresApproval && err != nil) {
				t.Fatalf("retry with approval needed=%t: %v", requiresApproval, err)
			}
			if mode == "authority lost after acceptance" {
				s.Policy.Revocations = nil
			}
			if mode == "withdrawn" {
				now := s.Store.Clock.Now()
				_, err = revocations.Revoke(ctx, revocation.Record{
					Key:           revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "input", ID: "input"},
					MinValidEpoch: 1, RevokedAt: now, UpdatedAt: now,
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := s.AuthorizeEffectRetry(ctx, key); !errors.Is(err, policy.ErrDenied) {
					t.Fatalf("retry after withdrawal: %v", err)
				}
			}
			call := effect.ApprovalInput{ParamsJSON: params, Projection: projection}
			if mode == "changed command" {
				call.ParamsJSON = []byte(`{"category":"preference","content":"其他文字"}`)
			}
			sent := false
			err = s.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{ID: "adapter", Command: call,
				Dispatch: func(_ context.Context, _ effect.Effect, cmd effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					sent = true
					if string(cmd.ParamsJSON) != string(params) {
						t.Fatal("dispatch changed the verified command")
					}
					return nil, nil
				}}, effect.ApprovalProof{})
			if mode == "valid" {
				if !sent || err != nil {
					t.Fatalf("valid dispatch: sent=%t, %v", sent, err)
				}
			} else if sent || !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("invalid dispatch: sent=%t, %v", sent, err)
			}
		})
	}
}
