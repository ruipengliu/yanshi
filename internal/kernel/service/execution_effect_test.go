package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/authority"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestRetryRejectsInvalidPersistedDisclosure(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		want       error
	}{
		{"incomplete", "{} \n", policy.ErrDenied},
		{"missing_scope", `{"ReceiverID":"peer","PolicyVersion":"v1","Operation":"send","CanonicalizerVersion":"jcs"}`, policy.ErrDenied},
		{"receiver_changed", `{"ReceiverID":"old"}`, policy.ErrDenied},
		{"policy_changed", `{"PolicyVersion":"old"}`, policy.ErrDenied},
		{"operation_changed", `{"Operation":"old"}`, policy.ErrDenied},
		{"canonicalizer_changed", `{"CanonicalizerVersion":"old"}`, policy.ErrDenied},
		{"null", `null`, policy.ErrDenied},
		{"unknown", `{"Future":true}`, policy.ErrDenied},
		{"nested_unknown", `{"Taint":{"Future":true}}`, policy.ErrDenied},
		{"trailing_value", `{} {}`, policy.ErrDenied},
		{"trailing_garbage", `{} !`, policy.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s, sid, _ := executionService(t)
			s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
				return service.EffectPolicy{AdapterID: "adapter", AllowWithoutApproval: true,
					ReceiverID: "peer", PolicyVersion: "v1", Operation: "send",
					Capability: &v2.AdapterCapabilitySpec{CapabilityId: "send", CapabilityVersion: "1", CanonicalizerVersion: "jcs"}}, nil
			}
			key, err := effect.NewKey(s.Store.IDs, sid)
			requireInteractionError(t, err, nil)
			hash, err := jcs.ParamsSHA256([]byte(`{}`))
			requireInteractionError(t, err, nil)
			_, err = s.Effects.Create(ctx, effect.Effect{Key: key, ExecID: "exec", AdapterID: "adapter",
				CapabilityID: "send", CapabilityVersion: "1", Recipient: "peer", Resource: "test", DispatchStage: effect.Ready,
				ParamsSHA256: hash, ProjectionSHA256: hash, ReconcileUntil: s.Store.Clock.Now().Add(time.Minute)})
			requireInteractionError(t, err, nil)
			st, err := s.Load(ctx, sid)
			requireInteractionError(t, err, nil)
			data, err := json.Marshal(map[string][]byte{key.EffectID: []byte(tc.data)})
			requireInteractionError(t, err, nil)
			err = s.Store.Commit(ctx, st, &v2.Event{
				Envelope: &v2.EventEnvelope{Mandatory: []*v2.MandatoryConstraint{{Kind: session.EffectDisclosuresConstraint, Version: 1, Value: data}}},
				Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
					ExecId: "exec", ExecEpoch: 1, ProposalId: "proposal", StateRev: 1, EffectIds: []string{key.EffectID},
				}},
			})
			requireInteractionError(t, err, nil)
			requireInteractionError(t, s.AuthorizeEffectRetry(ctx, key), tc.want)
		})
	}
}

func TestProposalEffectIntentBindings(t *testing.T) {
	for _, tc := range []struct {
		name, params, speech string
		source               *v2.SourceBinding
		modelParams          []byte
		reason               string
		prepare              bool
		want                 error
	}{
		{name: "source_binding", params: `{"text":"ok"}`, source: &v2.SourceBinding{}, want: service.ErrInvalid},
		{name: "model_params_json", params: `{"text":"ok"}`, modelParams: []byte(`{}`), want: service.ErrInvalid, reason: "model_params_json"},
		{name: "speech_mismatch", params: `{"speech_text":"other"}`, speech: "ok", want: service.ErrInvalid},
		{name: "speech_missing", params: `{"text":"ok"}`, speech: "ok", want: service.ErrInvalid},
		{name: "speech_wrong_case", params: `{"SPEECH_TEXT":"ok"}`, speech: "ok", want: service.ErrInvalid},
		{name: "speech_not_persisted", params: `{"speech_text":"ok"}`, speech: "ok", prepare: true, want: service.ErrInvalid},
		{name: "speech_match", params: `{"speech_text":"ok"}`, speech: "ok"},
		{name: "params_only", params: `{"speech_text":"ok"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s, sid, _ := executionService(t)
			s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
				return service.EffectPolicy{AdapterID: effect.OutputAdapterID, AllowWithoutApproval: true, LocalDestination: true,
					Capability:     &v2.AdapterCapabilitySpec{CapabilityId: "output", CapabilityVersion: "1", CanonicalizerVersion: "jcs", RequiresPrepare: tc.prepare},
					ReconcileUntil: s.Store.Clock.Now().Add(time.Hour)}, nil
			}
			hash, err := jcs.ParamsSHA256([]byte(tc.params))
			if err != nil {
				t.Fatal(err)
			}
			p := baseProposal()
			p.Intents = []*v2.EffectIntent{{
				IntentId: "out", Kind: v2.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "reply",
				SourceBinding: tc.source, ModelParamsJson: tc.modelParams, SpeechText: tc.speech, ParamsJson: []byte(tc.params),
				SafetyProjection: &v2.SafetyProjection{Recipient: "user", PayloadSha256: hash, Texts: []string{"ok", "other"}},
			}}
			resp, err := s.SubmitProposal(ctx, sid, p, nil)
			if !errors.Is(err, tc.want) {
				t.Fatalf("SubmitProposal: got %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				if !strings.Contains(err.Error(), tc.reason) {
					t.Fatalf("rejection %q missing %q", err, tc.reason)
				}
				st, err := s.Load(ctx, sid)
				if err != nil || st.Seq != 2 || resp != nil {
					t.Fatalf("rejected proposal: state=%v response=%v err=%v", st, resp, err)
				}
				return
			}
			if err := s.DeliverOutputEffect(ctx, sid, resp.GetEffectIdsByIntent()["out"]); err != nil {
				t.Fatal(err)
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			replies, err := s.Conversation(ctx, st, "")
			if err != nil || len(replies) == 0 {
				t.Fatalf("missing history: %v", err)
			}
			if got := replies[len(replies)-1].GetOutputDelivered().GetSpeechText(); got != "ok" {
				t.Fatalf("delivered speech_text = %q", got)
			}
		})
	}
}

func TestProposalRejectsStreamCommand(t *testing.T) {
	s, sid, _ := executionService(t)
	s.ResolveEffect = (&authority.Resolver{Clock: s.Store.Clock}).ResolveEffect
	p := baseProposal()
	p.Intents = []*v2.EffectIntent{{IntentId: "stream", Kind: v2.EffectKind_EFFECT_KIND_STREAM_COMMAND}}
	resp, err := s.SubmitProposal(t.Context(), sid, p, nil)
	if resp != nil || !errors.Is(err, service.ErrInvalid) || !strings.Contains(err.Error(), "EFFECT_KIND_STREAM_COMMAND") {
		t.Fatalf("SubmitProposal: response=%v err=%v", resp, err)
	}
}

// 已落库的有效授权也只能用于当时审核的目标和规则。
func TestRetryChecksCurrentDisclosureIdentity(t *testing.T) {
	for _, field := range []string{"receiver", "policy", "operation", "canonicalizer", "missing_receiver", "missing_policy"} {
		t.Run(field, func(t *testing.T) {
			f := planControlled(t, effect.CapabilityAdapterID, false, false)
			ctx := t.Context()
			if err := f.s.AuthorizeEffectRetry(ctx, f.key); err != nil {
				t.Fatalf("matching binding: %v", err)
			}
			resolve := f.s.ResolveEffect
			f.s.ResolveEffect = func(ctx context.Context, st *session.State, in *v2.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, in)
				switch field {
				case "receiver":
					rules.ReceiverID = "other"
				case "policy":
					rules.PolicyVersion = "p3"
				case "operation":
					rules.Operation = "other"
				case "canonicalizer":
					rules.Capability = proto.CloneOf(rules.Capability)
					rules.Capability.CanonicalizerVersion = "other"
				case "missing_receiver":
					rules.ReceiverID = ""
				case "missing_policy":
					rules.PolicyVersion = ""
				}
				return rules, err
			}
			if err := f.s.AuthorizeEffectRetry(ctx, f.key); !errors.Is(err, policy.ErrDenied) {
				t.Fatalf("changed binding accepted: %v", err)
			}
		})
	}
}
