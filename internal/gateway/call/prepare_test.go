package call_test

import (
	"context"
	"errors"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type prepareChange struct {
	stubVoiceOrchestrator
	count  int
	change func() error
}

func (p *prepareChange) Prepare(view callapi.CallView) (callapi.MediaPlan, error) {
	p.count++
	if err := p.change(); err != nil {
		return callapi.MediaPlan{}, err
	}
	return p.stubVoiceOrchestrator.Prepare(view)
}

type denyVoice string

func (d denyVoice) TightenDisclosure(_ context.Context, req policy.DisclosureRequest, current policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	if req.Exit == policy.ExitExternalLoop && req.Destination == string(d) {
		current.Decision = policy.Deny
	}
	return current, nil
}

func TestCallRechecksPreparedHistory(t *testing.T) {
	for _, phase := range []string{"during_read", "after_prepare", "denied_target", "denied_model", "closed", "remote_error", "moving_head"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			orchestrator := &prepareChange{}
			env, provider, sid := voiceCallCore(t, orchestrator, wiring.LimitOptions{})
			appendInput := func() error { _, err := env.Service.Submit(ctx, sid, model.TextBlocks("recent")); return err }
			allow := env.Calls.AllowedRealtimeModels
			changed := false
			env.Calls.AllowedRealtimeModels = func(line string, ref *v2.TargetRef) []string {
				if phase == "during_read" && !changed {
					changed = true
					if err := appendInput(); err != nil {
						t.Fatal(err)
					}
				}
				return allow(line, ref)
			}
			if phase == "denied_target" {
				env.Service.Policy.Hooks = []policy.RiskHook{denyVoice("voice/voice")}
			}
			orchestrator.change = func() error {
				switch phase {
				case "after_prepare", "moving_head":
					if orchestrator.count == 1 || phase == "moving_head" {
						return appendInput()
					}
				case "denied_model":
					env.Service.Policy.Hooks = []policy.RiskHook{denyVoice("voice/model-gateway")}
				case "closed":
					return env.Service.Close(ctx, sid, "end_user", "")
				case "remote_error":
					return eventlog.ErrConflict
				}
				return nil
			}
			voice, err := env.Calls.Start(ctx, call.StartRequest{SessionID: sid, CallID: "prepare", DeviceID: "phone"}, func(*v2.CallEvent) error { return nil })
			if voice != nil {
				defer func() { voice.End(service.CallEndHangup); <-voice.Done() }()
			}
			opened := len(provider.Sessions())
			if phase == "during_read" || phase == "after_prepare" {
				if err != nil || voice == nil || opened != 1 {
					t.Fatalf("failed to refresh: opened=%d error=%v", opened, err)
				}
				got := provider.Sessions()[0].Config.History
				if len(got) != 1 || got[0].Text != "recent" {
					t.Fatal("stale history sent to provider")
				}
				return
			}
			if err == nil || voice != nil || opened != 0 {
				t.Fatalf("opened media: %d, error=%v", opened, err)
			}
			switch phase {
			case "denied_target", "denied_model":
				if !errors.Is(err, policy.ErrDenied) || (phase == "denied_target" && orchestrator.count != 0) {
					t.Errorf("disclosure sent: attempts=%d, err=%v", orchestrator.count, err)
				}
			case "remote_error":
				if orchestrator.count != 1 || !errors.Is(err, eventlog.ErrConflict) {
					t.Error("retried ambiguous remote error")
				}
			case "moving_head":
				if !errors.Is(err, service.ErrConflict) || orchestrator.count < 2 || orchestrator.count > 8 {
					t.Errorf("unbounded retry: attempts=%d, err=%v", orchestrator.count, err)
				}
			}
		})
	}
}
