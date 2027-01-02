package e2e

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

// subscribeNotifyBus 包装 live.Bus，在真实 SSE 订阅附着到指定会话时发出无竞争通知，
// 避免测试依赖 sleep 等待易失草稿通道就绪。
type subscribeNotifyBus struct {
	base live.Bus
	mu   sync.Mutex
	wait map[string]chan struct{}
}

func newSubscribeNotifyBus(base live.Bus) *subscribeNotifyBus {
	return &subscribeNotifyBus{base: base, wait: map[string]chan struct{}{}}
}

func (b *subscribeNotifyBus) Publish(d live.Delta) { b.base.Publish(d) }

func (b *subscribeNotifyBus) Subscribe(sessionID string) (<-chan live.Delta, func()) {
	ch, unsub := b.base.Subscribe(sessionID)
	b.mu.Lock()
	if w, ok := b.wait[sessionID]; ok {
		delete(b.wait, sessionID)
		close(w)
	}
	b.mu.Unlock()
	return ch, unsub
}

func (b *subscribeNotifyBus) arm(sessionID string) <-chan struct{} {
	ch := make(chan struct{})
	b.mu.Lock()
	b.wait[sessionID] = ch
	b.mu.Unlock()
	return ch
}

// TestAgentClientEndToEnd 通过真实网关（含真实 feed.Project AudienceEndUser SSE 流）、
// runtime.Worker 与 HTTP Decider 端到端验证 AgentClient 的 4 类核心终态契约。
func TestAgentClientEndToEnd(t *testing.T) {
	t.Parallel()

	st := memStores()
	bus := newSubscribeNotifyBus(live.NewMemBusWithDeletions(t.Context(), st.Deletions))

	var streamGateMu sync.Mutex
	var streamGate <-chan struct{}
	setStreamGate := func(ch <-chan struct{}) {
		streamGateMu.Lock()
		streamGate = ch
		streamGateMu.Unlock()
	}
	getStreamGate := func() <-chan struct{} {
		streamGateMu.Lock()
		defer streamGateMu.Unlock()
		return streamGate
	}

	// 1) 使用 kernel.SimpleDecider 提供真实流式草稿 + 最终输出回复。
	simpleDeciderSrv := httptest.NewServer(kernel.SimpleDecider(func(ctx context.Context, text string, draft kernel.DraftWriter) (string, error) {
		if text == "stream-reply" {
			if gate := getStreamGate(); gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			if err := draft.SendDelta("hello ", ""); err != nil {
				return "", err
			}
			if err := draft.SendDelta("yanshi", ""); err != nil {
				return "", err
			}
			return "hello yanshi!", nil
		}
		if err := draft.SendDelta("draft:", ""); err != nil {
			return "", err
		}
		return "echo:" + text, nil
	}).Handler())
	t.Cleanup(simpleDeciderSrv.Close)

	// 2) 使用自定义 kernel.DeciderHandler 覆盖静默 DONE、仅非输出 Schedule 效果 DONE 与 FAIL 错误码。
	controlDeciderSrv := httptest.NewServer(kernel.DeciderHandler{
		Decide: func(_ context.Context, req *v1.DecideRequest, _ kernel.DraftWriter) (*v1.Proposal, error) {
			switch kernel.LastUserText(req) {
			case "silent-done":
				return kernel.NewProposal(req).Done().Build()
			case "schedule-only-done":
				sched, err := kernel.NewScheduleIntent(
					"sched-1",
					"schedule",
					"schedule://reminder-1",
					map[string]any{
						"action":      "create",
						"schedule_id": "reminder-1",
						"text":        "follow up",
						"due_at":      time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
					},
					nil,
				)
				if err != nil {
					return nil, err
				}
				return kernel.NewProposal(req).AddIntent(sched).Done().Build()
			case "fail-known":
				return kernel.NewProposal(req).Fail("budget_exceeded").Build()
			case "fail-pii":
				return kernel.NewProposal(req).Fail("secret_user_alice").Build()
			default:
				return kernel.NewProposal(req).Output("out-default", "end_user", "fallback").Done().Build()
			}
		},
	}.Handler())
	t.Cleanup(controlDeciderSrv.Close)

	targets, err := target.NewRegistry(
		&target.Target{
			BusinessLine: "bl",
			ID:           "simple",
			Version:      "1",
			Default:      true,
			Decider: target.DeciderEndpoint{
				URL:           simpleDeciderSrv.URL,
				GuaranteeTier: decider.TierL0Mediated,
				Timeout:       10 * time.Second,
				Streaming:     true,
			},
		},
		&target.Target{
			BusinessLine: "bl",
			ID:           "control",
			Version:      "1",
			Decider: target.DeciderEndpoint{
				URL:           controlDeciderSrv.URL,
				GuaranteeTier: decider.TierL0Mediated,
				Timeout:       10 * time.Second,
			},
		},
	)
	if err != nil {
		t.Fatalf("target.NewRegistry: %v", err)
	}

	core := wiring.New(st.CoreStores, wiring.Options{
		Clock:      clock.Real{},
		Targets:    targets,
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
		Blobs:      st.blobs,
		Security: wiring.SecurityOptions{
			Auth:             verifier,
			NodeAuth:         node.TokenAuth{Verifier: verifier},
			KernelKeys:       st.keys,
			OutboxTokens:     testOutboxCodec(t),
			SessionKeySecret: []byte("yanshi-e2e-agent-ask-secret-v1"),
			ExternalPolicy:   allowRelayPolicy("bl"),
		},
		Limits: wiring.LimitOptions{
			DefaultTimeout: time.Minute,
			LeaseTTL:       5 * time.Second,
		},
		Observability: wiring.ObservabilityOptions{
			Live: bus,
		},
	})

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	t.Cleanup(cancelWorkers)
	for i := range 2 {
		cfg := core.WorkerConfig("agent-w"+string(rune('0'+i)), workqueue.Pool{}, nil)
		cfg.IdleWait = 5 * time.Millisecond
		go runtime.New(cfg).Run(workerCtx)
	}
	janitor := core.Janitor("agent-j1", nil)
	janitor.IdleWait = 10 * time.Millisecond
	go janitor.Run(workerCtx)

	gw := httptest.NewServer(gateway.New(core, gateway.Options{}).Handler())
	t.Cleanup(gw.Close)

	client := &kernel.Client{BaseURL: gw.URL, TokenSource: userToken, HTTP: gw.Client()}

	t.Run("done_with_output_and_onDelta", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		agent := kernel.NewAgentClient(client, "simple")

		// 验证 AgentClient.Ask 完整读取端侧公开流中的 OutputDisclosure.ParamsJson。
		sid, reply, err := agent.Ask(ctx, "bl", "u", "ping")
		if err != nil {
			t.Fatalf("Ask: %v", err)
		}
		if sid == "" || reply != "echo:ping" {
			t.Fatalf("Ask = (%q, %q), want non-empty sid and %q", sid, reply, "echo:ping")
		}

		// 验证 WaitReply(..., onDelta) 完整收到实时草稿 delta 与最终交付文本。
		setStreamGate(bus.arm(sid))
		defer setStreamGate(nil)

		sub, err := client.SubmitInput(ctx, sid, kernel.SubmitInputRequest{Text: "stream-reply"})
		if err != nil {
			t.Fatalf("SubmitInput: %v", err)
		}
		var deltas strings.Builder
		got, err := agent.WaitReply(ctx, sid, sub.GetExecId(), 0, func(chunk string) {
			deltas.WriteString(chunk)
		})
		if err != nil {
			t.Fatalf("WaitReply: %v", err)
		}
		if got != "hello yanshi!" {
			t.Fatalf("WaitReply reply = %q, want %q", got, "hello yanshi!")
		}
		if deltas.String() != "hello yanshi" {
			t.Fatalf("WaitReply deltas = %q, want %q", deltas.String(), "hello yanshi")
		}
	})

	t.Run("silent_done_without_effects_returns_empty_immediately", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		agent := kernel.NewAgentClient(client, "control")
		sid, err := client.CreateSession(ctx, kernel.CreateSessionRequest{BusinessLine: "bl", EndUser: "u", TargetID: "control"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		reply, err := agent.AskInSession(ctx, sid, "silent-done")
		if err != nil || reply != "" {
			t.Fatalf("AskInSession(silent-done) = (%q, %v), want (\"\", nil)", reply, err)
		}
	})

	t.Run("schedule_only_done_returns_empty_immediately", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		agent := kernel.NewAgentClient(client, "control")
		sid, err := client.CreateSession(ctx, kernel.CreateSessionRequest{BusinessLine: "bl", EndUser: "u", TargetID: "control"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		reply, err := agent.AskInSession(ctx, sid, "schedule-only-done")
		if err != nil || reply != "" {
			t.Fatalf("AskInSession(schedule-only-done) = (%q, %v), want (\"\", nil)", reply, err)
		}

		// 核对内部日志：确认该提案确有非输出效果 ID 且 has_output == false。
		evs, err := eventlog.ReadAll(ctx, st.Log, sid, 0)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		var sawAccepted bool
		for _, ev := range evs {
			if pa := ev.GetProposalAccepted(); pa != nil && pa.GetControlKind() == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
				sawAccepted = true
				if len(pa.GetEffectIds()) == 0 || pa.GetHasOutput() {
					t.Fatalf("internal ProposalAccepted = (effectIds=%v, hasOutput=%v), want non-empty effectIds and hasOutput=false",
						pa.GetEffectIds(), pa.GetHasOutput())
				}
			}
		}
		if !sawAccepted {
			t.Fatal("missing internal ProposalAccepted(DONE) event")
		}
	})

	t.Run("fail_returns_controlled_and_redacted_failure_code", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		agent := kernel.NewAgentClient(client, "control")
		sid, err := client.CreateSession(ctx, kernel.CreateSessionRequest{BusinessLine: "bl", EndUser: "u", TargetID: "control"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}

		if _, err := agent.AskInSession(ctx, sid, "fail-known"); err == nil || !strings.Contains(err.Error(), "budget_exceeded") {
			t.Fatalf("AskInSession(fail-known) err = %v, want substring %q", err, "budget_exceeded")
		}

		err = nil
		if _, err = agent.AskInSession(ctx, sid, "fail-pii"); err == nil {
			t.Fatal("AskInSession(fail-pii) succeeded, want redacted failure error")
		}
		if !strings.Contains(err.Error(), "custom_redacted") || strings.Contains(err.Error(), "secret_user_alice") {
			t.Fatalf("AskInSession(fail-pii) err = %v, want custom_redacted without PII", err)
		}
	})
}
