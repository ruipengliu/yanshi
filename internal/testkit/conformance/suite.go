// Package conformance 对任意实现了 yanshi.v2 /negotiate 与 /decide 的远端 Decider 运行协议一致性套件。
package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/model/echo"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

const (
	conformanceBusinessLine = "conformance"
	conformanceEndUser      = "conf-user"
	conformanceTargetID     = "conf-target"
)

// Options 配置一致性测试运行参数。
type Options struct {
	DeciderURL string
	Timeout    time.Duration
	Out        io.Writer
}

// mismatch 只包含本地协议断言、步骤和数值。外部错误可能含 URL、响应正文和业务快照。
type mismatch string

func (m mismatch) Error() string { return string(m) }

func reportDetail(err error) string {
	if m, ok := errors.AsType[mismatch](err); ok {
		return string(m)
	}
	if status, ok := errors.AsType[*decider.StatusError](err); ok {
		return fmt.Sprintf("decider HTTP %d", status.Status)
	}
	if errors.Is(err, decider.ErrInvalidProposal) {
		return "invalid proposal"
	}
	return tracing.ErrorCode(err)
}

// CaseResult 记录单个一致性场景的执行结果。
type CaseResult struct {
	Name     string
	Passed   bool
	Duration time.Duration
	Detail   string
}

// Report 汇总所有一致性场景的结论。
type Report struct {
	Cases []CaseResult
}

// Passed 当且仅当存在用例且全部通过时返回 true。
func (r *Report) Passed() bool {
	if r == nil || len(r.Cases) == 0 {
		return false
	}
	for _, c := range r.Cases {
		if !c.Passed {
			return false
		}
	}
	return true
}

type harness struct {
	deciderURL string
	httpClient *http.Client
	clk        clock.Real
	kernel     *wiring.Kernel
	rt         *gateway.Runtime
	srv        *httptest.Server
	worker     *runtime.Worker
	svc        *service.Service
	keys       *auth.KernelKeyring
}

func newHarness(opts Options) (*harness, error) {
	url := strings.TrimRight(strings.TrimSpace(opts.DeciderURL), "/")
	if url == "" {
		return nil, fmt.Errorf("conformance: DeciderURL is required")
	}
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	if err != nil {
		return nil, err
	}
	if err := keys.GenerateKey(auth.PurposeStepToken, conformanceBusinessLine, "conf-step"); err != nil {
		return nil, err
	}
	if err := keys.GenerateKey(auth.PurposeApprovalProof, conformanceBusinessLine, "conf-proof"); err != nil {
		return nil, err
	}
	targets, err := target.NewRegistry(&target.Target{
		BusinessLine:  conformanceBusinessLine,
		ID:            conformanceTargetID,
		Version:       "1",
		Default:       true,
		Decider:       target.DeciderEndpoint{URL: url, Timeout: opts.Timeout, GuaranteeTier: orchestrator.TierL0Mediated},
		AllowedModels: []string{"echo/any"},
		Capabilities:  []string{"clock_now"},
	})
	if err != nil {
		return nil, err
	}
	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	hc := &http.Client{Timeout: opts.Timeout}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:      clk,
		IDs:        ids.Sequential,
		Targets:    targets,
		HTTPClient: hc,
		Blobs:      artifact.NewMemBlobs(),
		Local:      []capability.Capability{capability.ClockNow(clk)},
		Security:   wiring.SecurityOptions{KernelKeys: keys, SessionKeySecret: []byte("yanshi-conformance-session-key")},
		Models:     wiring.ModelOptions{Model: gw},
		Limits:     wiring.LimitOptions{LeaseTTL: 15 * time.Second, DefaultTimeout: opts.Timeout},
	})
	rt := gateway.New(k, gateway.Options{})
	srv := httptest.NewServer(rt.HTTP.Handler())
	cfg := k.WorkerConfig("conf-worker", workqueue.Pool{}, nil)
	return &harness{
		deciderURL: url,
		httpClient: hc,
		clk:        clk,
		kernel:     k,
		rt:         rt,
		srv:        srv,
		worker:     runtime.New(cfg),
		svc:        k.Service,
		keys:       keys,
	}, nil
}

func (h *harness) close() {
	if h.srv != nil {
		h.srv.Close()
	}
}

// Run 针对指定的 v2 Decider 根地址依次运行协议一致性用例。
func Run(ctx context.Context, opts Options) (*Report, error) {
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	h, err := newHarness(opts)
	if err != nil {
		return nil, err
	}
	defer h.close()

	cases := []struct {
		name string
		fn   func(context.Context) error
	}{
		{"negotiate", h.testNegotiate},
		{"mandatory_constraint_negotiation_reject", h.testMandatoryConstraintReject},
		{"single_turn_execution", h.testSingleTurnExecution},
		{"idempotent_decide_replay", h.testIdempotentDecideReplay},
		{"multi_turn_followup", h.testMultiTurnFollowup},
		{"exact_snapshot_continuity", h.testExactSnapshotContinuity},
		{"step_token_model_gate", h.testStepTokenModelGate},
	}
	report := &Report{Cases: make([]CaseResult, 0, len(cases))}
	for _, tc := range cases {
		cctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		start := time.Now()
		err := tc.fn(cctx)
		cancel()
		res := CaseResult{
			Name:     tc.name,
			Passed:   err == nil,
			Duration: time.Since(start),
		}
		if err != nil {
			res.Detail = reportDetail(err)
		}
		report.Cases = append(report.Cases, res)
		if opts.Out != nil {
			status := "PASS"
			if !res.Passed {
				status = "FAIL"
			}
			line := fmt.Sprintf("[%s] %s (%s)", status, res.Name, res.Duration.Round(time.Millisecond))
			if res.Detail != "" {
				line += ": " + res.Detail
			}
			_, _ = fmt.Fprintln(opts.Out, line)
		}
	}
	return report, nil
}
