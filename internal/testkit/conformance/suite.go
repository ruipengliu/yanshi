// Package conformance 对任意实现了 yanshi.v1 /negotiate 与 /decide 的远端 Decider 运行协议一致性套件。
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
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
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

// Scope 标明一致性场景实际验证的是远端 Decider 还是本地 harness 网关能力。
type Scope string

const (
	ScopeRemote Scope = "remote"
	ScopeLocal  Scope = "local"
)

// CaseResult 记录单个一致性场景的执行结果。
type CaseResult struct {
	Name     string        `json:"name"`
	Scope    Scope         `json:"scope"`
	Passed   bool          `json:"passed"`
	Duration time.Duration `json:"duration"`
	Detail   string        `json:"detail,omitempty"`
}

// Report 汇总所有一致性场景的结论，并诚实列明未针对远端 Decider 实测的能力。
type Report struct {
	Cases          []CaseResult `json:"cases"`
	UntestedRemote []string     `json:"untested_remote,omitempty"`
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
		BusinessLine: conformanceBusinessLine,
		ID:           conformanceTargetID,
		Version:      "1",
		Default:      true,
		Decider:      target.DeciderEndpoint{URL: url, Timeout: opts.Timeout, GuaranteeTier: decider.TierL0Mediated},
		Capabilities: []string{"clock_now"},
	})
	if err != nil {
		return nil, err
	}
	hc := &http.Client{Timeout: opts.Timeout}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:      clk,
		IDs:        ids.Sequential,
		Targets:    targets,
		HTTPClient: hc,
		Blobs:      artifact.NewMemBlobs(),
		Local:      []capability.Capability{capability.ClockNow(clk)},
		Security:   wiring.SecurityOptions{KernelKeys: keys, SessionKeySecret: []byte("yanshi-conformance-session-key")},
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

// Run 针对指定的 v1 Decider 根地址依次运行协议一致性用例。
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
		name  string
		scope Scope
		fn    func(context.Context) error
	}{
		{"negotiate", ScopeRemote, h.testNegotiate},
		{"mandatory_constraint_negotiation_reject", ScopeRemote, h.testMandatoryConstraintReject},
		{"single_turn_execution", ScopeRemote, h.testSingleTurnExecution},
		{"idempotent_decide_replay", ScopeRemote, h.testIdempotentDecideReplay},
		{"multi_turn_followup", ScopeRemote, h.testMultiTurnFollowup},
		{"exact_snapshot_continuity", ScopeRemote, h.testExactSnapshotContinuity},
		{"step_token_snapshot_gate", ScopeLocal, h.testStepTokenSnapshotGate},
	}
	report := &Report{
		Cases:          make([]CaseResult, 0, len(cases)),
		UntestedRemote: []string{"step_token_snapshot_upload"},
	}
	for _, tc := range cases {
		cctx, cancel := context.WithTimeout(ctx, opts.Timeout)
		start := time.Now()
		err := tc.fn(cctx)
		cancel()
		res := CaseResult{
			Name:     tc.name,
			Scope:    tc.scope,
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
			if res.Scope == ScopeLocal {
				line += " [scope=local]"
			}
			if res.Detail != "" {
				line += ": " + res.Detail
			}
			_, _ = fmt.Fprintln(opts.Out, line)
		}
	}
	if opts.Out != nil && len(report.UntestedRemote) > 0 {
		_, _ = fmt.Fprintf(opts.Out, "Untested remote capabilities: %s\n", strings.Join(report.UntestedRemote, ", "))
	}
	return report, nil
}
