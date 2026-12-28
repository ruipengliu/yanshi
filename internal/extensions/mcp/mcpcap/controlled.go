package mcpcap

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
)

var (
	ErrControlledDispatchRequired = fmt.Errorf("MCP controlled dispatch required: %w", adapter.ErrExecutionDenied)
	ErrControlledDispatchRejected = fmt.Errorf("MCP controlled dispatch rejected: %w", adapter.ErrExecutionDenied)
)

// ControlledConfig 只持有公钥验签器和在线复核入口。
type ControlledConfig struct {
	Verifier          adapter.ProofVerifier
	ExecutionVerifier adapter.ExecutionProofVerifier
	Checker           adapter.ExecutionChecker
	Deduper           adapter.ProofDeduper
	Now               func() time.Time
	MaxCheckWindow    time.Duration
}

type localCheck func(context.Context, *v2.ExecutionCheckRequest, service.ExecutionCaller) (*v2.ExecutionCheckResponse, error)

func (check localCheck) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	return check(ctx, req, service.ExecutionCaller{Kind: service.CallerAdapter, Unrestricted: true})
}

// NewLocalControlledConfig 从内核公钥快照和复核入口装配同进程接收端。
func NewLocalControlledConfig(public auth.JWKS, now func() time.Time, check localCheck) (*ControlledConfig, error) {
	var set adapter.JWKS
	for _, key := range public.Keys {
		set.Keys = append(set.Keys, adapter.JWK{
			Kty: key.Kty, Crv: key.Crv, Alg: key.Alg, Use: key.Use, KID: key.KID,
			X: key.X, Purpose: string(key.Purpose), Domain: key.Domain,
		})
	}
	verifier, err := adapter.NewVerifierFromJWKS(now, 0, set)
	if err != nil {
		return nil, err
	}
	if check == nil {
		return nil, ErrControlledDispatchRequired
	}
	return &ControlledConfig{Verifier: verifier, ExecutionVerifier: verifier, Checker: check, Deduper: adapter.NewMemDeduper(now, 0), Now: now}, nil
}

// EffectSpec 不将 MCP 工具注记提升为按效果键去重、对账或取消的保证。
func EffectSpec(tool capability.Tool) *v2.AdapterCapabilitySpec {
	return &v2.AdapterCapabilitySpec{
		CapabilityId: tool.Spec.Name, CapabilityVersion: capability.ToolVersion(tool).GetCapabilityVersion(), CanonicalizerVersion: "jcs",
		IdempotencyMode: v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE,
		ReconcileMode:   v2.ReconcileMode_RECONCILE_MODE_NONE,
		CancelMode:      v2.CancelMode_CANCEL_MODE_NONE,
	}
}

func (t remoteTool) InvokeControlled(ctx context.Context, d *v2.ControlledDispatch) (capability.Result, error) {
	if d.GetRequest().GetCapabilityId() != t.spec.Name || d.GetCommand().GetBusinessLine() != t.server.BusinessLine {
		metrics.RecordControlledRejection("mcp", "binding_mismatch")
		return capability.Result{}, ErrControlledDispatchRejected
	}
	return t.connector.InvokeControlled(ctx, d)
}

// 固定验签时解析出的工具和连接，复核后不再刷新目录或切换会话。
type controlledTarget struct {
	server Server
	tool   *mcp.Tool
	conn   *conn
}

func (c *Connector) resolveControlled(ctx context.Context, d *v2.ControlledDispatch) (controlledTarget, error) {
	name, _, ok := capname.ParseMCPServer(d.Request.CapabilityId)
	if !ok || d.Command.ReceiverId != capname.MCPReceiverID(name) {
		return controlledTarget{}, ErrControlledDispatchRejected
	}
	var server *Server
	for i := range c.Servers {
		s := &c.Servers[i]
		if s.BusinessLine != d.Command.BusinessLine || s.Name != name {
			continue
		}
		if server != nil {
			return controlledTarget{}, ErrControlledDispatchRejected
		}
		server = s
	}
	if server == nil {
		return controlledTarget{}, ErrControlledDispatchRejected
	}
	st, err := c.state(ctx, *server, false, true)
	if err != nil {
		return controlledTarget{}, err
	}
	var found *mcp.Tool
	for _, tool := range c.snapshotTools(st) {
		if ToolName(name, tool.Name) != d.Request.CapabilityId || (len(server.Tools.Allow) > 0 && !matchAny(server.Tools.Allow, tool.Name)) {
			continue
		}
		if found != nil {
			c.release(st)
			return controlledTarget{}, ErrControlledDispatchRejected
		}
		found = tool
	}
	if found == nil {
		c.release(st)
		return controlledTarget{}, ErrControlledDispatchRejected
	}
	return controlledTarget{server: *server, tool: found, conn: st}, nil
}

// InvokeControlled 对进程内和独立适配器共用同一套目录、审批、验签与在线消费检查。
func (c *Connector) InvokeControlled(ctx context.Context, d *v2.ControlledDispatch) (capability.Result, error) {
	cfg := c.Controlled
	if cfg == nil {
		metrics.RecordControlledRejection("mcp", "config")
		return capability.Result{}, ErrControlledDispatchRequired
	}
	if v2.ValidateControlledDispatch(d) != nil || d.Command.GetJson() == nil {
		metrics.RecordControlledRejection("mcp", "binding_mismatch")
		return capability.Result{}, ErrControlledDispatchRejected
	}
	cmd, req := d.Command, d.Request
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	if !now().Before(req.Deadline.AsTime()) {
		metrics.RecordControlledRejection("mcp", "expired")
		return capability.Result{}, fmt.Errorf("%w: %w", ErrControlledDispatchRejected, adapter.ErrDispatchDeadline)
	}
	callCtx, cancel := context.WithDeadline(ctx, req.Deadline.AsTime())
	defer cancel()
	target, err := c.resolveControlled(callCtx, d)
	if err != nil {
		if errors.Is(err, ErrControlledDispatchRejected) {
			metrics.RecordControlledRejection("mcp", "binding_mismatch")
		}
		return capability.Result{}, err
	}
	defer c.release(target.conn)
	s, t := target.server, target.tool
	spec, gated := toolSpec(s, t)
	if cmd.Recipient != s.Name && cmd.Recipient != spec.Name {
		metrics.RecordControlledRejection("mcp", "binding_mismatch")
		return capability.Result{}, ErrControlledDispatchRejected
	}
	labels, err := policy.NormalizeLabels(cmd.DataLabels)
	if err != nil {
		metrics.RecordControlledRejection("mcp", "binding_mismatch")
		return capability.Result{}, ErrControlledDispatchRejected
	}
	untrusted, sensitive := slices.Contains(labels, policy.UntrustedExternal), policy.HasSensitiveLabel(labels)
	requireApproval := spec.Risk != v2.Risk_RISK_LOW || (!spec.ReadOnly && gated && (untrusted || sensitive)) || (untrusted && sensitive)
	guard := adapter.ProofGuard{
		Verifier: cfg.Verifier, ExecutionVerifier: cfg.ExecutionVerifier, Checker: cfg.Checker,
		Deduper: cfg.Deduper, Now: now, MaxCheckWindow: cfg.MaxCheckWindow,
	}
	decision, err := guard.AuthorizeControlled(callCtx, d, adapter.ControlledExpectation{
		Domain: s.BusinessLine, Audience: effect.CapabilityAdapterID, AdapterID: effect.CapabilityAdapterID,
		ReceiverID: capname.MCPReceiverID(s.Name), ExpectedOperation: spec.Name, AllowedBusinessLines: []string{s.BusinessLine},
		RequireApproval: requireApproval, Spec: EffectSpec(capability.Tool{Spec: spec}),
	})
	if err != nil {
		reason := "denied"
		switch {
		case errors.Is(err, adapter.ErrApprovalExpired), errors.Is(err, adapter.ErrExecutionExpired), errors.Is(err, adapter.ErrDispatchDeadline):
			reason = "expired"
		case errors.Is(err, adapter.ErrInvalidBinding):
			reason = "binding_mismatch"
		case errors.Is(err, adapter.ErrInvalidToken):
			reason = "invalid_proof"
		case errors.Is(err, adapter.ErrReplayConflict):
			reason = "replay"
		}
		metrics.RecordControlledRejection("mcp", reason)
		return capability.Result{}, fmt.Errorf("%w: %w", ErrControlledDispatchRejected, err)
	}
	if decision.Replay {
		metrics.RecordControlledRejection("mcp", "replay")
		return capability.Result{}, adapter.ErrReplayConflict
	}
	inv := capability.Invocation{
		BusinessLine: cmd.BusinessLine, EndUser: cmd.EndUser, SessionID: cmd.SessionId, ExecID: cmd.ExecId, CallID: req.EffectId,
		Arguments: string(cmd.GetJson().GetParamsJson()), State: &session.State{Seq: cmd.SessionSeq},
	}
	// 复核窗口只限制启动时刻。解析引用也会耗时，实际发送前再检查一次。
	return c.call(callCtx, target.conn, s, t.Name, inv, func() bool {
		valid := now().Before(decision.ValidUntil)
		if !valid {
			metrics.RecordControlledRejection("mcp", "expired")
		}
		return valid
	})
}
