package modelapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrStepToken 表示步令牌缺失、格式无效、签名不匹配或已过期。
var ErrStepToken = tracing.NewError("invalid_step_token", "invalid or expired step token")

// maxEndpointRequest 是一次请求的上限：上下文视图与每步请求相同（含内联的图片与音频）。
const maxEndpointRequest = 32 << 20

// ModelBasePath 是使用 v2 步令牌的模型 HTTP 入口前缀。
const ModelBasePath = "/v2/model"

// StreamGenerationHeader 携带调用方分配的代次。缺省时通过断开请求取消。
const StreamGenerationHeader = "X-Yanshi-Stream-Generation"

const DefaultEndpointMax = modelgw.DefaultRemoteMax

// ExecutionModelGrant 是通过 v2 令牌验签与执行状态检查后授权的模型范围。
type ExecutionModelGrant struct {
	SessionID, ExecID, BusinessLine, EndUser string
	ExecEpoch, ThroughSeq                    uint64
	Target                                   *v2.TargetRef
	ExpiresAt                                time.Time
	AllowedModels, AllowedSpeech             []string
	// WatchDelta 为流式增量订阅权威与会话事件变更信号，避免逐 token 查库。
	WatchDelta func(context.Context) policy.AuthorityWatch
	recheck    func(context.Context) error
}

// Endpoint 提供纯 v2 步令牌模型网关 HTTP 入口（chat/completions、语音与流取消共用鉴权回调）。
type Endpoint struct {
	Tracer *tracing.Tracer
	// VerifyStepToken 非 nil 时先做无数据库开销的签名与有效期校验，用于在读库前执行限流。
	VerifyStepToken    func(token string) (businessLine, endUser string, err error)
	AuthorizeExecution func(context.Context, string) (ExecutionModelGrant, error)
	Gateway            *modelgw.Gateway
	IDs                ids.Generator
	// AllowRequest 非 nil 时在步令牌鉴权通过后按业务线与用户执行限流。
	AllowRequest func(businessLine, endUser string) bool
	Logger       *slog.Logger
}

// ExecutionGrant 交由 L0/L1 裁决回调校验 Ed25519 步令牌、签名及执行绑定。
func (e *Endpoint) ExecutionGrant(ctx context.Context, token string) (ExecutionModelGrant, error) {
	if e == nil || e.AuthorizeExecution == nil || strings.TrimSpace(token) == "" {
		return ExecutionModelGrant{}, ErrStepToken
	}
	grant, err := e.AuthorizeExecution(ctx, token)
	if err != nil {
		return ExecutionModelGrant{}, err
	}
	// 读正文、排队与审核都可能跨越一次撤权。复核只确认原授权，不允许换身份或改用新授权。
	original := grant
	original.Target = proto.CloneOf(grant.Target)
	original.AllowedModels = slices.Clone(grant.AllowedModels)
	original.AllowedSpeech = slices.Clone(grant.AllowedSpeech)
	grant.recheck = func(check context.Context) error {
		current, err := e.AuthorizeExecution(check, token)
		if err != nil || !original.sameGrant(current) {
			return ErrStepToken
		}
		return nil
	}
	return grant, nil
}

func (g ExecutionModelGrant) sameGrant(other ExecutionModelGrant) bool {
	return g.SessionID == other.SessionID && g.ExecID == other.ExecID && g.ExecEpoch == other.ExecEpoch &&
		g.ThroughSeq != 0 && g.ThroughSeq == other.ThroughSeq &&
		g.BusinessLine == other.BusinessLine && g.EndUser == other.EndUser && g.ExpiresAt.Equal(other.ExpiresAt) &&
		proto.Equal(g.Target, other.Target) && slices.Equal(g.AllowedModels, other.AllowedModels) &&
		slices.Equal(g.AllowedSpeech, other.AllowedSpeech)
}

func (g ExecutionModelGrant) Admission() modelgw.Admission {
	targetLabel := g.Target.GetTargetId()
	if v := g.Target.GetVersion(); v != "" {
		targetLabel += "@" + v
	}
	return modelgw.Admission{
		Scope:         usage.Scope{SessionID: g.SessionID, BusinessLine: g.BusinessLine, EndUser: g.EndUser},
		TargetID:      targetLabel,
		AllowedModels: g.AllowedModels,
		Reauthorize:   g.recheck,
		WatchDelta:    g.WatchDelta,
		ExpiresAt:     g.ExpiresAt,
		StepKey:       fmt.Sprintf("%s/execution/%d", g.ExecID, g.ExecEpoch),
		Stream:        modelgw.Stream{Key: g.ExecID, SessionID: g.SessionID, ExecID: g.ExecID, Epoch: g.ExecEpoch},
	}
}

func (e *Endpoint) ServeExecutionChat(w http.ResponseWriter, r *http.Request) {
	e.ServeExecutionChatLimited(w, r, e.AllowRequest)
}

// ServeExecutionChatLimited 在入口鉴权后只扣一次限流配额，外发时仍须复核步令牌。
func (e *Endpoint) ServeExecutionChatLimited(w http.ResponseWriter, r *http.Request, allow func(businessLine, endUser string) bool) {
	ctx := r.Context()
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || e.Gateway == nil || e.AuthorizeExecution == nil {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "a step token is required")
		return
	}
	rateChecked := false
	if allow != nil && e.VerifyStepToken != nil {
		bl, eu, err := e.VerifyStepToken(token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "invalid_api_key", "invalid or expired step token")
			return
		}
		if !allow(bl, eu) {
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
			return
		}
		rateChecked = true
	}
	grant, err := e.ExecutionGrant(ctx, token)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "invalid_api_key", "invalid or expired step token")
		return
	}
	if !rateChecked && allow != nil && !allow(grant.BusinessLine, grant.EndUser) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded")
		return
	}
	admission := grant.Admission()
	generation, err := StreamGeneration(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid stream generation")
		return
	}
	admission.Stream.Generation = generation
	span, ctx := e.Tracer.StartWithRemote(ctx, tracing.LoopModel, tracing.Session(grant.SessionID), tracing.Exec(grant.ExecID), tracing.ExecEpoch(grant.ExecEpoch))
	outcome := tracing.Error
	defer func() { span.End(outcome) }()
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	_ = http.NewResponseController(w).SetReadDeadline(grant.ExpiresAt)
	admission, err = e.Gateway.Preflight(ctx, admission)
	if err != nil {
		if errors.Is(err, modelgw.ErrDeleted) {
			writeError(w, http.StatusNotFound, "session_deleted", "the session has been deleted")
		} else {
			e.log(ctx, "model endpoint: deletion check failed", grant, err)
			writeError(w, http.StatusServiceUnavailable, "unavailable", "deletion check failed")
		}
		return
	}
	var req chatRequest
	body, err := io.ReadAll(io.LimitReader(r.Body, maxEndpointRequest+1))
	if err != nil || len(body) > maxEndpointRequest || json.Unmarshal(body, &req) != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "unreadable or too large request body")
		return
	}
	if err := admission.CheckModel(req.Model); err != nil {
		writeError(w, http.StatusBadRequest, "model_not_allowed", "the model is outside the execution grant")
		return
	}
	in, err := req.decode()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	genCtx, abortGen := context.WithCancel(ctx)
	defer abortGen()
	rc := http.NewResponseController(w)
	out := &responder{w: w, rc: rc, abort: abortGen, model: req.Model, stream: req.Stream,
		usage: req.StreamOptions != nil && req.StreamOptions.IncludeUsage}
	defer func() { _ = out.rc.SetWriteDeadline(time.Time{}) }()
	identify := sync.OnceFunc(func() {
		out.id, out.created = "chatcmpl-"+e.IDs(), e.Gateway.Now().Unix()
	})
	var onDelta func(model.Delta)
	if req.Stream {
		onDelta = func(d model.Delta) {
			identify()
			out.delta(d)
		}
	}
	resp, callErr := e.Gateway.Generate(genCtx, admission, in, onDelta)
	switch {
	case errors.Is(callErr, ErrStepToken):
		out.fail(http.StatusUnauthorized, "invalid_api_key")
	case errors.Is(callErr, modelgw.ErrQuotaCheck):
		writeError(w, http.StatusServiceUnavailable, "unavailable", "quota check failed")
	case errors.Is(callErr, usage.ErrExceeded):
		writeError(w, http.StatusTooManyRequests, "quota_exceeded", "the quota is exhausted; do not retry within this step")
	case errors.Is(callErr, modelgw.ErrSlots):
		outcome = model.TraceOutcome(callErr)
		status, code := modelStatus(ctx, callErr)
		writeError(w, status, code, "the model endpoint is busy")
	case errors.Is(callErr, modelgw.ErrDeleted):
		out.fail(http.StatusNotFound, "session_deleted")
	case errors.Is(callErr, modelgw.ErrDeletionCheck):
		e.log(ctx, "model endpoint: deletion check failed", grant, callErr)
		out.fail(http.StatusServiceUnavailable, "unavailable")
	case errors.Is(callErr, context.Canceled):
		outcome = tracing.Canceled
		out.fail(http.StatusGatewayTimeout, "timeout")
	case callErr != nil || resp == nil:
		if callErr != nil {
			outcome = model.TraceOutcome(callErr)
		}
		e.log(ctx, "model endpoint: model call failed", grant, callErr)
		status, code := modelStatus(ctx, callErr)
		out.fail(status, code)
	default:
		identify()
		out.finish(resp)
		outcome = tracing.OK
	}
}

func StreamGeneration(r *http.Request) (uint64, error) {
	if value := r.Header.Get(StreamGenerationHeader); value != "" {
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil || n == 0 {
			return 0, ErrStepToken
		}
		return n, nil
	}
	return 0, nil
}

func (e *Endpoint) CancelStream(ctx context.Context, g ExecutionModelGrant, key string, gen uint64) error {
	stream := g.Admission().Stream
	stream.Generation = gen
	if gen == 0 || key != stream.Key {
		return modelstream.ErrMissing
	}
	return e.Gateway.CancelScoped(ctx, stream)
}

func (e *Endpoint) log(ctx context.Context, msg string, g ExecutionModelGrant, err error) {
	if e.Logger != nil {
		e.Logger.WarnContext(ctx, msg, "session", g.SessionID, "exec", g.ExecID, "err_code", tracing.ErrorCode(err))
	}
}

// modelStatus 把调用错误映射为外部服务看得懂的状态与错误码，不带提供商的错误原文（可能回显内容）。
func modelStatus(ctx context.Context, err error) (int, string) {
	switch {
	case errors.Is(err, model.ErrContextOverflow):
		return http.StatusBadRequest, "context_length_exceeded"
	case errors.Is(err, modelgw.ErrStreamControl):
		return http.StatusServiceUnavailable, "unavailable"
	case errors.Is(err, model.ErrBusy):
		return http.StatusServiceUnavailable, "busy"
	case ctx.Err() != nil, errors.Is(err, model.ErrTimeout), errors.Is(err, context.DeadlineExceeded), errors.Is(err, modelgw.ErrExpired):
		return http.StatusGatewayTimeout, "timeout"
	}
	var pe *model.ProviderError
	if errors.As(err, &pe) && pe.Status == http.StatusTooManyRequests {
		return http.StatusTooManyRequests, "rate_limit_exceeded"
	}
	return http.StatusBadGateway, "provider_error"
}
