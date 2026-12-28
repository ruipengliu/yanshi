package httpapi

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 错误码是 HTTP API 的公开契约，已发布的值不能改名或复用。
const (
	codeInvalidArgument       = "invalid_argument"
	codeUnauthenticated       = "unauthenticated"
	codeForbidden             = "forbidden"
	codeNotFound              = "not_found"
	codeConflict              = "conflict"
	codeGone                  = "gone"
	codeSourceErased          = "source_erased"
	codeBudgetExceeded        = "budget_exceeded"
	codeTooLarge              = "too_large"
	codeModerationRejected    = "moderation_rejected"
	codeQuotaExceeded         = "quota_exceeded"
	codeRateLimited           = "rate_limited"
	codeInternal              = "internal"
	codeUnavailable           = "unavailable"
	codeNotImplemented        = "not_implemented"
	codeProviderError         = "provider_error"
	codeShardUnavailable      = "shard_unavailable"
	codeModerationUnavailable = "moderation_unavailable"
	codeOutboxUnavailable     = "outbox_unavailable"
	codeOverloaded            = "overloaded"
	codeInteractionIndex      = "interaction_index_not_ready"
	codeInputIndexNotReady    = "input_index_not_ready"
	codeTimeout               = "timeout"
)

// 出站流的客户端据此选择恢复路径，错误文字可独立演进。
const (
	reasonOutboxFilterChanged    = "outbox_filter_changed"
	reasonOutboxEpochChanged     = "outbox_epoch_changed"
	reasonOutboxCursorExpired    = "outbox_cursor_expired"
	reasonOutboxSessionMissing   = "outbox_session_not_found"
	reasonOutboxUnknownPartition = "outbox_unknown_partition"
)

type errorResponse struct {
	Error  string        `json:"error"`
	Code   string        `json:"code"`
	Reason string        `json:"reason,omitempty"`
	Quota  *usage.Period `json:"quota,omitempty"`
}

// errForbidden 用于调用方自报的身份与令牌不符；访问别人的资源则返回 404，不泄露其存在。
var errForbidden = errors.New("forbidden")

// 错误链保留给内核做恢复判断。对外只使用匹配到的公开哨兵，不能回显包装文字或并列的存储故障。
// 多个错误同时成立时优先使用排在前面的分类。
type errorRule struct {
	cause  error
	status int
	code   string
	reason string
}

func classifyError(err error, rules []errorRule) (int, errorResponse) {
	for _, rule := range rules {
		if errors.Is(err, rule.cause) {
			return rule.status, errorResponse{Error: rule.cause.Error(), Code: rule.code, Reason: rule.reason}
		}
	}
	return http.StatusInternalServerError, errorResponse{Error: "request failed", Code: codeInternal}
}

var requestErrors = []errorRule{
	{shard.ErrUnavailable, http.StatusServiceUnavailable, codeShardUnavailable, ""},
	{session.ErrGone, http.StatusNotFound, codeNotFound, ""},
	{service.ErrPrepareUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{service.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{shard.ErrInvalidID, http.StatusNotFound, codeNotFound, ""},
	{errForbidden, http.StatusForbidden, codeForbidden, ""},
	{policy.ErrCheckUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{policy.ErrDenied, http.StatusForbidden, codeForbidden, ""},
	{grant.ErrDenied, http.StatusForbidden, codeForbidden, ""},
	{service.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{artifact.ErrReservedType, http.StatusBadRequest, codeInvalidArgument, ""},
	{grant.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{target.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{service.ErrSourceErased, http.StatusGone, codeSourceErased, ""},
	{usage.ErrBudgetExceeded, http.StatusConflict, codeBudgetExceeded, ""},
	{service.ErrConflict, http.StatusConflict, codeConflict, ""},
	{service.ErrInteractionIndexNotReady, http.StatusServiceUnavailable, codeInteractionIndex, ""},
	{service.ErrInputIndexNotReady, http.StatusServiceUnavailable, codeInputIndexNotReady, ""},
	{artifact.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{grant.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{target.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{artifact.ErrUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{artifact.ErrTooLarge, http.StatusRequestEntityTooLarge, codeTooLarge, ""},
	{moderation.ErrRejected, http.StatusUnprocessableEntity, codeModerationRejected, ""},
	{speech.ErrNotConfigured, http.StatusNotImplemented, codeNotImplemented, ""},
	{speech.ErrProvider, http.StatusBadGateway, codeProviderError, ""},
	{speech.ErrUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{moderation.ErrUnavailable, http.StatusServiceUnavailable, codeModerationUnavailable, ""},
	{model.ErrBusy, http.StatusTooManyRequests, codeRateLimited, ""},
	{speech.ErrTimeout, http.StatusGatewayTimeout, codeTimeout, ""},
	{context.DeadlineExceeded, http.StatusGatewayTimeout, codeTimeout, ""},
	{service.ErrOverloaded, http.StatusServiceUnavailable, codeOverloaded, ""},
	{usage.ErrExceeded, http.StatusTooManyRequests, codeQuotaExceeded, ""},
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	_, sharded := s.Outbox.(outbox.Shards)
	status, body := classifyError(err, requestErrors)
	switch body.Code {
	case codeNotFound:
		// 无法解析、无权读取、已删除和从未存在对普通请求不可区分。
		body.Error = service.ErrNotFound.Error()
	case codeUnavailable:
		if errors.Is(err, service.ErrPrepareUnavailable) {
			w.Header().Set("Retry-After", "1")
		}
	case codeInteractionIndex:
		w.Header().Set("Retry-After", "1")
	case codeConflict:
		var reason *service.ReasonError
		if errors.As(err, &reason) {
			body.Reason = reason.Reason
		}
	case codeOverloaded:
		var ov *service.OverloadedError
		if errors.As(err, &ov) {
			w.Header().Set("Retry-After", strconv.Itoa(max(int(math.Ceil(time.Until(ov.RetryAt).Seconds())), 1)))
		}
	case codeQuotaExceeded:
		var ex *usage.ExceededError
		if errors.As(err, &ex) && ex.Period != nil {
			secs := int(math.Ceil(time.Until(ex.Period.ResetAt).Seconds()))
			w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
			body.Quota = ex.Period
		}
	}
	// 已分类的语音超时来自调用时限或取消，不能归入分片不可用。
	// 分片模式下仅把可归因的分片/存储不可用映射为 503，避免把确定性 500 故障伪装成可重试错误并吞掉错误日志。
	if body.Code == codeShardUnavailable || (sharded && pg.IsUnavailable(err) && !errors.Is(err, speech.ErrTimeout)) {
		if s.Logger != nil && status == http.StatusInternalServerError {
			s.Logger.Warn("shard request unavailable", "err_code", tracing.ErrorCode(err))
		}
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "shard_unavailable", Code: codeShardUnavailable})
		return
	}
	if status == http.StatusInternalServerError && s.Logger != nil {
		s.Logger.Error("request failed", "err_code", tracing.ErrorCode(err))
	}
	writeJSON(w, status, body)
}
