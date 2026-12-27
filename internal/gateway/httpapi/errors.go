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

func (s *Server) fail(w http.ResponseWriter, err error) {
	_, sharded := s.Outbox.(outbox.Shards)
	status := http.StatusInternalServerError
	body := errorResponse{Code: codeInternal}
	switch {
	case errors.Is(err, shard.ErrUnavailable):
		status, body.Code = http.StatusServiceUnavailable, codeShardUnavailable
	case errors.Is(err, session.ErrGone):
		writeJSON(w, http.StatusNotFound, errorResponse{Error: service.ErrNotFound.Error(), Code: codeNotFound})
		return
	case errors.Is(err, service.ErrPrepareUnavailable):
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: service.ErrPrepareUnavailable.Error(), Code: codeUnavailable})
		return
	case errors.Is(err, service.ErrNotFound), errors.Is(err, shard.ErrInvalidID):
		// 无法解析的 ID 不可能指向任何对象，按不存在处理。
		status, body.Code = http.StatusNotFound, codeNotFound
	case errors.Is(err, errForbidden), errors.Is(err, policy.ErrDenied), errors.Is(err, grant.ErrDenied):
		status, body.Code = http.StatusForbidden, codeForbidden
	case errors.Is(err, service.ErrInvalid), errors.Is(err, artifact.ErrReservedType), errors.Is(err, grant.ErrInvalid), errors.Is(err, target.ErrInvalid):
		status, body.Code = http.StatusBadRequest, codeInvalidArgument
	case errors.Is(err, service.ErrSourceErased):
		status, body.Code = http.StatusGone, codeSourceErased
	case errors.Is(err, usage.ErrBudgetExceeded):
		status, body.Code = http.StatusConflict, codeBudgetExceeded
	case errors.Is(err, service.ErrConflict):
		status, body.Code = http.StatusConflict, codeConflict
	case errors.Is(err, service.ErrInteractionIndexNotReady):
		status, body.Code = http.StatusServiceUnavailable, codeInteractionIndex
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, service.ErrInputIndexNotReady):
		status, body.Code = http.StatusServiceUnavailable, codeInputIndexNotReady
	case errors.Is(err, artifact.ErrNotFound), errors.Is(err, grant.ErrNotFound), errors.Is(err, target.ErrNotFound):
		status, body.Code = http.StatusNotFound, codeNotFound
	case errors.Is(err, artifact.ErrTooLarge):
		status, body.Code = http.StatusRequestEntityTooLarge, codeTooLarge
	case errors.Is(err, moderation.ErrRejected):
		status, body.Code = http.StatusUnprocessableEntity, codeModerationRejected
	case errors.Is(err, speech.ErrNotConfigured):
		status, body.Code = http.StatusNotImplemented, codeNotImplemented
	case errors.Is(err, speech.ErrProvider):
		status, body.Code = http.StatusBadGateway, codeProviderError
	case errors.Is(err, speech.ErrUnavailable):
		status, body.Code = http.StatusServiceUnavailable, codeUnavailable
	case errors.Is(err, moderation.ErrUnavailable):
		status, body.Code = http.StatusServiceUnavailable, codeModerationUnavailable
	case errors.Is(err, model.ErrBusy):
		status, body.Code = http.StatusTooManyRequests, codeRateLimited
	case errors.Is(err, speech.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		status, body.Code = http.StatusGatewayTimeout, codeTimeout
	case errors.Is(err, service.ErrOverloaded):
		status, body.Code = http.StatusServiceUnavailable, codeOverloaded
		var ov *service.OverloadedError
		if errors.As(err, &ov) {
			w.Header().Set("Retry-After", strconv.Itoa(max(int(math.Ceil(time.Until(ov.RetryAt).Seconds())), 1)))
		}
	case errors.Is(err, usage.ErrExceeded):
		status, body.Code = http.StatusTooManyRequests, codeQuotaExceeded
		var ex *usage.ExceededError
		if errors.As(err, &ex) {
			secs := int(math.Ceil(time.Until(ex.Period.ResetAt).Seconds()))
			w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
			body.Quota = ex.Period
		}
	}
	// 已分类的语音超时来自调用时限或取消，不能归入分片不可用。
	if body.Code == codeShardUnavailable || sharded && (status == http.StatusInternalServerError ||
		status == http.StatusGatewayTimeout && !errors.Is(err, speech.ErrTimeout)) {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "shard_unavailable", Code: codeShardUnavailable})
		return
	}
	if status == http.StatusInternalServerError {
		if s.Logger != nil {
			s.Logger.Error("request failed", "err_code", tracing.ErrorCode(err))
		}
		body.Error = "request failed"
	} else {
		body.Error = err.Error()
	}
	var reason *service.ReasonError
	if errors.As(err, &reason) {
		body.Reason = reason.Reason
	}
	writeJSON(w, status, body)
}
