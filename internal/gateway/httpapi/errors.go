package httpapi

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 错误码是 HTTP API 的公开契约，已发布的值不能改名或复用。
const (
	codeInvalidArgument    = "invalid_argument"
	codeUnauthenticated    = "unauthenticated"
	codeForbidden          = "forbidden"
	codeNotFound           = "not_found"
	codeConflict           = "conflict"
	codeGone               = "gone"
	codeSourceErased       = "source_erased"
	codeTooLarge           = "too_large"
	codeRateLimited        = "rate_limited"
	codeInternal           = "internal"
	codeUnavailable        = "unavailable"
	codeNotImplemented     = "not_implemented"
	codeOutboxUnavailable  = "outbox_unavailable"
	codeOverloaded         = "overloaded"
	codeInteractionIndex   = "interaction_index_not_ready"
	codeInputIndexNotReady = "input_index_not_ready"
	codeTimeout            = "timeout"
)

// 出站流的客户端据此选择恢复路径，错误文字可独立演进。
const (
	reasonOutboxFilterChanged    = "outbox_filter_changed"
	reasonOutboxEpochChanged     = "outbox_epoch_changed"
	reasonOutboxCursorExpired    = "outbox_cursor_expired"
	reasonOutboxSessionMissing   = "outbox_session_not_found"
	reasonOutboxUnknownPartition = "outbox_unknown_partition"
)

var _ proto.Message = (*v1.ErrorResponse)(nil)

func newErrorResponse(msg, code, reason string) *v1.ErrorResponse {
	return &v1.ErrorResponse{Error: msg, Code: code, Reason: reason}
}

// errForbidden 用于调用方自报的身份与令牌不符；访问别人的资源则返回 404，不泄露其存在。
var (
	errForbidden        = errors.New("forbidden")
	errCheckUnavailable = errors.New("execution check unavailable")
)

type errorRule struct {
	cause  error
	status int
	code   string
	reason string
}

func classifyError(err error, rules []errorRule) (int, *v1.ErrorResponse) {
	for _, rule := range rules {
		if errors.Is(err, rule.cause) {
			return rule.status, newErrorResponse(rule.cause.Error(), rule.code, rule.reason)
		}
	}
	return http.StatusInternalServerError, newErrorResponse("request failed", codeInternal, "")
}

var requestErrors = []errorRule{
	{errCheckUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{session.ErrGone, http.StatusNotFound, codeNotFound, ""},
	{service.ErrPrepareUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{service.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{errForbidden, http.StatusForbidden, codeForbidden, ""},
	{policy.ErrCheckUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{policy.ErrDenied, http.StatusForbidden, codeForbidden, ""},
	{service.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{artifact.ErrReservedType, http.StatusBadRequest, codeInvalidArgument, ""},
	{target.ErrInvalid, http.StatusBadRequest, codeInvalidArgument, ""},
	{service.ErrSourceErased, http.StatusGone, codeSourceErased, ""},
	{service.ErrConflict, http.StatusConflict, codeConflict, ""},
	{service.ErrInteractionIndexNotReady, http.StatusServiceUnavailable, codeInteractionIndex, ""},
	{service.ErrInputIndexNotReady, http.StatusServiceUnavailable, codeInputIndexNotReady, ""},
	{artifact.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{target.ErrNotFound, http.StatusNotFound, codeNotFound, ""},
	{artifact.ErrUnavailable, http.StatusServiceUnavailable, codeUnavailable, ""},
	{artifact.ErrTooLarge, http.StatusRequestEntityTooLarge, codeTooLarge, ""},
	{context.DeadlineExceeded, http.StatusGatewayTimeout, codeTimeout, ""},
	{service.ErrOverloaded, http.StatusServiceUnavailable, codeOverloaded, ""},
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	status, body := classifyError(err, requestErrors)
	switch body.GetCode() {
	case codeNotFound:
		// 无法解析、无权读取、已删除和从未存在对普通请求不可区分。
		body.Error = service.ErrNotFound.Error()
	case codeUnavailable:
		if errors.Is(err, service.ErrPrepareUnavailable) || errors.Is(err, errCheckUnavailable) {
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
	}
	if status == http.StatusInternalServerError && pg.IsUnavailable(err) {
		if s.Logger != nil {
			s.Logger.Warn("storage request unavailable", "err_code", tracing.ErrorCode(err))
		}
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, newErrorResponse("storage unavailable", codeUnavailable, ""))
		return
	}
	if status == http.StatusInternalServerError && s.Logger != nil {
		s.Logger.Error("request failed", "err_code", tracing.ErrorCode(err))
	}
	writeJSON(w, status, body)
}
