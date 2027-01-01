package httpapi

import (
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/errclass"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 错误码是 HTTP API 的公开契约，已发布的值不能改名或复用。
const (
	codeInvalidArgument    = errclass.HTTPInvalidArgument
	codeUnauthenticated    = errclass.HTTPUnauthenticated
	codeForbidden          = errclass.HTTPForbidden
	codeNotFound           = errclass.HTTPNotFound
	codeConflict           = errclass.HTTPConflict
	codeGone               = errclass.HTTPGone
	codeSourceErased       = errclass.HTTPSourceErased
	codeTooLarge           = errclass.HTTPTooLarge
	codeRateLimited        = errclass.HTTPRateLimited
	codeInternal           = errclass.HTTPInternal
	codeUnavailable        = errclass.HTTPUnavailable
	codeNotImplemented     = errclass.HTTPNotImplemented
	codeOutboxUnavailable  = errclass.HTTPOutboxUnavailable
	codeOverloaded         = errclass.HTTPOverloaded
	codeInteractionIndex   = errclass.HTTPInteractionIndex
	codeInputIndexNotReady = errclass.HTTPInputIndexNotReady
	codeTimeout            = errclass.HTTPTimeout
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

// errForbidden 用于调用方自报的身份与令牌不符；访问别人的资源则返回 404，不泄露其存在。
var (
	errForbidden        = errclass.ErrForbidden
	errCheckUnavailable = errclass.ErrCheckUnavailable
)

func (s *Server) fail(w http.ResponseWriter, err error) {
	res := errclass.ClassifyWith(err, s.IsUnavailable)
	if res.StorageUnavailable {
		if s.Logger != nil {
			s.Logger.Warn("storage request unavailable", "err_code", tracing.ErrorCode(err))
		}
		w.Header().Set("Retry-After", "1")
		writeJSON(w, res.HTTPStatus, newErrorResponse(res.Message, res.HTTPCode, res.Reason))
		return
	}
	if res.Internal && s.Logger != nil {
		s.Logger.Error("request failed", "err_code", tracing.ErrorCode(err))
	}
	if res.RetryAfter1s {
		w.Header().Set("Retry-After", "1")
	}
	if res.HasRetryAt {
		w.Header().Set("Retry-After", strconv.Itoa(max(int(math.Ceil(time.Until(res.RetryAt).Seconds())), 1)))
	}
	writeJSON(w, res.HTTPStatus, newErrorResponse(res.Message, res.HTTPCode, res.Reason))
}
