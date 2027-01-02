// Package errclass 提供 HTTP 网关受控错误分类表，
// 保证对外错误文案始终使用固定哨兵文本，绝不透传任意包装后的 err.Error()。
package errclass

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// 公共网关错误哨兵。
var (
	ErrForbidden        = errors.New("forbidden")
	ErrCheckUnavailable = errors.New("execution check unavailable")
)

// HTTP 公开错误码（保持既有契约不变）。
const (
	HTTPInvalidArgument    = "invalid_argument"
	HTTPUnauthenticated    = "unauthenticated"
	HTTPForbidden          = "forbidden"
	HTTPNotFound           = "not_found"
	HTTPConflict           = "conflict"
	HTTPGone               = "gone"
	HTTPSourceErased       = "source_erased"
	HTTPTooLarge           = "too_large"
	HTTPRateLimited        = "rate_limited"
	HTTPInternal           = "internal"
	HTTPUnavailable        = "unavailable"
	HTTPNotImplemented     = "not_implemented"
	HTTPOutboxUnavailable  = "outbox_unavailable"
	HTTPOverloaded         = "overloaded"
	HTTPInteractionIndex   = "interaction_index_not_ready"
	HTTPInputIndexNotReady = "input_index_not_ready"
	HTTPTimeout            = "timeout"
)

// Result 描述一次受控错误分类的 HTTP 映射结果。
type Result struct {
	HTTPStatus         int
	HTTPCode           string
	Message            string
	Reason             string
	RetryAfter1s       bool
	RetryAt            time.Time
	HasRetryAt         bool
	StorageUnavailable bool
	Internal           bool
}

type rule struct {
	cause        error
	httpStatus   int
	httpCode     string
	message      string
	retryAfter1s bool
}

var rules = []rule{
	{ErrCheckUnavailable, http.StatusServiceUnavailable, HTTPUnavailable, ErrCheckUnavailable.Error(), true},
	{session.ErrGone, http.StatusNotFound, HTTPNotFound, service.ErrNotFound.Error(), false},
	{service.ErrPrepareUnavailable, http.StatusServiceUnavailable, HTTPUnavailable, service.ErrPrepareUnavailable.Error(), true},
	{service.ErrNotFound, http.StatusNotFound, HTTPNotFound, service.ErrNotFound.Error(), false},
	{ErrForbidden, http.StatusForbidden, HTTPForbidden, ErrForbidden.Error(), false},
	{policy.ErrCheckUnavailable, http.StatusServiceUnavailable, HTTPUnavailable, policy.ErrCheckUnavailable.Error(), false},
	{policy.ErrDenied, http.StatusForbidden, HTTPForbidden, policy.ErrDenied.Error(), false},
	{service.ErrInvalid, http.StatusBadRequest, HTTPInvalidArgument, service.ErrInvalid.Error(), false},
	{artifact.ErrReservedType, http.StatusBadRequest, HTTPInvalidArgument, artifact.ErrReservedType.Error(), false},
	{target.ErrInvalid, http.StatusBadRequest, HTTPInvalidArgument, target.ErrInvalid.Error(), false},
	{service.ErrSourceErased, http.StatusGone, HTTPSourceErased, service.ErrSourceErased.Error(), false},
	{service.ErrConflict, http.StatusConflict, HTTPConflict, service.ErrConflict.Error(), false},
	{service.ErrInteractionIndexNotReady, http.StatusServiceUnavailable, HTTPInteractionIndex, service.ErrInteractionIndexNotReady.Error(), true},
	{service.ErrInputIndexNotReady, http.StatusServiceUnavailable, HTTPInputIndexNotReady, service.ErrInputIndexNotReady.Error(), false},
	{artifact.ErrNotFound, http.StatusNotFound, HTTPNotFound, service.ErrNotFound.Error(), false},
	{target.ErrNotFound, http.StatusNotFound, HTTPNotFound, service.ErrNotFound.Error(), false},
	{artifact.ErrUnavailable, http.StatusServiceUnavailable, HTTPUnavailable, artifact.ErrUnavailable.Error(), false},
	{artifact.ErrTooLarge, http.StatusRequestEntityTooLarge, HTTPTooLarge, artifact.ErrTooLarge.Error(), false},
	{context.DeadlineExceeded, http.StatusGatewayTimeout, HTTPTimeout, context.DeadlineExceeded.Error(), false},
	{service.ErrOverloaded, http.StatusServiceUnavailable, HTTPOverloaded, service.ErrOverloaded.Error(), false},
}

// Classify 将内部错误映射为无敏感文本外泄的受控 HTTP 错误分类。
func Classify(err error) Result {
	return ClassifyWith(err, nil)
}

// ClassifyWith 在 Classify 基础上支持第三方存储驱动提供的瞬时不可用判定函数。
func ClassifyWith(err error, isUnavailable func(error) bool) Result {
	for _, r := range rules {
		if !errors.Is(err, r.cause) {
			continue
		}
		res := Result{
			HTTPStatus:   r.httpStatus,
			HTTPCode:     r.httpCode,
			Message:      r.message,
			RetryAfter1s: r.retryAfter1s,
		}
		if r.httpCode == HTTPConflict {
			var reason *service.ReasonError
			if errors.As(err, &reason) {
				res.Reason = reason.Reason
			}
		}
		if r.httpCode == HTTPOverloaded {
			var ov *service.OverloadedError
			if errors.As(err, &ov) {
				res.RetryAt = ov.RetryAt
				res.HasRetryAt = true
			}
		}
		return res
	}
	if errors.Is(err, storage.ErrUnavailable) || pg.IsUnavailable(err) || (isUnavailable != nil && isUnavailable(err)) {
		return Result{
			HTTPStatus:         http.StatusServiceUnavailable,
			HTTPCode:           HTTPUnavailable,
			Message:            "storage unavailable",
			RetryAfter1s:       true,
			StorageUnavailable: true,
		}
	}
	return Result{
		HTTPStatus: http.StatusInternalServerError,
		HTTPCode:   HTTPInternal,
		Message:    "request failed",
		Internal:   true,
	}
}
