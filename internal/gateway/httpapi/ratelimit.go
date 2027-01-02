package httpapi

import (
	"context"
	"net/http"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/spi"
)

const streamPattern = "GET /v1/sessions/{id}/stream"

func (s *Server) rateLimit(pattern string, next http.HandlerFunc) http.HandlerFunc {
	if s.RateLimiter == nil {
		return next
	}
	// GET /v1/sessions/{id}/events 立即返回 JSON 快照，仅持久 SSE 流占用并发流槽位。
	isStream := pattern == streamPattern
	return func(w http.ResponseWriter, r *http.Request) {
		p, _ := auth.FromContext(r.Context())
		tenant := spi.TenantContext{BusinessLine: p.BusinessLine, EndUser: p.EndUser}
		var (
			release func()
			ok      bool
			err     error
		)
		if isStream {
			release, ok, err = s.RateLimiter.AcquireStream(r.Context(), tenant)
		} else {
			ok, err = s.RateLimiter.AllowRequest(r.Context(), tenant)
		}
		if err != nil || !ok {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, newErrorResponse("rate_limited", codeRateLimited, ""))
			return
		}
		if release != nil {
			defer release()
		}
		next(w, r)
	}
}

func (s *Server) allowModelPrincipal(ctx context.Context, businessLine, endUser string) bool {
	if s.RateLimiter == nil {
		return true
	}
	ok, err := s.RateLimiter.AllowRequest(ctx, spi.TenantContext{BusinessLine: businessLine, EndUser: endUser})
	return err == nil && ok
}

func (s *Server) allowModel(ctx context.Context, w http.ResponseWriter, businessLine, endUser string) bool {
	if s.allowModelPrincipal(ctx, businessLine, endUser) {
		return true
	}
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusTooManyRequests, newErrorResponse("rate_limited", codeRateLimited, ""))
	return false
}
