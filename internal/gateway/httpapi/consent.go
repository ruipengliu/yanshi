package httpapi

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

// putConsent 登记 EndUser 的单独同意：业务线服务端在用户同意后调用，只接受服务令牌，业务线取自令牌
// （开发模式取自查询参数，同 DELETE /v2/end_users/{id}/tier）。
func (s *Server) putConsent(w http.ResponseWriter, r *http.Request) {
	bl, ok := s.consentBusinessLine(w, r)
	if !ok {
		return
	}
	if s.Service == nil || s.Service.Consents == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "consents are not configured", Code: codeNotImplemented})
		return
	}
	status, err := s.Service.PutConsent(r.Context(), bl, r.PathValue("id"), consent.Kind(r.PathValue("kind")))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// deleteConsent 先落权威撤回屏障；在纯 L0 v2 中派生数据清理由外部适配器通过 Outbox 异步处理。
func (s *Server) deleteConsent(w http.ResponseWriter, r *http.Request) {
	bl, ok := s.consentBusinessLine(w, r)
	if !ok {
		return
	}
	if s.Service == nil || s.Service.Consents == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "consents are not configured", Code: codeNotImplemented})
		return
	}
	purge := false
	if v := r.URL.Query().Get("purge"); v != "" {
		var err error
		if purge, err = strconv.ParseBool(v); err != nil {
			s.fail(w, fmt.Errorf("%w: purge must be true or false", service.ErrInvalid))
			return
		}
	}
	if purge {
		s.fail(w, fmt.Errorf("%w: purge is handled asynchronously via outbox in v2", service.ErrInvalid))
		return
	}
	eu, kind := r.PathValue("id"), consent.Kind(r.PathValue("kind"))
	status, err := s.Service.DeleteConsent(r.Context(), bl, eu, kind)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// consentBusinessLine 先鉴权再读请求，用户令牌无论请求内容如何都不能管理同意；查询参数中的业务线须与令牌一致。
func (s *Server) consentBusinessLine(w http.ResponseWriter, r *http.Request) (string, bool) {
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return "", false
	}
	if requested := r.URL.Query().Get("business_line"); requested != "" && requested != bl {
		s.fail(w, fmt.Errorf("%w: business_line does not match token", errForbidden))
		return "", false
	}
	return bl, true
}
