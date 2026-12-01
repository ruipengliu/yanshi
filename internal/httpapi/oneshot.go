package httpapi

import (
	"context"
	"errors"
	"net/http"

	"yanshi/internal/metrics"
	"yanshi/internal/model/operation"
	"yanshi/internal/oneshotapi"
)

func (s *Server) oneshot(w http.ResponseWriter, r *http.Request) {
	var req struct {
		BusinessLine string `json:"business_line"`
		EndUser      string `json:"end_user"`
		Input        string `json:"input"`
	}
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	bl, eu, err := claim(principal(r), req.BusinessLine, req.EndUser)
	if err != nil {
		s.fail(w, err)
		return
	}
	if s.Oneshots == nil {
		s.fail(w, oneshotapi.ErrNotFound)
		return
	}
	// 受信入口以请求原始上下文固定这些值，L1 只收到本次请求的准入权限。
	confirmed := oneshotapi.Request{BusinessLine: bl, EndUser: eu, Name: r.PathValue("name"), Input: req.Input}
	metrics.RecordLegacyPath(metrics.LegacyOneshotRoute)
	result, err := s.Oneshots.Call(r.Context(), confirmed)
	if errors.Is(err, operation.ErrIdentityExpired) {
		w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
		writeJSON(w, http.StatusUnauthorized, errorResponse{Error: "invalid token", Code: codeUnauthenticated})
		return
	}
	if err == context.DeadlineExceeded {
		writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: context.DeadlineExceeded.Error(), Code: codeTimeout})
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
