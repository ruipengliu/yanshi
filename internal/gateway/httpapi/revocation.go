package httpapi

import (
	"fmt"
	"net/http"

	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

// revokeSource 为外部业务线写入或单调推进权威来源版本屏障（仅服务令牌）。
// 外部来源须使用带命名空间的 kind（如 example.memory、example.session），禁止使用内置保留 kind；
// 删会话屏障应将 session_id 留空，避免物理删除会话时清除该屏障。
func (s *Server) revokeSource(w http.ResponseWriter, r *http.Request) {
	// 先鉴权再读请求体，用户令牌无论请求内容如何都不能写入权威撤回屏障。
	p := principal(r)
	if !p.Unrestricted && !p.Service() {
		s.fail(w, fmt.Errorf("%w: a service token is required", errForbidden))
		return
	}
	if s.Service == nil || s.Service.Revocations == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "revocations are not configured", Code: codeNotImplemented})
		return
	}
	var req struct {
		BusinessLine  string `json:"business_line"`
		EndUser       string `json:"end_user"`
		Kind          string `json:"kind"`
		ID            string `json:"id"`
		MinValidEpoch uint64 `json:"min_valid_epoch"`
		SessionID     string `json:"session_id"`
		Reason        string `json:"reason"`
	}
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	queryLine := r.URL.Query().Get("business_line")
	if req.BusinessLine != "" && queryLine != "" && req.BusinessLine != queryLine {
		s.fail(w, fmt.Errorf("%w: conflicting business_line", service.ErrInvalid))
		return
	}
	bl := req.BusinessLine
	if bl == "" {
		bl = queryLine
	}
	if !p.Unrestricted {
		if bl != "" && bl != p.BusinessLine {
			s.fail(w, fmt.Errorf("%w: business_line does not match token", errForbidden))
			return
		}
		bl = p.BusinessLine
	}
	rec, err := s.Service.RevokeSource(r.Context(), service.RevokeSourceRequest{
		BusinessLine:  bl,
		EndUser:       req.EndUser,
		Kind:          req.Kind,
		ID:            req.ID,
		MinValidEpoch: req.MinValidEpoch,
		SessionID:     req.SessionID,
		Reason:        req.Reason,
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}
