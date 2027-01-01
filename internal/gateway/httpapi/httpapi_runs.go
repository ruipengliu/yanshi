package httpapi

import (
	"fmt"
	"net/http"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	var req v1.SubmitInputRequest
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	var res *service.SubmitResult
	var err error
	if req.GetRedo() {
		if s.ClientAccess != nil && !s.ClientAccess.AllowsRoute(principal(r), auth.RouteSessionsRedo) {
			s.fail(w, fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsRedo))
			return
		}
		if req.GetText() != "" || len(req.GetContent()) > 0 {
			s.fail(w, fmt.Errorf("%w: redo and input content are mutually exclusive", service.ErrInvalid))
			return
		}
		res, err = s.Service.Redo(owned(r), r.PathValue("id"), req.GetInputId(), req.GetExpectedExecId())
	} else {
		if s.ClientAccess != nil && !s.ClientAccess.AllowsRoute(principal(r), auth.RouteSessionsInput) {
			s.fail(w, fmt.Errorf("%w: route group %q forbidden for client token", errForbidden, auth.RouteSessionsInput))
			return
		}
		if req.GetExpectedExecId() != "" {
			s.fail(w, fmt.Errorf("%w: expected_exec_id requires redo", service.ErrInvalid))
			return
		}
		var input []*v1.ContentBlock
		if text := req.GetText(); text != "" {
			input = []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: text}}}}
		}
		input = append(input, req.GetContent()...)
		res, err = s.Service.SubmitWithID(owned(r), r.PathValue("id"), req.GetInputId(), input)
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, &v1.SubmitInputResponse{
		ExecId:    res.ExecID,
		Steered:   res.Steered,
		Duplicate: res.Duplicate,
	})
}

func (s *Server) interrupt(w http.ResponseWriter, r *http.Request) {
	if err := s.Service.Interrupt(owned(r), r.PathValue("id"), r.PathValue("exec_id")); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) cancelEffect(w http.ResponseWriter, r *http.Request) {
	if err := s.Service.CancelEffect(owned(r), r.PathValue("id"), r.PathValue("effect_id")); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) decide(w http.ResponseWriter, r *http.Request) {
	var req v1.DecideApprovalRequest
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	if req.Approve == nil {
		s.fail(w, fmt.Errorf("%w: approve is required", service.ErrInvalid))
		return
	}
	by := req.GetBy()
	// 审批记录的决定者取自令牌，而不是请求中自报的值。
	if p := principal(r); !p.Unrestricted || by == "" || strings.HasPrefix(by, "end_user:") {
		by = actor(p)
	}
	if err := s.Service.Decide(owned(r), r.PathValue("id"), r.PathValue("effect_id"), *req.Approve, by); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
