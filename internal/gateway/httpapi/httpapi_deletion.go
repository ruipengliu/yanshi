package httpapi

import (
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

// delete 的 reason 仅允许显式指定 erasure，且只有服务令牌可以请求。
func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	reasons, explicit := r.URL.Query()["reason"]
	if explicit {
		if len(reasons) != 1 || reasons[0] != lifecycle.ReasonErasure {
			s.fail(w, fmt.Errorf("%w: unsupported deletion reason", service.ErrInvalid))
			return
		}
		if p := principal(r); !p.Service() && !p.Unrestricted {
			s.fail(w, fmt.Errorf("%w: erasure requires a service token", errForbidden))
			return
		}
	}

	st, ok := s.session(w, r)
	if !ok {
		return
	}
	reason := "end_user"
	if principal(r).Service() {
		reason = "service"
	}
	if explicit {
		reason = lifecycle.ReasonErasure
	}
	if err := s.Service.Delete(r.Context(), st.SessionID, reason, ""); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) deleteEndUser(w http.ResponseWriter, r *http.Request) {
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return
	}
	id, err := s.Service.DeleteEndUser(r.Context(), bl, r.PathValue("id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, &v1.DeleteEndUserResponse{RequestId: id})
}

// sessionDeletion 只读 Tombstone：Session 日志已清除时仍可按业务线查进度。
func (s *Server) sessionDeletion(w http.ResponseWriter, r *http.Request) {
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return
	}
	if s.Service.Deletions == nil {
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("deletion is not configured", codeNotImplemented, ""))
		return
	}
	tomb, err := s.Service.Deletions.Get(r.Context(), r.PathValue("id"))
	if err == nil && tomb.BusinessLine != bl {
		err = lifecycle.ErrNotFound
	}
	if errors.Is(err, lifecycle.ErrNotFound) {
		err = service.ErrNotFound
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	out := &v1.SessionDeletionResponse{
		Reason:      tomb.Reason,
		RequestedAt: timestamppb.New(tomb.RequestedAt),
	}
	if !tomb.CompletedAt.IsZero() {
		out.CompletedAt = timestamppb.New(tomb.CompletedAt)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) deletion(w http.ResponseWriter, r *http.Request) {
	bl, ok := businessLineOf(w, r, s)
	if !ok {
		return
	}
	if s.Service.Deletions == nil {
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("deletion is not configured", codeNotImplemented, ""))
		return
	}
	req, err := s.Service.DeletionRequest(r.Context(), bl, r.PathValue("id"))
	if errors.Is(err, lifecycle.ErrNotFound) {
		err = fmt.Errorf("%w: deletion %s", service.ErrNotFound, r.PathValue("id"))
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, &v1.DeletionRequestResponse{
		RequestId: req.ID,
		CreatedAt: timestamppb.New(req.CreatedAt),
		Sessions:  proto.Uint32(clampUint32(req.Sessions)),
		Completed: proto.Uint32(clampUint32(req.Completed)),
		Done:      proto.Bool(req.Completed == req.Sessions),
	})
}
