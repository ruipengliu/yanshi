package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func (s *Server) executionOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if p := principal(r); !p.Service() && !p.Unrestricted {
			s.fail(w, errForbidden)
			return
		}
		h(w, r)
	}
}

func (s *Server) executionStatus(w http.ResponseWriter, r *http.Request) {
	if s.Service == nil || s.Service.Store == nil || s.Service.Store.Clock == nil {
		s.fail(w, service.ErrExecutionConfiguration)
		return
	}
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	exec := st.Executions.Get(r.PathValue("exec_id"))
	if exec == nil {
		s.fail(w, service.ErrNotFound)
		return
	}
	ready, park := exec.ReadyToResume(st, s.Service.Store.Clock.Now())
	out := &v1.ExecutionStatusResponse{
		ExecId: exec.ExecID, Status: string(exec.Status), StateRev: exec.StateRev,
		ExecEpoch: exec.ExecEpoch, ReadyToResume: ready, FailureCode: exec.FailureCode,
	}
	if !park.IsZero() {
		out.ParkUntil = timestamppb.New(park)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) executionDecide(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	if s.DecideRequest == nil {
		s.fail(w, service.ErrExecutionConfiguration)
		return
	}
	req, err := s.DecideRequest(r.Context(), st, r.PathValue("exec_id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.executionJSON(w, http.StatusOK, req)
}

func (s *Server) executionProposal(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	// 先核对归属，因为回执重放快路径有意早于执行投影读取。
	if _, ok := s.session(w, r); !ok {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.fail(w, artifact.ErrTooLarge)
			return
		}
		s.fail(w, service.ErrInvalid)
		return
	}
	p, err := v1.DecodeProposalJSON(body, s.ExecutionMandatory)
	if err != nil || p.GetExecId() != r.PathValue("exec_id") {
		s.fail(w, service.ErrInvalid)
		return
	}
	result, err := s.Service.SubmitProposal(r.Context(), r.PathValue("id"), p, s.ExecutionMandatory)
	if errors.Is(err, service.ErrConflict) && result != nil {
		s.executionJSON(w, http.StatusConflict, result)
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	s.executionJSON(w, http.StatusOK, result)
}

func (s *Server) executionJSON(w http.ResponseWriter, status int, data proto.Message) {
	body, err := protojson.Marshal(data)
	if err != nil {
		s.fail(w, errors.New("marshal execution response"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type decideRequest func(context.Context, *session.State, string) (*v1.DecideRequest, error)
