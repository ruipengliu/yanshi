package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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
	exec := st.Executions[r.PathValue("exec_id")]
	if exec == nil {
		s.fail(w, service.ErrNotFound)
		return
	}
	ready, park := exec.ReadyToResume(st, s.Service.Store.Clock.Now())
	var parkUntil *time.Time
	if !park.IsZero() {
		parkUntil = &park
	}
	writeJSON(w, http.StatusOK, struct {
		ExecutionID string                  `json:"exec_id"`
		Status      session.ExecutionStatus `json:"status"`
		StateRev    uint64                  `json:"state_rev,string"`
		Epoch       uint64                  `json:"exec_epoch,string"`
		Ready       bool                    `json:"ready_to_resume"`
		ParkUntil   *time.Time              `json:"park_until,omitempty"`
		FailureCode string                  `json:"failure_code,omitempty"`
	}{exec.ExecID, exec.Status, exec.StateRev, exec.ExecEpoch, ready, parkUntil, exec.FailureCode})
}

func (s *Server) executionDecide(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	var opts service.DecideOptions
	if s.ExecutionOptions != nil {
		var err error
		opts, err = s.ExecutionOptions(r.Context(), st)
		if err != nil {
			s.fail(w, err)
			return
		}
	}
	req, err := s.Service.BuildDecideRequest(r.Context(), st, r.PathValue("exec_id"), opts)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.executionJSON(w, http.StatusOK, req)
}

func (s *Server) executionProposal(w http.ResponseWriter, r *http.Request) {
	// 先核对归属，因为回执重放快路径有意早于执行投影读取。
	if _, ok := s.session(w, r); !ok {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "proposal too large", http.StatusRequestEntityTooLarge)
			return
		}
		s.fail(w, service.ErrInvalid)
		return
	}
	p, err := v2.DecodeProposalJSON(body, s.ExecutionMandatory)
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
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type executionOptions func(context.Context, *session.State) (service.DecideOptions, error)
