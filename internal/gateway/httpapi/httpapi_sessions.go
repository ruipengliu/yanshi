package httpapi

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// session 读取 Session 并要求它属于调用方；否则按不存在处理。
func (s *Server) session(w http.ResponseWriter, r *http.Request) (*session.State, bool) {
	id := r.PathValue("id")
	st, err := s.Service.Load(r.Context(), id)
	if err == nil && !principal(r).Allows(st.Created.GetBusinessLine(), st.Created.GetEndUser()) {
		err = fmt.Errorf("%w: session %s", service.ErrNotFound, id)
	}
	if err != nil {
		s.fail(w, err)
		return nil, false
	}
	return st, true
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var req struct {
		BusinessLine   string          `json:"business_line"`
		EndUser        string          `json:"end_user"`
		TargetID       string          `json:"target_id"`
		TargetVersion  string          `json:"target_version"`
		DeleteAt       json.RawMessage `json:"delete_at"`
		IdempotencyKey json.RawMessage `json:"idempotency_key"`
		HiddenFromList bool            `json:"hidden_from_list"`
	}
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	if req.HiddenFromList {
		if p := principal(r); !p.Service() && !p.Unrestricted {
			s.fail(w, fmt.Errorf("%w: hidden_from_list requires a service token", errForbidden))
			return
		}
	}
	var deleteAt time.Time
	if len(req.DeleteAt) > 0 {
		if p := principal(r); !p.Service() && !p.Unrestricted {
			s.fail(w, fmt.Errorf("%w: delete_at requires a service token", errForbidden))
			return
		}
		if err := json.Unmarshal(req.DeleteAt, &deleteAt); err != nil || deleteAt.IsZero() {
			s.fail(w, fmt.Errorf("%w: delete_at must be an RFC3339 timestamp", service.ErrInvalid))
			return
		}
	}
	bl, eu, err := claim(principal(r), req.BusinessLine, req.EndUser)
	if err != nil {
		s.fail(w, err)
		return
	}
	var key string
	if len(req.IdempotencyKey) > 0 {
		if err := json.Unmarshal(req.IdempotencyKey, &key); err != nil || key == "" {
			s.fail(w, fmt.Errorf("%w: invalid idempotency_key", service.ErrInvalid))
			return
		}
	}
	id, replay, err := s.Service.CreateWithReplay(r.Context(), service.CreateRequest{
		BusinessLine:   bl,
		EndUser:        eu,
		TargetID:       req.TargetID,
		TargetVersion:  req.TargetVersion,
		DeleteAt:       deleteAt,
		HiddenFromList: req.HiddenFromList,
		IdempotencyKey: key,
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
	}
	writeJSON(w, status, &v1.CreateSessionResponse{SessionId: id})
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	pendingByExec := map[string][]*v1.WaitingView{}
	for _, tr := range st.EffectStates.All {
		if a := tr.Approval; a != nil && tr.Decision == nil {
			pendingByExec[a.GetExecId()] = append(pendingByExec[a.GetExecId()], &v1.WaitingView{
				Kind:     "approval",
				EffectId: a.GetEffectId(),
				Summary:  a.GetSummary(),
				Deadline: a.GetDeadline(),
			})
		}
	}
	ordered := make([]*session.Execution, 0, st.Executions.Len())
	for _, exec := range st.Executions.All {
		ordered = append(ordered, exec)
	}
	slices.SortFunc(ordered, func(a, b *session.Execution) int {
		return cmp.Or(cmp.Compare(a.StartSeq, b.StartSeq), strings.Compare(a.ExecID, b.ExecID))
	})
	executions := make([]*v1.ExecutionView, 0, len(ordered))
	for _, ex := range ordered {
		ev := &v1.ExecutionView{
			ExecId:      ex.ExecID,
			Status:      string(ex.Status),
			StateRev:    ex.StateRev,
			ExecEpoch:   ex.ExecEpoch,
			Active:      ex.Active,
			FailureCode: ex.FailureCode,
		}
		if pending := pendingByExec[ex.ExecID]; len(pending) > 0 {
			slices.SortFunc(pending, func(a, b *v1.WaitingView) int { return strings.Compare(a.GetEffectId(), b.GetEffectId()) })
			ev.Waiting = pending[0] //nolint:staticcheck // SA1019: wire compatibility with v1 clients reading singular waiting
			ev.WaitingAll = pending
		}
		executions = append(executions, ev)
	}
	writeJSON(w, http.StatusOK, &v1.GetSessionResponse{
		SessionId:    st.SessionID,
		Seq:          st.Seq,
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		Target: &v1.SessionTargetView{
			TargetId: st.Target.GetTargetId(),
			Version:  st.Target.GetVersion(),
		},
		Executions: executions,
		Closed:     st.Closed != nil,
		Parent:     parentView(st),
	})
}

// parentView 是委托派生的子 Session 的来处：客户端据此折叠展示。不是子 Session 时为 nil。
func parentView(st *session.State) *v1.ParentView {
	p := st.Created.GetParent()
	if p == nil {
		return nil
	}
	return &v1.ParentView{
		SessionId: p.GetSessionId(),
		ExecId:    p.GetExecId(),
		EffectId:  p.GetEffectId(),
	}
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	if s.Service.Index == nil {
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("session index is not configured", codeNotImplemented, ""))
		return
	}
	q := r.URL.Query()
	p := principal(r)
	bl, eu := p.BusinessLine, p.EndUser
	switch {
	case p.Unrestricted:
		bl, eu = q.Get("business_line"), q.Get("end_user")
	case p.Service():
		eu = q.Get("end_user") // 为空表示整个业务线
	case q.Get("end_user") != "" && q.Get("end_user") != eu:
		s.fail(w, fmt.Errorf("%w: end_user does not match token", errForbidden))
		return
	}
	limit, err := parseUint(q.Get("limit"))
	if err != nil {
		s.fail(w, err)
		return
	}
	if limit == 0 || limit > 200 {
		limit = 50
	}
	includeHidden := p.Service() || p.Unrestricted
	list := s.Service.Index.List
	switch q.Get("order") {
	case "", "recent":
	case "session_id":
		if includeHidden {
			list = s.Service.Index.ListStable
		} else {
			list = s.Service.Index.ListStableVisible
		}
	default:
		s.fail(w, fmt.Errorf("%w: unknown session order", service.ErrInvalid))
		return
	}
	page, next, err := list(r.Context(), bl, eu, q.Get("cursor"), int(limit))
	if err != nil {
		if errors.Is(err, storage.ErrInvalid) {
			s.fail(w, fmt.Errorf("%w: %w", service.ErrInvalid, err))
			return
		}
		s.fail(w, err)
		return
	}
	out := make([]*v1.SessionSummary, 0, len(page))
	for _, x := range page {
		v := &v1.SessionSummary{
			SessionId:   x.ID,
			EndUser:     x.EndUser,
			TargetId:    x.TargetID,
			CreatedAt:   timestamppb.New(x.CreatedAt),
			LastInputAt: timestamppb.New(x.LastInputAt),
		}
		if !x.ClosedAt.IsZero() {
			v.ClosedAt = timestamppb.New(x.ClosedAt)
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, &v1.ListSessionsResponse{Sessions: out, NextCursor: next})
}

func (s *Server) close(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	var req v1.CloseSessionRequest
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	if err := s.Service.Close(r.Context(), st.SessionID, actor(principal(r)), req.Reason); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
