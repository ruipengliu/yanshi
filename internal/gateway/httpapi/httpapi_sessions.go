package httpapi

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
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
		TimeZone       string          `json:"time_zone"`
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
		TimeZone:       req.TimeZone,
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
	writeJSON(w, status, map[string]string{"session_id": id})
}

type waitingView struct {
	Kind     string    `json:"kind"`
	EffectID string    `json:"effect_id,omitempty"`
	Summary  string    `json:"summary,omitempty"`
	Deadline time.Time `json:"deadline"`
}

type executionView struct {
	ExecID      string         `json:"exec_id"`
	Status      string         `json:"status"`
	StateRev    uint64         `json:"state_rev,string"`
	ExecEpoch   uint64         `json:"exec_epoch,string"`
	Active      bool           `json:"active"`
	Waiting     *waitingView   `json:"waiting,omitempty"`
	WaitingAll  []*waitingView `json:"waiting_all,omitempty"`
	FailureCode string         `json:"failure_code,omitempty"`
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	pendingByExec := map[string][]*waitingView{}
	for _, tr := range st.EffectStates {
		if a := tr.Approval; a != nil && tr.Decision == nil {
			pendingByExec[a.GetExecId()] = append(pendingByExec[a.GetExecId()], &waitingView{
				Kind:     "approval",
				EffectID: a.GetEffectId(),
				Summary:  a.GetSummary(),
				Deadline: a.GetDeadline().AsTime(),
			})
		}
	}
	execIDs := make([]string, 0, len(st.Executions))
	for id := range st.Executions {
		execIDs = append(execIDs, id)
	}
	slices.SortFunc(execIDs, func(a, b string) int {
		return cmp.Or(cmp.Compare(st.Executions[a].StartSeq, st.Executions[b].StartSeq), strings.Compare(a, b))
	})
	executions := make([]executionView, 0, len(execIDs))
	for _, id := range execIDs {
		ex := st.Executions[id]
		ev := executionView{
			ExecID:      ex.ExecID,
			Status:      string(ex.Status),
			StateRev:    ex.StateRev,
			ExecEpoch:   ex.ExecEpoch,
			Active:      ex.Active,
			FailureCode: ex.FailureCode,
		}
		if pending := pendingByExec[ex.ExecID]; len(pending) > 0 {
			slices.SortFunc(pending, func(a, b *waitingView) int { return strings.Compare(a.EffectID, b.EffectID) })
			ev.Waiting = pending[0]
			ev.WaitingAll = pending
		}
		executions = append(executions, ev)
	}
	res := map[string]any{
		"session_id":    st.SessionID,
		"seq":           st.Seq,
		"business_line": st.Created.GetBusinessLine(),
		"end_user":      st.Created.GetEndUser(),
		"target":        map[string]string{"target_id": st.Target.GetTargetId(), "version": st.Target.GetVersion()},
		"executions":    executions,
		"time_zone":     st.Created.GetTimeZone(),
		"closed":        st.Closed != nil,
		"parent":        parentView(st),
	}
	writeJSON(w, http.StatusOK, res)
}

// parentView 是委托派生的子 Session 的来处（ADR-0031）：客户端据此折叠展示。不是子 Session 时为 nil。
func parentView(st *session.State) map[string]string {
	p := st.Created.GetParent()
	if p == nil {
		return nil
	}
	return map[string]string{
		"session_id": p.GetSessionId(),
		"exec_id":    p.GetExecId(),
		"effect_id":  p.GetEffectId(),
	}
}

type sessionSummary struct {
	SessionID   string     `json:"session_id"`
	EndUser     string     `json:"end_user"`
	TargetID    string     `json:"target_id"`
	CreatedAt   time.Time  `json:"created_at"`
	LastInputAt time.Time  `json:"last_input_at"`
	ClosedAt    *time.Time `json:"closed_at,omitempty"`
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	if s.Service.Index == nil {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "session index is not configured", Code: codeNotImplemented})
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
		s.fail(w, fmt.Errorf("%w: %v", service.ErrInvalid, err))
		return
	}
	out := []sessionSummary{}
	for _, x := range page {
		v := sessionSummary{
			SessionID:   x.ID,
			EndUser:     x.EndUser,
			TargetID:    x.Agent,
			CreatedAt:   x.CreatedAt,
			LastInputAt: x.LastInputAt,
		}
		if !x.ClosedAt.IsZero() {
			v.ClosedAt = &x.ClosedAt
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": out, "next_cursor": next})
}

func (s *Server) close(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	var req struct {
		Reason string `json:"reason"`
	}
	if r.ContentLength > 0 {
		if err := decode(r, &req); err != nil {
			s.fail(w, err)
			return
		}
	}
	if err := s.Service.Close(r.Context(), st.SessionID, actor(principal(r)), req.Reason); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
