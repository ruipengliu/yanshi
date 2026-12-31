package httpapi

import (
	"net/http"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type scheduleView struct {
	ScheduleID string     `json:"schedule_id"`
	Input      string     `json:"input"`
	DueAt      time.Time  `json:"due_at"`
	NextDue    *time.Time `json:"next_due,omitempty"`
	By         string     `json:"by"`
}

func (s *Server) scheduleView(item *session.Schedule) scheduleView {
	m := item.Created
	v := scheduleView{ScheduleID: m.GetScheduleId(), DueAt: m.GetDueAt().AsTime(), By: m.GetBy()}
	for _, b := range m.GetInput() {
		v.Input += b.GetText().GetText()
	}
	if !item.NextDue.IsZero() {
		t := item.NextDue
		v.NextDue = &t
	}
	return v
}

func scheduleActor(r *http.Request) string {
	p := principal(r)
	if p.Unrestricted || p.Service() {
		return "service"
	}
	return "end_user"
}

func (s *Server) createSchedule(w http.ResponseWriter, r *http.Request) {
	if s.DisableSchedules {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "schedules are disabled", Code: codeNotImplemented})
		return
	}
	var req struct {
		ScheduleID string    `json:"schedule_id"`
		Input      string    `json:"input"`
		DueAt      time.Time `json:"due_at"`
	}
	if err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	input := []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: req.Input}}}}
	item, err := s.Service.CreateSchedule(owned(r), r.PathValue("id"), service.CreateScheduleRequest{
		ScheduleID: req.ScheduleID,
		Input:      input,
		DueAt:      req.DueAt,
		By:         scheduleActor(r),
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, s.scheduleView(item))
}

func (s *Server) listSchedules(w http.ResponseWriter, r *http.Request) {
	if s.DisableSchedules {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "schedules are disabled", Code: codeNotImplemented})
		return
	}
	items, err := s.Service.ListSchedules(owned(r), r.PathValue("id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	out := []scheduleView{}
	for _, item := range items {
		out = append(out, s.scheduleView(item))
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedules": out})
}

func (s *Server) cancelSchedule(w http.ResponseWriter, r *http.Request) {
	if s.DisableSchedules {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "schedules are disabled", Code: codeNotImplemented})
		return
	}
	if err := s.Service.CancelSchedule(owned(r), r.PathValue("id"), r.PathValue("schedule_id"), scheduleActor(r)); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
