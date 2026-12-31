package httpapi

import (
	"net/http"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func (s *Server) scheduleView(item *session.Schedule) *v1.ScheduleView {
	m := item.Created
	v := &v1.ScheduleView{
		ScheduleId: m.GetScheduleId(),
		DueAt:      m.GetDueAt(),
		By:         m.GetBy(),
	}
	for _, b := range m.GetInput() {
		v.Input += b.GetText().GetText()
	}
	if !item.NextDue.IsZero() {
		v.NextDue = timestamppb.New(item.NextDue)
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
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("schedules are disabled", codeNotImplemented, ""))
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
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("schedules are disabled", codeNotImplemented, ""))
		return
	}
	items, err := s.Service.ListSchedules(owned(r), r.PathValue("id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]*v1.ScheduleView, 0, len(items))
	for _, item := range items {
		out = append(out, s.scheduleView(item))
	}
	writeJSON(w, http.StatusOK, &v1.ListSchedulesResponse{Schedules: out})
}

func (s *Server) cancelSchedule(w http.ResponseWriter, r *http.Request) {
	if s.DisableSchedules {
		writeJSON(w, http.StatusNotImplemented, newErrorResponse("schedules are disabled", codeNotImplemented, ""))
		return
	}
	if err := s.Service.CancelSchedule(owned(r), r.PathValue("id"), r.PathValue("schedule_id"), scheduleActor(r)); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
