package session

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
)

const MaxSchedules = 50

// Schedule 保留单次延时唤醒（WakeAt）声明与触发状态；失效后保留声明使创建重试不会复活定时。
type Schedule struct {
	Created  *v1.ScheduleCreated
	Envelope *v1.EventEnvelope
	NextDue  time.Time
}

// ScheduleInputID 不依赖 Worker 或重试次数，且不允许定时 ID 中的分隔符造成碰撞。
func ScheduleInputID(id string, due time.Time) string {
	return fmt.Sprintf(capname.ScheduleInputPrefix+"%x", sha256.Sum256([]byte(id+"\x00"+due.UTC().Format(time.RFC3339Nano))))
}

func ScheduleText(input []*v1.ContentBlock) bool {
	if len(input) == 0 {
		return false
	}
	var text strings.Builder
	for _, b := range input {
		if b.GetText() == nil {
			return false
		}
		text.WriteString(b.GetText().GetText())
	}
	return strings.TrimSpace(text.String()) != ""
}

func ScheduleBy(by string) bool { return by == "end_user" || by == "service" || by == "agent" }

// OpenSchedules 按到期、ID 排序，使同刻到期的处理顺序不依赖 map 遍历。
func (s *State) OpenSchedules() []*Schedule {
	out := []*Schedule{}
	for _, item := range s.Schedules {
		if !item.NextDue.IsZero() {
			out = append(out, item)
		}
	}
	slices.SortFunc(out, func(a, b *Schedule) int {
		if c := a.NextDue.Compare(b.NextDue); c != 0 {
			return c
		}
		return strings.Compare(a.Created.GetScheduleId(), b.Created.GetScheduleId())
	})
	return out
}

func (s *State) NextScheduleDue() (time.Time, bool) {
	items := s.OpenSchedules()
	if len(items) == 0 {
		return time.Time{}, false
	}
	return items[0].NextDue, true
}

func (s *State) applySchedule(e *v1.Event) error {
	if m := e.GetScheduleCreated(); m != nil {
		if m.GetScheduleId() == "" || len(m.GetScheduleId()) > 128 || strings.ContainsAny(m.GetScheduleId(), "\r\n\x00") ||
			s.Schedules[m.GetScheduleId()] != nil || len(s.OpenSchedules()) >= MaxSchedules ||
			s.Created.GetParent() != nil || !ScheduleText(m.GetInput()) || !ScheduleBy(m.GetBy()) {
			return fmt.Errorf("invalid schedule declaration")
		}
		if m.GetDueAt() == nil || m.GetDueAt().CheckValid() != nil || !m.GetDueAt().AsTime().After(e.GetTime().AsTime()) {
			return fmt.Errorf("invalid schedule due_at")
		}
		item := &Schedule{Created: m, Envelope: e.GetEnvelope(), NextDue: fromTS(m.GetDueAt())}
		if s.Schedules == nil {
			s.Schedules = map[string]*Schedule{}
		}
		s.Schedules[m.GetScheduleId()] = item
		s.schedulesRev++
		return nil
	}
	id := ""
	switch {
	case e.GetScheduleCancelled() != nil:
		id = e.GetScheduleCancelled().GetScheduleId()
	case e.GetScheduleFired() != nil:
		id = e.GetScheduleFired().GetScheduleId()
	}
	old := s.Schedules[id]
	if old == nil || old.NextDue.IsZero() {
		return fmt.Errorf("schedule is absent or inactive")
	}
	item := *old
	if m := e.GetScheduleCancelled(); m != nil {
		if !ScheduleBy(m.GetBy()) {
			return fmt.Errorf("invalid schedule cancellation by")
		}
		item.NextDue = time.Time{}
	} else if m := e.GetScheduleFired(); m != nil {
		due := fromTS(m.GetDueAt())
		if m.GetDueAt() == nil || m.GetDueAt().CheckValid() != nil || s.HasActiveInputExecution() ||
			m.GetExecId() == "" || !due.Equal(old.NextDue) || due.After(e.GetTime().AsTime()) {
			return fmt.Errorf("invalid schedule firing")
		}
		item.NextDue = time.Time{}
	}
	s.Schedules[id] = &item
	if e.GetScheduleFired() != nil {
		s.pendingSchedule = e
	}
	return nil
}

func (s *State) checkScheduleInput(e *v1.Event, m *v1.InputAccepted) error {
	mark := m.GetSchedule()
	f := s.pendingSchedule.GetScheduleFired()
	if mark == nil && f == nil {
		if capname.IsScheduleInput(m.GetInputId()) {
			return fmt.Errorf("reserved schedule input_id")
		}
		return nil
	}
	if mark == nil || f == nil || s.pendingSchedule.GetSeq()+1 != e.GetSeq() || !proto.Equal(s.pendingSchedule.GetTime(), e.GetTime()) ||
		mark.GetScheduleId() != f.GetScheduleId() || !proto.Equal(mark.GetDueAt(), f.GetDueAt()) ||
		m.GetExecId() != f.GetExecId() || m.GetFromCall() != "" ||
		m.GetInputId() != ScheduleInputID(mark.GetScheduleId(), fromTS(mark.GetDueAt())) || !ScheduleText(m.GetInput()) {
		return fmt.Errorf("unpaired schedule input")
	}
	if !proto.Equal(e.GetEnvelope(), s.pendingSchedule.GetEnvelope()) {
		return fmt.Errorf("schedule input envelope differs from firing")
	}
	item := s.Schedules[mark.GetScheduleId()]
	if !proto.Equal(&v1.InputAccepted{Input: m.GetInput()}, &v1.InputAccepted{Input: item.Created.GetInput()}) {
		return fmt.Errorf("schedule input differs from declaration")
	}
	return nil
}
