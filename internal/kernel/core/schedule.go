package core

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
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
	return fmt.Sprintf(ScheduleInputPrefix+"%x", sha256.Sum256([]byte(id+"\x00"+due.UTC().Format(time.RFC3339Nano))))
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
		if IsScheduleInput(m.GetInputId()) {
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

// ErrScheduleInvalid 表示唤醒时间声明非法（例如缺失、早于当前时刻或超过允许跨度）。
var ErrScheduleInvalid = newError("schedule_invalid", "schedule: invalid wake time")

// MaxScheduleHorizon 限制单次唤醒时间距今的最大跨度（10 年）。
const MaxScheduleHorizon = 10 * 365 * 24 * time.Hour

// ValidateScheduleDueAt 校验单次唤醒时间 dueAt 必须为严格晚于 now 且不超过最大跨度的非零时间戳。
func ValidateScheduleDueAt(dueAt, now time.Time) (time.Time, error) {
	if dueAt.IsZero() {
		return time.Time{}, fmt.Errorf("%w: due_at is required", ErrScheduleInvalid)
	}
	utc := dueAt.UTC()
	nowUTC := now.UTC()
	if !utc.After(nowUTC) {
		return time.Time{}, fmt.Errorf("%w: due_at must be in the future", ErrScheduleInvalid)
	}
	if utc.Sub(nowUTC) > MaxScheduleHorizon {
		return time.Time{}, fmt.Errorf("%w: due_at exceeds maximum horizon", ErrScheduleInvalid)
	}
	return utc, nil
}

// ParseScheduleDueAt 解析 RFC3339 绝对时间戳并校验其有效性。
func ParseScheduleDueAt(raw string, now time.Time) (time.Time, error) {
	if raw == "" {
		return time.Time{}, fmt.Errorf("%w: due_at is required", ErrScheduleInvalid)
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid RFC3339 timestamp", ErrScheduleInvalid)
	}
	return ValidateScheduleDueAt(t, now)
}

// ScheduleCreateSpec 是单次延时唤醒创建转移的纯输入参数。
type ScheduleCreateSpec struct {
	ScheduleID string
	Input      []*v1.ContentBlock
	DueAt      time.Time
	By         string
}

func scheduleTS(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// ValidateScheduleCreate 校验会话与创建参数，便于在外部策略调用前拒绝无效请求。
func ValidateScheduleCreate(st *State, spec ScheduleCreateSpec) error {
	if st.Closed != nil {
		return fmt.Errorf("%w: session is closed", ErrConflict)
	}
	if st.Created.GetParent() != nil {
		return fmt.Errorf("%w: delegated sessions cannot create schedules", ErrInvalid)
	}
	if !ScheduleText(spec.Input) || !ScheduleBy(spec.By) {
		return fmt.Errorf("%w: schedule requires text input and a valid creator", ErrInvalid)
	}
	if spec.ScheduleID != "" && (len(spec.ScheduleID) > 128 || strings.ContainsAny(spec.ScheduleID, "\r\n\x00")) {
		return fmt.Errorf("%w: invalid schedule_id", ErrInvalid)
	}
	return nil
}

// PlanScheduleCreate 在每次提交重试时复查投影。等价重放返回空决策，即使原定时间已经过去。
func PlanScheduleCreate(st *State, spec ScheduleCreateSpec, now time.Time) (Decision, error) {
	if err := ValidateScheduleCreate(st, spec); err != nil {
		return Decision{}, err
	}
	created := &v1.ScheduleCreated{ScheduleId: spec.ScheduleID, Input: spec.Input, By: spec.By}
	if old := st.Schedules[spec.ScheduleID]; old != nil {
		created.DueAt = scheduleTS(spec.DueAt.UTC())
		if proto.Equal(created, old.Created) {
			return Decision{}, nil
		}
		return Decision{}, fmt.Errorf("%w: schedule_id already has another declaration", ErrConflict)
	}
	due, err := ValidateScheduleDueAt(spec.DueAt, now)
	if err != nil {
		return Decision{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if len(st.OpenSchedules()) >= MaxSchedules {
		return Decision{}, fmt.Errorf("%w: at most %d active schedules", ErrInvalid, MaxSchedules)
	}
	created.DueAt = scheduleTS(due)
	return Decision{Events: []*v1.Event{{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: created}}}, Wake: true}, nil
}

// PlanScheduleCancel 纯评估单次延时唤醒的取消转移。
func PlanScheduleCancel(st *State, scheduleID, by string) (Decision, error) {
	if !ScheduleBy(by) {
		return Decision{}, fmt.Errorf("%w: invalid schedule cancellation by", ErrInvalid)
	}
	item := st.Schedules[scheduleID]
	if item == nil || item.NextDue.IsZero() || st.Closed != nil {
		return Decision{}, fmt.Errorf("%w: active schedule %s", ErrNotFound, scheduleID)
	}
	return cancelSchedule(scheduleID, by, true), nil
}

func cancelSchedule(id, by string, wake bool) Decision {
	cancelled := &v1.ScheduleCancelled{ScheduleId: id, By: by}
	return Decision{Events: []*v1.Event{{Payload: &v1.Event_ScheduleCancelled{ScheduleCancelled: cancelled}}}, Wake: wake}
}

// DueSchedule 仅在单次唤醒已到期且无在途输入执行时返回待处理项。
func DueSchedule(st *State, id string, now time.Time) *Schedule {
	item := st.Schedules[id]
	if item == nil || item.NextDue.IsZero() || item.NextDue.After(now) || st.HasActiveInputExecution() {
		return nil
	}
	return item
}

// DropDueSchedule 在会话关闭或披露被拒时取消到期项，无须再次唤醒当前工作者。
func DropDueSchedule(id string) Decision { return cancelSchedule(id, "service", false) }

// FireDueSchedule 将已授权的到期项与输入接受绑定在同一批次，重试沿用到期时间派生的输入键。
func FireDueSchedule(item *Schedule, execID string, envelope *v1.EventEnvelope) Decision {
	id, due := item.Created.GetScheduleId(), item.NextDue
	fired := &v1.ScheduleFired{ScheduleId: id, DueAt: scheduleTS(due), ExecId: execID}
	input := &v1.InputAccepted{ExecId: execID, Input: item.Created.GetInput(), InputId: ScheduleInputID(id, due),
		Schedule: &v1.ScheduleMark{ScheduleId: id, DueAt: scheduleTS(due)}}
	return Decision{Events: []*v1.Event{
		{Envelope: envelope, Payload: &v1.Event_ScheduleFired{ScheduleFired: fired}},
		{Envelope: envelope, Payload: &v1.Event_InputAccepted{InputAccepted: input}},
	}}
}
