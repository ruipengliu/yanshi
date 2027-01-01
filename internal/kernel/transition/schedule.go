package transition

import (
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrScheduleInvalid 表示唤醒时间声明非法（例如缺失、早于当前时刻或超过允许跨度）。
var ErrScheduleInvalid = tracing.NewError("schedule_invalid", "schedule: invalid wake time")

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
func ValidateScheduleCreate(st *session.State, spec ScheduleCreateSpec) error {
	if st.Closed != nil {
		return fmt.Errorf("%w: session is closed", ErrConflict)
	}
	if st.Created.GetParent() != nil {
		return fmt.Errorf("%w: delegated sessions cannot create schedules", ErrInvalid)
	}
	if !session.ScheduleText(spec.Input) || !session.ScheduleBy(spec.By) {
		return fmt.Errorf("%w: schedule requires text input and a valid creator", ErrInvalid)
	}
	if spec.ScheduleID != "" && (len(spec.ScheduleID) > 128 || strings.ContainsAny(spec.ScheduleID, "\r\n\x00")) {
		return fmt.Errorf("%w: invalid schedule_id", ErrInvalid)
	}
	return nil
}

// PlanScheduleCreate 在每次提交重试时复查投影。等价重放返回空决策，即使原定时间已经过去。
func PlanScheduleCreate(st *session.State, spec ScheduleCreateSpec, now time.Time) (session.Decision, error) {
	if err := ValidateScheduleCreate(st, spec); err != nil {
		return session.Decision{}, err
	}
	created := &v1.ScheduleCreated{ScheduleId: spec.ScheduleID, Input: spec.Input, By: spec.By}
	if old := st.Schedules[spec.ScheduleID]; old != nil {
		created.DueAt = scheduleTS(spec.DueAt.UTC())
		if proto.Equal(created, old.Created) {
			return session.Decision{}, nil
		}
		return session.Decision{}, fmt.Errorf("%w: schedule_id already has another declaration", ErrConflict)
	}
	due, err := ValidateScheduleDueAt(spec.DueAt, now)
	if err != nil {
		return session.Decision{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if len(st.OpenSchedules()) >= session.MaxSchedules {
		return session.Decision{}, fmt.Errorf("%w: at most %d active schedules", ErrInvalid, session.MaxSchedules)
	}
	created.DueAt = scheduleTS(due)
	return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: created}}}, Wake: true}, nil
}

// PlanScheduleCancel 纯评估单次延时唤醒的取消转移。
func PlanScheduleCancel(st *session.State, scheduleID, by string) (session.Decision, error) {
	if !session.ScheduleBy(by) {
		return session.Decision{}, fmt.Errorf("%w: invalid schedule cancellation by", ErrInvalid)
	}
	item := st.Schedules[scheduleID]
	if item == nil || item.NextDue.IsZero() || st.Closed != nil {
		return session.Decision{}, fmt.Errorf("%w: active schedule %s", ErrNotFound, scheduleID)
	}
	return cancelSchedule(scheduleID, by, true), nil
}

func cancelSchedule(id, by string, wake bool) session.Decision {
	cancelled := &v1.ScheduleCancelled{ScheduleId: id, By: by}
	return session.Decision{Events: []*v1.Event{{Payload: &v1.Event_ScheduleCancelled{ScheduleCancelled: cancelled}}}, Wake: wake}
}

// DueSchedule 仅在单次唤醒已到期且无在途输入执行时返回待处理项。
func DueSchedule(st *session.State, id string, now time.Time) *session.Schedule {
	item := st.Schedules[id]
	if item == nil || item.NextDue.IsZero() || item.NextDue.After(now) || st.HasActiveInputExecution() {
		return nil
	}
	return item
}

// DropDueSchedule 在会话关闭或披露被拒时取消到期项，无须再次唤醒当前工作者。
func DropDueSchedule(id string) session.Decision { return cancelSchedule(id, "service", false) }

// FireDueSchedule 将已授权的到期项与输入接受绑定在同一批次，重试沿用到期时间派生的输入键。
func FireDueSchedule(item *session.Schedule, execID string, envelope *v1.EventEnvelope) session.Decision {
	id, due := item.Created.GetScheduleId(), item.NextDue
	fired := &v1.ScheduleFired{ScheduleId: id, DueAt: scheduleTS(due), ExecId: execID}
	input := &v1.InputAccepted{ExecId: execID, Input: item.Created.GetInput(), InputId: session.ScheduleInputID(id, due),
		Schedule: &v1.ScheduleMark{ScheduleId: id, DueAt: scheduleTS(due)}}
	return session.Decision{Events: []*v1.Event{
		{Envelope: envelope, Payload: &v1.Event_ScheduleFired{ScheduleFired: fired}},
		{Envelope: envelope, Payload: &v1.Event_InputAccepted{InputAccepted: input}},
	}}
}
