package transition

import (
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/schedule"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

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

// ValidateScheduleCreateSpec 校验创建单次定时的静态字段约束。
func ValidateScheduleCreateSpec(spec ScheduleCreateSpec) error {
	if !session.ScheduleText(spec.Input) || !session.ScheduleBy(spec.By) {
		return fmt.Errorf("%w: schedule requires text input and a valid creator", ErrInvalid)
	}
	if spec.ScheduleID != "" && (len(spec.ScheduleID) > 128 || strings.ContainsAny(spec.ScheduleID, "\r\n\x00")) {
		return fmt.Errorf("%w: invalid schedule_id", ErrInvalid)
	}
	return nil
}

// PlanScheduleCreate 纯评估单次延时唤醒的创建、幂等重放与容量约束。
// 若已存在完全等价声明则返回 replay=true 与空事件计划。
func PlanScheduleCreate(st *session.State, spec ScheduleCreateSpec, now time.Time) (created *v1.ScheduleCreated, replay bool, err error) {
	if st.Closed != nil {
		return nil, false, fmt.Errorf("%w: session is closed", ErrConflict)
	}
	if st.Created.GetParent() != nil {
		return nil, false, fmt.Errorf("%w: delegated sessions cannot create schedules", ErrInvalid)
	}
	if old := st.Schedules[spec.ScheduleID]; old != nil {
		candidate := &v1.ScheduleCreated{
			ScheduleId: spec.ScheduleID,
			Input:      spec.Input,
			DueAt:      scheduleTS(spec.DueAt.UTC()),
			By:         spec.By,
		}
		if proto.Equal(candidate, old.Created) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("%w: schedule_id already has another declaration", ErrConflict)
	}
	due, err := schedule.ValidateDueAt(spec.DueAt, now)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if len(st.OpenSchedules()) >= session.MaxSchedules {
		return nil, false, fmt.Errorf("%w: at most %d active schedules", ErrInvalid, session.MaxSchedules)
	}
	return &v1.ScheduleCreated{
		ScheduleId: spec.ScheduleID,
		Input:      spec.Input,
		DueAt:      scheduleTS(due),
		By:         spec.By,
	}, false, nil
}

// PlanScheduleCancel 纯评估单次延时唤醒的取消转移。
func PlanScheduleCancel(st *session.State, scheduleID, by string) (Plan, error) {
	if !session.ScheduleBy(by) {
		return Plan{}, fmt.Errorf("%w: invalid schedule cancellation by", ErrInvalid)
	}
	item := st.Schedules[scheduleID]
	if item == nil || item.NextDue.IsZero() || st.Closed != nil {
		return Plan{}, fmt.Errorf("%w: active schedule %s", ErrNotFound, scheduleID)
	}
	return Plan{
		Events: []*v1.Event{{
			Payload: &v1.Event_ScheduleCancelled{
				ScheduleCancelled: &v1.ScheduleCancelled{ScheduleId: scheduleID, By: by},
			},
		}},
		Wake: true,
	}, nil
}
