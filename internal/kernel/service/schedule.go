package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/schedule"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type CreateScheduleRequest struct {
	ScheduleID string
	Input      []*v2.ContentBlock
	At         string
	RRule      string
	TimeZone   string
	Until      time.Time
	By         string
}

func scheduleTS(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func (s *Service) CreateSchedule(ctx context.Context, sessionID string, req CreateScheduleRequest) (*session.Schedule, error) {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if st.Closed != nil {
		return nil, fmt.Errorf("%w: session is closed", ErrConflict)
	}
	if st.Created.GetParent() != nil {
		return nil, fmt.Errorf("%w: delegated sessions cannot create schedules", ErrInvalid)
	}
	if req.TimeZone == "" {
		req.TimeZone = st.Created.GetTimeZone()
	}
	if req.TimeZone == "" {
		return nil, fmt.Errorf("%w: 定时与 Session 均未设置 time_zone，请显式填写 IANA 时区", ErrInvalid)
	}
	if err := rejectPlatformOnly(req.Input); err != nil {
		return nil, err
	}
	if !session.ScheduleText(req.Input) || !session.ScheduleBy(req.By) {
		return nil, fmt.Errorf("%w: schedule requires text input and a valid creator", ErrInvalid)
	}
	if err := s.moderateInput(ctx, st, req.Input); err != nil {
		return nil, err
	}
	if req.ScheduleID == "" {
		req.ScheduleID = "sched_" + s.Store.IDs()
	}
	if len(req.ScheduleID) > 128 || strings.ContainsAny(req.ScheduleID, "\r\n\x00") {
		return nil, fmt.Errorf("%w: invalid schedule_id", ErrInvalid)
	}
	if !req.Until.IsZero() && timestamppb.New(req.Until).CheckValid() != nil {
		return nil, fmt.Errorf("%w: invalid until", ErrInvalid)
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		if st.Closed != nil {
			return session.Decision{}, fmt.Errorf("%w: session is closed", ErrConflict)
		}
		if st.Created.GetParent() != nil {
			return session.Decision{}, fmt.Errorf("%w: delegated sessions cannot create schedules", ErrInvalid)
		}
		start := s.Store.Clock.Now()
		old := st.Schedules[req.ScheduleID]
		if old != nil {
			start = old.Created.GetStart().AsTime()
			// 规范化声明完全相同时无需重新解析；已登记的时区即使退役，重试仍幂等。
			candidate := &v2.ScheduleCreated{ScheduleId: req.ScheduleID, Input: req.Input, TimeZone: req.TimeZone, At: req.At, Rrule: req.RRule, Until: scheduleTS(req.Until), Start: old.Created.GetStart(), NextDue: old.Created.GetNextDue(), By: req.By}
			if proto.Equal(candidate, old.Created) {
				return session.Decision{}, nil
			}
		}
		p, err := schedule.Compile(schedule.Spec{At: req.At, RRule: req.RRule, TimeZone: req.TimeZone, Until: req.Until}, start)
		if err != nil {
			if old != nil {
				return session.Decision{}, fmt.Errorf("%w: schedule_id already has another declaration", ErrConflict)
			}
			return session.Decision{}, fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		spec := p.Spec()
		next, _ := p.Next(start)
		m := &v2.ScheduleCreated{ScheduleId: req.ScheduleID, Input: req.Input, TimeZone: spec.TimeZone, At: spec.At, Rrule: spec.RRule, Until: scheduleTS(spec.Until), Start: scheduleTS(start), NextDue: scheduleTS(next), By: req.By}
		if old != nil {
			// 已保存的首次 UTC 不因当前 tzdata 改变而使重试冲突。
			m.NextDue = old.Created.GetNextDue()
			if !proto.Equal(old.Created, m) {
				return session.Decision{}, fmt.Errorf("%w: schedule_id already has another declaration", ErrConflict)
			}
			return session.Decision{}, nil
		}
		if len(st.OpenSchedules()) >= session.MaxSchedules {
			return session.Decision{}, fmt.Errorf("%w: at most %d active schedules", ErrInvalid, session.MaxSchedules)
		}
		envelope, err := s.scheduleDisclosure(ctx, st, nil, req.By)
		if err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: []*v2.Event{{Envelope: envelope, Payload: &v2.Event_ScheduleCreated{ScheduleCreated: m}}}, Wake: true}, nil
	})
	if err != nil {
		return nil, gone(sessionID, err)
	}
	if err := s.SyncScheduleIndex(ctx, st); err != nil {
		return nil, err
	}
	return st.Schedules[req.ScheduleID], nil
}

func (s *Service) ListSchedules(ctx context.Context, sessionID string) ([]*session.Schedule, error) {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return st.OpenSchedules(), nil
}

func (s *Service) CancelSchedule(ctx context.Context, sessionID, scheduleID, by string) error {
	st, err := s.Load(ctx, sessionID)
	if err != nil {
		return err
	}
	if !session.ScheduleBy(by) {
		return fmt.Errorf("%w: invalid schedule cancellation by", ErrInvalid)
	}
	err = s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		item := st.Schedules[scheduleID]
		if item == nil || item.NextDue.IsZero() || st.Closed != nil {
			return session.Decision{}, fmt.Errorf("%w: active schedule %s", ErrNotFound, scheduleID)
		}
		return session.Decision{Events: []*v2.Event{{Payload: &v2.Event_ScheduleCancelled{ScheduleCancelled: &v2.ScheduleCancelled{ScheduleId: scheduleID, By: by}}}}, Wake: true}, nil
	})
	if err != nil {
		return gone(sessionID, err)
	}
	return s.SyncScheduleIndex(ctx, st)
}

// FireSchedule 只在无活跃（含排队）Run 时推进一次。冲突后重新计算，配额不参与到期决策。
// Worker 已持有租约，因此不 Wake；追加失败或成功后崩溃均由同一日志进度恢复。
func (s *Service) FireSchedule(ctx context.Context, st *session.State, scheduleID string) error {
	var prev time.Time
	fired := false
	var denied error
	err := s.Store.Update(ctx, st, func(st *session.State) (session.Decision, error) {
		fired, denied = false, nil
		item := st.Schedules[scheduleID]
		now := s.Store.Clock.Now()
		if item == nil || item.NextDue.IsZero() || item.NextDue.After(now) || hasActiveInputExecution(st) {
			return session.Decision{}, nil
		}
		c, err := scheduleCatchup(item, now)
		if err != nil {
			return session.Decision{}, err
		}
		var events []*v2.Event
		if st.Closed != nil {
			return skipSchedule(scheduleID, c, "closed", time.Time{})
		}

		if c.Skipped.Count > 0 {
			if c.Skipped.Count > math.MaxUint32 {
				return session.Decision{}, fmt.Errorf("schedule skipped count overflows uint32")
			}
			events = append(events, &v2.Event{Payload: &v2.Event_ScheduleSkipped{ScheduleSkipped: &v2.ScheduleSkipped{ScheduleId: scheduleID, FirstDue: scheduleTS(c.Skipped.First), LastDue: scheduleTS(c.Skipped.Last), Count: uint32(c.Skipped.Count), Reason: "missed", NextDue: scheduleTS(c.Fire)}}})
		}
		envelope, err := s.scheduleDisclosure(ctx, st, item, "")
		if errors.Is(err, policy.ErrDenied) {
			// 该次到期没有可披露的输入。推进定时，避免一个撤回的来源堵住其余定时。
			denied = err
			return skipSchedule(scheduleID, c, "disclosure_denied", c.Next)
		}
		if err != nil {
			return session.Decision{}, err
		}
		execID := "exec_" + s.Store.IDs()
		events = append(events,
			&v2.Event{Envelope: envelope, Payload: &v2.Event_ScheduleFired{ScheduleFired: &v2.ScheduleFired{ScheduleId: scheduleID, DueAt: scheduleTS(c.Fire), NextDue: scheduleTS(c.Next), ExecId: execID}}},
			&v2.Event{Envelope: envelope, Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: execID, Input: item.Created.GetInput(), InputId: session.ScheduleInputID(scheduleID, c.Fire), Schedule: &v2.ScheduleMark{ScheduleId: scheduleID, DueAt: scheduleTS(c.Fire)}}}},
		)
		fired, prev = true, st.Executions.LastRequestedAt()
		return session.Decision{Events: events}, nil
	})
	if err != nil {
		return err
	}
	if err := s.SyncScheduleIndex(ctx, st); err != nil {
		return err
	}
	if !fired {
		return denied
	}
	return s.touch(ctx, st.Created.GetEndUser(), st.SessionID, prev)
}

func skipSchedule(id string, c schedule.Catchup, reason string, next time.Time) (session.Decision, error) {
	first := c.Fire
	if c.Skipped.Count > 0 {
		first = c.Skipped.First
	}
	if c.Skipped.Count < 0 || c.Skipped.Count >= math.MaxUint32 {
		return session.Decision{}, fmt.Errorf("schedule skipped count overflows uint32")
	}
	e := &v2.Event{Payload: &v2.Event_ScheduleSkipped{ScheduleSkipped: &v2.ScheduleSkipped{
		ScheduleId: id, FirstDue: scheduleTS(first), LastDue: scheduleTS(c.Fire),
		Count: uint32(c.Skipped.Count + 1), Reason: reason, NextDue: scheduleTS(next),
	}}}
	return session.Decision{Events: []*v2.Event{e}}, nil
}

// scheduleCatchup 以已写入日志的 NextDue 为第一点，当前规则仅计算它之后的将来到期。
// 一次性定时无需重新解析当地时间，否则 tzdata 前移/后移可能遗漏或重复原定到期。
func scheduleCatchup(item *session.Schedule, now time.Time) (schedule.Catchup, error) {
	if item.Created.GetAt() != "" {
		return schedule.Catchup{Fire: item.NextDue}, nil
	}
	p, err := item.Plan()
	if err != nil {
		return schedule.Catchup{}, err
	}
	c := p.Catchup(item.NextDue, now)
	if c.Fire.IsZero() {
		c.Fire = item.NextDue
		return c, nil
	}
	// 当前规则在已保存的第一点之后还产生了到期，第一点也计入被合并的错过。
	if c.Skipped.Count == 0 {
		c.Skipped.Last = item.NextDue
	}
	c.Skipped.First = item.NextDue
	c.Skipped.Count++
	return c, nil
}

// SyncScheduleIndex 在日志之后维护可重建索引；乱序写入与崩溃遗漏由 Janitor 按投影校准。
func (s *Service) SyncScheduleIndex(ctx context.Context, st *session.State) error {
	if s.Index == nil {
		return nil
	}
	next, _ := st.NextScheduleDue()
	return s.Index.SetNextDue(ctx, st.Created.GetEndUser(), st.SessionID, next)
}

// scheduleDisclosure 在 Store.Update 的事务外重试回调中运行，不能借 Session 事务读取 EndUser 权威。
func (s *Service) scheduleDisclosure(ctx context.Context, st *session.State, item *session.Schedule, by string) (*v2.EventEnvelope, error) {
	req := st.DisclosureRequest(policy.ExitMemoryScheduleWrite, "schedule")
	req.Local = true
	if item != nil {
		req.ReadOnly = true
		req.TaintContext = policy.Merge(req.TaintContext, session.TaintFromEnvelope(item.Envelope))
	}
	if s.CapabilityScope != nil {
		current, err := s.CurrentCapabilityScope(ctx, st)
		if err != nil {
			return nil, err
		}
		req.TaintContext = policy.Merge(req.TaintContext, policy.TaintContext{CapabilityScope: current.Allowed, RestrictCapabilities: true})
	}
	if item == nil {
		write := policy.WriteContext(ctx, st.SessionID, "")
		req.TaintContext = policy.Merge(req.TaintContext, write)
		req.ExplicitApproved, req.ApprovalExpiresAt = write.ExplicitApproved, write.ApprovalExpiresAt
		if by == "end_user" || by == "service" {
			// 可信入口直接提交的声明只授权本次创建，不把批准权交给未来的 Run。
			req.ExplicitApproved = true
			req.ApprovalExpiresAt = s.Store.Clock.Now().Add(time.Minute)
		}
	}
	if s.Policy != nil || req.Restricted() {
		d, err := s.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
		if err != nil {
			return nil, err
		}
		if d.Decision != policy.Allow {
			return nil, errors.Join(policy.ErrDenied, errors.New("schedule requires explicit approval"))
		}
		req.Labels, req.Destinations, req.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
		req.ConsentOrigins = d.ConsentOrigins
	}
	if item != nil || !req.Untrusted() {
		req.Provenance = v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE
	}
	return session.TaintEnvelope(st, req.TaintContext), nil
}

func hasActiveInputExecution(st *session.State) bool {
	return st.HasActiveInputExecution()
}
