package session

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// ProjectionVersion 是投影语义的版本。改动 Apply 或 State 的字段时必须递增。
const ProjectionVersion = 57

// ErrSnapshotCorrupt 表示快照缓存字节损坏或与当前协议不兼容，读取方可按缓存未命中退回完整日志重放。
var ErrSnapshotCorrupt = errors.New("session: corrupt snapshot")

// Snapshots 存放每个 Session 最新的投影快照缓存（不是事实源）。
type Snapshots interface {
	Get(ctx context.Context, sessionID string) (*v2.SessionSnapshot, error)
	Put(ctx context.Context, snap *v2.SessionSnapshot) error
	Delete(ctx context.Context, sessionID string) error
}

func ts(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func fromTS(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

// Snapshot 返回纯 v2 投影快照。非提交边界返回 nil。
func (s *State) Snapshot() *v2.SessionSnapshot {
	if s.pendingSchedule != nil {
		return nil
	}
	snap := &v2.SessionSnapshot{
		Version:             ProjectionVersion,
		SessionId:           s.SessionID,
		Seq:                 s.Seq,
		Created:             s.Created,
		Closed:              s.Closed,
		Target:              s.Target,
		CreatedEnvelope:     s.CreatedEnvelope,
		CompactedDisclosure: s.compactedDisclosure,
		History:             s.History,
		DelegatedExecId:     s.DelegatedExecID,
		EffectDisclosures:   cloneByteMap(s.EffectDisclosures),
	}
	for key := range s.streamToolRequests {
		snap.StreamToolRequests = append(snap.StreamToolRequests, &v2.StreamToolRequestKey{
			StreamId: key.streamID, Generation: key.generation, ProviderToolCallId: key.providerToolCallID,
		})
	}
	slices.SortFunc(snap.StreamToolRequests, func(a, b *v2.StreamToolRequestKey) int {
		return cmp.Or(strings.Compare(a.GetStreamId(), b.GetStreamId()), cmp.Compare(a.GetGeneration(), b.GetGeneration()),
			strings.Compare(a.GetProviderToolCallId(), b.GetProviderToolCallId()))
	})
	for _, exec := range s.Executions {
		snap.Executions = append(snap.Executions, &v2.ExecutionSnapshot{
			ExecId:           exec.ExecID,
			RootExecId:       exec.RootExecID,
			ParentExecId:     exec.ParentExecID,
			BizVersion:       exec.BizVersion,
			ExecEpoch:        exec.ExecEpoch,
			StateRev:         exec.StateRev,
			ConsumedSeq:      exec.ConsumedSeq,
			StartSeq:         exec.StartSeq,
			ExactSnapshot:    slices.Clone(exec.ExactSnapshot),
			ExactSnapshotRef: exec.ExactSnapshotRef,
			BizStateVersion:  exec.BizStateVersion,
			Active:           exec.Active,
			Status:           string(exec.Status),
			ControlKind:      exec.ControlKind,
			WaitEffectIds:    slices.Clone(exec.WaitEffectIDs),
			EffectIds:        slices.Clone(exec.EffectIDs),
			ResumeAt:         ts(exec.ResumeAt),
			FailureCode:      exec.FailureCode,
			CallBudget:       proto.CloneOf(exec.CallBudget),
			RequestedAt:      ts(exec.RequestedAt),
			LiveEndpoint:     exec.LiveEndpoint,
			SuspendReason:    exec.SuspendReason,
			SuspendedUntil:   ts(exec.SuspendedUntil),
			Resume:           exec.Resume,
		})
	}
	slices.SortFunc(snap.Executions, func(a, b *v2.ExecutionSnapshot) int {
		return strings.Compare(a.GetExecId(), b.GetExecId())
	})
	for id, dispatched := range s.DispatchedEffects {
		if dispatched {
			snap.DispatchedEffects = append(snap.DispatchedEffects, id)
		}
	}
	slices.Sort(snap.DispatchedEffects)
	for id, track := range s.EffectStates {
		snap.EffectStates = append(snap.EffectStates, &v2.EffectStateSnapshot{
			EffectId:          id,
			OutcomeKnowledge:  track.OutcomeKnowledge,
			CancelDisposition: track.CancelDisposition,
			OutcomeSeq:        track.OutcomeSeq,
			Approval:          track.Approval,
			Decision:          track.Decision,
		})
	}
	slices.SortFunc(snap.EffectStates, func(a, b *v2.EffectStateSnapshot) int {
		return strings.Compare(a.GetEffectId(), b.GetEffectId())
	})
	for id := range s.SupersededExecs {
		snap.SupersededExecs = append(snap.SupersededExecs, id)
	}
	slices.Sort(snap.SupersededExecs)
	for _, item := range s.Schedules {
		snap.Schedules = append(snap.Schedules, &v2.ScheduleSnapshot{
			Created: item.Created, Envelope: item.Envelope, Last: ts(item.Last), NextDue: ts(item.NextDue),
		})
	}
	slices.SortFunc(snap.Schedules, func(a, b *v2.ScheduleSnapshot) int {
		return strings.Compare(a.GetCreated().GetScheduleId(), b.GetCreated().GetScheduleId())
	})
	for _, in := range s.Inputs {
		snap.Inputs = append(snap.Inputs, &v2.InputSnapshot{Id: in.ID, ExecId: in.ExecID, Steered: in.Steered})
	}
	if c := s.ActiveCall; c != nil {
		snap.ActiveCall = &v2.ActiveCallSnapshot{
			CallId: c.ID, DeviceId: c.DeviceID, StartedAt: ts(c.StartedAt), StreamId: c.streamID,
			PendingToolRequests: s.PendingCallToolRequests(""),
		}
	}
	return snap
}

// FromSnapshot 由纯 v2 快照恢复投影；版本不符时返回错误，调用方退回完整回放。
func FromSnapshot(snap *v2.SessionSnapshot) (*State, error) {
	if snap.GetVersion() != ProjectionVersion {
		return nil, fmt.Errorf("snapshot version %d, projection version %d", snap.GetVersion(), ProjectionVersion)
	}
	s := &State{
		SessionID:           snap.GetSessionId(),
		Seq:                 snap.GetSeq(),
		Created:             snap.GetCreated(),
		Closed:              snap.GetClosed(),
		Target:              snap.GetTarget(),
		CreatedEnvelope:     snap.GetCreatedEnvelope(),
		compactedDisclosure: snap.GetCompactedDisclosure(),
		History:             snap.GetHistory(),
		DelegatedExecID:     snap.GetDelegatedExecId(),
		EffectDisclosures:   cloneByteMap(snap.GetEffectDisclosures()),
		cachedTaint:         new(atomic.Pointer[taintCache]),
	}
	if len(snap.GetStreamToolRequests()) != 0 {
		s.streamToolRequests = make(map[streamToolRequestKey]struct{}, len(snap.GetStreamToolRequests()))
		for _, key := range snap.GetStreamToolRequests() {
			s.streamToolRequests[streamToolRequestKey{key.GetStreamId(), key.GetGeneration(), key.GetProviderToolCallId()}] = struct{}{}
		}
	}
	if len(snap.GetExecutions()) != 0 {
		s.Executions = make(map[string]*Execution, len(snap.GetExecutions()))
		for _, exec := range snap.GetExecutions() {
			control := exec.GetControlKind()
			if control.Descriptor().Values().ByNumber(control.Number()) == nil {
				return nil, fmt.Errorf("snapshot execution %q has unknown control kind %d", exec.GetExecId(), control)
			}
			if err := validateCallBudget(exec.GetCallBudget()); err != nil {
				return nil, err
			}
			root := exec.GetRootExecId()
			if root == "" {
				root = exec.GetExecId()
			}
			s.Executions[exec.GetExecId()] = &Execution{
				ExecID:           exec.GetExecId(),
				RootExecID:       root,
				ParentExecID:     exec.GetParentExecId(),
				BizVersion:       exec.GetBizVersion(),
				ExecEpoch:        exec.GetExecEpoch(),
				StateRev:         exec.GetStateRev(),
				ConsumedSeq:      exec.GetConsumedSeq(),
				StartSeq:         exec.GetStartSeq(),
				ExactSnapshot:    slices.Clone(exec.GetExactSnapshot()),
				ExactSnapshotRef: exec.GetExactSnapshotRef(),
				BizStateVersion:  exec.GetBizStateVersion(),
				Active:           exec.GetActive(),
				Status:           ExecutionStatus(exec.GetStatus()),
				ControlKind:      control,
				WaitEffectIDs:    slices.Clone(exec.GetWaitEffectIds()),
				EffectIDs:        slices.Clone(exec.GetEffectIds()),
				ResumeAt:         fromTS(exec.GetResumeAt()),
				FailureCode:      exec.GetFailureCode(),
				CallBudget:       proto.CloneOf(exec.GetCallBudget()),
				RequestedAt:      fromTS(exec.GetRequestedAt()),
				LiveEndpoint:     exec.GetLiveEndpoint(),
				SuspendReason:    exec.GetSuspendReason(),
				SuspendedUntil:   fromTS(exec.GetSuspendedUntil()),
				Resume:           exec.GetResume(),
			}
		}
	}
	if len(snap.GetDispatchedEffects()) != 0 {
		s.DispatchedEffects = make(map[string]bool, len(snap.GetDispatchedEffects()))
		for _, id := range snap.GetDispatchedEffects() {
			s.DispatchedEffects[id] = true
		}
	}
	for _, track := range snap.GetEffectStates() {
		s.setEffectTrack(track.GetEffectId(), EffectTrack{
			Approval: track.GetApproval(), Decision: track.GetDecision(),
			OutcomeKnowledge: track.GetOutcomeKnowledge(), CancelDisposition: track.GetCancelDisposition(),
			OutcomeSeq: track.GetOutcomeSeq(),
		})
	}
	if len(snap.GetSupersededExecs()) > 0 {
		s.SupersededExecs = make(map[string]bool, len(snap.GetSupersededExecs()))
		for _, id := range snap.GetSupersededExecs() {
			s.SupersededExecs[id] = true
		}
	}
	for _, item := range snap.GetSchedules() {
		if s.Schedules == nil {
			s.Schedules = map[string]*Schedule{}
		}
		s.Schedules[item.GetCreated().GetScheduleId()] = &Schedule{
			Created: item.GetCreated(), Envelope: item.GetEnvelope(), Last: fromTS(item.GetLast()), NextDue: fromTS(item.GetNextDue()),
		}
	}
	for _, in := range snap.GetInputs() {
		s.Inputs = append(s.Inputs, InputRef{ID: in.GetId(), ExecID: in.GetExecId(), Steered: in.GetSteered()})
	}
	if c := snap.GetActiveCall(); c != nil {
		s.ActiveCall = &ActiveCall{ID: c.GetCallId(), DeviceID: c.GetDeviceId(), StartedAt: fromTS(c.GetStartedAt()), streamID: c.GetStreamId()}
		if len(c.GetPendingToolRequests()) != 0 {
			s.pendingCallTools = make(map[string]*v2.Event, len(c.GetPendingToolRequests()))
			for _, e := range c.GetPendingToolRequests() {
				if e.GetId() != "" {
					s.pendingCallTools[e.GetId()] = e
				}
			}
		}
	}
	return s, nil
}
