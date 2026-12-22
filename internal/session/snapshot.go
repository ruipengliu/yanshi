package session

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// ProjectionVersion 是投影语义的版本。改动 Apply 或 State 的字段时必须递增：旧快照随之作废，
// 加载退回完整回放，因此快照永远不会与当前代码的投影结果不一致。
const ProjectionVersion = 50

// Snapshots 存放每个 Session 最新的投影快照。快照只是加速加载的缓存，删除或丢失都不影响正确性。
type Snapshots interface {
	// Get 返回最新快照；没有时返回 nil。
	Get(ctx context.Context, sessionID string) (*v1.SessionSnapshot, error)
	// Put 写入快照；已有更新（seq 更大）的快照时不变。
	Put(ctx context.Context, snap *v1.SessionSnapshot) error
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

// Snapshot 返回投影的快照。事件与消息是共享的不可变对象，快照写入前会被序列化，因此无需复制。
// 非提交边界返回 nil，Store 将其作为错误传播，绝不落盘。
func (s *State) Snapshot() *v1.SessionSnapshot {
	if s.pendingSchedule != nil {
		return nil
	}
	snap := &v1.SessionSnapshot{
		Version: ProjectionVersion, SessionId: s.SessionID, Seq: s.Seq, Created: s.Created, Agent: s.Agent, Closed: s.Closed,
		CreatedEnvelope: s.CreatedEnvelope, CompactedDisclosure: s.compactedDisclosure, RecalledDisclosure: s.recalledDisclosure,
		EffectDisclosures: s.EffectDisclosures, Compaction: s.Compaction, CompactedAt: s.CompactedAt, History: s.History, DelegatedRun: s.Delegated,
	}
	for key := range s.streamToolRequests {
		snap.StreamToolRequests = append(snap.StreamToolRequests, &v1.StreamToolRequestKey{
			StreamId: key.streamID, Generation: key.generation, ProviderToolCallId: key.providerToolCallID,
		})
	}
	slices.SortFunc(snap.StreamToolRequests, func(a, b *v1.StreamToolRequestKey) int {
		return cmp.Or(strings.Compare(a.GetStreamId(), b.GetStreamId()), cmp.Compare(a.GetGeneration(), b.GetGeneration()),
			strings.Compare(a.GetProviderToolCallId(), b.GetProviderToolCallId()))
	})
	for _, exec := range s.Executions {
		item := &v1.ExecutionSnapshot{
			ExecId: exec.ExecID, RootExecId: exec.RootExecID, BizVersion: exec.BizVersion, ExecEpoch: exec.ExecEpoch, StateRev: exec.StateRev,
			SourceRunId: exec.SourceRunID, CallBudget: proto.CloneOf(exec.CallBudget),
			ConsumedSeq: exec.ConsumedSeq, StartSeq: exec.StartSeq, ExactSnapshot: slices.Clone(exec.ExactSnapshot),
			ExactSnapshotRef: exec.ExactSnapshotRef, BizStateVersion: exec.BizStateVersion,
			Active: exec.Active, Status: string(exec.Status),
			ControlKind: exec.ControlKind, WaitEffectIds: slices.Clone(exec.WaitEffectIDs), EffectIds: slices.Clone(exec.EffectIDs), ResumeAt: ts(exec.ResumeAt), FailureCode: exec.FailureCode,
		}
		snap.Executions = append(snap.Executions, item)
	}
	slices.SortFunc(snap.Executions, func(a, b *v1.ExecutionSnapshot) int { return strings.Compare(a.GetExecId(), b.GetExecId()) })
	for id, dispatched := range s.DispatchedEffects {
		if dispatched {
			snap.DispatchedEffects = append(snap.DispatchedEffects, id)
		}
	}
	slices.Sort(snap.DispatchedEffects)
	for id, track := range s.EffectStates {
		snap.EffectStates = append(snap.EffectStates, &v1.EffectStateSnapshot{
			EffectId: id, OutcomeKnowledge: track.OutcomeKnowledge, CancelDisposition: track.CancelDisposition, OutcomeSeq: track.OutcomeSeq, Approval: track.Approval, Decision: track.Decision,
		})
	}
	slices.SortFunc(snap.EffectStates, func(a, b *v1.EffectStateSnapshot) int { return strings.Compare(a.GetEffectId(), b.GetEffectId()) })
	for id := range s.SupersededRuns {
		snap.SupersededRuns = append(snap.SupersededRuns, id)
	}
	for id := range s.SupersededCardCalls {
		snap.SupersededCardCalls = append(snap.SupersededCardCalls, id)
	}
	slices.Sort(snap.SupersededRuns)
	slices.Sort(snap.SupersededCardCalls)
	for _, item := range s.Schedules {
		snap.Schedules = append(snap.Schedules, &v1.ScheduleSnapshot{Created: item.Created, Envelope: item.Envelope, Last: ts(item.Last), NextDue: ts(item.NextDue)})
	}
	slices.SortFunc(snap.Schedules, func(a, b *v1.ScheduleSnapshot) int {
		return strings.Compare(a.GetCreated().GetScheduleId(), b.GetCreated().GetScheduleId())
	})
	for _, r := range s.Runs {
		rs := &v1.RunSnapshot{
			Id: r.ID, Status: int32(r.Status), RequestedAt: ts(r.RequestedAt), Attempt: r.Attempt, LiveEndpoint: r.LiveEndpoint,
			Takeovers: int32(r.Takeovers), StalledTakeovers: int32(r.StalledTakeovers), Turns: int32(r.Turns),
			Recall: r.Recall, Recalled: r.Recalled, SuspendReason: r.SuspendReason, SuspendedUntil: ts(r.SuspendedUntil),
			ModerationWaits: int32(r.ModerationWaits), ModerationWaitSince: ts(r.ModerationWaitSince),
			Compactions: int32(r.Compactions), OutputTokens: r.OutputTokens, Resume: r.Resume, Decisions: r.Decisions,
			FromBackground: r.FromBackground, Request: r.Request, RequestedSeq: r.RequestedSeq, Steered: r.Steered,
			LoopState: r.LoopState, LoopStateVersion: r.LoopStateVersion,
		}
		for _, c := range r.Calls {
			cs := &v1.CallSnapshot{Call: c.Call, StartedAttempts: c.StartedAttempts, NodeId: c.NodeID, Deadline: ts(c.Deadline), Done: c.Done,
				DispatchedAt: ts(c.DispatchedAt), Background: c.Background, StartedReadOnly: c.StartedReadOnly,
				SourceConsumedSeq: c.SourceConsumedSeq, SourceBindingSha256: c.SourceBindingSHA256}
			if a := c.Approval; a != nil {
				cs.Approval = &v1.ApprovalSnapshot{Summary: a.Summary, Deadline: ts(a.Deadline), Decided: a.Decided, Approved: a.Approved}
			}
			rs.Calls = append(rs.Calls, cs)
		}
		snap.Runs = append(snap.Runs, rs)
	}
	for _, p := range s.Past {
		snap.PastRuns = append(snap.PastRuns, &v1.PastRunSnapshot{Id: p.ID, Status: int32(p.Status), RequestedAt: ts(p.RequestedAt),
			Attempt: p.Attempt, Turns: int32(p.Turns), FromBackground: p.FromBackground})
	}
	for _, b := range s.Background {
		snap.Background = append(snap.Background, &v1.BackgroundCallSnapshot{CallId: b.CallID, RunId: b.RunID, NodeId: b.NodeID,
			Capability: b.Capability, Deadline: ts(b.Deadline)})
	}
	slices.SortFunc(snap.Background, func(a, b *v1.BackgroundCallSnapshot) int { return strings.Compare(a.GetCallId(), b.GetCallId()) })
	for id := range s.callIDsOld {
		snap.CallIds = append(snap.CallIds, id)
	}
	for id := range s.callIDs {
		snap.CallIds = append(snap.CallIds, id)
	}
	slices.Sort(snap.CallIds)
	for _, in := range s.Inputs {
		snap.Inputs = append(snap.Inputs, &v1.InputSnapshot{Id: in.ID, RunId: in.RunID, Steered: in.Steered, Answered: in.Answered})
	}
	if c := s.ActiveCall; c != nil {
		snap.ActiveCall = &v1.ActiveCallSnapshot{
			CallId: c.ID, DeviceId: c.DeviceID, StartedAt: ts(c.StartedAt), StreamId: c.streamID,
			PendingToolRequests: s.PendingCallToolRequests(""),
		}
	}
	return snap
}

// FromSnapshot 由快照恢复投影；版本不符时返回错误，调用方应退回完整回放。
func FromSnapshot(snap *v1.SessionSnapshot) (*State, error) {
	if snap.GetVersion() != ProjectionVersion {
		return nil, fmt.Errorf("snapshot version %d, projection version %d", snap.GetVersion(), ProjectionVersion)
	}
	s := &State{
		SessionID: snap.GetSessionId(), Seq: snap.GetSeq(), Created: snap.GetCreated(), Agent: snap.GetAgent(), Closed: snap.GetClosed(),
		CreatedEnvelope: snap.GetCreatedEnvelope(), compactedDisclosure: snap.GetCompactedDisclosure(), recalledDisclosure: snap.GetRecalledDisclosure(),
		EffectDisclosures: maps.Clone(snap.GetEffectDisclosures()), Compaction: snap.GetCompaction(), CompactedAt: snap.GetCompactedAt(), History: snap.GetHistory(),
		Delegated: snap.GetDelegatedRun(), callIDsOld: map[string]bool{},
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
				ExecID: exec.GetExecId(), RootExecID: root, BizVersion: exec.GetBizVersion(), ExecEpoch: exec.GetExecEpoch(),
				SourceRunID: exec.GetSourceRunId(), CallBudget: proto.CloneOf(exec.GetCallBudget()),
				StateRev: exec.GetStateRev(), ConsumedSeq: exec.GetConsumedSeq(), StartSeq: exec.GetStartSeq(), ExactSnapshot: slices.Clone(exec.GetExactSnapshot()),
				ExactSnapshotRef: exec.GetExactSnapshotRef(), BizStateVersion: exec.GetBizStateVersion(),
				Active: exec.GetActive(), Status: ExecutionStatus(exec.GetStatus()),
				ControlKind: exec.GetControlKind(), WaitEffectIDs: slices.Clone(exec.GetWaitEffectIds()), EffectIDs: slices.Clone(exec.GetEffectIds()), ResumeAt: fromTS(exec.GetResumeAt()), FailureCode: exec.GetFailureCode(),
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
		s.setEffectTrack(track.GetEffectId(), EffectTrack{track.GetApproval(), track.GetDecision(), track.GetOutcomeKnowledge(), track.GetCancelDisposition(), track.GetOutcomeSeq()})
	}
	if len(snap.GetSupersededRuns()) > 0 {
		s.SupersededRuns = map[string]bool{}
		for _, id := range snap.GetSupersededRuns() {
			s.SupersededRuns[id] = true
		}
	}
	if len(snap.GetSupersededCardCalls()) > 0 {
		s.SupersededCardCalls = map[string]bool{}
		for _, id := range snap.GetSupersededCardCalls() {
			s.SupersededCardCalls[id] = true
		}
	}
	for _, item := range snap.GetSchedules() {
		if s.Schedules == nil {
			s.Schedules = map[string]*Schedule{}
		}
		s.Schedules[item.GetCreated().GetScheduleId()] = &Schedule{Created: item.GetCreated(), Envelope: item.GetEnvelope(), Last: fromTS(item.GetLast()), NextDue: fromTS(item.GetNextDue())}
	}
	for _, p := range snap.GetPastRuns() {
		s.Past = append(s.Past, RunSummary{ID: p.GetId(), Status: RunStatus(p.GetStatus()), RequestedAt: fromTS(p.GetRequestedAt()),
			Attempt: p.GetAttempt(), Turns: int(p.GetTurns()), FromBackground: p.GetFromBackground()})
	}
	for _, b := range snap.GetBackground() {
		if s.Background == nil {
			s.Background = map[string]*BackgroundCall{}
		}
		s.Background[b.GetCallId()] = &BackgroundCall{CallID: b.GetCallId(), RunID: b.GetRunId(), NodeID: b.GetNodeId(),
			Capability: b.GetCapability(), Deadline: fromTS(b.GetDeadline())}
	}
	for _, rs := range snap.GetRuns() {
		r := &Run{
			ID: rs.GetId(), Status: RunStatus(rs.GetStatus()), RequestedAt: fromTS(rs.GetRequestedAt()), Attempt: rs.GetAttempt(),
			LiveEndpoint: rs.GetLiveEndpoint(), Takeovers: int(rs.GetTakeovers()), StalledTakeovers: int(rs.GetStalledTakeovers()),
			Turns: int(rs.GetTurns()), Recall: rs.GetRecall(), Recalled: rs.GetRecalled(),
			SuspendReason: rs.GetSuspendReason(), SuspendedUntil: fromTS(rs.GetSuspendedUntil()),
			ModerationWaits: int(rs.GetModerationWaits()), ModerationWaitSince: fromTS(rs.GetModerationWaitSince()),
			Compactions: int(rs.GetCompactions()), OutputTokens: rs.GetOutputTokens(), Resume: rs.GetResume(),
			Decisions: rs.GetDecisions(), FromBackground: rs.GetFromBackground(),
			Request: rs.GetRequest(), RequestedSeq: rs.GetRequestedSeq(), Steered: rs.GetSteered(),
			LoopState: rs.GetLoopState(), LoopStateVersion: rs.GetLoopStateVersion(),
		}
		for _, cs := range rs.GetCalls() {
			c := &Call{Call: cs.GetCall(), StartedAttempts: cs.GetStartedAttempts(), NodeID: cs.GetNodeId(), Deadline: fromTS(cs.GetDeadline()), Done: cs.GetDone(),
				DispatchedAt: fromTS(cs.GetDispatchedAt()), Background: cs.GetBackground(), StartedReadOnly: cs.GetStartedReadOnly(),
				SourceConsumedSeq: cs.GetSourceConsumedSeq(), SourceBindingSHA256: cs.GetSourceBindingSha256()}
			if a := cs.GetApproval(); a != nil {
				c.Approval = &Approval{Summary: a.GetSummary(), Deadline: fromTS(a.GetDeadline()), Decided: a.GetDecided(), Approved: a.GetApproved()}
			}
			r.Calls = append(r.Calls, c)
		}
		s.Runs = append(s.Runs, r)
	}
	for _, id := range snap.GetCallIds() {
		s.callIDsOld[id] = true
	}
	for _, in := range snap.GetInputs() {
		s.Inputs = append(s.Inputs, InputRef{ID: in.GetId(), RunID: in.GetRunId(), Steered: in.GetSteered(), Answered: in.GetAnswered()})
	}
	if c := snap.GetActiveCall(); c != nil {
		// 缺少流标识的旧快照可能把通话尾段混入历史，须由 Store 从日志重建。
		if c.GetStreamId() == "" && slices.ContainsFunc(s.History, func(e *v1.Event) bool { return e.GetCallStarted() != nil }) {
			return nil, fmt.Errorf("snapshot uses legacy active call history")
		}
		s.ActiveCall = &ActiveCall{ID: c.GetCallId(), DeviceID: c.GetDeviceId(), StartedAt: fromTS(c.GetStartedAt()), streamID: c.GetStreamId()}
		if pending := c.GetPendingToolRequests(); len(pending) > 0 {
			s.pendingCallTools = make(map[string]*v1.Event, len(pending))
			var lastSeq uint64
			for _, fact := range pending {
				f := fact.GetStreamToolRequested()
				key := streamToolRequestKey{f.GetStreamId(), f.GetGeneration(), f.GetProviderToolCallId()}
				_, seen := s.streamToolRequests[key]
				if !seen || key.streamID == "" || key.streamID != c.GetStreamId() || fact.GetId() == "" ||
					fact.GetSeq() <= lastSeq || fact.GetSeq() > s.Seq || fact.GetSessionId() != s.SessionID {
					return nil, fmt.Errorf("snapshot has invalid pending call tool")
				}
				s.pendingCallTools[fact.GetId()] = fact
				lastSeq = fact.GetSeq()
			}
		}
	}
	return s, nil
}

// Equal 报告两个投影是否相同（按快照的确定性序列化比较），用于测试与模拟检查快照的正确性。
func Equal(a, b *State) bool {
	opts := proto.MarshalOptions{Deterministic: true}
	xs, ys := a.Snapshot(), b.Snapshot()
	if xs == nil || ys == nil {
		return false
	}
	x, err1 := opts.Marshal(xs)
	y, err2 := opts.Marshal(ys)
	return err1 == nil && err2 == nil && string(x) == string(y)
}
