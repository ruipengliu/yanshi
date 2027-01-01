package session

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// ProjectionVersion 是投影语义的当前写入版本。改动 Apply 或 State 的字段时必须递增。
// MinCompatibleProjectionVersion 是允许直接读取（免全量日志重放）的最低兼容快照版本；
// 仅当新版本快照格式向后兼容（N-1 可由新代码无损恢复）时保持为 N-1，破坏性变更时与 ProjectionVersion 对齐。
const (
	ProjectionVersion              = 62
	MinCompatibleProjectionVersion = 62
)

// ErrSnapshotCorrupt 表示快照缓存字节损坏或与当前协议不兼容，读取方可按缓存未命中退回完整日志重放。
var ErrSnapshotCorrupt = snapshotcodec.ErrCorrupt

// Snapshots 存放每个 Session 最新的投影快照缓存（不是事实源）。
type Snapshots = storage.SnapshotStore

// CanRepairDecodedSnapshot checks whether next may repair an existing decoded snapshot at the same seq.
func CanRepairDecodedSnapshot(old, next *v1.SessionSnapshot) bool {
	if next.GetVersion() != ProjectionVersion || next.GetCreated().GetBusinessLine() == "" || next.GetCreated().GetEndUser() == "" {
		return false
	}
	if old != nil {
		if old.GetVersion() > ProjectionVersion {
			return false
		}
		if old.GetVersion() == ProjectionVersion && old.GetCreated() != nil {
			if _, err := FromSnapshot(old); err == nil {
				return false
			}
		}
	}
	_, err := FromSnapshot(next)
	return err == nil
}

// CanRepairSnapshot 仅用于同序号冲突。旧进程不能覆盖新版本，兼容旧版（N-1）可原地升级到新版，重放结果也必须能再次恢复。
func CanRepairSnapshot(data []byte, next *v1.SessionSnapshot) bool {
	if next.GetVersion() != ProjectionVersion || next.GetCreated().GetBusinessLine() == "" || next.GetCreated().GetEndUser() == "" {
		return false
	}
	old, err := snapshotcodec.Decode(data, next.GetSessionId(), next.GetSeq())
	if err != nil {
		old = nil
	}
	return CanRepairDecodedSnapshot(old, next)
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

// Snapshot 返回投影快照。非提交边界返回 nil。
func (s *State) Snapshot() *v1.SessionSnapshot {
	if s.pendingSchedule != nil {
		return nil
	}
	snap := &v1.SessionSnapshot{
		Version:             ProjectionVersion,
		SessionId:           s.SessionID,
		Seq:                 s.Seq,
		Created:             s.Created,
		Closed:              s.Closed,
		Target:              s.Target,
		CreatedEnvelope:     s.CreatedEnvelope,
		CompactedDisclosure: s.compactedDisclosure,
		History:             s.ContextFacts,
		DelegatedExecId:     s.DelegatedExecID,
	}
	snap.Executions = make([]*v1.ExecutionSnapshot, 0, s.Executions.Len())
	for _, exec := range s.Executions.All {
		snap.Executions = append(snap.Executions, &v1.ExecutionSnapshot{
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
			SuspendReason:    exec.SuspendReason,
			SuspendedUntil:   ts(exec.SuspendedUntil),
			Resume:           exec.Resume,
		})
	}
	snap.EffectStates = make([]*v1.EffectStateSnapshot, 0, s.EffectStates.Len())
	for id, track := range s.EffectStates.All {
		if track.Dispatched {
			snap.DispatchedEffects = append(snap.DispatchedEffects, id)
		}
		if track.disclosure != nil && !track.archiveDisclosure() {
			if snap.EffectDisclosures == nil {
				snap.EffectDisclosures = make(map[string][]byte)
			}
			snap.EffectDisclosures[id] = slices.Clone(track.disclosure)
		}
		snap.EffectStates = append(snap.EffectStates, &v1.EffectStateSnapshot{
			EffectId:          id,
			DisclosureSeq:     track.disclosureSeq,
			OutcomeKnowledge:  track.OutcomeKnowledge,
			CancelDisposition: track.CancelDisposition,
			OutcomeSeq:        track.OutcomeSeq,
			Approval:          track.Approval,
			Decision:          track.Decision,
		})
	}
	for id := range s.SupersededExecs {
		snap.SupersededExecs = append(snap.SupersededExecs, id)
	}
	slices.Sort(snap.SupersededExecs)
	for _, item := range s.Schedules {
		snap.Schedules = append(snap.Schedules, &v1.ScheduleSnapshot{
			Created: item.Created, Envelope: item.Envelope, NextDue: ts(item.NextDue),
		})
	}
	slices.SortFunc(snap.Schedules, func(a, b *v1.ScheduleSnapshot) int {
		return strings.Compare(a.GetCreated().GetScheduleId(), b.GetCreated().GetScheduleId())
	})
	if len(s.Inputs) > 0 {
		snap.Inputs = make([]*v1.InputSnapshot, 0, len(s.Inputs))
	}
	for _, in := range s.Inputs {
		snap.Inputs = append(snap.Inputs, &v1.InputSnapshot{Id: in.ID, ExecId: in.ExecID, Steered: in.Steered})
	}
	return snap
}

// FromSnapshot 由快照恢复投影；版本超出兼容窗口时返回错误，调用方退回完整回放。
func FromSnapshot(snap *v1.SessionSnapshot) (*State, error) {
	return fromSnapshotInRange(snap, MinCompatibleProjectionVersion, ProjectionVersion)
}

func fromSnapshotInRange(snap *v1.SessionSnapshot, minVersion, maxVersion uint32) (*State, error) {
	if v := snap.GetVersion(); v < minVersion || v > maxVersion {
		return nil, fmt.Errorf("snapshot version %d, compatible range [%d,%d]", v, minVersion, maxVersion)
	}
	if len(snap.GetInputs()) > MaxRecentInputs {
		return nil, errors.New("snapshot exceeds recent input window")
	}
	s := &State{
		SessionID:           snap.GetSessionId(),
		Seq:                 snap.GetSeq(),
		Created:             snap.GetCreated(),
		Closed:              snap.GetClosed(),
		Target:              snap.GetTarget(),
		CreatedEnvelope:     snap.GetCreatedEnvelope(),
		compactedDisclosure: snap.GetCompactedDisclosure(),
		ContextFacts:        snap.GetHistory(),
		DelegatedExecID:     snap.GetDelegatedExecId(),
		cachedTaint:         new(atomic.Pointer[taintCache]),
	}
	effects, err := restoreEffects(snap)
	if err != nil {
		return nil, err
	}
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
		record := &Execution{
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
			SuspendReason:    exec.GetSuspendReason(),
			SuspendedUntil:   fromTS(exec.GetSuspendedUntil()),
			Resume:           exec.GetResume(),
		}
		if record.ExecID == "" || s.Executions.load(record.ExecID, record) {
			return nil, errors.New("snapshot has missing or duplicate execution id")
		}
		s.Executions.indexRecord(record, nil)
		var work doneEffects
		for _, id := range record.EffectIDs {
			tr := effects[id]
			if tr == nil || tr.ownerID != "" {
				return nil, errors.New("snapshot has missing or duplicate effect owner")
			}
			tr.ownerID = record.ExecID
			if record.Status == ExecutionDone {
				work.observe(tr, record.ConsumedSeq)
			}
		}
		for _, id := range record.WaitEffectIDs {
			if effects[id] == nil {
				return nil, errors.New("snapshot waits for unknown effect")
			}
		}
		switch {
		case work.pending:
			s.Executions.pending.load(record.ExecID, record)
		case work.failed:
			s.Executions.failed.load(record.ExecID, record)
		}
	}
	for _, tr := range snap.GetEffectStates() {
		id := tr.GetEffectId()
		track := effects[id]
		if track.disclosureSeq > 0 && (track.disclosureSeq > s.Seq || track.ownerID == "" ||
			(track.OutcomeSeq != 0 && track.OutcomeSeq <= track.disclosureSeq) ||
			(len(track.disclosure) == 0 && !track.archiveDisclosure())) {
			return nil, errors.New("snapshot has invalid disclosure reference")
		}
		s.EffectStates.items.load(id, track)
	}
	if len(snap.GetSupersededExecs()) > 0 {
		s.SupersededExecs = make(map[string]bool, len(snap.GetSupersededExecs()))
		for _, id := range snap.GetSupersededExecs() {
			s.SupersededExecs[id] = true
		}
	}
	if n := len(snap.GetSchedules()); n != 0 {
		s.Schedules = make(map[string]*Schedule, n)
	}
	for _, item := range snap.GetSchedules() {
		s.Schedules[item.GetCreated().GetScheduleId()] = &Schedule{
			Created: item.GetCreated(), Envelope: item.GetEnvelope(), NextDue: fromTS(item.GetNextDue()),
		}
	}
	if n := len(snap.GetInputs()); n > 0 {
		s.Inputs = make([]InputRef, 0, n)
	}
	for _, in := range snap.GetInputs() {
		s.Inputs = append(s.Inputs, InputRef{ID: in.GetId(), ExecID: in.GetExecId(), Steered: in.GetSteered()})
	}
	return s, nil
}

// 恢复时用一张临时表核对派发、披露与执行归属，验证后再按快照顺序装入只读索引。
func restoreEffects(snap *v1.SessionSnapshot) (map[string]*EffectTrack, error) {
	effects := make(map[string]*EffectTrack, len(snap.GetEffectStates()))
	for _, track := range snap.GetEffectStates() {
		id := track.GetEffectId()
		if id == "" || effects[id] != nil {
			return nil, errors.New("snapshot has missing or duplicate effect id")
		}
		effects[id] = &EffectTrack{
			Approval: track.GetApproval(), Decision: track.GetDecision(),
			OutcomeKnowledge: track.GetOutcomeKnowledge(), CancelDisposition: track.GetCancelDisposition(),
			OutcomeSeq:    track.GetOutcomeSeq(),
			disclosureSeq: track.GetDisclosureSeq(),
		}
	}
	for _, id := range snap.GetDispatchedEffects() {
		tr := effects[id]
		if tr == nil || tr.Dispatched {
			return nil, errors.New("snapshot has missing or duplicate dispatch id")
		}
		tr.Dispatched = true
	}
	for id, disclosure := range snap.GetEffectDisclosures() {
		tr := effects[id]
		if tr == nil {
			return nil, errors.New("snapshot discloses unknown effect")
		}
		tr.disclosure = slices.Clone(disclosure)
	}
	return effects, nil
}
