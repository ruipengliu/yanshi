package session

import (
	"context"
	"errors"
	"math"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type (
	State           = core.State
	InputRef        = core.InputRef
	ExecutionStatus = core.ExecutionStatus
	Execution       = core.Execution
	ExecutionIndex  = core.ExecutionIndex
	EffectTrack     = core.EffectTrack
	EffectIndex     = core.EffectIndex
	Schedule        = core.Schedule
	Provenance      = core.Provenance
	Piece           = core.Piece
)

const (
	MaxRecentInputs                = core.MaxRecentInputs
	MaxExactSnapshotBytes          = core.MaxExactSnapshotBytes
	MaxSchedules                   = core.MaxSchedules
	DeviceContextSchemaURI         = core.DeviceContextSchemaURI
	InheritedDisclosureConstraint  = core.InheritedDisclosureConstraint
	EffectDisclosuresConstraint    = core.EffectDisclosuresConstraint
	ProjectionVersion              = core.ProjectionVersion
	MinCompatibleProjectionVersion = core.MinCompatibleProjectionVersion

	ExecutionRunning     = core.ExecutionRunning
	ExecutionWaiting     = core.ExecutionWaiting
	ExecutionDone        = core.ExecutionDone
	ExecutionFailed      = core.ExecutionFailed
	ExecutionInterrupted = core.ExecutionInterrupted
	ExecutionClosed      = core.ExecutionClosed

	FromUser     = core.FromUser
	FromOther    = core.FromOther
	FromExternal = core.FromExternal
	FromRelay    = core.FromRelay
	FromSchedule = core.FromSchedule
)

var (
	Reduce                   = core.Reduce
	DelegatedInputID         = core.DelegatedInputID
	NewExecutionIndex        = core.NewExecutionIndex
	NewEffectIndex           = core.NewEffectIndex
	ScheduleInputID          = core.ScheduleInputID
	TaintFromEnvelope        = core.TaintFromEnvelope
	TaintEnvelope            = core.TaintEnvelope
	EventArtifactRefs        = core.EventArtifactRefs
	CanRepairDecodedSnapshot = core.CanRepairDecodedSnapshot
	FromSnapshot             = core.FromSnapshot
	fromSnapshotInRange      = core.FromSnapshotInRange
)

func DecisionFromCore(d core.Decision) Decision {
	return Decision{Events: d.Events, Wake: d.Wake, PreserveEventID: d.PreserveEventID}
}

func LifecycleScope(st *State) lifecycle.Scope {
	return lifecycle.Scope{SessionID: st.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()}
}

func WorkClass(st *State) workqueue.Class {
	if st == nil {
		return workqueue.Class{Priority: workqueue.Interactive}
	}
	var w workqueue.Work
	if a := st.Active(); a != nil {
		turns := math.MaxInt
		if a.StateRev <= math.MaxInt {
			turns = int(a.StateRev)
		}
		w = workqueue.Work{Turns: turns, Resume: a.Resume}
	}
	return workqueue.Classify(st.Created.GetBusinessLine(), w)
}

func DecisionDisclosure(ctx context.Context, st *State, eval *policy.Evaluator) (policy.DisclosureRequest, error) {
	return RelayDisclosure(ctx, st, st.Target.GetTargetId(), eval)
}

func RelayDisclosure(ctx context.Context, st *State, recipient string, eval *policy.Evaluator) (policy.DisclosureRequest, error) {
	bl := st.Created.GetBusinessLine()
	dest := bl + "/" + recipient
	req := st.ExternalDisclosure(dest)
	if eval != nil {
		allowed, err := eval.CheckRelay(ctx, bl, st.Created.GetEndUser(), st.SessionID, dest)
		if err != nil {
			return policy.DisclosureRequest{}, &policy.DisclosureFailure{Cause: err}
		}
		if allowed {
			req.AllowUntrusted = true
			req.AllowedLabels = []string{policy.UntrustedExternal}
		}
	}
	return req, nil
}

// EffectDisclosure 沿提案位置读取已结算效果的披露证据。位置只用于定位，
// 还须核对会话、执行、效果与声明的批次，调用方继续校验摘要和来源。
func EffectDisclosure(ctx context.Context, st *State, log eventlog.Log, id string) ([]byte, error) {
	track := st.EffectStates.Get(id)
	if len(track.DisclosureBytes()) > 0 || track.DisclosureSeq() == 0 {
		return track.DisclosureBytes(), nil
	}
	seq := track.DisclosureSeq()
	if seq > st.Seq || log == nil || track.OwnerID() == "" {
		return nil, errors.New("session: invalid disclosure reference")
	}
	rows, err := log.Read(ctx, st.SessionID, seq-1, 1)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || rows[0].GetSessionId() != st.SessionID || rows[0].GetSeq() != seq {
		return nil, errors.New("session: missing disclosure proposal")
	}
	e := rows[0]
	proposal := e.GetProposalAccepted()
	if proposal.GetExecId() != track.OwnerID() || !slices.Contains(proposal.GetEffectIds(), id) {
		return nil, errors.New("session: mismatched disclosure proposal")
	}
	records, err := core.ProposalDisclosures(e, proposal)
	if err != nil || len(records[id]) == 0 {
		return nil, errors.New("session: missing disclosure")
	}
	return records[id], nil
}

// ErrSnapshotCorrupt 表示快照缓存字节损坏或与当前协议不兼容，读取方可按缓存未命中退回完整日志重放。
var ErrSnapshotCorrupt = snapshotcodec.ErrCorrupt

// Snapshots 存放每个 Session 最新的投影快照缓存（不是事实源）。
type Snapshots = storage.SnapshotStore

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
