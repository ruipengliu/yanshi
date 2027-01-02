package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type executionSnapshotLog struct {
	eventlog.Log
	after []uint64
	read  int
}

func (l *executionSnapshotLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	events, err := l.Log.Read(ctx, sid, after, limit)
	l.after = append(l.after, after)
	l.read += len(events)
	return events, err
}

type executionSnapshots struct {
	session.Snapshots
	t    *testing.T
	inTx bool
	puts []uint64
}

func (s *executionSnapshots) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	if s.inTx {
		s.t.Fatal("Snapshots.Put inside ExecutionTransaction")
	}
	s.puts = append(s.puts, snap.GetSeq())
	return s.Snapshots.Put(ctx, snap)
}

type observingView struct {
	storage.SessionView
	log *executionSnapshotLog
}

func (v observingView) ReadEvents(ctx context.Context, after uint64, limit int) ([]*v1.Event, error) {
	events, err := v.SessionView.ReadEvents(ctx, after, limit)
	if err == nil {
		v.log.after = append(v.log.after, after)
		v.log.read += len(events)
	}
	return events, err
}

func (v observingView) LoadProjection(ctx context.Context, includeSnapshot, skipIfDeleted bool) (storage.LogProjection, error) {
	proj, err := v.SessionView.LoadProjection(ctx, includeSnapshot, skipIfDeleted)
	if err == nil {
		after := uint64(0)
		if proj.Snapshot != nil && proj.Snapshot.GetSeq() > 0 {
			after = proj.Snapshot.GetSeq() - 1
		}
		v.log.after = append(v.log.after, after)
		v.log.read += len(proj.Events)
	}
	return proj, err
}

func TestUpdateExecutionSnapshot(t *testing.T) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_s"
	cores := memstore.New(memstore.Options{}).CoreStores()
	log := &executionSnapshotLog{Log: cores.Log}
	snaps := &executionSnapshots{Snapshots: cores.Snapshots, t: t}
	store := &session.Store{Log: log, SessionTx: cores.SessionTx, IDs: ids.Sequential("e"), Clock: clock.Real{}, Snapshots: snaps, SnapshotEvery: 8}
	effects := effect.NewLedger(cores.Effects, store.Clock, cores.Deletions)
	proposals := effect.NewProposals(cores.Effects, store.Clock, cores.Deletions)
	baseTx := cores.SessionTx
	var commitErr error
	s := Service{Store: store, ExecutionDependencies: ExecutionDependencies{
		Effects:          effects,
		ProposalReceipts: proposals,
		SessionTx: storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
			snaps.inTx = true
			defer func() { snaps.inTx = false }()
			res, err := baseTx.Transact(ctx, scope, func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
				c, err := fn(ctx, observingView{SessionView: view, log: log})
				if err != nil {
					return storage.SessionCommit{}, err
				}
				if commitErr != nil {
					return storage.SessionCommit{}, commitErr
				}
				return c, nil
			})
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			return res, nil
		}),
	}}

	input := func() *v1.Event {
		return &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec", Steered: true}}}
	}
	events := []*v1.Event{
		{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "u", Target: &v1.TargetRef{TargetId: "t"}}}},
		{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 1, BizVersion: "v1"}}},
	}
	for len(events) < 512 {
		events = append(events, input())
	}
	if err := store.Commit(ctx, &session.State{SessionID: sid}, events...); err != nil {
		t.Fatal(err)
	}
	noOp := func(context.Context, storage.SessionView, *session.State) (txPlan, error) {
		return txPlan{}, nil
	}
	// 已过阈值。即使回调成功，事务未成功也不能写回。
	commitErr = errors.New("rollback")
	if err := s.updateExecution(ctx, sid, noOp); !errors.Is(err, commitErr) || len(snaps.puts) != 0 {
		t.Fatalf("rollback = %v, puts = %v", err, snaps.puts)
	}
	commitErr = nil
	if err := s.updateExecution(ctx, sid, noOp); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(snaps.puts, []uint64{512}) {
		t.Fatalf("initial snapshot writes = %v", snaps.puts)
	}

	// 后续没有普通 Load，仅靠执行提交跨越阈值。第九次应命中新锚点。
	for i := range 9 {
		full, err := eventlog.ReadAll(ctx, log.Log, sid, 0)
		if err != nil {
			t.Fatal(err)
		}
		want, err := session.Reduce(full)
		if err != nil {
			t.Fatal(err)
		}
		log.after, log.read = nil, 0
		err = s.updateExecution(ctx, sid, func(_ context.Context, _ storage.SessionView, st *session.State) (txPlan, error) {
			if !proto.Equal(st.Snapshot(), want.Snapshot()) {
				t.Fatalf("state at %d differs from full replay", want.Seq)
			}
			return txPlan{Decision: session.Decision{Events: []*v1.Event{input()}}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(log.after, []uint64{uint64(511 + i/8*8)}) || log.read != 1+i%8 {
			t.Fatalf("seq=%d, after=%v, read=%d", want.Seq, log.after, log.read)
		}
		t.Logf("seq=%d, after=%d, read=%d", want.Seq, log.after[0], log.read)
	}
	if !slices.Equal(snaps.puts, []uint64{512, 520}) {
		t.Fatalf("snapshot writes = %v", snaps.puts)
	}
	if err := log.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	err := s.updateExecution(ctx, sid, func(context.Context, storage.SessionView, *session.State) (txPlan, error) {
		t.Fatal("deleted session reached decide")
		return txPlan{}, nil
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted session = %v", err)
	}
}
