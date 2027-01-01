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
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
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

func TestUpdateExecutionSnapshot(t *testing.T) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_s"
	log := &executionSnapshotLog{Log: memlog.New()}
	snaps := &executionSnapshots{Snapshots: session.NewMemSnapshots(), t: t}
	store := &session.Store{Log: log, IDs: ids.Sequential("e"), Clock: clock.Real{}, Snapshots: snaps, SnapshotEvery: 8}
	effects, proposals, memTx := effect.NewMemWithTx(store.Clock, nil)
	baseTx := effect.NewMemSessionTx(memTx, effect.MemSessionTxConfig{
		Log:       store.Log,
		Waking:    store.Waking,
		Effects:   effects.Backend(),
		Proposals: proposals.Backend(),
	})
	var commitErr error
	s := Service{Store: store, ExecutionDependencies: ExecutionDependencies{
		Effects:          effects,
		ProposalReceipts: proposals,
		SessionTx: storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
			snaps.inTx = true
			defer func() { snaps.inTx = false }()
			res, err := baseTx.Transact(ctx, scope, fn)
			if err != nil {
				return storage.SessionCommitResult{}, err
			}
			if commitErr != nil {
				return storage.SessionCommitResult{}, commitErr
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
