package session

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshotcodec"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

// Equal 比较两个有效 Session 投影对应的快照是否完全一致（仅测试可见）。
func Equal(a, b *State) bool {
	sa, sb := a.Snapshot(), b.Snapshot()
	return sa != nil && sb != nil && proto.Equal(sa, sb)
}

func textBlocks(text string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: text}}}}
}

func cloneFixture(t testing.TB, n int) *State {
	t.Helper()
	st, err := Reduce(build(created(), requested("live"), attempt("live", 1)))
	if err != nil {
		t.Fatal(err)
	}
	var execs []Execution
	for _, exec := range st.Executions.All {
		execs = append(execs, *exec)
	}
	tracks := make(map[string]EffectTrack, n)
	st.Schedules = make(map[string]*Schedule, n)
	for i := range n {
		id := fmt.Sprintf("id-%d", i)
		execs = append(execs, Execution{ExecID: id, RootExecID: id, Status: ExecutionDone, ExactSnapshot: []byte("snapshot"), EffectIDs: []string{id}})
		tracks[id] = EffectTrack{
			Dispatched:        true,
			OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING,
			CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
		}
		st.Schedules[id] = &Schedule{Created: &v1.ScheduleCreated{ScheduleId: id}}
	}
	st.Executions = NewExecutionIndex(execs...)
	st.EffectStates = NewEffectIndex(tracks)
	if n > 0 {
		st.Schedules["id-0"].NextDue = time.Unix(100, 0)
	}
	return st
}

func cloneProposal() *v1.Event {
	return &v1.Event{
		Envelope: &v1.EventEnvelope{Mandatory: []*v1.MandatoryConstraint{{
			Kind: EffectDisclosuresConstraint, Version: 1, Value: []byte(`{"new":"e30="}`),
		}}},
		Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "live", ProposalId: "p", ExecEpoch: 1, StateRev: 1, ConsumedSeq: 3,
			EffectIds: []string{"new"}, ExactSnapshot: []byte("new snapshot"),
		}},
	}
}

func cloneDispatch(id string) *v1.Event {
	return &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		EffectId: id, AdapterId: "adapter", CapabilityVersion: "1",
	}}}
}

type snapshotRow struct {
	seq  uint64
	data []byte
}

// testSnapshots 在测试中包装 spi/memstore 快照，支持坏帧注入与存在性断言。
type testSnapshots struct {
	Snapshots
	mu      sync.Mutex
	corrupt map[string]snapshotRow
}

func newTestSnapshots() *testSnapshots {
	return &testSnapshots{
		Snapshots: memstore.New(memstore.Options{CanRepairSnapshot: CanRepairDecodedSnapshot}).CoreStores().Snapshots,
		corrupt:   map[string]snapshotRow{},
	}
}

func (s *testSnapshots) Get(ctx context.Context, id string) (*v1.SessionSnapshot, error) {
	s.mu.Lock()
	row, bad := s.corrupt[id]
	s.mu.Unlock()
	if bad {
		return snapshotcodec.Decode(row.data, id, row.seq)
	}
	return s.Snapshots.Get(ctx, id)
}

func (s *testSnapshots) Put(ctx context.Context, snap *v1.SessionSnapshot) error {
	if err := s.Snapshots.Put(ctx, snap); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.corrupt, snap.GetSessionId())
	s.mu.Unlock()
	return nil
}

func (s *testSnapshots) Delete(ctx context.Context, id string) error {
	s.mu.Lock()
	delete(s.corrupt, id)
	s.mu.Unlock()
	return s.Snapshots.Delete(ctx, id)
}

func (s *testSnapshots) Has(id string) bool {
	s.mu.Lock()
	_, bad := s.corrupt[id]
	s.mu.Unlock()
	if bad {
		return true
	}
	got, err := s.Snapshots.Get(context.Background(), id)
	return err == nil && got != nil
}

func (s *testSnapshots) CorruptSnapshot(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.corrupt[id] = snapshotRow{seq: 1, data: []byte{0xff}}
}

// NewTestSnapshots 供 session_test 外部包测试使用损坏帧注入。
func NewTestSnapshots() *testSnapshots { return newTestSnapshots() }

// TestCorruptSnapshotFallsBackToFullReplay 验证损坏或不兼容的快照字节按缓存未命中退回完整日志重放。
func TestCorruptSnapshotFallsBackToFullReplay(t *testing.T) {
	ctx := context.Background()
	log := memstore.New(memstore.Options{}).CoreStores().Log
	if _, err := log.Append(ctx, lifecycle.SessionOnly("s"), 0, nil, build(created(), requested("r1"))...); err != nil {
		t.Fatal(err)
	}
	snaps := newTestSnapshots()
	snaps.mu.Lock()
	snaps.corrupt["s"] = snapshotRow{seq: 1, data: []byte{0xff, 0xff, 0xff, 0x01, 0x02}}
	snaps.mu.Unlock()

	store := &Store{Log: log, Snapshots: snaps, SnapshotEvery: 100}
	st, err := store.Load(ctx, "s")
	if err != nil {
		t.Fatalf("Store.Load failed on corrupt snapshot instead of falling back: %v", err)
	}
	if st.Seq != 2 || st.Created == nil {
		t.Fatalf("unexpected fallback state: seq=%d created=%v", st.Seq, st.Created)
	}
}

func TestStoreDoesNotWritePendingScheduleSnapshot(t *testing.T) {
	due := timestamppb.New(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	evts := build(
		created(),
		&v1.Event{Payload: &v1.Event_ScheduleCreated{ScheduleCreated: &v1.ScheduleCreated{
			ScheduleId: "sc1", DueAt: due, Input: textBlocks("hi"), By: "end_user",
		}}},
		&v1.Event{Time: due, Payload: &v1.Event_ScheduleFired{ScheduleFired: &v1.ScheduleFired{
			ScheduleId: "sc1", ExecId: "exec_1", DueAt: due,
		}}},
	)
	st, err := Reduce(evts[:2])
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Apply(evts[2]); err != nil {
		t.Fatal(err)
	}
	snaps := newTestSnapshots()
	store := &Store{Snapshots: snaps}
	if err := store.putSnapshot(context.Background(), st); err == nil {
		t.Fatal("pending Fired snapshot accepted")
	}
	if snaps.Has(st.SessionID) {
		t.Fatal("pending Fired snapshot was persisted")
	}
}
