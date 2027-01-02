package session

import (
	"context"
	"fmt"
	"os"
	"testing"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func benchState(b *testing.B, execs int) *State {
	var evs []*v1.Event
	evs = append(evs, created())
	for i := range execs {
		id := fmt.Sprintf("r%d", i)
		done := completed(id, 1)
		done.GetProposalAccepted().ConsumedSeq = uint64(len(evs) + 2)
		evs = append(evs, requested(id), attempt(id, 1), done)
	}
	evs = append(evs, requested("live"), attempt("live", 1))
	st, err := Reduce(build(evs...))
	if err != nil {
		b.Fatal(err)
	}
	return st
}

// BenchmarkCheck：每次提交的校验代价不应随已结束执行数量显著增长。
func BenchmarkCheck(b *testing.B) {
	for _, n := range []int{10, 100, 1000, 10000} {
		st := benchState(b, n)
		payload := &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "live", ExecEpoch: 1, ProposalId: "p", StateRev: 1, ConsumedSeq: st.Seq - 1,
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
		}}
		b.Run(fmt.Sprint(n, "execs"), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if err := st.Check(&v1.Event{SessionId: "ses_v1_000_000_s", Payload: payload}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// 历史输入分别绑定可撤回来源，长会话不应在每条事件上重新复制此前所有来源。
func BenchmarkSessionTaintContext(b *testing.B) {
	for _, n := range []int{1, 32, 256, 1024} {
		st := &State{Created: &v1.SessionCreated{BusinessLine: "shop"}}
		for i := range n {
			id := fmt.Sprintf("input-%06d", n-i)
			st.ContextFacts = append(st.ContextFacts,
				&v1.Event{Envelope: &v1.EventEnvelope{BusinessLine: "shop", Provenance: v1.Provenance_PROVENANCE_USER_DIRECT},
					Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: id, InputId: id, Input: textBlocks("用户输入")}}},
				&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
					Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: id}},
				}}},
			)
		}
		b.Run(fmt.Sprint(n, "inputs"), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if len(st.SessionTaintContext().Sources) != n {
					b.Fatal("输入来源丢失")
				}
			}
		})
	}
}

// commitBenchTx 省去网络和序列化，只测一次成功提交的投影、校验和信封组装。
type commitBenchTx struct{}

func (commitBenchTx) Transact(ctx context.Context, _ storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	commit, err := fn(ctx, nil)
	if err != nil {
		return storage.SessionCommitResult{}, err
	}
	if len(commit.Outbox) != 1 || commit.Outbox[0].Kind != outbox.ExecutionCompleted {
		return storage.SessionCommitResult{}, fmt.Errorf("missing completion envelope")
	}
	return storage.SessionCommitResult{HeadSeq: commit.ExpectedSeq + uint64(len(commit.Events))}, nil
}

func BenchmarkCommitProjection(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(n, "execs"), func(b *testing.B) {
			base := benchState(b, n)
			store := Store{SessionTx: commitBenchTx{}, IDs: ids.Sequential("e"), Clock: clock.Real{}}
			b.ReportAllocs()
			for b.Loop() {
				st := base.Clone()
				e := completed("live", 1)
				e.GetProposalAccepted().ConsumedSeq = st.Seq - 1
				if err := store.Commit(b.Context(), st, e); err != nil {
					b.Fatal(err)
				}
				if st.Seq != base.Seq+1 || st.Executions.Get("live").Active {
					b.Fatal("invalid post-commit state")
				}
			}
		})
	}
}

func BenchmarkActiveExecution(b *testing.B) {
	for _, n := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprint(n, "execs"), func(b *testing.B) {
			st := benchState(b, n)
			b.ReportAllocs()
			for b.Loop() {
				if st.Active().ExecID != "live" {
					b.Fatal("unexpected active execution")
				}
			}
		})
	}
}

// 固定公开历史长度，考察一次带效果、输出和回执的提交对旧执行表及效果表规模的敏感度。
func BenchmarkEffectProjection(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(n, "effects"), func(b *testing.B) {
			benchmarkEffectCommit(b, n)
		})
	}
}

func benchmarkEffectCommit(b *testing.B, n int) {
	st := cloneFixture(b, n)
	proposal := cloneProposal()
	proposal.GetProposalAccepted().ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	batch := []*v1.Event{
		proposal,
		{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "new", AdapterId: "output", CapabilityVersion: "v1",
			Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: "live", ProposalId: "p", ParamsJson: []byte("{}")}},
		}}},
		{Envelope: &v1.EventEnvelope{ExecId: "live"}, Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
			EffectId: "new", FactId: "receipt", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
		}}},
	}
	for i, e := range batch {
		e.SessionId, e.Seq = st.SessionID, st.Seq+uint64(i)+1
	}
	b.ReportAllocs()
	for b.Loop() {
		next, envelopes, err := prepareCommit(st, batch...)
		if err != nil || next.Seq != st.Seq+3 || len(envelopes) != 3 || next.Active() != nil {
			b.Fatalf("invalid effect commit, envelopes=%d err=%v", len(envelopes), err)
		}
	}
}

// 控制每次提交的额外分配字节，避免只计次数而漏掉一次大表拷贝。
func TestEffectProjectionMemory(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("run via make bench-gate")
	}
	result := testing.Benchmark(func(b *testing.B) { benchmarkEffectCommit(b, 10000) })
	const maxBytes = 32 << 10
	if got := result.AllocedBytesPerOp(); got == 0 || got > maxBytes {
		t.Fatalf("effect commit allocated %d bytes/op, budget %d", got, maxBytes)
	}
	t.Logf("effect commit: %d bytes/op", result.AllocedBytesPerOp())
}

func BenchmarkSnapshotRestore(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprint(n, "effects"), func(b *testing.B) {
			snap := cloneFixture(b, n).Snapshot()
			b.ReportAllocs()
			for b.Loop() {
				st, err := FromSnapshot(snap)
				if err != nil || st.Seq != snap.Seq {
					b.Fatalf("restore: %v", err)
				}
			}
		})
	}
}

func BenchmarkDoneWork(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprint(n, "execs"), func(b *testing.B) {
			st := benchState(b, n)
			b.ReportAllocs()
			for b.Loop() {
				if p, f := st.DoneWork(); p != nil || f != nil {
					b.Fatal("unexpected work")
				}
			}
		})
	}
}

// 复用仓库的 benchState，仅测快照从字节恢复为可用投影的代价。
func BenchmarkRestoreSnapshot(b *testing.B) {
	for _, n := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprintf("%dexecs", n), func(b *testing.B) {
			st := benchState(b, n)
			raw, err := proto.Marshal(st.Snapshot())
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				var snap v1.SessionSnapshot
				if err := proto.Unmarshal(raw, &snap); err != nil {
					b.Fatal(err)
				}
				next, err := FromSnapshot(&snap)
				if err != nil || next.Seq != st.Seq {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(raw)), "snapshot-B")
		})
	}
}
