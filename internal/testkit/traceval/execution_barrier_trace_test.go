package traceval

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	kernelcore "github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestTraceExecutionBarrier(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC))
	tgt := &target.Target{
		BusinessLine: "acme", ID: "agent", Version: "1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://decider.invalid"},
	}
	targets, err := target.NewRegistry(tgt)
	if err != nil {
		t.Fatal(err)
	}
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{
		Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(),
	})

	sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "acme", EndUser: "alice", TargetID: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := core.Service.Submit(ctx, sid, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "go"}}}})
	if err != nil {
		t.Fatal(err)
	}
	execID := sub.ExecID

	// 基线偏移：SessionCreated(1) + InputAccepted(2) 之后开始对齐 ExecutionBarrier.tla 的 seq=0 初态。
	baseSt, err := core.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	baseOffset := baseSt.Seq

	// 真实 ProposalDigest -> 规约符号摘要（"d1"/"d2"/"d3"）双射表。
	digestToModel := map[string]string{}
	registerDigest := func(p *v1.Proposal, sym string) {
		t.Helper()
		dig, derr := kernelcore.ProposalDigest(p)
		if derr != nil {
			t.Fatalf("ProposalDigest(%s): %v", p.GetProposalId(), derr)
		}
		digestToModel[dig] = sym
	}

	var records []string
	observe := func(action, worker, barrier, propID, digest string, finish bool) {
		t.Helper()
		st, err := core.Store.Load(ctx, sid)
		if err != nil {
			t.Fatalf("observe(%s) Load: %v", action, err)
		}
		ex := st.Executions.Get(execID)
		if ex == nil {
			t.Fatalf("observe(%s): missing exec %s", action, execID)
		}
		modelSeq := int(st.Seq - baseOffset)
		modelConsumed := 0
		if ex.ConsumedSeq > baseOffset {
			modelConsumed = int(ex.ConsumedSeq - baseOffset)
		}
		interrupted := ex.Status == session.ExecutionInterrupted

		// 从真实事件日志采样 controlSeqs。
		hist, err := core.Store.ReadHistoryPage(ctx, sid, baseOffset, 100)
		if err != nil {
			t.Fatalf("observe(%s) ReadHistoryPage: %v", action, err)
		}
		var controlSeqs []int
		for _, ev := range hist {
			if kernelcore.IsControlFact(ev) {
				controlSeqs = append(controlSeqs, int(ev.GetSeq()-baseOffset))
			}
		}

		// 从真实持久回执存储采样 receipts[p1/p2/p3]（与 service.SubmitProposal 相同的派生回执键）。
		receiptFields := make([]tlaField, 0, 3)
		for _, pid := range []string{"p1", "p2", "p3"} {
			h := sha256.New()
			_, _ = fmt.Fprintf(h, "%d:%s%d:%s", len(sid), sid, len(pid), pid)
			receiptID, kerr := ids.WithSession("prop", hex.EncodeToString(h.Sum(nil)), sid)
			if kerr != nil {
				t.Fatalf("observe(%s) derive receipt key(%s): %v", action, pid, kerr)
			}
			rec, rerr := core.Stores.ProposalReceipts.GetProposalReceipt(ctx, sid, receiptID)
			if errors.Is(rerr, storage.ErrNotFound) || errors.Is(rerr, effect.ErrNotFound) {
				receiptFields = append(receiptFields, tlaField{pid, tlaRecord(
					tlaField{"valid", tlaBool(false)},
					tlaField{"digest", tlaStr("d1")},
					tlaField{"stateRev", "0"},
					tlaField{"seq", "0"},
				)})
				continue
			}
			if rerr != nil {
				t.Fatalf("observe(%s) GetProposalReceipt(%s): %v", action, pid, rerr)
			}
			var resp v1.SubmitProposalResponse
			if uerr := protojson.Unmarshal(rec.ResultJSON, &resp); uerr != nil {
				t.Fatalf("observe(%s) unmarshal receipt(%s): %v", action, pid, uerr)
			}
			symDig, ok := digestToModel[rec.ProposalDigest]
			if !ok {
				t.Fatalf("observe(%s): unknown receipt digest %q for %s", action, rec.ProposalDigest, pid)
			}
			receiptFields = append(receiptFields, tlaField{pid, tlaRecord(
				tlaField{"valid", tlaBool(true)},
				tlaField{"digest", tlaStr(symDig)},
				tlaField{"stateRev", strconv.Itoa(int(resp.GetStateRev()))},
				tlaField{"seq", strconv.Itoa(int(uint64(rec.AcceptedSeq) - baseOffset))},
			)})
		}

		records = append(records, tlaRecord(
			tlaField{"action", tlaStr(action)},
			tlaField{"worker", tlaStr(worker)},
			tlaField{"barrier", tlaStr(barrier)},
			tlaField{"propId", tlaStr(propID)},
			tlaField{"digest", tlaStr(digest)},
			tlaField{"finish", tlaBool(finish)},
			tlaField{"seq", strconv.Itoa(modelSeq)},
			tlaField{"controlSeqs", tlaIntSet(controlSeqs)},
			tlaField{"execEpoch", strconv.Itoa(int(ex.ExecEpoch))},
			tlaField{"stateRev", strconv.Itoa(int(ex.StateRev))},
			tlaField{"consumedSeq", strconv.Itoa(modelConsumed)},
			tlaField{"active", tlaBool(ex.Active)},
			tlaField{"interrupted", tlaBool(interrupted)},
			tlaField{"receipts", tlaRecord(receiptFields...)},
		))
	}

	// 1. Worker w1 takes over -> ExecutionStarted(epoch=1).
	st, err := core.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: execID, ExecEpoch: 1, BizVersion: "1",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	observe("WorkerTakeover", "w1", "STATE_ONLY", "p1", "d1", false)

	// 2. w1 decides draft p1 (STATE_ONLY, rev=0, consumed=st.Seq) and commits via real Service.SubmitProposal.
	observe("DecideAtCurrent", "w1", "STATE_ONLY", "p1", "d1", false)
	p1 := &v1.Proposal{
		ProposalId:       "p1",
		ExecId:           execID,
		ExecEpoch:        1,
		ExpectedStateRev: 0,
		ConsumedSeq:      st.Seq,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
	registerDigest(p1, "d1")
	if _, err := core.Service.SubmitProposal(ctx, sid, p1, nil); err != nil {
		t.Fatalf("SubmitProposal p1: %v", err)
	}
	observe("CommitProposal", "w1", "STATE_ONLY", "p1", "d1", false)

	// 3. External steering input arrives (ExternalControlFact).
	if _, err := core.Service.Submit(ctx, sid, []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "steer"}}}}); err != nil {
		t.Fatalf("steer Submit: %v", err)
	}
	observe("ExternalControlFact", "w1", "STATE_ONLY", "p1", "d1", false)

	// 4. w1 builds stale draft p2 at epoch=1, then w2 takes over (epoch=2) -> w1's commit fails with ErrConflict -> DropDraft.
	stBeforeTakeover, err := core.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	observe("DecideAtCurrent", "w1", "CONTROL", "p2", "d2", false)

	if err := core.Store.Commit(ctx, stBeforeTakeover, &v1.Event{
		Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: execID, ExecEpoch: 2, BizVersion: "1",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	observe("WorkerTakeover", "w2", "STATE_ONLY", "p1", "d1", false)

	staleP2 := &v1.Proposal{
		ProposalId:       "p2",
		ExecId:           execID,
		ExecEpoch:        1, // stale epoch fenced by epoch=2!
		ExpectedStateRev: 1,
		ConsumedSeq:      stBeforeTakeover.Seq - 1,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
	if _, err := core.Service.SubmitProposal(ctx, sid, staleP2, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("stale epoch SubmitProposal = %v, want service.ErrConflict", err)
	}
	observe("DropDraft", "w1", "CONTROL", "p2", "d2", false)

	// 5. w2 decides p2 (CONTROL) at epoch=2, commits, then replays identical p2 (IdempotentProposalReplay!).
	stEpoch2, err := core.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	observe("DecideAtCurrent", "w2", "CONTROL", "p2", "d2", false)
	p2 := &v1.Proposal{
		ProposalId:       "p2",
		ExecId:           execID,
		ExecEpoch:        2,
		ExpectedStateRev: 1,
		ConsumedSeq:      stEpoch2.Seq,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}
	registerDigest(p2, "d2")
	resp1, err := core.Service.SubmitProposal(ctx, sid, p2, nil)
	if err != nil {
		t.Fatalf("SubmitProposal p2: %v", err)
	}
	observe("CommitProposal", "w2", "CONTROL", "p2", "d2", false)

	// Re-proposing identical p2 must return idempotent cached receipt with zero seq/rev mutation.
	observe("DecideAtCurrent", "w2", "CONTROL", "p2", "d2", false)
	resp2, err := core.Service.SubmitProposal(ctx, sid, p2, nil)
	if err != nil || resp2.GetStateRev() != resp1.GetStateRev() || resp2.GetAcceptedSeq() != resp1.GetAcceptedSeq() {
		t.Fatalf("idempotent replay p2 = (%+v, %v), want rev=%d seq=%d", resp2, err, resp1.GetStateRev(), resp1.GetAcceptedSeq())
	}
	observe("CommitProposal", "w2", "CONTROL", "p2", "d2", false)

	// 6. w2 commits terminal DONE (ALL barrier, finish=true) -> active=false.
	stDone, err := core.Store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	observe("DecideAtCurrent", "w2", "ALL", "p3", "d3", true)
	p3 := &v1.Proposal{
		ProposalId:       "p3",
		ExecId:           execID,
		ExecEpoch:        2,
		ExpectedStateRev: 2,
		ConsumedSeq:      stDone.Seq,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}
	registerDigest(p3, "d3")
	if _, err := core.Service.SubmitProposal(ctx, sid, p3, nil); err != nil {
		t.Fatalf("SubmitProposal p3 DONE: %v", err)
	}
	observe("CommitProposal", "w2", "ALL", "p3", "d3", true)

	writeTraceModule(t, "ExecutionBarrierTraceData", records)
}
