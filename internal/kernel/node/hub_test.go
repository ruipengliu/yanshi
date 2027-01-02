package node_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func textBlocks(s string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
}

func TestConnectAcceptsExplicitCapabilityRisks(t *testing.T) {
	h := &node.Hub{Dir: memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores().Nodes, Auth: node.InsecureDevAuth{}}
	_, err := h.Connect(t.Context(), &v1.Hello{NodeId: "pc", BusinessLine: "bl", EndUser: "u",
		Capabilities: []*v1.CapabilitySpec{{Name: "read", Risk: v1.Risk_RISK_LOW}, {Name: "send", Risk: v1.Risk_RISK_HIGH}}})
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.Dir.Get(t.Context(), "u", "pc")
	if err != nil || info.Capability("read").GetRisk() != v1.Risk_RISK_LOW || info.Capability("send").GetRisk() != v1.Risk_RISK_HIGH {
		t.Fatalf("registered node = %v, %v", info, err)
	}
}

func TestConnectRejectsInvalidCapability(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spec  *v1.CapabilitySpec
		field string
	}{
		{"missing name", &v1.CapabilitySpec{Risk: v1.Risk_RISK_LOW}, "name"},
		{"unspecified risk", &v1.CapabilitySpec{Name: "send", Risk: v1.Risk_RISK_UNSPECIFIED}, "risk"},
		{"unknown risk", &v1.CapabilitySpec{Name: "send", Risk: v1.Risk(99)}, "risk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &node.Hub{Dir: memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores().Nodes, Auth: node.InsecureDevAuth{}}
			hello := &v1.Hello{NodeId: "pc", BusinessLine: "bl", EndUser: "u",
				Capabilities: []*v1.CapabilitySpec{{Name: "read", Risk: v1.Risk_RISK_LOW}, tc.spec}}
			if conn, err := h.Connect(t.Context(), hello); conn != nil || err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("Connect = %v, %v, want rejection for %s", conn, err, tc.field)
			}
			if _, err := h.Dir.Get(t.Context(), "u", "pc"); !errors.Is(err, node.ErrNotFound) {
				t.Fatalf("invalid hello registered: %v", err)
			}
		})
	}
}

// downTx 在 down 时拒绝一切事务提交（数据库不可用）。
type downTx struct {
	storage.SessionTx
	down bool
}

func (t *downTx) Transact(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if t.down {
		return storage.SessionCommitResult{}, errors.New("database unavailable")
	}
	return t.SessionTx.Transact(ctx, scope, fn)
}

type lateResultFunc func(context.Context, string, string, *v1.InvokeResult) error

func (f lateResultFunc) LateNodeResult(ctx context.Context, endUser, nodeID string, res *v1.InvokeResult) error {
	return f(ctx, endUser, nodeID, res)
}

type unavailableDirectory struct {
	node.Directory
	err error
}

func (d unavailableDirectory) Get(context.Context, string, string) (*node.Info, error) {
	return nil, d.err
}

func TestDispatchDeletionRecheckReturnsDirectoryError(t *testing.T) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_deleted"
	dels := memstore.New(memstore.Options{}).CoreStores().Deletions
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", Reason: "end_user", RequestedAt: time.Unix(1000, 0)}); err != nil {
		t.Fatal(err)
	}
	want := errors.New("directory unavailable")
	h := &node.Hub{Inbox: memstore.New(memstore.Options{}).CoreStores().Inbox, Dir: unavailableDirectory{err: want}, Deletions: dels}
	// 已删除会话在 Recheck 阶段直接通过 Inbox.Remove 撤回并清理空版本，不依赖目录服务。
	if err := h.Dispatch(ctx, "u", "n", &v1.DispatchInvoke{SessionId: sid, CallId: "c"}); err != nil {
		t.Fatalf("dispatch deleted = %v, want nil", err)
	}
	if items, v, err := h.Inbox.PendingItems(ctx, "u", "n"); err != nil || len(items) != 0 || v != 0 {
		t.Fatalf("pending deleted = %v, v=%d, %v", items, v, err)
	}
	// 存活会话仍须经由目录复核，目录不可用时向上返回错误。
	if err := h.Dispatch(ctx, "u", "n", &v1.DispatchInvoke{SessionId: "ses_v1_000_000_live", CallId: "c2"}); !errors.Is(err, want) {
		t.Fatalf("dispatch live = %v, want %v", err, want)
	}
}

func TestLateResultAcknowledgment(t *testing.T) {
	transient := errors.New("evidence store unavailable")
	for _, test := range []struct {
		name string
		err  error
		want error
	}{
		{name: "recorded"},
		{name: "transient", err: transient, want: transient},
		{name: "deleted", err: fmt.Errorf("deleted session: %w", session.ErrGone)},
		{name: "discarded", err: fmt.Errorf("invalid evidence: %w", session.ErrInvalid)},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			res := &v1.InvokeResult{CallId: "withdrawn", Content: textBlocks("结果")}
			calls := 0
			h := &node.Hub{Inbox: memstore.New(memstore.Options{}).CoreStores().Inbox, LateResults: lateResultFunc(func(gotCtx context.Context, user, id string, got *v1.InvokeResult) error {
				calls++
				if gotCtx != ctx || user != "u" || id != "n" || got != res {
					t.Errorf("forwarded wrong late result: %s/%s: %v", user, id, got)
				}
				return test.err
			})}
			if err := h.Result(ctx, "u", "n", res); !errors.Is(err, test.want) || calls != 1 {
				t.Fatalf("late result: err=%v, calls=%d", err, calls)
			}
		})
	}
}

// 结果没有写入日志时不能确认：Inbox 保留调用，设备重连后从账本重新返回，结果最终写入。
// 已经作废的结果（调用已有结果）则确认并丢弃。
func TestResultNotAcknowledgedUntilStored(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	queue := cores.Queue
	tx := &downTx{SessionTx: cores.SessionTx}
	store := &session.Store{Log: cores.Log, SessionTx: tx, IDs: ids.Sequential("e"), Clock: clk}
	h := &node.Hub{Dir: cores.Nodes, Inbox: cores.Inbox, Store: store, Results: nodeTestResultWriter{store: store}, Clock: clk}

	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "a", Version: "1"}}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r1", Input: textBlocks("hi")}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "r1", BizVersion: "1", ExecEpoch: 1}}},
		&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: "r1", ExecEpoch: 1, ProposalId: "p1", StateRev: 1, ConsumedSeq: 2, EffectIds: []string{"c1"},
			ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS, WaitEffectIds: []string{"c1"},
		}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{EffectId: "c1", AdapterId: "node", CapabilityVersion: "v1", Recipient: "n1"}}},
	); err != nil {
		t.Fatal(err)
	}
	inv := &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: &v1.DispatchInvoke{SessionId: "ses_v1_000_000_s1", ExecId: "r1", CallId: "c1", Capability: "read_file"}}}
	if err := h.Inbox.PutItem(ctx, "u", "n1", inv); err != nil {
		t.Fatal(err)
	}
	res := &v1.InvokeResult{CallId: "c1", Content: textBlocks("内容")}

	// 同名 Node 的另一个已认证用户不能取走或确认这条调用。
	if err := h.Result(ctx, "other", "n1", res); err != nil {
		t.Fatal(err)
	}
	if items, _, _ := h.Inbox.PendingItems(ctx, "u", "n1"); len(items) != 1 {
		t.Fatal("another end user acknowledged the call")
	}
	tx.down = true
	if err := h.Result(ctx, "u", "n1", res); err == nil {
		t.Fatal("result reported as accepted while the log was down")
	}
	if items, _, _ := h.Inbox.PendingItems(ctx, "u", "n1"); len(items) != 1 {
		t.Fatal("call withdrawn from the inbox although its result was not stored")
	}

	tx.down = false
	if err := h.Result(ctx, "u", "n1", res); err != nil {
		t.Fatal(err)
	}
	final, _ := store.Load(ctx, "ses_v1_000_000_s1")
	if final.EffectStates.Get("c1").OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED {
		t.Fatalf("result not stored after redelivery: %+v", final.EffectStates.Get("c1"))
	}
	// 结果与唤醒在同一事务中：Session 已在队列中，等 Worker 推进。
	if l, err := queue.Claim(ctx, "w", time.Second, workqueue.Pool{}); err != nil || l.SessionID != "ses_v1_000_000_s1" {
		t.Fatalf("session not enqueued with the result: %+v, %v", l, err)
	}
	// 重复的结果（调用已有结果）作废：确认并撤下。
	if err := h.Inbox.PutItem(ctx, "u", "n1", inv); err != nil {
		t.Fatal(err)
	}
	if err := h.Result(ctx, "u", "n1", res); err != nil {
		t.Fatalf("duplicate result: %v", err)
	}
	if items, _, _ := h.Inbox.PendingItems(ctx, "u", "n1"); len(items) != 0 {
		t.Fatal("duplicate result left the call in the inbox")
	}
}

type nodeTestResultWriter struct {
	store *session.Store
}

func (w nodeTestResultWriter) NodeResult(ctx context.Context, sid, execID, callID string, _ []*v1.ContentBlock, isErr bool) error {
	st, err := w.store.Load(ctx, sid)
	if err != nil {
		return err
	}
	outcome := v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
	if isErr {
		outcome = v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
	}
	return w.store.Update(ctx, st, func(cur *session.State) (session.Decision, error) {
		track, ok := cur.EffectStates.Lookup(callID)
		if !ok || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
			return session.Decision{}, session.ErrInvalid
		}
		return session.Decision{
			Wake: true,
			Events: []*v1.Event{{
				Envelope: &v1.EventEnvelope{ExecId: execID},
				Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId: callID, FactId: "f_" + callID, OutcomeKnowledge: outcome,
				}},
			}},
		}, nil
	})
}

func TestControlledNegotiation(t *testing.T) {
	ctx := t.Context()
	memCores := memstore.New(memstore.Options{Now: (clock.Real{}).Now}).CoreStores()
	dir, in := memCores.Nodes, memCores.Inbox
	h := &node.Hub{Dir: dir, Inbox: in, Auth: node.InsecureDevAuth{}, KeysetInfo: func() (string, uint64) { return "fp", 4 }}
	for i := range 5 {
		f := &v1.DispatchFeatures{SupportedVersions: []uint32{2, 1}, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
		switch i {
		case 1:
			f.ApprovalProof = false
		case 2:
			f.ExecutionProof = false
		case 3:
			f.OnlineExecutionCheck = false
		case 4:
			f.SupportedVersions = []uint32{2}
		}
		nc, err := h.Connect(ctx, &v1.Hello{NodeId: "pc", EndUser: "u", BusinessLine: "bl", DispatchFeatures: f})
		if err != nil {
			t.Fatal(err)
		}
		info, err := dir.Get(ctx, "u", "pc")
		if err != nil {
			t.Fatal(err)
		}
		err = h.DispatchControlled(ctx, "u", "pc", nodetest.ControlledCall(uint64(i+1)))
		if i == 0 {
			sel := nc.DispatchSelection
			if err != nil || sel.GetVersion() != 1 || sel.KeysetGeneration != 4 || sel.KeysetSha256 != "fp" || info.DispatchSelection.GetVersion() != 1 {
				t.Fatal(sel, err)
			}
		} else if nc.DispatchSelection != nil || info.DispatchSelection != nil || err == nil {
			t.Fatal(i, nc, err)
		}
	}
	if err := h.Result(ctx, "u", "pc", &v1.InvokeResult{CallId: "call"}); !errors.Is(err, node.ErrConflict) {
		t.Fatal(err)
	}
	if err := h.Dispatch(ctx, "u", "pc", &v1.DispatchInvoke{CallId: "legacy"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Result(ctx, "u", "pc", &v1.InvokeResult{CallId: "legacy"}); err != nil {
		t.Fatal(err)
	}
	if items, _, err := in.PendingItems(ctx, "u", "pc"); err != nil || len(items) != 1 || items[0].GetInvoke().GetDispatch().GetRequest().GetDeliveryNo() != 1 {
		t.Fatal(items, err)
	}
}

type controlledWriter struct {
	node.ResultWriter
	receipt *v1.InvokeResult
}

func (w *controlledWriter) NodeReceipt(_ context.Context, sid, exec string, res *v1.InvokeResult) error {
	if sid != "s" || exec != "r" {
		return errors.New("wrong receipt destination")
	}
	w.receipt = res
	return nil
}

func TestControlledReceiptAfterRetry(t *testing.T) {
	ctx := t.Context()
	w := &controlledWriter{}
	h := &node.Hub{Inbox: memstore.New(memstore.Options{}).CoreStores().Inbox, Results: w}
	ci := nodetest.ControlledCall(2)
	if err := h.Inbox.PutItem(ctx, "u", "pc", &v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: ci}}); err != nil {
		t.Fatal(err)
	}
	res := &v1.InvokeResult{CallId: ci.CallId, DispatchBinding: &v1.DispatchReceiptBinding{
		EffectId: "e", DispatchEpoch: 1, DeliveryNo: 3, ParamsSha256: ci.Dispatch.Request.ParamsSha256, ExecutionJti: "exec-1",
	}}
	if err := h.Result(ctx, "u", "pc", res); !errors.Is(err, node.ErrConflict) || w.receipt != nil {
		t.Fatal(err)
	}
	res.DispatchBinding.DeliveryNo = 1
	if err := h.Result(ctx, "u", "pc", res); err != nil || w.receipt != res {
		t.Fatal(err)
	}
	if items, _, err := h.Inbox.PendingItems(ctx, "u", "pc"); err != nil || len(items) != 0 {
		t.Fatal(items, err)
	}
}

func TestInboxPayloadIsolation(t *testing.T) {
	for _, version := range []int16{-1, 2} {
		if _, err := (node.InboxPayload{Version: version}).Decode(); !errors.Is(err, node.ErrUnsupportedPayload) {
			t.Fatal(err)
		}
	}
	p, err := node.EncodeInboxItem(&v1.InboxItem{Item: &v1.InboxItem_Invoke{Invoke: nodetest.ControlledCall(1)}})
	if err != nil {
		t.Fatal(err)
	}
	p.Data = append(p.Data, p.Data...)
	if _, err := p.Decode(); err == nil {
		t.Fatal("accepted duplicate controlled branch")
	}
}

func TestConnectRequiresDeviceDirectory(t *testing.T) {
	h := &node.Hub{Auth: node.InsecureDevAuth{}}
	hello := &v1.Hello{NodeId: "pc", BusinessLine: "bl", EndUser: "u"}
	if conn, err := h.Connect(t.Context(), hello); conn != nil || err == nil {
		t.Fatal("registered device without directory")
	}
}
