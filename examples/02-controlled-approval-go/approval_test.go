package controlledapproval_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func text(value string) []*v1.ContentBlock {
	return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: value}}}}
}

// 只有匹配本次效果的成功证据和完整的业务回执才能确认转账。
func confirmed(req *v1.DecideRequest, id string) bool {
	var succeeded bool
	for _, fact := range req.GetNewFacts() {
		if ev := fact.GetEffectEvidenceRecorded(); ev != nil && ev.GetEffectId() == id {
			succeeded = ev.GetOutcomeKnowledge() == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
		}
	}
	for _, result := range req.GetEffectResults() {
		if result.GetEffectId() != id {
			continue
		}
		body := result.GetInlineBody()
		return succeeded && !result.GetInlineOmitted() && body != nil && !body.GetIsError() && !body.GetTruncated() &&
			len(body.GetContent()) == 1 && body.GetContent()[0].GetText().GetText() == "settled"
	}
	return false
}

// 模拟银行没有重投去重能力。每次 Dispatch 都会实际扣款，查询只读取原交易。
type bank struct {
	svc           *service.Service
	receipts      map[string]effect.Evidence
	debits, polls int
	crash         context.CancelFunc
	oversized     bool
}

func (b *bank) Dispatch(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	if row.ApprovalProofID == "" || row.DispatchStage != effect.DispatchStarted {
		return nil, errors.New("missing committed approval or dispatch")
	}
	b.debits++
	b.receipts[row.EffectID] = effect.Evidence{
		Key: row.Key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256,
		DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: "bank-receipt", Outcome: effect.Succeeded,
	}
	if b.crash != nil {
		b.crash()
		return nil, ctx.Err()
	}
	return b.receipt(ctx, row)
}

func (b *bank) Reconcile(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	b.polls++
	if row.ReconcileMode != v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID {
		return nil, errors.New("unsupported lookup")
	}
	return b.receipt(ctx, row)
}

func (b *bank) receipt(ctx context.Context, row effect.Effect) (*effect.Evidence, error) {
	ev, ok := b.receipts[row.EffectID]
	if !ok || ev.Key != row.Key {
		return nil, errors.New("receipt unavailable")
	}
	body := "settled"
	if b.oversized {
		body = strings.Repeat("x", service.MaxInlineEffectResultBytes+1)
	}
	ref, sha, media, err := b.svc.StoreEffectResultArtifact(ctx, row.SessionID, row.EffectID, row.DeliveryNo, &v1.EffectResultBody{Content: text(body)})
	if err != nil {
		return nil, err
	}
	ev.EvidenceRef, ev.EvidenceSHA256, ev.EvidenceMediaType = ref, sha, media
	return &ev, nil
}

func (*bank) Cancel(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, errors.New("cancel unsupported")
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newEnvironment(t *testing.T, clk *clock.Fake, receiver *bank) (wiring.Options, *target.Target) {
	t.Helper()
	keys, err := auth.NewKernelKeyring(clk, time.Hour)
	must(t, err)
	must(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
	must(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step"))
	tgt := &target.Target{BusinessLine: "biz", ID: "bank", Version: "1", Decider: target.DeciderEndpoint{URL: "http://decider.test", GuaranteeTier: kernel.TierL0Mediated}}
	targets, err := target.NewRegistry(tgt)
	must(t, err)
	catalog, err := wiring.NewStaticAdapterCatalog(wiring.AdapterRegistration{
		AdapterID: "bank", ReceiverID: "bank", BusinessLine: "biz", TargetID: "bank", Recipient: "bank", Resource: "acct-dst",
		Risk: v1.Risk_RISK_HIGH, ApprovalMode: wiring.ApprovalModeAlways, ApprovalParams: []string{"amount"}, PolicyVersion: "1",
		Spec: &v1.AdapterCapabilitySpec{
			CapabilityId: "transfer", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE,
			ReconcileMode:   v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
			CancelMode:      v1.CancelMode_CANCEL_MODE_NONE,
		},
	})
	must(t, err)
	opts := wiring.Options{Clock: clk, Targets: targets, AdapterCatalog: catalog, EffectAdapters: map[string]effect.AdapterClient{"bank": receiver},
		Blobs: artifact.NewMemBlobs(), Security: wiring.SecurityOptions{KernelKeys: keys}}

	return opts, tgt
}

func TestControlledApprovalWorkflow(t *testing.T) {
	for _, mode := range []string{"crash", "approve", "deny", "omitted"} {
		t.Run(mode, func(t *testing.T) { runTransfer(t, mode) })
	}
}

func runTransfer(t *testing.T, mode string) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	receiver := &bank{receipts: make(map[string]effect.Evidence), oversized: mode == "omitted"}
	opts, tgt := newEnvironment(t, clk, receiver)
	stores := wiring.Memory(clk)
	core := wiring.New(stores, opts)
	svc := core.Service
	receiver.svc = svc
	sid, err := svc.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "bank"})
	must(t, err)

	inputID := kernel.NewInputID()
	input, err := svc.SubmitWithID(ctx, sid, inputID, text("Transfer 500"))
	must(t, err)
	retry, err := svc.SubmitWithID(ctx, sid, inputID, text("Transfer 500"))
	must(t, err)
	status, err := svc.InputStatus(ctx, sid, inputID)
	must(t, err)
	if input.Duplicate || !retry.Duplicate || retry.ExecID != input.ExecID ||
		!status.Found || status.ExecID != input.ExecID || status.AcceptedSeq == 0 || status.AcceptedSeq > status.AsOfSeq {
		t.Fatal("expected one accepted input")
	}
	t.Log("1  Input accepted · same key replayed · one execution")

	st, err := svc.Load(ctx, sid)
	must(t, err)
	must(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: input.ExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: st.Seq}}}))
	caps, err := core.Authority.ExecutionCapabilities(ctx, st, tgt)
	must(t, err)
	req, err := svc.BuildDecideRequest(ctx, st, input.ExecID, service.DecideOptions{Capabilities: caps})
	must(t, err)
	var version string
	for _, c := range req.GetCapabilities() {
		if c.GetCapabilityId() == "transfer" {
			version = c.GetCapabilityVersion()
		}
	}
	const intentID = "transfer-request"
	intent, err := kernel.NewCapabilityIntent(intentID, "transfer", version, "bank", "acct-dst", map[string]string{"amount": "500"}, &v1.SafetyProjection{Texts: []string{"Transfer 500"}})
	must(t, err)
	// 当前提案的效果尚未分配 ID，WaitEffects 不指定 ID 时等待本批效果。
	proposal, err := kernel.NewProposal(req).Barrier(v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS).AddIntent(intent).WaitEffects().Build()
	must(t, err)
	accepted, err := svc.SubmitProposal(ctx, sid, proposal, nil)
	must(t, err)
	id := accepted.GetEffectIdsByIntent()[intentID]
	if id == "" || id == intentID {
		t.Fatal("missing generated effect ID")
	}
	st, err = svc.Load(ctx, sid)
	must(t, err)
	handled, err := core.DispatchPendingEffect(ctx, st, input.ExecID)
	must(t, err)
	if handled || receiver.debits != 0 || st.EffectStates.Get(id).Approval == nil {
		t.Fatal("approval gate bypassed")
	}
	must(t, svc.Decide(ctx, sid, id, mode != "deny", "end_user:user"))
	st, err = svc.Load(ctx, sid)
	must(t, err)

	worker, stop := context.WithCancel(ctx)
	defer stop()
	if mode == "crash" {
		receiver.crash = stop
	}
	_, err = core.DispatchPendingEffect(worker, st, input.ExecID)
	if mode == "crash" {
		if !errors.Is(err, context.Canceled) || receiver.debits != 1 {
			t.Fatal("expected crash after debit")
		}
		key := effect.Key{SessionID: sid, EffectID: id}
		row, err := stores.Effects.Get(ctx, key)
		must(t, err)
		if row.OutcomeKnowledge != effect.Pending || row.DeliveryNo != 1 || receiver.receipts[id].Outcome != effect.Succeeded {
			t.Fatal("expected settled debit without kernel confirmation")
		}
		t.Log("2  Human approval granted · dispatched once")
		t.Log("3  Worker stopped after debit · reply lost · kernel outcome PENDING")
		// 仅保留存储、接收方与配置，重新装配后从账本恢复。
		core = wiring.New(stores, opts)
		svc = core.Service
		receiver.svc = svc
		receiver.crash = nil
		st, err = svc.Load(ctx, sid)
		must(t, err)
		if _, err := svc.BuildDecideRequest(ctx, st, input.ExecID); !errors.Is(err, service.ErrConflict) {
			t.Fatal("resumed without receipt")
		}
		clk.Advance(row.NextReconcileAt.Sub(clk.Now()))
		reconciler := core.Reconciler(nil)
		must(t, reconciler.Step(ctx, 1))
		// 再推进一轮，确认已收敛的效果不会被重复认领。
		must(t, reconciler.Step(ctx, 1))
		row, err = stores.Effects.Get(ctx, key)
		must(t, err)
		if receiver.polls != 1 || row.OutcomeKnowledge != effect.Succeeded || row.DeliveryNo != 1 {
			t.Fatal("lookup failed or command resent")
		}
		t.Log("4  POLL_BY_EFFECT_ID · one receipt · one debit")
	} else {
		must(t, err)
	}
	if mode == "deny" {
		if receiver.debits != 0 || st.EffectStates.Get(id).Decision.GetApproved() {
			t.Fatal("denied transfer executed")
		}
		return
	}
	if receiver.debits != 1 || receiver.receipts[id].EffectID != id {
		t.Fatal("wrong delivery")
	}
	st, err = svc.Load(ctx, sid)
	must(t, err)

	resumed, err := svc.BuildDecideRequest(ctx, st, input.ExecID)
	must(t, err)
	results := resumed.GetEffectResults()
	if len(results) != 1 || results[0].GetEffectId() != id || results[0].GetEvidenceRef() == "" || results[0].GetInlineOmitted() != (mode == "omitted") {
		t.Fatal("unexpected effect result")
	}
	message := "Transfer confirmed."
	if !confirmed(resumed, id) {
		if mode != "omitted" {
			t.Fatal("expected settled receipt")
		}
		message = "Receipt needs verification. Do not resubmit."
	} else if mode == "omitted" {
		t.Fatal("omitted result treated as confirmation")
	}
	output, err := kernel.NewOutputIntent("reply", "end_user", message)
	must(t, err)
	done, err := kernel.NewProposal(resumed).AddIntent(output).Done().Build()
	must(t, err)
	final, err := svc.SubmitProposal(ctx, sid, done, nil)
	must(t, err)
	events := deliverAndReadLog(t, core, sid, input.ExecID, final.GetEffectIdsByIntent()["reply"], message)
	if receiver.debits != 1 {
		t.Fatal("duplicate debit")
	}
	if mode == "crash" {
		inspectTransfer(t, events, inputID, message)
	}
}

func deliverAndReadLog(t *testing.T, core *wiring.Kernel, sid, execID, outputID, message string) []*v1.Event {
	t.Helper()
	ctx := t.Context()
	st, err := core.Service.Load(ctx, sid)
	must(t, err)
	_, err = core.DispatchPendingEffect(ctx, st, execID)
	must(t, err)
	st, err = core.Service.Load(ctx, sid)
	must(t, err)
	events, err := core.Stores.Log.Read(ctx, sid, 0, int(st.Seq))
	must(t, err)
	var delivered int
	if uint64(len(events)) != st.Seq {
		t.Fatal("incomplete log")
	}
	for i, ev := range events {
		if ev.GetSeq() != uint64(i+1) || ev.GetSessionId() != sid {
			t.Fatal("invalid event sequence")
		}
		if out := ev.GetOutputDelivered(); out != nil {
			delivered++
			if out.EffectId != outputID || strings.Join(out.GetSafetyProjection().GetTexts(), "") != message {
				t.Fatal("wrong output")
			}
		}
	}
	if delivered != 1 {
		t.Fatal("expected one output")
	}

	return events
}

func inspectTransfer(t *testing.T, events []*v1.Event, inputID, message string) {
	t.Helper()
	report := cli.BuildSessionReport(events)
	report.EvidenceScope = "log_contiguous"
	if len(report.Executions) != 1 || len(report.Executions[0].Proposals) != 2 {
		t.Fatal("invalid execution tree")
	}
	proposals := report.Executions[0].Proposals
	if len(proposals[0].Effects) != 1 || len(proposals[1].Effects) != 1 || proposals[1].Effects[0].AdapterID != "output" {
		t.Fatal("missing effect or output")
	}
	transfer := proposals[0].Effects[0]
	if transfer.ApprovalState != "approved" || transfer.Deliveries != 1 || transfer.Outcome != "SUCCEEDED" || len(transfer.EvidenceSHA256) != 64 {
		t.Fatal("missing approval or evidence")
	}
	var tree bytes.Buffer
	must(t, cli.RenderInspect(&tree, report))
	for _, label := range []string{"log_contiguous", "Input accepted", "WAIT_EFFECTS", "Approval approved", "Dispatch #1", "Receipt sha256:", "Outcome SUCCEEDED", "DONE", "Output delivered"} {
		if !strings.Contains(tree.String(), label) {
			t.Fatalf("missing %s", label)
		}
	}
	for _, secret := range []string{inputID, "Transfer 500", "acct-dst", "bank-receipt", "settled", message, "end_user:user"} {
		if strings.Contains(tree.String(), secret) {
			t.Fatal("inspect leaked private data")
		}
	}
	t.Log("5  Output delivered · inspect\n" + tree.String())
}
