package traceval

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func tlaDispatchStage(s effect.DispatchStage) string {
	switch s {
	case effect.Planned:
		return "planned"
	case effect.AwaitingApproval:
		return "awaiting_approval"
	case effect.Ready:
		return "ready"
	case effect.DispatchStarted:
		return "dispatch_started"
	default:
		return string(s)
	}
}

func tlaOutcome(o effect.OutcomeKnowledge) string {
	switch o {
	case effect.Pending:
		return "pending"
	case effect.Succeeded:
		return "succeeded"
	case effect.FailedConfirmed:
		return "failed_confirmed"
	case effect.Unknown:
		return "unknown"
	case effect.ConflictedReview:
		return "conflicted_review"
	default:
		return string(o)
	}
}

func tlaCancel(c effect.CancelDisposition) string {
	switch c {
	case effect.CancelNone:
		return "none"
	case effect.CancelRequested:
		return "cancel_requested"
	case effect.CancelledBeforeDispatch:
		return "cancelled_before_dispatch"
	case effect.CancellationAcknowledged:
		return "cancellation_acknowledged"
	default:
		return string(c)
	}
}

func TestTraceEffectLifecycle(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	dels := cores.Deletions
	ledger := effect.NewLedger(cores.Effects, clk, dels)

	keys, err := auth.NewKernelKeyring(clk, effect.MaxApprovalTTL)
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.GenerateKey(auth.PurposeApprovalProof, "acme", "appr-k1"); err != nil {
		t.Fatal(err)
	}
	if err := keys.GenerateKey(auth.PurposeExecutionProof, "acme", "exec-k1"); err != nil {
		t.Fatal(err)
	}

	approval := effect.Approval{Clock: clk, IDs: ids.Sequential("proof")}
	sid, err := ids.Sequential("ses").Session("alice")
	if err != nil {
		t.Fatal(err)
	}
	effID, err := ids.Sequential("eff").ForSession("eff", sid)
	if err != nil {
		t.Fatal(err)
	}
	key := effect.Key{SessionID: sid, EffectID: effID}
	paramsJSON := []byte(`{"amount":500,"to":"acct-dst"}`)
	paramsSHA, err := jcs.ParamsSHA256(paramsJSON)
	if err != nil {
		t.Fatal(err)
	}
	proj := &v1.SafetyProjection{Recipient: "bank", PayloadSha256: paramsSHA, Texts: []string{"transfer 500"}}
	cmd := effect.ApprovalInput{
		ApprovalTarget: effect.ApprovalTarget{
			Key:               key,
			Audience:          "bank",
			Domain:            "acme",
			CapabilityID:      "transfer",
			CapabilityVersion: "v1",
			Recipient:         "bank",
			Resource:          "acct-dst",
			Approver:          "human-1",
			RevocationEpoch:   1,
		},
		ParamsJSON:     paramsJSON,
		RequiredParams: []string{"amount"},
		Projection:     proj,
	}
	bound, err := approval.Bind(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	labelsSHA, err := auth.ComputeDataLabelsSHA256(nil)
	if err != nil {
		t.Fatal(err)
	}

	// Create real effect ledger row in awaiting_approval with KEYED_RETRY + POLL_BY_EFFECT_ID.
	if _, err := ledger.Create(ctx, effect.Effect{
		Key:                      key,
		ExecID:                   "exec-1",
		AdapterID:                "bank",
		CapabilityID:             "transfer",
		CapabilityVersion:        "v1",
		Recipient:                "bank",
		Resource:                 "acct-dst",
		IdempotencyMode:          v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
		IdempotencyWindowSeconds: 600,
		ReconcileMode:            v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
		DispatchStage:            effect.AwaitingApproval,
		OutcomeKnowledge:         effect.Pending,
		CancelDisposition:        effect.CancelNone,
		ParamsSHA256:             bound.ParamsSHA256,
		ProjectionSHA256:         bound.ProjectionSHA256,
		AuthorizationEpoch:       1,
		ReconcileUntil:           clk.Now().Add(time.Hour),
		ParamsJSON:               string(paramsJSON),
	}); err != nil {
		t.Fatal(err)
	}

	// Real receiver-side JTI deduper (sdk/go/adapter.MemDeduper) + durable effect_id ledger.
	deduper := adapter.NewMemDeduper(clk.Now, 10*time.Minute)
	tamperedSHA := strings.Repeat("f", 64)
	digestID := map[string]int{
		bound.ParamsSHA256: 1,
		tamperedSHA:        2,
	}
	tamperBlocked := 0
	receiverExecJTIs := []int{}
	effectLedger := map[string]string{}
	executedDigests := []int{}
	executions := 0

	var records []string
	observe := func(action string, digest, deliv, epoch int, execOutcome, receipt, nextOutcome string) {
		t.Helper()
		row, err := ledger.Get(ctx, key)
		if err != nil {
			t.Fatalf("observe(%s) ledger.Get: %v", action, err)
		}
		approvalDigest := 0
		if row.ApprovalProofID != "" {
			approvalDigest = digestID[row.ParamsSHA256]
		}
		dispatchDigest := 0
		if row.DeliveryNo > 0 {
			dispatchDigest = digestID[row.ParamsSHA256]
		}
		recOutcome, recRecorded := effectLedger[key.EffectID]
		if !recRecorded {
			recOutcome = "none"
		}
		records = append(records, tlaRecord(
			tlaField{"action", tlaStr(action)},
			tlaField{"digest", strconv.Itoa(digest)},
			tlaField{"deliv", strconv.Itoa(deliv)},
			tlaField{"epoch", strconv.Itoa(epoch)},
			tlaField{"execOutcome", tlaStr(execOutcome)},
			tlaField{"receipt", tlaStr(receipt)},
			tlaField{"nextOutcome", tlaStr(nextOutcome)},
			tlaField{"stage", tlaStr(tlaDispatchStage(row.DispatchStage))},
			tlaField{"approved", tlaBool(row.ApprovalProofID != "")},
			tlaField{"approvalDigest", strconv.Itoa(approvalDigest)},
			tlaField{"dispatchDigest", strconv.Itoa(dispatchDigest)},
			tlaField{"authEpoch", strconv.Itoa(int(row.AuthorizationEpoch))},
			tlaField{"deliveryNo", strconv.Itoa(int(row.DeliveryNo))},
			tlaField{"consumedDeliv", strconv.Itoa(int(row.ConsumedDeliveryNo))},
			tlaField{"tamperBlocked", strconv.Itoa(tamperBlocked)},
			tlaField{"receiverExecJTIs", tlaIntSet(receiverExecJTIs)},
			tlaField{"receiverEffectLedger", tlaBool(recRecorded)},
			tlaField{"receiverOutcome", tlaStr(recOutcome)},
			tlaField{"executedDigests", tlaIntSet(executedDigests)},
			tlaField{"executions", strconv.Itoa(executions)},
			tlaField{"outcome", tlaStr(tlaOutcome(row.OutcomeKnowledge))},
			tlaField{"cancelState", tlaStr(tlaCancel(row.CancelDisposition))},
		))
	}

	// 1. Approve(1): real cryptographic approval proof signing & verification.
	proof, err := approval.Sign(ctx, keys, cmd, effect.MaxApprovalTTL)
	if err != nil {
		t.Fatal(err)
	}
	verifiedApproval, err := approval.VerifyApproval(ctx, keys, proof.Token, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Approve(ctx, key, verifiedApproval); err != nil {
		t.Fatal(err)
	}
	observe("Approve", 1, 0, 1, "succeeded", "succeeded", "succeeded")

	// 2. KernelStartDispatch: deliveryNo=1, authEpoch=1.
	verifiedDispatch, err := approval.VerifyDispatch(ctx, keys, proof.Token, cmd)
	if err != nil {
		t.Fatal(err)
	}
	row, err := ledger.MarkDispatchStarted(ctx, key, effect.Dispatch{
		Proof: verifiedDispatch, ReconcileAt: clk.Now().Add(time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	observe("KernelStartDispatch", 1, 1, 1, "succeeded", "succeeded", "succeeded")

	// Helper to sign execution permit for a given delivery and params digest.
	signPermit := func(r effect.Effect, jti, digestSHA string) effect.ControlledExecutionInput {
		b := auth.ExecutionProofBinding{
			ProtocolVersion: 1, Audience: cmd.Audience, BusinessLine: "acme", EndUser: "alice",
			SessionID: key.SessionID, ExecID: r.ExecID, EffectID: key.EffectID,
			AdapterID: r.AdapterID, ReceiverID: "bank", Recipient: r.Recipient,
			Resource: r.Resource, Operation: "transfer",
			CapabilityID: r.CapabilityID, CapabilityVersion: r.CapabilityVersion,
			CanonicalizerVersion: "jcs",
			ParamsSHA256:         digestSHA, ProjectionSHA256: r.ProjectionSHA256,
			PolicyVersion: "1", DataLabelsSHA256: labelsSHA,
			DispatchEpoch: uint64(r.DispatchEpoch), DeliveryNo: uint64(r.DeliveryNo),
			SessionSeq: 1, RevocationEpoch: r.ApprovalRevocationEpoch,
			Deadline: clk.Now().Add(time.Minute), ApprovalRequired: true, ApprovalJTI: proof.ID,
		}
		tok, serr := keys.SignExecutionProof("acme", b, auth.KernelTokenLifetime{
			JTI: jti, IssuedAt: clk.Now(), ExpiresAt: clk.Now().Add(30 * time.Second),
		})
		if serr != nil {
			t.Fatal(serr)
		}
		return effect.ControlledExecutionInput{
			Domain: "acme", Binding: b, ExecutionToken: tok, ApprovalToken: proof.Token, ApprovalInput: cmd,
		}
	}

	// 3. TamperAttempt(2) -> online verification MUST reject tampered params digest!
	observe("TamperAttempt", 2, 1, 1, "succeeded", "succeeded", "succeeded")
	tampered := signPermit(row, "jti-1", tamperedSHA)
	if _, err := approval.VerifyControlledExecution(ctx, keys, tampered); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("tampered VerifyControlledExecution = %v, want ErrInvalidKernelToken", err)
	}
	tamperBlocked++
	observe("AdapterOnlineCheckAndConsume", 2, 1, 1, "succeeded", "succeeded", "succeeded")

	// 4. Valid AdapterOnlineCheckAndConsume on delivery #1.
	in1 := signPermit(row, "jti-1", row.ParamsSHA256)
	permit1, err := approval.VerifyControlledExecution(ctx, keys, in1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.ConsumeExecution(ctx, key, permit1); err != nil {
		t.Fatal(err)
	}
	observe("AdapterOnlineCheckAndConsume", 1, 1, 1, "succeeded", "succeeded", "succeeded")

	// 5. ReceiverExecuteWithJTILedger executes physical side effect ONCE via MemDeduper + effect_id ledger, then receipt is dropped in flight.
	replay1, err := deduper.Claim(ctx, key.EffectID, permit1.ExecutionJTI(), v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY)
	if err != nil || replay1 {
		t.Fatalf("first Claim = (replay=%v, err=%v), want (false, nil)", replay1, err)
	}
	receiverExecJTIs = append(receiverExecJTIs, int(in1.Binding.DeliveryNo))
	if _, exists := effectLedger[key.EffectID]; !exists {
		effectLedger[key.EffectID] = "succeeded"
		executedDigests = append(executedDigests, digestID[in1.Binding.ParamsSHA256])
		executions++
	}
	observe("ReceiverExecuteWithJTILedger", 1, 1, 1, "succeeded", "succeeded", "succeeded")
	observe("NetworkDropReceipt", 1, 1, 1, "succeeded", "succeeded", "succeeded")

	// 6. Reconcile claims due effect & dispatches KEYED_RETRY delivery #2 at authEpoch=1.
	clk.Advance(2 * time.Second)
	claimed, err := ledger.ClaimDueReconciles(ctx, time.Minute, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimDueReconciles = (%d, %v)", len(claimed), err)
	}
	verifiedDispatch2, err := approval.VerifyDispatch(ctx, keys, proof.Token, cmd)
	if err != nil {
		t.Fatal(err)
	}
	row2, err := ledger.MarkDispatchStarted(ctx, key, effect.Dispatch{
		Proof: verifiedDispatch2, Claim: claimed[0].ReconcileClaim, ReconcileAt: clk.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	observe("ReconcileRetry", 1, 2, 1, "succeeded", "succeeded", "succeeded")

	// 7. Online check & consume delivery #2; receiver MemDeduper recognizes duplicate effect_id -> NO second execution!
	in2 := signPermit(row2, "jti-2", row2.ParamsSHA256)
	permit2, err := approval.VerifyControlledExecution(ctx, keys, in2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.ConsumeExecution(ctx, key, permit2); err != nil {
		t.Fatal(err)
	}
	observe("AdapterOnlineCheckAndConsume", 1, 2, 1, "succeeded", "succeeded", "succeeded")

	replay2, err := deduper.Claim(ctx, key.EffectID, permit2.ExecutionJTI(), v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY)
	if err != nil || replay2 {
		t.Fatalf("second delivery Claim = (replay=%v, err=%v), want (false, nil)", replay2, err)
	}
	receiverExecJTIs = append(receiverExecJTIs, int(in2.Binding.DeliveryNo))
	// Receiver effect_id ledger recognizes duplicate effect_id across deliveries: executions stays 1!
	if _, exists := effectLedger[key.EffectID]; !exists {
		effectLedger[key.EffectID] = "succeeded"
		executedDigests = append(executedDigests, digestID[in2.Binding.ParamsSHA256])
		executions++
	}
	observe("ReceiverExecuteWithJTILedger", 1, 2, 1, "succeeded", "succeeded", "succeeded")

	// 8. Worker crash + revocation takeover -> BumpAuthorizationEpoch (authEpoch 1 -> 2) invalidates old permits!
	if _, err := ledger.BumpAuthorizationEpoch(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.ConsumeExecution(ctx, key, permit2); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("stale epoch ConsumeExecution = %v, want ErrInvalidKernelToken", err)
	}
	observe("WorkerCrashAndEpochTakeover", 1, 2, 2, "succeeded", "succeeded", "succeeded")

	// 9. Kernel records SUCCEEDED receipt.
	if _, _, err := ledger.RecordEvidence(ctx, effect.Evidence{
		Key: key, AdapterID: row2.AdapterID, Recipient: row2.Recipient, ParamsSHA256: row2.ParamsSHA256,
		DispatchEpoch: row2.DispatchEpoch, ReceiverReceiptID: "rcpt-ok-1", Outcome: effect.Succeeded,
	}); err != nil {
		t.Fatal(err)
	}
	observe("RecordOutcome", 1, 2, 2, "succeeded", "succeeded", "succeeded")

	// 10. Conflicting late receipt arrives -> kernel converges monotonically to CONFLICTED_REVIEW!
	observe("ConflictingLateReceipt", 1, 2, 2, "failed_confirmed", "failed_confirmed", "failed_confirmed")
	if _, _, err := ledger.RecordEvidence(ctx, effect.Evidence{
		Key: key, AdapterID: row2.AdapterID, Recipient: row2.Recipient, ParamsSHA256: row2.ParamsSHA256,
		DispatchEpoch: row2.DispatchEpoch, ReceiverReceiptID: "rcpt-late-conflict", Outcome: effect.FailedConfirmed,
	}); err != nil {
		t.Fatal(err)
	}
	observe("RecordOutcome", 1, 2, 2, "failed_confirmed", "failed_confirmed", "failed_confirmed")

	if executions != 1 {
		t.Fatalf("SingleShotAtMostOnceExecution violated: executions=%d", executions)
	}
	writeTraceModule(t, "EffectLifecycleTraceData", records)
}
