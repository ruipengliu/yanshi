package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	core "github.com/ruipengliu/yanshi/sdk/go/adapter"
)

const (
	testA2ACapability    = "travel"
	testA2ARecipient     = "travel-agent"
	testA2AResource      = "reserve"
	testA2AProfile       = "urn:yanshi:a2a:receipts:v1"
	testA2APeerToken     = "outbound-test-token"
	testA2ACallbackToken = "callback-test-token"
	testA2AServiceToken  = "l0-test-token"
	testA2ATask          = "05000000-0000-4000-8000-000000000001"
	testA2AAccepted      = "05000000-0000-4000-8000-000000000002"
	testA2ACompleted     = "05000000-0000-4000-8000-000000000003"
	testA2AContradiction = "05000000-0000-4000-8000-000000000004"
	testA2ACancelled     = "05000000-0000-4000-8000-000000000005"
)

type a2aMode struct {
	name        string
	idempotency v2.IdempotencyMode
	reconcile   v2.ReconcileMode
}

var a2aModes = []a2aMode{
	{"KEYED_RETRY", v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, v2.ReconcileMode_RECONCILE_MODE_NONE},
	{"POLL_BY_EFFECT_ID", v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE, v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID},
	{"NONE", v2.IdempotencyMode_IDEMPOTENCY_MODE_NONE, v2.ReconcileMode_RECONCILE_MODE_NONE},
}

type a2aPeerTask struct{ expiresAt time.Time }

// 对端只读取自己的任务表和时钟；请求日志计数与实际动作计数独立。
type a2aPeer struct {
	mu                                          sync.Mutex
	mode                                        a2aMode
	clock                                       *clock.Fake
	tasks                                       map[string]a2aPeerTask
	sends, polls, cancels, actions, unsupported int
	drop, deferAction                           bool
	arrived, release                            chan struct{}
}

func (p *a2aPeer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var rpc struct {
		ID, Method, JSONRPC string
		Params              struct {
			ID      string
			Message struct {
				MessageID, Role, Kind string
				Parts                 []struct{ Kind, Text string }
			}
			Metadata map[string]struct {
				EffectID string
				NotAfter time.Time
			}
		}
	}
	if r.Header.Get("Authorization") != "Bearer "+testA2APeerToken || r.Header.Get("A2A-Version") != a2a.ProtocolVersion ||
		r.Header.Get("A2A-Extensions") != testA2AProfile || json.NewDecoder(r.Body).Decode(&rpc) != nil ||
		rpc.JSONRPC != "2.0" || rpc.ID == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	binding := rpc.Params.Metadata[testA2AProfile]
	id, now := binding.EffectID, p.clock.Now()
	if id == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	current, found := p.tasks[id]
	first := false
	state, accepted, terminal := "completed", testA2AAccepted, testA2ACompleted
	cancelReceipt, notExecuted := "", false
	if p.deferAction {
		state, terminal = "working", ""
	}
	switch rpc.Method {
	case "message/send":
		p.sends++
		if rpc.Params.Message.MessageID != id || rpc.Params.Message.Role != "user" ||
			len(rpc.Params.Message.Parts) != 1 || rpc.Params.Message.Parts[0].Text != `{"context":"after 10","task":"reserve a seat"}` {
			p.mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if found && (p.mode.name != "KEYED_RETRY" || !now.Before(current.expiresAt)) {
			p.unsupported++
		}
		if !now.Before(binding.NotAfter) {
			p.mu.Unlock()
			w.WriteHeader(http.StatusGone)
			return
		}
		first = !found
		if !found || p.mode.name != "KEYED_RETRY" || !now.Before(current.expiresAt) {
			if !p.deferAction {
				p.actions++
			}
			p.tasks[id] = a2aPeerTask{expiresAt: now.Add(20 * time.Second)}
		}
	case "tasks/get":
		p.polls++
		if !found || (rpc.Params.ID != testA2ATask && rpc.Params.ID != id) {
			p.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}
	case "tasks/cancel":
		p.cancels++
		if !found || rpc.Params.ID != testA2ATask {
			p.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}
		state, terminal = "working", ""
		if p.deferAction {
			state, cancelReceipt, notExecuted = "canceled", testA2ACancelled, true
		}
	default:
		p.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p.mu.Unlock()
	if first && p.arrived != nil {
		close(p.arrived)
		<-p.release
	}
	if first && p.drop {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.Close()
		}
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": rpc.ID,
		"result": a2aTaskStatus(id, state, accepted, terminal, cancelReceipt, notExecuted)})
}

func a2aTaskStatus(effectID, state, accepted, terminal, cancelled string, notExecuted bool) map[string]any {
	return map[string]any{
		"kind": "task", "id": testA2ATask,
		"status": map[string]any{"state": state, "message": map[string]any{"parts": []map[string]string{{"kind": "text", "text": "receiver result"}}}},
		"metadata": map[string]any{testA2AProfile: map[string]any{
			"effectId": effectID, "acceptedReceiptId": accepted, "terminalReceiptId": terminal,
			"cancelReceiptId": cancelled, "confirmedNotExecuted": notExecuted,
		}},
	}
}

func (p *a2aPeer) notify(ctx context.Context, target, state, accepted, terminal, cancel string, notExecuted bool) (int, error) {
	p.mu.Lock()
	if len(p.tasks) != 1 {
		p.mu.Unlock()
		return 0, errors.New("expected one task in the receiver")
	}
	var effectID string
	for effectID = range p.tasks {
	}
	p.mu.Unlock()
	raw, err := json.Marshal(a2aTaskStatus(effectID, state, accepted, terminal, cancel, notExecuted))
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	req.Header.Set("X-Callback-Token", testA2ACallbackToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	return res.StatusCode, nil
}

func (p *a2aPeer) assertCounts(t *testing.T, sends, polls, cancels, actions int) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sends != sends || p.polls != polls || p.cancels != cancels || p.actions != actions || p.unsupported != 0 {
		t.Fatalf("peer counted sends=%d polls=%d cancels=%d actions=%d unsupported=%d", p.sends, p.polls, p.cancels, p.actions, p.unsupported)
	}
}

type a2aFixture struct {
	*goldenPath
	peer         *a2aPeer
	registration a2a.Registration
	remote       *a2a.Remote
	closeAdapter func()
	store        a2a.Store
	key          effect.Key
	adapterURL   string
	deliveries   []*v2.ControlledDispatch
}

func newA2AFixture(t *testing.T, g *goldenPath, mode a2aMode, drop, hold bool, store a2a.Store) *a2aFixture {
	t.Helper()
	peer := &a2aPeer{mode: mode, clock: clock.NewFake(g.clk.Now()), tasks: make(map[string]a2aPeerTask), drop: drop}
	if hold {
		peer.arrived, peer.release = make(chan struct{}), make(chan struct{})
	}
	server := httptest.NewServer(peer)
	t.Cleanup(server.Close)
	spec := g.spec
	spec.CapabilityId = testA2ACapability
	spec.AllowedDataLabels = []string{"consent:health"}
	spec.CancelMode = v2.CancelMode_CANCEL_MODE_REQUEST
	if mode.name == "KEYED_RETRY" {
		spec.IdempotencyWindowSeconds = 20
	}
	h := &a2aFixture{goldenPath: g, peer: peer, store: store, registration: a2a.Registration{
		Endpoint: server.URL, Protocol: a2a.ProtocolVersion, Recipient: testA2ARecipient, Resource: testA2AResource,
		Token: testA2APeerToken, CallbackToken: testA2ACallbackToken, Spec: spec,
	}}
	goldenMust(t, g.svc.KernelKeys.GenerateKey(auth.PurposeExecutionProof, goldenLine, "execution"))
	h.startAdapter()
	goldenMust(t, g.stores.Consents.Put(g.ctx, goldenLine, goldenUser, consent.Kind("health"), g.clk.Now()))
	params := []byte(`{"task":"reserve a seat","context":"after 10"}`)
	prepared, err := h.remote.Prepare(g.ctx, &v2.PrepareRequest{CapabilityId: testA2ACapability, CapabilityVersion: spec.CapabilityVersion,
		Recipient: testA2ARecipient, Resource: testA2AResource, ParamsJson: params})
	goldenMust(t, err)
	req, err := g.svc.BuildDecideRequest(g.ctx, g.state(), goldenExec)
	goldenMust(t, err)
	proposal := &v2.Proposal{ProposalId: "send-a2a", ExecId: req.ExecId, ExecEpoch: req.ExecEpoch, ExpectedStateRev: req.StateRev,
		ConsumedSeq: req.FactsThrough, Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
		Intents: []*v2.EffectIntent{{IntentId: "send", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
			CapabilityId: testA2ACapability, CapabilityVersion: spec.CapabilityVersion, Recipient: testA2ARecipient,
			Resource: testA2AResource, ParamsJson: params, SafetyProjection: prepared.SafetyProjection, DataLabels: []string{"consent:health"}}}}
	reply, err := g.svc.SubmitProposal(g.ctx, g.sid, proposal, nil)
	goldenMust(t, err)
	h.key = effect.Key{SessionID: g.sid, EffectID: reply.GetEffectIdsByIntent()["send"]}
	if h.key.EffectID == "" || h.row().DispatchStage != effect.AwaitingApproval {
		t.Fatalf("missing A2A approval: %v", reply)
	}
	return h
}

func (h *a2aFixture) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	return h.svc.CheckExecution(ctx, req, service.ExecutionCaller{Kind: service.CallerAdapter, BusinessLine: goldenLine, ReceiverID: "a2a:" + testA2ARecipient})
}

// 只记录实际发出的信封用于重放断言，不参与重投恢复。
type recordingA2A struct {
	*a2a.Remote
	fixture *a2aFixture
}

func (r recordingA2A) DispatchControlledObservations(ctx context.Context, d *v2.ControlledDispatch) ([]a2a.Observation, error) {
	r.fixture.deliveries = append(r.fixture.deliveries, proto.CloneOf(d))
	return r.Remote.DispatchControlledObservations(ctx, d)
}

func (h *a2aFixture) startAdapter() {
	h.t.Helper()
	raw, err := json.Marshal(h.svc.KernelKeys.JWKS())
	goldenMust(h.t, err)
	var set core.JWKS
	goldenMust(h.t, json.Unmarshal(raw, &set))
	verifier, err := core.NewVerifierFromJWKS(h.clk.Now, 0, set)
	goldenMust(h.t, err)
	adapter, err := a2a.New([]a2a.Registration{h.registration}, h.store, a2a.ControlledConfig{Verifier: verifier, Checker: h}, h.clk, nil)
	goldenMust(h.t, err)
	server := httptest.NewServer(a2a.Handler{Adapter: adapter, Token: testA2AServiceToken})
	h.closeAdapter, h.adapterURL = server.Close, server.URL
	h.t.Cleanup(server.Close)
	h.remote, err = a2a.NewRemote(server.URL, testA2AServiceToken, nil)
	goldenMust(h.t, err)
	opts := h.core.Options()
	opts.ResolveEffect = nil
	opts.AdapterCatalog, err = wiring.NewStaticAdapterCatalog(wiring.AdapterRegistration{
		AdapterID: a2a.AdapterID, ReceiverID: "a2a:" + testA2ARecipient, Recipient: testA2ARecipient, Resource: testA2AResource,
		BusinessLine: goldenLine, Spec: h.registration.Spec, PolicyVersion: "v1", Risk: v2.Risk_RISK_HIGH,
		ApprovalMode: wiring.ApprovalModeAlways, ReconcileTTL: 2 * time.Minute,
		ApprovalParams: []string{"task"}, OptionalApprovalParams: []string{"context"},
	})
	goldenMust(h.t, err)
	opts.ApprovalFields = map[string]func(*v2.EffectIntent) ([]string, error){a2a.AdapterID: a2a.ApprovalParams}
	opts.EffectAdapterFactories = map[string]wiring.EffectAdapterFactory{
		a2a.AdapterID: func(s wiring.AdapterServices) effect.AdapterClient {
			return a2a.EffectClient{Receiver: recordingA2A{h.remote, h}, RecordEvidence: s.RecordEvidence}
		},
	}
	h.core = wiring.New(h.stores, opts)
	h.svc = h.core.Service
}

func (h *a2aFixture) row() effect.Effect {
	h.t.Helper()
	row, err := h.stores.Effects.Get(h.ctx, h.key)
	goldenMust(h.t, err)
	return row
}

func (h *a2aFixture) dispatch() error {
	if err := h.svc.Decide(h.ctx, h.sid, h.key.EffectID, true, goldenApprover); err != nil {
		return err
	}
	return h.dispatchApproved()
}

func (h *a2aFixture) dispatchApproved() error {
	st, err := h.svc.Load(h.ctx, h.sid)
	if err != nil {
		return err
	}
	handled, err := h.core.DispatchPendingEffect(h.ctx, st, goldenExec)
	if !handled && err == nil {
		return errors.New("missing A2A dispatch")
	}
	return err
}

func a2aReconcile(row effect.Effect) *v2.ReconcileRequest {
	return &v2.ReconcileRequest{EffectId: row.EffectID, CapabilityId: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		DispatchEpoch: uint64(row.DispatchEpoch)}
}

func (h *a2aFixture) advance(duration time.Duration) {
	h.clk.Advance(duration)
	h.peer.clock.Advance(duration)
}

func (h *a2aFixture) recover() error {
	return h.core.Reconciler(nil).Step(h.ctx, 1)
}

func (h *a2aFixture) callback(row effect.Effect, state, accepted, terminal, cancel string, notExecuted bool, wantStatus int) {
	h.t.Helper()
	// 模拟对端异步 HTTP 投递，由 L0 接收方按已派发效果转交适配器校验。
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var raw json.RawMessage
		if json.NewDecoder(r.Body).Decode(&raw) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		obs, err := h.remote.ObserveCallback(r.Context(), a2aReconcile(row), r.Header.Get("X-Callback-Token"), raw)
		if errors.Is(err, a2a.ErrClaimMissing) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		err = errors.New("missing untrusted result labels")
		for _, item := range obs {
			if item.Provenance == v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED && len(item.Content) == 1 &&
				len(item.DataLabels) == 2 && item.DataLabels[0] == policy.ThirdParty && item.DataLabels[1] == policy.UntrustedExternal {
				err = a2a.RecordObservations(r.Context(), row, obs, h.svc.RecordEffectEvidence)
				break
			}
		}
		switch {
		case errors.Is(err, effect.ErrDeleted):
			w.WriteHeader(http.StatusGone)
		case err != nil:
			w.WriteHeader(http.StatusConflict)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer listener.Close()
	status, err := h.peer.notify(h.ctx, listener.URL, state, accepted, terminal, cancel, notExecuted)
	goldenMust(h.t, err)
	if status != wantStatus {
		h.t.Fatalf("callback status: got %d, want %d", status, wantStatus)
	}
}

func (h *a2aFixture) assertOutcome(want effect.OutcomeKnowledge) {
	h.t.Helper()
	if row := h.row(); row.OutcomeKnowledge != want {
		h.t.Fatalf("effect outcome = %s, want %s", row.OutcomeKnowledge, want)
	}
}

func (h *a2aFixture) assertReceipts(want ...string) {
	h.t.Helper()
	events, err := eventlog.ReadAll(h.ctx, h.stores.Log, h.sid, 0)
	goldenMust(h.t, err)
	counts := make(map[string]int)
	for _, e := range events {
		if r := e.GetEffectEvidenceRecorded(); r.GetEffectId() == h.key.EffectID {
			counts[r.GetReceiverReceiptId()]++
		}
	}
	for _, id := range want {
		if counts[id] != 1 {
			h.t.Fatalf("evidence receipt %s has %d facts, want one", id, counts[id])
		}
	}
}

func testA2AGolden(t *testing.T) {
	mode := a2aModes[1]
	g := newGoldenPath(t, mode.idempotency, mode.reconcile)
	h := newA2AFixture(t, g, mode, false, false, &a2a.MemStore{})
	handled, err := h.core.DispatchPendingEffect(h.ctx, h.state(), goldenExec)
	goldenMust(t, err)
	if handled || len(h.deliveries) != 0 {
		t.Fatal("dispatched before approval")
	}
	if h.row().DispatchStage != effect.AwaitingApproval {
		t.Fatal("A2A bypassed independent approval")
	}
	goldenMust(t, h.dispatch())
	h.assertOutcome(effect.Succeeded)
	h.assertReceipts(testA2AAccepted, testA2ACompleted)
	h.peer.assertCounts(t, 1, 0, 0, 1)
}

func TestA2ACancelConfirmsUnexecutedTask(t *testing.T) {
	t.Parallel()
	mode := a2aModes[1]
	g := newGoldenPath(t, mode.idempotency, mode.reconcile)
	h := newA2AFixture(t, g, mode, false, false, &a2a.MemStore{})
	h.peer.mu.Lock()
	h.peer.deferAction = true
	h.peer.mu.Unlock()
	goldenMust(t, h.dispatch())
	h.assertOutcome(effect.Pending)
	goldenMust(t, g.svc.CancelEffect(g.ctx, g.sid, h.key.EffectID))
	goldenMust(t, h.recover())
	h.assertOutcome(effect.FailedConfirmed)
	if h.row().CancelDisposition != effect.CancellationAcknowledged {
		t.Fatal("verified non-execution did not acknowledge cancellation")
	}
	h.assertReceipts(testA2AAccepted, testA2ACancelled)
	h.peer.assertCounts(t, 1, 0, 1, 0)
}

func TestA2ACallbackRejectsExpiredClaim(t *testing.T) {
	t.Parallel()
	mode := a2aModes[2]
	g := newGoldenPath(t, mode.idempotency, mode.reconcile)
	h := newA2AFixture(t, g, mode, true, false, &a2a.MemStore{})
	goldenError(t, h.dispatch(), a2a.ErrPeerResponse)
	row := h.row()
	h.callback(row, "working", testA2AAccepted, "", "", false, http.StatusNoContent)
	claim, err := h.store.Get(h.ctx, row.EffectID, h.clk.Now())
	goldenMust(t, err)
	h.advance(claim.ExpiresAt.Sub(h.clk.Now()))
	h.callback(row, "completed", "", testA2ACompleted, "", false, http.StatusNotFound)
	h.assertOutcome(effect.Pending)
	h.assertReceipts(testA2AAccepted)
	h.peer.assertCounts(t, 1, 0, 0, 1)
}

func TestA2APostgresReceipts(t *testing.T) {
	t.Parallel()
	mode := a2aModes[1]
	pool, notifier := pgtest.FreshDatabase(t)
	g := newGoldenPathWithStores(t, mode.idempotency, mode.reconcile, func(clk clock.Clock) wiring.Stores {
		return pgwiring.Postgres(pool, notifier, clk)
	})
	privateDSN := pgtest.Database(t)
	private, err := a2a.OpenPG(t.Context(), privateDSN)
	goldenMust(t, err)
	t.Cleanup(private.Close)
	h := newA2AFixture(t, g, mode, false, false, private)
	goldenMust(t, h.dispatch())
	row := h.row()
	h.callback(row, "completed", testA2AAccepted, testA2ACompleted, "", false, http.StatusNoContent)
	var total, accepted, settled int
	err = pool.QueryRow(h.ctx, `SELECT count(*),
		count(*) FILTER (WHERE receiver_receipt_id = $3 AND outcome_knowledge = 'pending'),
		count(*) FILTER (WHERE receiver_receipt_id = $4 AND outcome_knowledge = 'succeeded')
		FROM effect_receipts WHERE session_id = $1 AND effect_id = $2`,
		h.sid, row.EffectID, testA2AAccepted, testA2ACompleted).Scan(&total, &accepted, &settled)
	goldenMust(t, err)
	if total != 2 || accepted != 1 || settled != 1 {
		t.Fatalf("effect receipts: total=%d accepted=%d terminal=%d", total, accepted, settled)
	}
	h.peer.assertCounts(t, 1, 0, 0, 1)
}

func TestA2AFaultMatrix(t *testing.T) {
	t.Parallel()
	for _, mode := range a2aModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			for _, fault := range []string{"lost_reply", "reordered_callbacks", "expired_window", "revoked", "cancel_in_flight", "restart", "closed_then_deleted", "contradiction"} {
				t.Run(fault, func(t *testing.T) { runA2AFault(t, mode, fault) })
			}
		})
	}
}

func runA2AFault(t *testing.T, mode a2aMode, fault string) {
	store := a2a.Store(&a2a.MemStore{})
	var dsn string
	if fault == "restart" {
		dsn = pgtest.Database(t)
		pg, err := a2a.OpenPG(t.Context(), dsn)
		goldenMust(t, err)
		t.Cleanup(pg.Close)
		store = pg
	}
	g := newGoldenPath(t, mode.idempotency, mode.reconcile)
	h := newA2AFixture(t, g, mode, true, fault == "cancel_in_flight", store)
	sends, polls, cancels := 1, 0, 0
	if fault == "cancel_in_flight" {
		inFlight := make(chan error, 1)
		var release sync.Once
		defer release.Do(func() { close(h.peer.release) })
		go func() { inFlight <- h.dispatch() }()
		goldenMust(t, goldenWait(h.ctx, h.peer.arrived))
		goldenMust(t, h.svc.CancelEffect(h.ctx, h.sid, h.key.EffectID))
		row := h.row()
		if row.CancelDisposition != effect.CancelRequested || row.OutcomeKnowledge != effect.Pending {
			t.Fatalf("cancel request claimed non-execution: %+v", row)
		}
		h.callback(row, "working", testA2AAccepted, "", "", false, http.StatusNoContent)
		goldenMust(t, h.recover())
		cancels++
		if mode.name == "POLL_BY_EFFECT_ID" {
			polls++
			h.assertOutcome(effect.Succeeded)
		} else {
			h.assertOutcome(effect.Unknown)
		}
		if h.row().CancelDisposition != effect.CancelRequested {
			t.Fatal("remote cancel request was recorded as proof of non-execution")
		}
		release.Do(func() { close(h.peer.release) })
		goldenError(t, <-inFlight, a2a.ErrPeerResponse)
	} else {
		goldenError(t, h.dispatch(), a2a.ErrPeerResponse)
	}
	row := h.row()
	switch fault {
	case "lost_reply", "expired_window", "revoked", "restart", "closed_then_deleted":
		if fault == "restart" {
			h.closeAdapter()
			h.store.(*a2a.PGStore).Close()
			again, err := a2a.OpenPG(t.Context(), dsn)
			goldenMust(t, err)
			t.Cleanup(again.Close)
			h.store = again
			h.startAdapter()
		}
		advance := 6 * time.Second
		if fault == "expired_window" {
			advance = 21 * time.Second
		}
		if fault == "revoked" {
			goldenMust(t, h.stores.Consents.Delete(h.ctx, goldenLine, goldenUser, consent.Kind("health")))
			_, err := h.remote.DispatchControlledObservations(h.ctx, h.deliveries[0])
			goldenError(t, err, core.ErrExecutionDenied)
		}
		if fault == "closed_then_deleted" {
			goldenMust(t, h.svc.Close(h.ctx, h.sid, goldenUser, "test close"))
		}
		h.advance(advance)
		err := h.recover()
		if fault == "revoked" && mode.name == "KEYED_RETRY" {
			goldenError(t, err, effect.ErrInvalid)
		} else {
			goldenMust(t, err)
		}
		switch {
		case mode.name == "KEYED_RETRY" && (fault == "lost_reply" || fault == "restart"):
			sends++
			h.assertOutcome(effect.Succeeded)
		case mode.name == "POLL_BY_EFFECT_ID":
			polls++
			h.assertOutcome(effect.Succeeded)
		default:
			h.assertOutcome(effect.Unknown)
		}
		if fault == "expired_window" {
			if h.row().DeliveryNo != 1 || len(h.deliveries) != 1 {
				t.Fatal("retried outside the idempotency window")
			}
			_, err := h.remote.DispatchControlledObservations(h.ctx, h.deliveries[0])
			goldenError(t, err, core.ErrExecutionDenied)
		}
	}
	h.callback(row, "completed", "", testA2ACompleted, "", false, http.StatusNoContent)
	h.callback(row, "working", testA2AAccepted, "", "", false, http.StatusNoContent)
	h.callback(row, "completed", "", testA2ACompleted, "", false, http.StatusNoContent)
	h.assertOutcome(effect.Succeeded)
	h.assertReceipts(testA2AAccepted, testA2ACompleted)
	if fault == "contradiction" {
		h.callback(row, "failed", "", testA2AContradiction, "", true, http.StatusNoContent)
		h.assertOutcome(effect.ConflictedReview)
		h.assertReceipts(testA2AContradiction)
	}
	if fault == "cancel_in_flight" {
		h.callback(row, "canceled", "", "", testA2ACancelled, true, http.StatusNoContent)
		h.assertOutcome(effect.ConflictedReview)
		if h.row().CancelDisposition != effect.CancellationAcknowledged {
			t.Fatal("separate cancellation receipt did not record verified non-execution")
		}
		h.assertReceipts(testA2ACancelled)
	}
	if fault == "closed_then_deleted" {
		notices, err := h.stores.Outbox.List(h.ctx, goldenLine)
		goldenMust(t, err)
		found := false
		for _, notice := range notices {
			found = found || notice.Kind == outbox.EffectReconciledAfterClose
		}
		if !found {
			t.Fatal("missing after-close evidence outbox")
		}
		goldenMust(t, h.svc.Delete(h.ctx, h.sid, "end_user", ""))
		_, err = h.core.Janitor("janitor", nil, nil, 0).Step(h.ctx)
		goldenMust(t, err)
		h.callback(row, "failed", "", testA2AContradiction, "", true, http.StatusGone)
	}
	h.rejectCrossEffectReplay(row)
	h.peer.assertCounts(t, sends, polls, cancels, 1)
}

func (h *a2aFixture) rejectCrossEffectReplay(row effect.Effect) {
	h.t.Helper()
	// 模拟审批签发端复用了已被其他效果占用的 JTI。新投递本身必须通过真实 L0 复核。
	mode := h.peer.mode
	other := newA2AFixture(h.t, newGoldenPath(h.t, mode.idempotency, mode.reconcile), mode, false, false, h.store)
	goldenMust(h.t, other.svc.Decide(other.ctx, other.sid, other.key.EffectID, true, goldenApprover))
	approved := other.row()
	priorID, err := h.svc.EffectApproval.IDs.ForSession("eff", row.SessionID)
	goldenMust(h.t, err)
	_, duplicate, err := h.store.Claim(h.ctx, a2a.Claim{EffectID: priorID, JTI: approved.ApprovalProofID, ExpiresAt: h.clk.Now().Add(time.Hour)})
	goldenMust(h.t, err)
	if duplicate || priorID == approved.EffectID {
		h.t.Fatal("invalid replay fixture")
	}
	goldenError(h.t, other.dispatchApproved(), core.ErrReplayConflict)
	other.peer.assertCounts(h.t, 0, 0, 0, 0)
}

func TestA2AControlledReplayAcrossRestart(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		store := &a2a.MemStore{}
		testA2AControlledReplay(t, func() a2a.Store { return store })
	})
	t.Run("private_postgres", func(t *testing.T) {
		dsn := pgtest.Database(t)
		testA2AControlledReplay(t, func() a2a.Store {
			store, err := a2a.OpenPG(t.Context(), dsn)
			goldenMust(t, err)
			t.Cleanup(store.Close)
			return store
		})
	})
}

func testA2AControlledReplay(t *testing.T, open func() a2a.Store) {
	mode := a2aModes[0]
	h := newA2AFixture(t, newGoldenPath(t, mode.idempotency, mode.reconcile), mode, true, false, open())
	goldenError(t, h.dispatch(), a2a.ErrPeerResponse)
	first := h.deliveries[0]
	before, err := h.store.Get(h.ctx, h.key.EffectID, h.clk.Now())
	goldenMust(t, err)
	h.closeAdapter()
	if pg, ok := h.store.(*a2a.PGStore); ok {
		pg.Close()
	}
	h.store = open()
	h.startAdapter()
	_, err = h.remote.DispatchControlledObservations(h.ctx, first)
	goldenError(t, err, core.ErrExecutionDenied)
	h.advance(6 * time.Second)
	goldenMust(t, h.recover())
	h.assertOutcome(effect.Succeeded)
	if len(h.deliveries) != 2 || h.deliveries[1].Request.DeliveryNo != 2 || first.Request.DeliveryNo != 1 ||
		!proto.Equal(first.Authorization.GetApproved(), h.deliveries[1].Authorization.GetApproved()) {
		t.Fatal("retry did not restore original approval")
	}
	after, err := h.store.Get(h.ctx, h.key.EffectID, h.clk.Now())
	goldenMust(t, err)
	if after.JTI != h.row().ApprovalProofID || before.JTI != after.JTI || !before.ExpiresAt.Equal(after.ExpiresAt) || after.RemoteTaskID != testA2ATask {
		t.Fatal("lost or extended private claim")
	}
	_, err = h.remote.DispatchControlledObservations(h.ctx, h.deliveries[1])
	goldenError(t, err, core.ErrExecutionDenied)
	h.advance(15 * time.Second)
	_, err = h.remote.DispatchControlledObservations(h.ctx, h.deliveries[1])
	goldenError(t, err, core.ErrDispatchDeadline)
	raw, err := protojson.Marshal(first)
	goldenMust(t, err)
	for _, tc := range []struct {
		path, media string
		body        []byte
		status      int
	}{
		{"dispatch", "application/json", nil, http.StatusForbidden},
		{"controlled-dispatch", "application/json; charset=utf-8", raw, http.StatusForbidden},
		{"controlled-dispatch", "text/plain", raw, http.StatusUnsupportedMediaType},
		{"controlled-dispatch", "application/json", append([]byte(`{"protocolVersion":1,`), raw[1:]...), http.StatusBadRequest},
		{"controlled-dispatch", "application/x-protobuf", []byte{0xff}, http.StatusBadRequest},
	} {
		req, err := http.NewRequestWithContext(h.ctx, http.MethodPost, h.adapterURL+a2a.HTTPPrefix+tc.path, bytes.NewReader(tc.body))
		goldenMust(t, err)
		req.Header.Set("X-Yanshi-Adapter-Token", testA2AServiceToken)
		req.Header.Set("Content-Type", tc.media)
		res, err := http.DefaultClient.Do(req)
		goldenMust(t, err)
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Fatalf("%s %s: got %d want %d", tc.path, tc.media, res.StatusCode, tc.status)
		}
	}
	h.peer.assertCounts(t, 2, 0, 0, 1)
}

func TestA2AClaimStores(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"memory", "private_postgres"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			store := a2a.Store(&a2a.MemStore{})
			var reopen func() a2a.Store
			if mode == "private_postgres" {
				dsn := pgtest.Database(t)
				reopen = func() a2a.Store {
					s, err := a2a.OpenPG(ctx, dsn)
					goldenMust(t, err)
					t.Cleanup(s.Close)
					return s
				}
				store = reopen()
			}
			now := time.Unix(500, 0).UTC()
			c := a2a.Claim{JTI: "proof", EffectID: "effect", ExpiresAt: now.Add(time.Hour)}
			results := make(chan bool, 2)
			errs := make(chan error, 2)
			for range 2 {
				go func() {
					_, replay, err := store.Claim(ctx, c)
					results <- replay
					errs <- err
				}()
			}
			first, second := <-results, <-results
			goldenMust(t, <-errs)
			goldenMust(t, <-errs)
			if first == second {
				t.Fatal("reservation did not acquire exactly one first claim")
			}
			goldenMust(t, store.BindTask(ctx, c.EffectID, testA2ATask, now))
			if reopen != nil {
				store.(*a2a.PGStore).Close()
				store = reopen()
			}
			got, err := store.Get(ctx, c.EffectID, now)
			goldenMust(t, err)
			if got.JTI != c.JTI || got.RemoteTaskID != testA2ATask || !got.ExpiresAt.Equal(c.ExpiresAt) {
				t.Fatalf("lost private binding: %+v", got)
			}
			goldenError(t, store.BindTask(ctx, c.EffectID, testA2ACompleted, now), core.ErrReplayConflict)
			other := c
			other.EffectID = "other"
			_, _, err = store.Claim(ctx, other)
			goldenError(t, err, core.ErrReplayConflict)
			goldenError(t, store.BindTask(ctx, c.EffectID, testA2ATask, c.ExpiresAt), a2a.ErrClaimMissing)
			goldenMust(t, store.Prune(ctx, c.ExpiresAt))
			goldenError(t, store.BindTask(ctx, c.EffectID, testA2ATask, c.ExpiresAt), a2a.ErrClaimMissing)
			_, replay, err := store.Claim(ctx, other)
			goldenMust(t, err)
			if replay {
				t.Fatal("expired claim survived pruning")
			}
		})
	}
}
