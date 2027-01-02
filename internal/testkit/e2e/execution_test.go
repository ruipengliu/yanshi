package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/feed"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func runWorkerSteps(t *testing.T, w *runtime.Worker, maxSteps int, done func() bool) {
	t.Helper()
	for range maxSteps {
		if done() {
			return
		}
		did, err := w.Step(t.Context())
		if err != nil {
			t.Fatalf("worker step failed: %v", err)
		}
		if !did {
			break
		}
	}
	if !done() {
		t.Fatalf("condition not met within %d worker steps", maxSteps)
	}
}

func makeOutputIntent(t *testing.T, id, recipient, text string) *v1.EffectIntent {
	t.Helper()
	params, err := json.Marshal(map[string]any{"text": text})
	executionMust(t, err)
	hash, err := jcs.ParamsSHA256(params)
	executionMust(t, err)
	return &v1.EffectIntent{
		IntentId:          id,
		Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
		CapabilityId:      "output",
		CapabilityVersion: "v1",
		Recipient:         recipient,
		Resource:          "output://" + recipient + "/" + id,
		ParamsJson:        params,
		SafetyProjection: &v1.SafetyProjection{
			Recipient:     recipient,
			PayloadSha256: hash,
			Texts:         []string{text},
		},
	}
}

func v2DecideMux(decide orchestrator.DecideFunc) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /negotiate", decider.StandardProfile(decider.TierL0Mediated).HTTPHandler())
	mux.Handle("POST /decide", orchestrator.HTTPHandler(decide, nil))
	return mux
}

func TestExecutionV2EndToEndAndStepToken(t *testing.T) {
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	executionMust(t, err)
	executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step-biz"))

	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	var core *wiring.Kernel
	var decideCalls atomic.Int32
	var gotStepToken string
	var gotNegotiateTier string

	mux := http.NewServeMux()
	negotiateHandler := decider.StandardProfile(decider.TierL0Mediated).HTTPHandler()
	mux.HandleFunc("POST /negotiate", func(w http.ResponseWriter, r *http.Request) {
		gotNegotiateTier = decider.TierL0Mediated
		negotiateHandler.ServeHTTP(w, r)
	})
	mux.Handle("POST /decide", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		decideCalls.Add(1)
		if req.GetStepToken() == "" {
			return nil, fmt.Errorf("missing step_token in DecideRequest")
		}
		gotStepToken = req.GetStepToken()
		// 使用内核签发的 Ed25519 step_token 真实调用 /v1/snapshots。
		sr := httptest.NewRequest(http.MethodPost, "/v1/snapshots", strings.NewReader("snap-v1"))
		sr.Header.Set("Authorization", "Bearer "+req.GetStepToken())
		sw := httptest.NewRecorder()
		gateway.New(core, gateway.Options{}).Handler().ServeHTTP(sw, sr)
		if sw.Code != http.StatusCreated || !strings.Contains(sw.Body.String(), "artifact://") {
			return nil, fmt.Errorf("snapshot endpoint failed: %d %s", sw.Code, sw.Body.String())
		}
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			Intents:          []*v1.EffectIntent{makeOutputIntent(t, "reply-1", "user", "echo: ping-v1")},
		}, nil
	}), nil))

	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc

	bus := live.NewMemBus()
	core = wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops, Security: wiring.SecurityOptions{KernelKeys: keys}, Observability: wiring.ObservabilityOptions{Live: bus}})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	deltas, unsub := bus.Subscribe(sid)
	defer unsub()

	sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hello"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	// Worker 内置 OUTPUT 派发器应自动审核并通过单事务原子提交 OutputDelivered + RunCompleted。
	runWorkerSteps(t, w, 10, func() bool {
		cur, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := cur.Executions.Get(sub.ExecID)
		return r != nil && r.Status == session.ExecutionDone
	})

	if decideCalls.Load() != 1 || gotStepToken == "" || gotNegotiateTier != decider.TierL0Mediated {
		t.Fatalf("unexpected v2 decide trace: calls=%d, token=%q, tier=%q", decideCalls.Load(), gotStepToken, gotNegotiateTier)
	}
	select {
	case d := <-deltas:
		t.Fatalf("unexpected unmoderated live delta in v2 path: %+v", d)
	default:
	}

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	r := st.Executions.Get(sub.ExecID)
	exec := st.Executions.Get(sub.ExecID)
	if exec == nil || exec.Active || exec.Status != session.ExecutionDone || exec.StartSeq != r.StartSeq || len(exec.PendingEffectIDs(st)) != 0 {
		t.Fatalf("unexpected execution projection: %+v (run start seq=%d)", exec, r.StartSeq)
	}

	// 验证 GET /events 与 GET /stream 均能收到带完整 params_json、proposal_id、effect_id 的输出 EffectDispatched 及同批 ExecutionStarted。
	api := (&httpapi.Server{Auth: auth.Insecure{}, Service: core.Service, Live: bus, Feeds: core.FeedSource().Hub}).Handler()
	eventsReq := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sid+"/events", nil)
	eventsRec := httptest.NewRecorder()
	api.ServeHTTP(eventsRec, eventsReq)
	if eventsRec.Code != http.StatusOK {
		t.Fatalf("GET /events status %d: %s", eventsRec.Code, eventsRec.Body.String())
	}
	var eventsBody struct {
		Events []json.RawMessage `json:"events"`
	}
	executionMust(t, json.Unmarshal(eventsRec.Body.Bytes(), &eventsBody))
	var sawDelivered, sawStarted bool
	for _, raw := range eventsBody.Events {
		ev := &v1.Event{}
		executionMust(t, protojson.Unmarshal(raw, ev))
		if disp := ev.GetEffectDispatched(); disp != nil && disp.GetOutput() != nil {
			d := disp.GetOutput()
			sawDelivered = true
			if d.GetExecId() != sub.ExecID || d.GetProposalId() != "prop-"+sub.ExecID ||
				disp.GetEffectId() != exec.EffectIDs[0] || !strings.Contains(string(d.GetParamsJson()), "echo: ping-v1") {
				t.Fatalf("unexpected output EffectDispatched in /events: %+v", disp)
			}
		}
		if s := ev.GetExecutionStarted(); s != nil && s.GetExecId() == sub.ExecID {
			sawStarted = true
		}
	}
	if !sawDelivered || !sawStarted {
		t.Fatalf("expected both output EffectDispatched and ExecutionStarted in /events: delivered=%v started=%v", sawDelivered, sawStarted)
	}

	streamCtx, cancelStream := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelStream()
	streamReq := httptest.NewRequestWithContext(streamCtx, http.MethodGet, "/v1/sessions/"+sid+"/stream", nil)
	streamReq.Header.Set("Last-Event-ID", "0")
	streamRec := &streamCancelRecorder{ResponseRecorder: httptest.NewRecorder(), onSecondFlush: cancelStream}
	api.ServeHTTP(streamRec, streamReq)
	body := streamRec.Body.String()
	if !strings.Contains(body, `"effectDispatched"`) || !strings.Contains(body, `"EFFECT_KIND_OUTPUT"`) || !strings.Contains(body, "prop-"+sub.ExecID) || !strings.Contains(body, `"executionStarted"`) {
		t.Fatalf("expected output EffectDispatched and ExecutionStarted in SSE /stream, got:\n%s", body)
	}
}

type streamCancelRecorder struct {
	*httptest.ResponseRecorder
	flushes       int
	onSecondFlush func()
}

func (r *streamCancelRecorder) Flush() {
	r.ResponseRecorder.Flush()
	r.flushes++
	if r.flushes >= 1 && strings.Contains(r.Body.String(), `"EFFECT_KIND_OUTPUT"`) && r.onSecondFlush != nil {
		r.onSecondFlush()
	}
}

func TestExecutionV2StartSeqCaps8MiBWindow(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	var captured *v1.DecideRequest
	var wireBytes int
	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		raw, err := protojson.Marshal(req)
		if err != nil {
			return nil, err
		}
		captured, wireBytes = req, len(raw)
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc

	core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops})
	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)

	// 预先提交超过 8 MiB 的历史回合事件，验证后续 Run 不会被全量回放撑爆 DecideRequest。
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	bigPayload := strings.Repeat("h", 1<<20)
	for i := range 9 {
		runID := fmt.Sprintf("old_run_%d", i)
		executionMust(t, core.Store.Commit(t.Context(), st,
			&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: runID, Input: textBlocks(bigPayload)}}},
			&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: runID, BizVersion: "1", ExecEpoch: 1}}},
			&v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{ExecId: runID, ExecEpoch: 1, ProposalId: "p-done-" + runID, StateRev: 1, ConsumedSeq: st.Seq + 2, ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}},
		))
	}

	sub, err := core.Service.Submit(t.Context(), sid, textBlocks("latest turn"))
	executionMust(t, err)
	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 10, func() bool {
		cur, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := cur.Executions.Get(sub.ExecID)
		return r != nil && r.Status == session.ExecutionDone
	})

	if captured == nil || wireBytes >= orchestrator.MaxHTTPBody || wireBytes > 64<<10 {
		t.Fatalf("DecideRequest unexpectedly large: %d bytes (limit %d)", wireBytes, orchestrator.MaxHTTPBody)
	}
	cur, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	newRun := cur.Executions.Get(sub.ExecID)
	if len(captured.GetNewFacts()) == 0 || captured.GetNewFacts()[0].GetSeq() != newRun.StartSeq {
		t.Fatalf("expected new_facts to start at requested_seq=%d, got first seq=%d (total=%d)",
			newRun.StartSeq, captured.GetNewFacts()[0].GetSeq(), len(captured.GetNewFacts()))
	}
}

func TestExecutionV2BarrierExhaustionAndRollover(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated, MaxBarrierRetries: 2},
	})
	executionMust(t, err)

	var core *wiring.Kernel
	var sid string
	var run1Calls atomic.Int32
	var rolloverInputs [][]string
	mux := v2DecideMux(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		var blocks []string
		for _, fact := range req.GetNewFacts() {
			if rr := fact.GetInputAccepted(); rr != nil {
				for _, b := range rr.GetInput() {
					if txt := b.GetText().GetText(); txt != "" {
						blocks = append(blocks, txt)
					}
				}
			}
		}
		if len(blocks) > 0 && strings.Contains(blocks[0], "steer-") {
			rolloverInputs = append(rolloverInputs, blocks)
			return &v1.Proposal{
				ProposalId:       "prop-" + req.GetExecId(),
				ExecId:           req.GetExecId(),
				ExecEpoch:        req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq:      req.GetFactsThrough(),
				Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		}
		// Run 1 每次决策期间都注入新 Steered 插话，触发连续 COMMIT_BARRIER_NO_UNCONSUMED_FACTS 冲突。
		n := run1Calls.Add(1)
		if _, err := core.Service.Submit(ctx, sid, textBlocks(fmt.Sprintf("steer-%d", n))); err != nil {
			return nil, err
		}
		return &v1.Proposal{
			ProposalId:       fmt.Sprintf("prop-%s-%d", req.GetExecId(), n),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc

	core = wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops})
	sid, err = core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, textBlocks("initial"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 20, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		return st.Active() == nil && st.Executions.Len() >= 2
	})

	// 初始 1 次 + MaxBarrierRetries(2) = 3 次决策，之后稳定失败并滚动到下一 Run。
	if got := run1Calls.Load(); got != 3 {
		t.Fatalf("expected 3 decide attempts before barrier exhaustion, got %d", got)
	}
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	firstExec := st.Executions.Get(sub.ExecID)
	if firstExec == nil || firstExec.Status != session.ExecutionFailed || firstExec.FailureCode != "barrier_exhausted" {
		t.Fatalf("expected first execution failed with barrier_exhausted, got %+v", firstExec)
	}
	runs := st.Executions
	var secondExec *session.Execution
	for id, ex := range runs.All {
		if id != sub.ExecID {
			secondExec = ex
		}
	}
	if runs.Len() != 2 || secondExec == nil || secondExec.Status != session.ExecutionDone {
		t.Fatalf("expected [failed, done] runs, got %+v", runs)
	}
	wantSteered := []string{"steer-1", "steer-2", "steer-3"}
	if len(rolloverInputs) != 1 || !slices.Equal(rolloverInputs[0], wantSteered) {
		t.Fatalf("expected rolled-over steered inputs %v in next run, got %v", wantSteered, rolloverInputs)
	}
}

func TestExecutionV2MultiBusinessLineIsolation(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	_, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	var mu sync.Mutex
	hits := map[string]int{}
	recordHit := func(k string) {
		mu.Lock()
		hits[k]++
		mu.Unlock()
	}

	muxA := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		recordHit("v2-a")
		return &v1.Proposal{
			ProposalId: "p-a-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	})
	muxB := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		recordHit("v2-b")
		return &v1.Proposal{
			ProposalId: "p-b-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		switch req.URL.Host {
		case "a.v1.test":
			muxA.ServeHTTP(rec, req)
		case "b.v1.test":
			muxB.ServeHTTP(rec, req)
		default:
			http.NotFound(rec, req)
		}
		return rec.Result(), nil
	})}
	targets, err := target.NewRegistry(
		&target.Target{BusinessLine: "biz-a", ID: "companion", Version: "1", Decider: target.DeciderEndpoint{URL: "http://a.v1.test", GuaranteeTier: decider.TierL0Mediated}},
		&target.Target{BusinessLine: "biz-b", ID: "companion", Version: "1", Decider: target.DeciderEndpoint{URL: "http://b.v1.test", GuaranteeTier: decider.TierL0Mediated}},
	)
	executionMust(t, err)
	core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: hc})
	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))

	for _, bl := range []string{"biz-a", "biz-b"} {
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: bl, EndUser: "user", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hi "+bl))
		executionMust(t, err)
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Executions.Get(sub.ExecID)
			return r != nil && r.Status == session.ExecutionDone
		})
	}

	if hits["v2-a"] != 1 || hits["v2-b"] != 1 {
		t.Fatalf("unexpected routing hits: %+v", hits)
	}
}

func TestExecutionV2InterruptDuringDecideFencesTokenAndLateProposal(t *testing.T) {
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	executionMust(t, err)
	executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step-biz"))

	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	var core *wiring.Kernel
	inDecide := make(chan *v1.DecideRequest, 1)
	releaseDecide := make(chan struct{})
	var snapshotStatusDuringInterrupt int

	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		inDecide <- req
		<-releaseDecide
		sr := httptest.NewRequest(http.MethodPost, "/v1/snapshots", strings.NewReader("late-snap"))
		sr.Header.Set("Authorization", "Bearer "+req.GetStepToken())
		sw := httptest.NewRecorder()
		gateway.New(core, gateway.Options{}).Handler().ServeHTTP(sw, sr)
		snapshotStatusDuringInterrupt = sw.Code
		return &v1.Proposal{
			ProposalId:       "late-prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc
	core = wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops, Security: wiring.SecurityOptions{KernelKeys: keys}})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hi"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	stepErrCh := make(chan error, 1)
	go func() {
		for range 5 {
			did, err := w.Step(t.Context())
			if err != nil {
				stepErrCh <- err
				return
			}
			if !did {
				break
			}
		}
		stepErrCh <- nil
	}()

	req := <-inDecide
	executionMust(t, core.Service.Interrupt(t.Context(), sid, sub.ExecID))
	close(releaseDecide)

	if err := <-stepErrCh; err != nil {
		t.Fatalf("worker step failed: %v", err)
	}
	if snapshotStatusDuringInterrupt != http.StatusUnauthorized {
		t.Fatalf("expected old step_token to be rejected with 401 after interrupt, got %d", snapshotStatusDuringInterrupt)
	}

	lateProposal := &v1.Proposal{
		ProposalId:       "late-prop-direct",
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}
	if _, err := core.Service.SubmitProposal(t.Context(), sid, lateProposal, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected late proposal rejected with ErrConflict, got %v", err)
	}

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	r := st.Executions.Get(sub.ExecID)
	exec := st.Executions.Get(sub.ExecID)
	if r == nil || r.Status != session.ExecutionInterrupted || exec == nil || exec.Active || exec.Status != session.ExecutionInterrupted || exec.ExecEpoch != 2 {
		t.Fatalf("unexpected run/exec after interrupt: run=%+v exec=%+v", r, exec)
	}
}

func TestExecutionV2InterruptCancelsPendingEffects(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	outputIntent := makeOutputIntent(t, "reply-cancel", "user", "to-be-cancelled")
	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			Intents:          []*v1.EffectIntent{outputIntent},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc

	var stageOutputCalls atomic.Int32
	inPol := make(chan struct{}, 1)
	releasePol := make(chan struct{})
	blockingPol := extPolicyFunc(func(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
		if req.Stage != spipolicy.StageOutput {
			return base, nil
		}
		if stageOutputCalls.Add(1) != 2 {
			return base, nil
		}
		select {
		case inPol <- struct{}{}:
		default:
		}
		<-releasePol
		return base, nil
	})

	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops, Security: wiring.SecurityOptions{ExternalPolicy: blockingPol}})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hello"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	stepErr := make(chan error, 1)
	go func() {
		for range 8 {
			did, err := w.Step(t.Context())
			if err != nil {
				stepErr <- err
				return
			}
			if !did {
				break
			}
		}
		stepErr <- nil
	}()

	// 卡在"提案已接受、OUTPUT 策略通过前未送达"窗口，注入中断。
	<-inPol
	executionMust(t, core.Service.Interrupt(t.Context(), sid, sub.ExecID))
	close(releasePol)

	if err := <-stepErr; err != nil {
		t.Fatalf("worker step failed: %v", err)
	}

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	effID := st.Executions.Get(sub.ExecID).EffectIDs[0]
	if r := st.Executions.Get(sub.ExecID); r == nil || r.Status != session.ExecutionInterrupted {
		t.Fatalf("expected run interrupted, got %+v", r)
	}
	track := st.EffectStates.Get(effID)
	if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH ||
		track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED {
		t.Fatalf("unexpected effect track after interrupt: %+v", track)
	}
	row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
	executionMust(t, err)
	if row.CancelDisposition != effect.CancelledBeforeDispatch || row.OutcomeKnowledge != effect.FailedConfirmed {
		t.Fatalf("unexpected effect ledger row after interrupt: %+v", row)
	}
	events, err := stores.Log.Read(t.Context(), sid, 0, 100)
	executionMust(t, err)
	for _, ev := range events {
		if ev.GetEffectDispatched().GetOutput() != nil {
			t.Fatalf("interrupted run must not deliver output: %v", ev)
		}
	}
}

func TestExecutionV2RedoCreatesNewExecutionAndFiltersHistory(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	var seenRequests []*v1.DecideRequest
	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		seenRequests = append(seenRequests, req)
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc
	core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	run1, err := core.Service.Submit(t.Context(), sid, textBlocks("first answer"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 10, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		return st.Executions.Get(run1.ExecID).Status == session.ExecutionDone
	})

	run2, err := core.Service.Redo(t.Context(), sid, "redo-1", run1.ExecID)
	executionMust(t, err)
	if run2.ExecID == "" || run2.ExecID == run1.ExecID {
		t.Fatalf("expected distinct redo run id, got %+v", run2)
	}

	runWorkerSteps(t, w, 10, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := st.Executions.Get(run2.ExecID)
		return r != nil && r.Status == session.ExecutionDone
	})

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	if !st.SupersededExecs[run1.ExecID] || st.Executions.Get(run2.ExecID) == nil || st.Executions.Get(run2.ExecID).ExecID != run2.ExecID {
		t.Fatalf("unexpected redo state: superseded=%v exec=%+v", st.SupersededExecs, st.Executions.Get(run2.ExecID))
	}

	// 验证即使在 StartSeq=0 从头构建 DecideRequest 时，也不会将已重答 run1 的脏事件带入 new_facts。
	fullExecID := "full-scan-exec"
	executionMust(t, core.Store.Commit(t.Context(), st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
		ExecutionStarted: &v1.ExecutionStarted{ExecId: fullExecID, BizVersion: "1", ExecEpoch: 1, StartSeq: 0},
	}}))
	reqFull, err := core.Service.BuildDecideRequest(t.Context(), st, fullExecID)
	executionMust(t, err)
	for _, fact := range reqFull.GetNewFacts() {
		if st.EventSuperseded(fact) {
			t.Fatalf("superseded event leaked into BuildDecideRequest: %v", fact)
		}
	}

	// 验证 HTTP GET /events?exclude_superseded=true 过滤已替代 Run 的事件并返回 superseded_runs。
	handler := (&httpapi.Server{Auth: auth.Insecure{}, Service: core.Service}).Handler()
	reqHTTP := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sid+"/events?exclude_superseded=true", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, reqHTTP)
	if rec.Code != http.StatusOK {
		t.Fatalf("events endpoint returned %d: %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Events         []json.RawMessage `json:"events"`
		SupersededRuns []string          `json:"supersededExecs"`
	}
	executionMust(t, json.Unmarshal(rec.Body.Bytes(), &payload))
	if !slices.Equal(payload.SupersededRuns, []string{run1.ExecID}) {
		t.Fatalf("unexpected superseded_runs: %v", payload.SupersededRuns)
	}
	for _, raw := range payload.Events {
		ev := &v1.Event{}
		executionMust(t, protojson.Unmarshal(raw, ev))
		if ev.GetInputAccepted().GetExecId() == run1.ExecID {
			t.Fatalf("superseded RunRequested leaked into filtered /events: %s", raw)
		}
	}
}

func TestExecutionV2SessionClosedAndDeletionStopWakeup(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)

	var decideCalls atomic.Int32
	capParams, _ := json.Marshal(map[string]any{"x": 1})
	capHash, _ := jcs.ParamsSHA256(capParams)
	capIntent := &v1.EffectIntent{
		IntentId:          "cap-late",
		Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId:      "notify",
		CapabilityVersion: "v1",
		Recipient:         "user",
		Resource:          "notify://user/1",
		ParamsJson:        capParams,
		SafetyProjection:  &v1.SafetyProjection{Recipient: "user", PayloadSha256: capHash, Texts: []string{"late-evidence"}},
	}
	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		decideCalls.Add(1)
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS},
			Intents:          []*v1.EffectIntent{capIntent},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := hc
	stores := wiring.Memory(clk)
	receiver := &y5AdapterStub{}
	notify := testAdapter("custom-cap", "notify", "user", "notify://user/1")
	notify.ApprovalMode = wiring.ApprovalModeExempt
	notify.Spec.AllowedDataLabels = nil
	core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops,
		AdapterCatalog: testAdapterCatalog(t, notify), EffectAdapters: map[string]effect.AdapterClient{"custom-cap": receiver},
	})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hello"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 10, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := st.Executions.Get(sub.ExecID)
		return r != nil && r.Status == session.ExecutionWaiting
	})

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	effID := st.Executions.Get(sub.ExecID).PendingEffectIDs(st)[0]

	if len(receiver.dispatched) != 1 || receiver.dispatched[0].EffectID != effID {
		t.Fatal("expected exactly one delivery before close")
	}
	dispatchedRow := receiver.dispatched[0]
	executionMust(t, core.Service.Close(t.Context(), sid, "user", "done"))
	callsBeforeClose := decideCalls.Load()

	// SessionClosed 后 Worker 不再唤醒外部 L1，提案提交与 BuildDecideRequest 均被拒绝。
	for range 3 {
		did, err := w.Step(t.Context())
		if err != nil {
			t.Fatalf("unexpected error stepping closed session: %v", err)
		}
		if !did {
			break
		}
	}
	if decideCalls.Load() != callsBeforeClose {
		t.Fatalf("L1 Decider was called after SessionClosed")
	}
	closedSt, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	if _, err := core.Service.BuildDecideRequest(t.Context(), closedSt, sub.ExecID); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected ErrConflict building request on closed session, got %v", err)
	}
	if _, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "after-close", ExecId: sub.ExecID, ExecEpoch: 1, ExpectedStateRev: 1, ConsumedSeq: closedSt.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
	}, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected ErrConflict submitting proposal on closed session, got %v", err)
	}

	// 受控迟到效果证据在 SessionClosed 下仍可入账，且不唤醒 L1。
	ev := effect.Evidence{
		Key: dispatchedRow.Key, AdapterID: dispatchedRow.AdapterID, Recipient: dispatchedRow.Recipient, ParamsSHA256: dispatchedRow.ParamsSHA256,
		DispatchEpoch: dispatchedRow.DispatchEpoch, ReceiverReceiptID: "late-rcpt", Outcome: effect.Succeeded,
	}
	executionMust(t, core.Service.RecordEffectEvidence(t.Context(), ev))

	// 写入删除墓碑后，Worker 立即退出且连迟到证据也被 ErrGone 拒绝。
	executionMust(t, core.Service.Delete(t.Context(), sid, "erasure", "del-1"))
	if _, err := w.Step(t.Context()); err != nil {
		t.Fatalf("unexpected error stepping deleted session: %v", err)
	}
	if decideCalls.Load() != callsBeforeClose {
		t.Fatalf("L1 Decider was called after deletion")
	}
	if err := core.Service.RecordEffectEvidence(t.Context(), ev); !errors.Is(err, session.ErrGone) {
		t.Fatalf("expected ErrGone recording evidence after deletion, got %v", err)
	}
}

func TestExecutionV2OutputRejectsInvalidSafetyProjection(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
		ID: "companion", Version: "1",
		Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
	})
	executionMust(t, err)
	core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs()})
	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
	executionMust(t, err)
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r1", Input: textBlocks("hi")}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "r1", BizVersion: "1", ExecEpoch: 1, StartSeq: st.Seq + 1}}},
	))

	params := []byte(`{"b":2,"a":1}`)
	for name, intent := range map[string]*v1.EffectIntent{
		"nil_projection": {
			IntentId: "i1", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "output://user/1", ParamsJson: params,
		},
		"empty_texts": func() *v1.EffectIntent {
			h, _ := jcs.ParamsSHA256(params)
			return &v1.EffectIntent{
				IntentId: "i2", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "output://user/1", ParamsJson: params,
				SafetyProjection: &v1.SafetyProjection{Recipient: "user", PayloadSha256: h},
			}
		}(),
		"bad_jcs_sha256": {
			IntentId: "i3", Kind: v1.EffectKind_EFFECT_KIND_OUTPUT, Recipient: "user", Resource: "output://user/1", ParamsJson: params,
			SafetyProjection: &v1.SafetyProjection{Recipient: "user", PayloadSha256: strings.Repeat("0", 64), Texts: []string{"hi"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			prop := &v1.Proposal{
				ProposalId: "p-" + name, ExecId: "r1", ExecEpoch: 1, ExpectedStateRev: 0, ConsumedSeq: st.Seq,
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents: []*v1.EffectIntent{intent},
			}
			if _, err := core.Service.SubmitProposal(t.Context(), sid, prop, nil); err == nil {
				t.Fatalf("expected invalid OUTPUT safety projection %s to fail closed", name)
			}
		})
	}
}

func TestExecutionV2OutputPolicyBlockAndUnavailableRetry(t *testing.T) {
	t.Run("policy_block_no_rewrite_no_leak", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
			ID: "companion", Version: "1",
			Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
		})
		executionMust(t, err)

		const blockedSecret = "FORBIDDEN_SECRET_TEXT"
		outputIntent := makeOutputIntent(t, "reply-bad", "user", blockedSecret)
		decideMux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			return &v1.Proposal{
				ProposalId: "prop-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents: []*v1.EffectIntent{outputIntent},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			decideMux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := hc

		var polCalls atomic.Int32
		extPol := extPolicyFunc(func(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
			if req.Stage == spipolicy.StageOutput && polCalls.Add(1) >= 2 {
				return spipolicy.Decision{Allow: false, Reason: "unsafe_output"}, nil
			}
			return base, nil
		})
		stores := wiring.Memory(clk)
		core := wiring.New(stores, wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops, Security: wiring.SecurityOptions{ExternalPolicy: extPol}})

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hello"))
		executionMust(t, err)

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Executions.Get(sub.ExecID)
			return r != nil && r.Status == session.ExecutionFailed && r.FailureCode == "policy_denied" && len(r.PendingEffectIDs(st)) == 0
		})

		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		effID := st.Executions.Get(sub.ExecID).EffectIDs[0]
		row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if row.ParamsJSON != "" || row.SafetyProjectionProto != "" {
			t.Fatalf("blocked effect retained sensitive payload in ledger")
		}

		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		var sawBlocked bool
		for _, ev := range events {
			if ev.GetEffectDispatched().GetOutput() != nil {
				t.Fatalf("blocked output leaked delivered/assistant event: %v", ev)
			}
			if b := ev.GetEffectCancelRequested(); b != nil && b.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT {
				sawBlocked = true
				if b.GetReason() != "policy_denied" {
					t.Fatalf("unexpected output cancel: %+v", b)
				}
			}
			if pub := feed.Public(ev); pub != nil {
				raw, _ := protojson.Marshal(pub)
				if strings.Contains(string(raw), blockedSecret) {
					t.Fatalf("feed.Public leaked blocked text: %s", raw)
				}
			}
		}
		if !sawBlocked {
			t.Fatal("expected OutputBlocked event to be committed")
		}
	})

	t.Run("policy_unavailable_suspends_and_recovers", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		targets, err := target.NewRegistry(&target.Target{BusinessLine: "biz",
			ID: "companion", Version: "1",
			Decider: target.DeciderEndpoint{URL: "http://v1.decider.test", GuaranteeTier: decider.TierL0Mediated},
		})
		executionMust(t, err)

		var decideCalls, polCalls atomic.Int32
		decideMux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			n := decideCalls.Add(1)
			return &v1.Proposal{
				ProposalId: fmt.Sprintf("prop-%s-%d", req.GetExecId(), n), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
				Intents: []*v1.EffectIntent{makeOutputIntent(t, "reply-ok", "user", "safe recovered reply")},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			decideMux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := hc

		extPol := extPolicyFunc(func(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
			if req.Stage == spipolicy.StageOutput && polCalls.Add(1) == 2 {
				return spipolicy.Decision{}, spipolicy.ErrUnavailable
			}
			return base, nil
		})
		core := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk, IDs: ids.Sequential, Targets: targets, Blobs: artifact.NewMemBlobs(), HTTPClient: loops, Security: wiring.SecurityOptions{ExternalPolicy: extPol}})

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, textBlocks("hello"))
		executionMust(t, err)

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Executions.Get(sub.ExecID)
			return r != nil && polCalls.Load() == 2 && len(r.PendingEffectIDs(st)) == 1
		})

		clk.Advance(time.Minute)
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Executions.Get(sub.ExecID)
			return r != nil && r.Status == session.ExecutionDone && len(r.PendingEffectIDs(st)) == 0
		})
		if decideCalls.Load() != 1 || polCalls.Load() != 3 {
			t.Fatalf("expected decide=1, pol=3, got decide=%d pol=%d", decideCalls.Load(), polCalls.Load())
		}
	})
}

func testAdapter(id, capability, recipient, resource string) wiring.AdapterRegistration {
	return wiring.AdapterRegistration{
		AdapterID: id, ReceiverID: id, BusinessLine: "biz", TargetID: "companion", Recipient: recipient, Resource: resource,
		Risk: v1.Risk_RISK_LOW, ApprovalMode: wiring.ApprovalModeTaintGated, PolicyVersion: "v1",
		Spec: &v1.AdapterCapabilitySpec{
			CapabilityId: capability, CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_NONE, ReconcileMode: v1.ReconcileMode_RECONCILE_MODE_NONE,
			CancelMode: v1.CancelMode_CANCEL_MODE_NONE, AllowedDataLabels: []string{policy.UntrustedExternal},
		},
	}
}

func testAdapterCatalog(t *testing.T, regs ...wiring.AdapterRegistration) *wiring.StaticAdapterCatalog {
	t.Helper()
	c, err := wiring.NewStaticAdapterCatalog(regs...)
	executionMust(t, err)
	return c
}
