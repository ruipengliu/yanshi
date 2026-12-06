package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/feed"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/l1/agentdef"
	"yanshi/internal/l1/bridge"
	"yanshi/internal/lifecycle"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/moderation"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/summary"
	"yanshi/internal/workqueue"
	"yanshi/sdk/go/orchestrator"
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
	mux.Handle("POST /negotiate", bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler())
	mux.Handle("POST /decide", orchestrator.HTTPHandler(decide, nil))
	return mux
}

func TestExecutionV2EndToEndAndStepToken(t *testing.T) {
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	executionMust(t, err)
	executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step-biz"))

	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main", Models: []string{"echo/any"}},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)

	var core *app.Core
	var decideCalls atomic.Int32
	var gotStepToken string
	var gotNegotiateTier string

	mux := http.NewServeMux()
	negotiateHandler := bridge.StandardProfile(bridge.TierL0Mediated).HTTPHandler()
	mux.HandleFunc("POST /negotiate", func(w http.ResponseWriter, r *http.Request) {
		gotNegotiateTier = bridge.TierL0Mediated
		negotiateHandler.ServeHTTP(w, r)
	})
	mux.Handle("POST /decide", orchestrator.HTTPHandler(orchestrator.DecideFunc(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		decideCalls.Add(1)
		if req.GetStepToken() == "" {
			return nil, fmt.Errorf("missing step_token in DecideRequest")
		}
		gotStepToken = req.GetStepToken()
		// 使用内核签发的 Ed25519 step_token 真实调用 /v1/model。
		mr := httptest.NewRequest("POST", extloop.ModelBasePath+"/chat/completions",
			strings.NewReader(`{"model":"echo/any","messages":[{"role":"user","content":"ping-v2"}]}`))
		mr.Header.Set("Authorization", "Bearer "+req.GetStepToken())
		mw := httptest.NewRecorder()
		core.LoopModels.ServeExecutionChat(mw, mr)
		if mw.Code != http.StatusOK || !strings.Contains(mw.Body.String(), "echo: ping-v2") {
			return nil, fmt.Errorf("model endpoint failed: %d %s", mw.Code, mw.Body.String())
		}
		return &v1.Proposal{
			ProposalId:       "prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents:          []*v1.EffectIntent{makeOutputIntent(t, "reply-1", "user", "echo: ping-v2")},
		}, nil
	}), nil))

	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.decider.test",
	}}, hc)

	bus := live.NewMemBus()
	core = app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		Model: gw, KernelKeys: keys, Loops: loops, Live: bus,
	})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	deltas, unsub := bus.Subscribe(sid)
	defer unsub()

	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	// Worker 内置 OUTPUT 派发器应自动审核并通过单事务原子提交 OutputDelivered + RunCompleted。
	runWorkerSteps(t, w, 10, func() bool {
		cur, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := cur.Run(sub.RunID)
		return r != nil && r.Status == session.RunCompleted
	})

	if decideCalls.Load() != 1 || gotStepToken == "" || gotNegotiateTier != bridge.TierL0Mediated {
		t.Fatalf("unexpected v2 decide trace: calls=%d, token=%q, tier=%q", decideCalls.Load(), gotStepToken, gotNegotiateTier)
	}
	select {
	case d := <-deltas:
		t.Fatalf("unexpected unmoderated live delta in v2 path: %+v", d)
	default:
	}

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	r := st.Run(sub.RunID)
	exec := st.Executions[sub.RunID]
	if exec == nil || exec.Active || exec.Status != session.ExecutionDone || exec.StartSeq != r.RequestedSeq || len(exec.PendingEffectIDs(st)) != 0 {
		t.Fatalf("unexpected execution projection: %+v (run start seq=%d)", exec, r.RequestedSeq)
	}

	// 验证 GET /events 与 GET /stream 均能收到带完整 params_json、proposal_id、effect_id 的 OutputDelivered 及同批 RunCompleted。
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
	var sawDelivered, sawCompleted bool
	for _, raw := range eventsBody.Events {
		ev := &v1.Event{}
		executionMust(t, protojson.Unmarshal(raw, ev))
		if d := ev.GetOutputDelivered(); d != nil {
			sawDelivered = true
			if d.GetRunId() != sub.RunID || d.GetProposalId() != "prop-"+sub.RunID ||
				d.GetEffectId() != exec.EffectIDs[0] || !strings.Contains(string(d.GetParamsJson()), "echo: ping-v2") {
				t.Fatalf("unexpected OutputDelivered in /events: %+v", d)
			}
		}
		if c := ev.GetRunCompleted(); c != nil && c.GetRunId() == sub.RunID {
			sawCompleted = true
		}
	}
	if !sawDelivered || !sawCompleted {
		t.Fatalf("expected both OutputDelivered and RunCompleted in /events: delivered=%v completed=%v", sawDelivered, sawCompleted)
	}

	streamCtx, cancelStream := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelStream()
	streamReq := httptest.NewRequestWithContext(streamCtx, http.MethodGet, "/v1/sessions/"+sid+"/stream", nil)
	streamReq.Header.Set("Last-Event-ID", "0")
	streamRec := &streamCancelRecorder{ResponseRecorder: httptest.NewRecorder(), onSecondFlush: cancelStream}
	api.ServeHTTP(streamRec, streamReq)
	body := streamRec.Body.String()
	if !strings.Contains(body, `"output_delivered"`) || !strings.Contains(body, "prop-"+sub.RunID) || !strings.Contains(body, `"run_completed"`) {
		t.Fatalf("expected OutputDelivered and RunCompleted in SSE /stream, got:\n%s", body)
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
	if r.flushes >= 1 && strings.Contains(r.Body.String(), `"run_completed"`) && r.onSecondFlush != nil {
		r.onSecondFlush()
	}
}

func TestExecutionV2StartSeqCaps8MiBWindow(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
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
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.window.test",
	}}, hc)

	core := app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
	})
	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)

	// 预先提交超过 8 MiB 的历史回合事件，验证后续 Run 不会被全量回放撑爆 DecideRequest。
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	bigPayload := strings.Repeat("h", 1<<20)
	for i := range 9 {
		runID := fmt.Sprintf("old_run_%d", i)
		executionMust(t, core.Store.Commit(t.Context(), st,
			&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: runID, Input: model.TextBlocks(bigPayload)}}},
			&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: runID, Attempt: 1, WorkerId: "seed"}}},
			&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: runID, Attempt: 1}}},
		))
	}

	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("latest turn"))
	executionMust(t, err)
	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 10, func() bool {
		cur, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := cur.Run(sub.RunID)
		return r != nil && r.Status == session.RunCompleted
	})

	if captured == nil || wireBytes >= orchestrator.MaxHTTPBody || wireBytes > 64<<10 {
		t.Fatalf("DecideRequest unexpectedly large: %d bytes (limit %d)", wireBytes, orchestrator.MaxHTTPBody)
	}
	cur, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	newRun := cur.Run(sub.RunID)
	if len(captured.GetNewFacts()) == 0 || captured.GetNewFacts()[0].GetSeq() != newRun.RequestedSeq {
		t.Fatalf("expected new_facts to start at requested_seq=%d, got first seq=%d (total=%d)",
			newRun.RequestedSeq, captured.GetNewFacts()[0].GetSeq(), len(captured.GetNewFacts()))
	}
}

func TestExecutionV2BarrierExhaustionAndRollover(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)

	var core *app.Core
	var sid string
	var run1Calls atomic.Int32
	var rolloverInputs [][]string
	mux := v2DecideMux(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		var blocks []string
		for _, fact := range req.GetNewFacts() {
			if rr := fact.GetRunRequested(); rr != nil {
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
				Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			}, nil
		}
		// Run 1 每次决策期间都注入新 Steered 插话，触发连续 COMMIT_BARRIER_NO_UNCONSUMED_FACTS 冲突。
		n := run1Calls.Add(1)
		if _, err := core.Service.Submit(ctx, sid, model.TextBlocks(fmt.Sprintf("steer-%d", n))); err != nil {
			return nil, err
		}
		return &v1.Proposal{
			ProposalId:       fmt.Sprintf("prop-%s-%d", req.GetExecId(), n),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, MaxBarrierRetries: 2, URL: "http://v2.barrier.test",
	}}, hc)

	core = app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
	})
	sid, err = core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("initial"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 20, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		return st.Active() == nil && len(st.Summaries()) >= 2
	})

	// 初始 1 次 + MaxBarrierRetries(2) = 3 次决策，之后稳定失败并滚动到下一 Run。
	if got := run1Calls.Load(); got != 3 {
		t.Fatalf("expected 3 decide attempts before barrier exhaustion, got %d", got)
	}
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	firstExec := st.Executions[sub.RunID]
	if firstExec == nil || firstExec.Status != session.ExecutionFailed || firstExec.FailureCode != "barrier_exhausted" {
		t.Fatalf("expected first execution failed with barrier_exhausted, got %+v", firstExec)
	}
	runs := st.Summaries()
	if len(runs) != 2 || runs[0].Status != session.RunFailed || runs[1].Status != session.RunCompleted {
		t.Fatalf("expected [failed, completed] runs, got %+v", runs)
	}
	wantSteered := []string{"steer-1", "steer-2", "steer-3"}
	if len(rolloverInputs) != 1 || !slices.Equal(rolloverInputs[0], wantSteered) {
		t.Fatalf("expected rolled-over steered inputs %v in next run, got %v", wantSteered, rolloverInputs)
	}
}

func TestExecutionV2MultiBusinessLineIsolationAndV1Regression(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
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
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	muxB := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		recordHit("v2-b")
		return &v1.Proposal{
			ProposalId: "p-b-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	muxV1 := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var step v1.LoopStepRequest
		if err := protojson.Unmarshal(b, &step); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		recordHit("v1-legacy")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"content":[{"text":{"text":"legacy-ok"}}]}`))
	})

	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		switch req.URL.Host {
		case "a.v2.test":
			muxA.ServeHTTP(rec, req)
		case "b.v2.test":
			muxB.ServeHTTP(rec, req)
		case "legacy.v1.test":
			muxV1.ServeHTTP(rec, req)
		default:
			http.NotFound(rec, req)
		}
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{
		{Name: "main", BusinessLine: "biz-a", Protocol: extloop.ProtocolV2, URL: "http://a.v2.test"},
		{Name: "main", BusinessLine: "biz-b", Protocol: extloop.ProtocolV2, URL: "http://b.v2.test"},
		{Name: "main", BusinessLine: "biz-v1", Protocol: extloop.ProtocolV1, URL: "http://legacy.v1.test"},
	}, hc)

	core := app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
	})
	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))

	for _, bl := range []string{"biz-a", "biz-b", "biz-v1"} {
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: bl, EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi "+bl))
		executionMust(t, err)
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Run(sub.RunID)
			return r != nil && r.Status == session.RunCompleted
		})
	}

	if hits["v2-a"] != 1 || hits["v2-b"] != 1 || hits["v1-legacy"] != 1 {
		t.Fatalf("unexpected routing hits: %+v", hits)
	}
}

func TestExecutionV2InterruptDuringDecideFencesTokenAndLateProposal(t *testing.T) {
	clk := clock.Real{}
	keys, err := auth.NewKernelKeyring(clk, 0)
	executionMust(t, err)
	executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step-biz"))

	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main", Models: []string{"echo/any"}},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)

	var core *app.Core
	inDecide := make(chan *v1.DecideRequest, 1)
	releaseDecide := make(chan struct{})
	var modelStatusDuringInterrupt int

	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		inDecide <- req
		<-releaseDecide
		mr := httptest.NewRequest("POST", extloop.ModelBasePath+"/chat/completions",
			strings.NewReader(`{"model":"echo/any","messages":[{"role":"user","content":"late"}]}`))
		mr.Header.Set("Authorization", "Bearer "+req.GetStepToken())
		mw := httptest.NewRecorder()
		core.LoopModels.ServeExecutionChat(mw, mr)
		modelStatusDuringInterrupt = mw.Code
		return &v1.Proposal{
			ProposalId:       "late-prop-" + req.GetExecId(),
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.int-decide.test",
	}}, hc)
	core = app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		Model: gw, KernelKeys: keys, Loops: loops,
	})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	// 先推进到 ExecutionStarted 与 BuildDecideRequest 后进入 /decide。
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
	executionMust(t, core.Service.Interrupt(t.Context(), sid, sub.RunID))
	close(releaseDecide)

	if err := <-stepErrCh; err != nil {
		t.Fatalf("worker step failed: %v", err)
	}
	if modelStatusDuringInterrupt != http.StatusUnauthorized {
		t.Fatalf("expected old step_token to be rejected with 401 after interrupt, got %d", modelStatusDuringInterrupt)
	}

	lateProposal := &v1.Proposal{
		ProposalId:       "late-prop-direct",
		ExecId:           req.GetExecId(),
		ExecEpoch:        req.GetExecEpoch(),
		ExpectedStateRev: req.GetStateRev(),
		ConsumedSeq:      req.GetFactsThrough(),
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
	}
	if _, err := core.Service.SubmitProposal(t.Context(), sid, lateProposal, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected late proposal rejected with ErrConflict, got %v", err)
	}

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	r := st.Run(sub.RunID)
	exec := st.Executions[sub.RunID]
	if r == nil || r.Status != session.RunInterrupted || exec == nil || exec.Active || exec.Status != session.ExecutionInterrupted || exec.ExecEpoch != 2 {
		t.Fatalf("unexpected run/exec after interrupt: run=%+v exec=%+v", r, exec)
	}
}

func TestExecutionV2InterruptCancelsPendingEffects(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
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
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents:          []*v1.EffectIntent{outputIntent},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.cancel-eff.test",
	}}, hc)

	inMod := make(chan struct{}, 1)
	releaseMod := make(chan struct{})
	blockingMod := funcModerator(func(_ context.Context, req moderation.Request) (moderation.Verdict, error) {
		if req.Stage != moderation.Output {
			return moderation.Verdict{}, nil
		}
		inMod <- struct{}{}
		<-releaseMod
		return moderation.Verdict{}, nil
	})

	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops, Moderator: blockingMod,
	})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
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

	// 卡在"提案已接受、OUTPUT 审核通过前未送达"窗口，注入中断。
	<-inMod
	executionMust(t, core.Service.Interrupt(t.Context(), sid, sub.RunID))
	close(releaseMod)

	if err := <-stepErr; err != nil {
		t.Fatalf("worker step failed: %v", err)
	}

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	effID := st.Executions[sub.RunID].EffectIDs[0]
	if r := st.Run(sub.RunID); r == nil || r.Status != session.RunInterrupted {
		t.Fatalf("expected run interrupted, got %+v", r)
	}
	track := st.EffectStates[effID]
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
		if ev.GetOutputDelivered() != nil {
			t.Fatalf("interrupted run must not deliver output: %v", ev)
		}
	}
}

type funcModerator func(context.Context, moderation.Request) (moderation.Verdict, error)

func (f funcModerator) Check(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
	return f(ctx, req)
}

func TestExecutionV2RedoCreatesNewExecutionAndFiltersHistory(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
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
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.redo.test",
	}}, hc)
	core := app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
	})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	run1, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("first answer"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 10, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		return st.Run(run1.RunID).Status == session.RunCompleted
	})

	run2, err := core.Service.Redo(t.Context(), sid, "redo-1", run1.RunID)
	executionMust(t, err)
	if run2.RunID == "" || run2.RunID == run1.RunID {
		t.Fatalf("expected distinct redo run id, got %+v", run2)
	}

	runWorkerSteps(t, w, 10, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := st.Run(run2.RunID)
		return r != nil && r.Status == session.RunCompleted
	})

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	if !st.SupersededRuns[run1.RunID] || st.Executions[run2.RunID] == nil || st.Executions[run2.RunID].SourceRunID != run2.RunID {
		t.Fatalf("unexpected redo state: superseded=%v exec=%+v", st.SupersededRuns, st.Executions[run2.RunID])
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
		SupersededRuns []string          `json:"superseded_runs"`
	}
	executionMust(t, json.Unmarshal(rec.Body.Bytes(), &payload))
	if !slices.Equal(payload.SupersededRuns, []string{run1.RunID}) {
		t.Fatalf("unexpected superseded_runs: %v", payload.SupersededRuns)
	}
	for _, raw := range payload.Events {
		ev := &v1.Event{}
		executionMust(t, protojson.Unmarshal(raw, ev))
		if ev.GetRunRequested().GetRunId() == run1.RunID {
			t.Fatalf("superseded RunRequested leaked into filtered /events: %s", raw)
		}
	}
}

func TestExecutionV2SessionClosedAndDeletionStopWakeup(t *testing.T) {
	clk := clock.NewFake(time.Unix(1700000000, 0))
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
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
			Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
			Intents:          []*v1.EffectIntent{capIntent},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	loops := extloop.NewRegistry([]extloop.Server{{
		Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.close-del.test",
	}}, hc)
	stores := app.Memory(clk)
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
		ResolveEffect: func(_ context.Context, _ *session.State, _ *v1.EffectIntent) (service.EffectPolicy, error) {
			return service.EffectPolicy{
				ExitKind: policy.ExitCapabilityAdapter, LocalDestination: true, DestinationBusinessLine: "biz",
				AdapterID: "custom-cap", AllowWithoutApproval: true, AllowUntrusted: true,
				ReconcileUntil: clk.Now().Add(time.Hour),
				Capability: &v1.AdapterCapabilitySpec{
					CapabilityId: "notify", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
				},
			}, nil
		},
	})

	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
	executionMust(t, err)

	w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
	runWorkerSteps(t, w, 10, func() bool {
		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		r := st.Run(sub.RunID)
		return r != nil && r.Status == session.RunSuspended
	})

	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	effID := st.Executions[sub.RunID].PendingEffectIDs(st)[0]

	// 先经 DispatchEffect 原子落盘 EffectDispatched 并进入等待回执状态（Dispatch 返回 nil,nil 模拟异步投递），
	// 以便验证 SessionClosed 后的受控迟到证据。
	var dispatchedRow effect.Effect
	executionMust(t, core.Service.DispatchEffect(t.Context(), sid, effID, service.EffectDispatchAdapter{
		ID:      "custom-cap",
		Command: effect.ApprovalInput{ParamsJSON: capIntent.GetParamsJson(), Projection: capIntent.GetSafetyProjection()},
		Dispatch: func(_ context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			dispatchedRow = sent
			return nil, nil
		},
	}, effect.ApprovalProof{}))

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
	if _, err := core.Service.BuildDecideRequest(t.Context(), closedSt, sub.RunID); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected ErrConflict building request on closed session, got %v", err)
	}
	if _, err := core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
		ProposalId: "after-close", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: 1, ConsumedSeq: closedSt.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
	}, nil); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expected ErrConflict submitting proposal on closed session, got %v", err)
	}

	// 受控迟到效果证据（ADR-0074）在 SessionClosed 下仍可入账，且不唤醒 L1。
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
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)
	core := app.NewCore(app.Memory(clk), app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
	})
	sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: "r1", Input: model.TextBlocks("hi")}}},
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: "r1", Attempt: 1, WorkerId: "w"}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "r1", BizVersion: "1", ExecEpoch: 1, RunId: "r1", StartSeq: st.Seq + 1}}},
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
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
				Intents: []*v1.EffectIntent{intent},
			}
			if _, err := core.Service.SubmitProposal(t.Context(), sid, prop, nil); err == nil {
				t.Fatalf("expected invalid OUTPUT safety projection %s to fail closed", name)
			}
		})
	}
}

func TestExecutionV2OutputModerationBlockAndUnavailableRetry(t *testing.T) {
	t.Run("http_block_no_rewrite_no_leak", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		const blockedSecret = "FORBIDDEN_SECRET_TEXT"
		outputIntent := makeOutputIntent(t, "reply-bad", "user", blockedSecret)
		decideMux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			return &v1.Proposal{
				ProposalId: "prop-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
				Intents: []*v1.EffectIntent{outputIntent},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			decideMux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.mod-block.test",
		}}, hc)

		modClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var req struct {
				Stage string `json:"stage"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Type", "application/json")
			if req.Stage == "output" {
				_, _ = rec.WriteString(`{"block":true,"labels":["unsafe_output"]}`)
			} else {
				_, _ = rec.WriteString(`{"block":false,"labels":[]}`)
			}
			return rec.Result(), nil
		})}
		stores := app.Memory(clk)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
			Moderator: moderation.HTTP{URL: "https://mod.test/check", Client: modClient},
		})

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
		executionMust(t, err)

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Run(sub.RunID)
			return r != nil && r.Status == session.RunFailed
		})

		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		effID := st.Executions[sub.RunID].EffectIDs[0]
		row, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid, EffectID: effID})
		executionMust(t, err)
		if row.ParamsJSON != "" || row.SafetyProjectionProto != "" {
			t.Fatalf("blocked effect retained sensitive payload in ledger")
		}

		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		var sawBlocked bool
		for _, ev := range events {
			if ev.GetOutputDelivered() != nil || ev.GetAssistantMessage() != nil {
				t.Fatalf("blocked output leaked delivered/assistant event: %v", ev)
			}
			if b := ev.GetOutputBlocked(); b != nil {
				sawBlocked = true
				if b.GetReason() != "moderation_blocked" || !slices.Equal(b.GetLabels(), []string{"unsafe_output"}) {
					t.Fatalf("unexpected OutputBlocked: %+v", b)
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

	t.Run("http_unavailable_suspends_and_recovers", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		var decideCalls, modCalls atomic.Int32
		decideMux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			n := decideCalls.Add(1)
			return &v1.Proposal{
				ProposalId: fmt.Sprintf("prop-%s-%d", req.GetExecId(), n), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
				Intents: []*v1.EffectIntent{makeOutputIntent(t, "reply-ok", "user", "safe recovered reply")},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			decideMux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.mod-retry.test",
		}}, hc)

		modClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var req struct {
				Stage string `json:"stage"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			rec := httptest.NewRecorder()
			if req.Stage == "output" && modCalls.Add(1) == 1 {
				rec.WriteHeader(http.StatusServiceUnavailable)
				return rec.Result(), nil
			}
			rec.Header().Set("Content-Type", "application/json")
			_, _ = rec.WriteString(`{"block":false,"labels":[]}`)
			return rec.Result(), nil
		})}
		core := app.NewCore(app.Memory(clk), app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
			Moderator: moderation.HTTP{URL: "https://mod.test/check", Client: modClient},
		})

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
		executionMust(t, err)

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Run(sub.RunID)
			return r != nil && r.ModerationSuspended()
		})

		// 推过退避时间后重新唤醒完成审核与送达，不得重复调用 L1 Decider。
		clk.Advance(time.Minute)
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Run(sub.RunID)
			return r != nil && r.Status == session.RunCompleted
		})
		if decideCalls.Load() != 1 || modCalls.Load() != 2 {
			t.Fatalf("expected decide=1, mod=2, got decide=%d mod=%d", decideCalls.Load(), modCalls.Load())
		}
	})
}

func TestExecutionV2EffectSourceDependenciesAndTwoStageRevocation(t *testing.T) {
	t.Run("namespaced_kind_skips_memory_hook_and_reserved_kind_rejected", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			intent := makeOutputIntent(t, "reply-ns", "user", "safe namespaced reply")
			intent.SourceDependencies = []*v1.SourceVersion{
				{SourceKind: "starnook.memory", SourceId: "mem-1", SourceEpoch: 2},
			}
			return &v1.Proposal{
				ProposalId: "prop-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
				Intents: []*v1.EffectIntent{intent},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.ns.test",
		}}, hc)

		stores := app.Memory(clk)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
		})
		// 验证命名空间 kind（如 starnook.memory）不会误触发内置 memory 回调 CheckMemorySource。
		core.Service.Policy = &policy.Evaluator{
			Clock:       clk,
			Consents:    stores.Consents,
			Revocations: revocation.Checker{Store: stores.Revocations, Deletions: stores.Deletions},
			CheckMemorySource: func(_ context.Context, _ string, _ string, src summary.SourceVersion) (bool, string, error) {
				t.Errorf("CheckMemorySource unexpectedly called for %+v", src)
				return false, "", nil
			},
			ArtifactBlocked: core.Artifacts.Stat,
		}

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
		executionMust(t, err)

		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Run(sub.RunID)
			return r != nil && r.Status == session.RunCompleted
		})

		// 另启新 Run 并提交 ExecutionStarted，验证外部提交保留 kind == "memory" 被 SubmitProposal 直接拒收（service.ErrInvalid）。
		sub2, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("second"))
		executionMust(t, err)
		st2, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st2, &v1.Event{Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: sub2.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub2.RunID, StartSeq: st2.Seq},
		}}))
		badIntent := makeOutputIntent(t, "reply-bad", "user", "bad")
		badIntent.SourceDependencies = []*v1.SourceVersion{
			{SourceKind: "memory", SourceId: "mem-1", SourceEpoch: 1},
		}
		_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "prop-reserved-active", ExecId: sub2.RunID, ExecEpoch: 1,
			ExpectedStateRev: st2.Executions[sub2.RunID].StateRev, ConsumedSeq: st2.Seq,
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents: []*v1.EffectIntent{badIntent},
		}, nil)
		if !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("expected ErrInvalid for reserved source_kind=memory, got %v", err)
		}
	})

	t.Run("stage1_precheck_denies_already_revoked_source", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		core := app.NewCore(app.Memory(clk), app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		})
		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
		executionMust(t, err)

		_, err = core.Service.RevokeSource(t.Context(), service.RevokeSourceRequest{
			BusinessLine: "biz", EndUser: "user", Kind: "starnook.memory", ID: "mem-1", MinValidEpoch: 3, Reason: "muted",
		})
		executionMust(t, err)

		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st, &v1.Event{Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st.Seq},
		}}))
		intent := makeOutputIntent(t, "reply-revoked-s1", "user", "blocked draft")
		intent.SourceDependencies = []*v1.SourceVersion{
			{SourceKind: "starnook.memory", SourceId: "mem-1", SourceEpoch: 2},
		}
		_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "prop-revoked-s1", ExecId: sub.RunID, ExecEpoch: 1,
			ExpectedStateRev: st.Executions[sub.RunID].StateRev, ConsumedSeq: st.Seq,
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents: []*v1.EffectIntent{intent},
		}, nil)
		if !errors.Is(err, policy.ErrDenied) {
			t.Fatalf("expected policy.ErrDenied in stage 1 precheck, got %v", err)
		}
		after, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		if len(after.EffectStates) != 0 {
			t.Fatalf("expected zero committed effects, got %+v", after.EffectStates)
		}
	})

	t.Run("stage2_midflight_http_revocation_blocks_dispatch", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		const secretDraft = "SENSITIVE_MEMORY_DRAFT_LEAK_CHECK"
		mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			intent := makeOutputIntent(t, "reply-midflight", "user", secretDraft)
			intent.SourceDependencies = []*v1.SourceVersion{
				{SourceKind: "starnook.memory", SourceId: "mem-2", SourceEpoch: 2},
			}
			// 先以 WAIT_EFFECTS 提交并落盘待派发 OUTPUT，再于派发前通过 HTTP 撤回屏障推进 epoch。
			return &v1.Proposal{
				ProposalId: "prop-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
				Intents: []*v1.EffectIntent{intent},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.midflight.test",
		}}, hc)

		kBiz, err := auth.GenerateDevKey("biz", "biz-1")
		executionMust(t, err)
		pubBiz, _ := kBiz.Public()
		verifier, err := auth.NewJWT("yanshi", clk, pubBiz)
		executionMust(t, err)
		svcTok, err := kBiz.Sign("yanshi", "", time.Hour, clk.Now())
		executionMust(t, err)
		userTok, err := kBiz.Sign("yanshi", "user", time.Hour, clk.Now())
		executionMust(t, err)

		stores := app.Memory(clk)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
		})
		apiHandler := (&httpapi.Server{Auth: verifier, Service: core.Service}).Handler()

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
		executionMust(t, err)
		st0, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), st0, &v1.Event{Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: sub.RunID, BizVersion: "1", ExecEpoch: 1, RunId: sub.RunID, StartSeq: st0.Seq},
		}}))
		intent := makeOutputIntent(t, "reply-midflight", "user", secretDraft)
		intent.SourceDependencies = []*v1.SourceVersion{
			{SourceKind: "starnook.memory", SourceId: "mem-2", SourceEpoch: 2},
		}
		_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "prop-" + sub.RunID, ExecId: sub.RunID, ExecEpoch: 1,
			ExpectedStateRev: st0.Executions[sub.RunID].StateRev, ConsumedSeq: st0.Seq,
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents: []*v1.EffectIntent{intent},
		}, nil)
		executionMust(t, err)

		// 通过 POST /v1/revocations 将 starnook.memory/mem-2 的 min_valid_epoch 推进到 3。
		revReq := httptest.NewRequest(http.MethodPost, "/v1/revocations", strings.NewReader(`{"end_user":"user","kind":"starnook.memory","id":"mem-2","min_valid_epoch":3,"reason":"muted_midflight"}`))
		revReq.Header.Set("Authorization", "Bearer "+svcTok)
		revRec := httptest.NewRecorder()
		apiHandler.ServeHTTP(revRec, revReq)
		if revRec.Code != http.StatusOK {
			t.Fatalf("POST /v1/revocations = %d %s", revRec.Code, revRec.Body.String())
		}

		// 运行 Worker，进入派发前复查并拦截输出。
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			r := st.Run(sub.RunID)
			return r != nil && r.Status == session.RunFailed
		})

		events, err := stores.Log.Read(t.Context(), sid, 0, 100)
		executionMust(t, err)
		var sawBlocked bool
		for _, ev := range events {
			if ev.GetOutputDelivered() != nil {
				t.Fatalf("unexpected OutputDelivered after revocation: %v", ev)
			}
			if b := ev.GetOutputBlocked(); b != nil {
				sawBlocked = true
				if b.GetReason() != "source_revoked" {
					t.Fatalf("expected source_revoked reason, got %q", b.GetReason())
				}
			}
		}
		if !sawBlocked {
			t.Fatal("expected OutputBlocked event after midflight revocation")
		}
		evReq := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+sid+"/events", nil)
		evReq.Header.Set("Authorization", "Bearer "+userTok)
		evRec := httptest.NewRecorder()
		apiHandler.ServeHTTP(evRec, evReq)
		if evRec.Code != http.StatusOK || strings.Contains(evRec.Body.String(), secretDraft) {
			t.Fatalf("events leaked revoked draft (%d): %s", evRec.Code, evRec.Body.String())
		}
	})

	t.Run("deleted_session_barrier_without_session_id_survives_janitor_and_blocks_inflight", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1700000000, 0))
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		var sourceSessionID string
		const secretDraft = "LEAK_FROM_DELETED_SESSION_A"
		mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			intent := makeOutputIntent(t, "reply-sess-dep", "user", secretDraft)
			intent.SourceDependencies = []*v1.SourceVersion{
				{SourceKind: "starnook.session", SourceId: sourceSessionID, SourceEpoch: 1},
			}
			return &v1.Proposal{
				ProposalId: "prop-" + req.GetExecId(), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
				Intents: []*v1.EffectIntent{intent},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		loops := extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.del-sess.test",
		}}, hc)

		kBiz, err := auth.GenerateDevKey("biz", "biz-1")
		executionMust(t, err)
		pubBiz, _ := kBiz.Public()
		verifier, err := auth.NewJWT("yanshi", clk, pubBiz)
		executionMust(t, err)
		svcTok, err := kBiz.Sign("yanshi", "", time.Hour, clk.Now())
		executionMust(t, err)

		stores := app.Memory(clk)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
		})
		apiHandler := (&httpapi.Server{Auth: verifier, Service: core.Service}).Handler()

		sidA, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sourceSessionID = sidA
		sidB, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		subB, err := core.Service.Submit(t.Context(), sidB, model.TextBlocks("use A"))
		executionMust(t, err)
		stB0, err := core.Service.Load(t.Context(), sidB)
		executionMust(t, err)
		executionMust(t, core.Store.Commit(t.Context(), stB0, &v1.Event{Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: subB.RunID, BizVersion: "1", ExecEpoch: 1, RunId: subB.RunID, StartSeq: stB0.Seq},
		}}))
		intentB := makeOutputIntent(t, "reply-sess-dep", "user", secretDraft)
		intentB.SourceDependencies = []*v1.SourceVersion{
			{SourceKind: "starnook.session", SourceId: sourceSessionID, SourceEpoch: 1},
		}
		_, err = core.Service.SubmitProposal(t.Context(), sidB, &v1.Proposal{
			ProposalId: "prop-" + subB.RunID, ExecId: subB.RunID, ExecEpoch: 1,
			ExpectedStateRev: stB0.Executions[subB.RunID].StateRev, ConsumedSeq: stB0.Seq,
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			Intents: []*v1.EffectIntent{intentB},
		}, nil)
		executionMust(t, err)

		// 为“已删除会话 A”写入不绑定 session_id 的 starnook.session 撤回屏障。
		revBody, _ := json.Marshal(map[string]any{
			"end_user":        "user",
			"kind":            "starnook.session",
			"id":              sidA,
			"min_valid_epoch": int64(math.MaxInt64),
			"reason":          "session_deleted",
		})
		revReq := httptest.NewRequest(http.MethodPost, "/v1/revocations", strings.NewReader(string(revBody)))
		revReq.Header.Set("Authorization", "Bearer "+svcTok)
		revRec := httptest.NewRecorder()
		apiHandler.ServeHTTP(revRec, revReq)
		if revRec.Code != http.StatusOK {
			t.Fatalf("POST /v1/revocations = %d %s", revRec.Code, revRec.Body.String())
		}

		// 物理删除会话 A（含 DeleteSessionForEndUser），验证该撤回屏障依然存活。
		executionMust(t, core.Service.Delete(t.Context(), sidA, lifecycle.ReasonErasure, "del-a"))
		worked, err := core.Janitor("janitor-test", nil, nil, 0).Step(t.Context())
		if err != nil || !worked {
			t.Fatalf("janitor step = %v, %v", worked, err)
		}
		if _, err := core.Service.Load(t.Context(), sidA); err == nil {
			t.Fatal("expected session A to be physically deleted")
		}
		rec, found, err := stores.Revocations.Get(t.Context(), revocation.Key{
			BusinessLine: "biz", EndUser: "user", Kind: "starnook.session", ID: sidA,
		})
		if err != nil || !found || rec.MinValidEpoch != math.MaxInt64 {
			t.Fatalf("expected unbound starnook.session barrier to survive physical deletion: found=%v rec=%+v err=%v", found, rec, err)
		}

		// 运行会话 B 的 Worker，验证派发前复查拦截在途输出。
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 10, func() bool {
			st, err := core.Service.Load(t.Context(), sidB)
			executionMust(t, err)
			r := st.Run(subB.RunID)
			return r != nil && r.Status == session.RunFailed
		})

		eventsB, err := stores.Log.Read(t.Context(), sidB, 0, 100)
		executionMust(t, err)
		var sawBlocked bool
		for _, ev := range eventsB {
			if ev.GetOutputDelivered() != nil {
				t.Fatalf("unexpected OutputDelivered after session deletion: %v", ev)
			}
			if b := ev.GetOutputBlocked(); b != nil && b.GetReason() == "source_revoked" {
				sawBlocked = true
			}
		}
		if !sawBlocked {
			t.Fatal("expected OutputBlocked after deleted source session A")
		}
	})
}
