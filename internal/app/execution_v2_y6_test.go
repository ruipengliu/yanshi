package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/extloop"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/outbox"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

func readOutboxV2Until(t *testing.T, client *sdk.Client, handle, cursor string, want int) ([]*v2.OutboxEnvelope, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var collected []*v2.OutboxEnvelope
	cur := cursor
	for {
		page, err := client.Read(ctx, handle, cur, 100)
		if err != nil {
			t.Fatalf("read outbox v2: %v", err)
		}
		cur = page.GetNextToken()
		collected = append(collected, page.GetEvents()...)
		if len(collected) >= want {
			return collected, cur
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %d outbox v2 envelopes, got %d (%+v)", want, len(collected), collected)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func seedRunningExecution(t *testing.T, core *app.Core, sid, runID string) {
	t.Helper()
	st, err := core.Service.Load(t.Context(), sid)
	executionMust(t, err)
	executionMust(t, core.Store.Commit(t.Context(), st,
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{
			RunId: runID, Attempt: 1, WorkerId: "w1",
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: runID, BizVersion: "1", ExecEpoch: 1, RunId: runID, StartSeq: st.Seq,
		}}},
	))
}

func TestExecutionV2OutboxOutputDeliveredAndNoPrematureEmit(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			clk := clock.Real{}
			stores := app.Memory(clk)
			if backend == "postgres" {
				pool, notifier := pgtest.Fresh(t)
				stores = app.Postgres(pool, notifier, clk)
			}
			agents, err := agentdef.NewRegistry(&agentdef.Def{
				Name: "companion", Version: "1",
				Loop:    &agentdef.LoopRef{Server: "main"},
				Context: agentdef.Context{Scope: agentdef.ScopeRun},
			})
			executionMust(t, err)
			loops := extloop.NewRegistry([]extloop.Server{{
				Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.unused.test",
			}}, &http.Client{})

			core := app.NewCore(stores, app.Options{
				Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(), Loops: loops,
			})
			tokens := testOutboxCodec(t)
			srv := httptest.NewServer((&httpapi.Server{Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
			defer srv.Close()
			client, err := sdk.NewClient(srv.URL, "biz", []string{
				string(outbox.OutputDelivered),
				string(outbox.OutputBlocked),
				string(outbox.RunCompleted),
			}, nil, srv.Client())
			executionMust(t, err)
			view, err := client.Discover(t.Context())
			executionMust(t, err)
			part := view.GetPartitions()[0]

			sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
			executionMust(t, err)
			sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hello"))
			executionMust(t, err)
			seedRunningExecution(t, core, sid, sub.RunID)

			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			exec := st.Executions[sub.RunID]

			intent := makeOutputIntent(t, "out-1", "client-a", "safe delivered text")
			_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
				ProposalId:       "prop-deliver-1",
				ExecId:           exec.ExecID,
				ExecEpoch:        exec.ExecEpoch,
				ExpectedStateRev: exec.StateRev,
				ConsumedSeq:      st.Seq,
				Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Intents:          []*v1.EffectIntent{intent},
				Control:          &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			}, nil)
			executionMust(t, err)

			// 1. SubmitProposal 接受包含 OUTPUT 的提案后、派发前，Outbox 中严禁出现 output_delivered。
			listedBefore, err := stores.Outbox.List(t.Context(), "biz")
			executionMust(t, err)
			for _, env := range listedBefore {
				if env.Kind == outbox.OutputDelivered || env.Kind == outbox.RunCompleted {
					t.Fatalf("premature envelope emitted before output dispatch: %+v", env)
				}
			}
			beforePage, err := client.Read(t.Context(), part.GetHandle(), part.GetRecoveryToken(), 100)
			executionMust(t, err)
			if len(beforePage.GetEvents()) != 0 {
				t.Fatalf("unexpected v2 outbox events before dispatch: %+v", beforePage.GetEvents())
			}

			// 2. 派发 OUTPUT 后，同事务可读到精确带 proposal_id、effect_id、run_id 的 output_delivered 及 run_completed。
			st, err = core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			effectID := st.Executions[exec.ExecID].EffectIDs[0]
			handled, err := core.Service.DeliverPendingOutput(t.Context(), st, exec.ExecID, sub.RunID, 1)
			executionMust(t, err)
			if !handled {
				t.Fatal("expected DeliverPendingOutput to handle effect")
			}
			envs, _ := readOutboxV2Until(t, client, part.GetHandle(), part.GetRecoveryToken(), 2)
			var gotDelivered *v2.OutboxEnvelope
			for _, env := range envs {
				if env.GetKind() == string(outbox.OutputDelivered) {
					gotDelivered = env
				}
			}
			if gotDelivered == nil {
				t.Fatalf("missing output_delivered in %+v", envs)
			}
			if gotDelivered.GetRunId() != sub.RunID || gotDelivered.GetProposalId() != "prop-deliver-1" || gotDelivered.GetEffectId() != effectID {
				t.Fatalf("wrong output_delivered identity: %+v (want run=%s prop=prop-deliver-1 eff=%s)", gotDelivered, sub.RunID, effectID)
			}
		})
	}
}

func TestExecutionV2OutboxOutputBlockedAllFourReasons(t *testing.T) {
	t.Run("moderation_blocked", func(t *testing.T) {
		clk := clock.Real{}
		pool, notifier := pgtest.Fresh(t)
		stores := app.Postgres(pool, notifier, clk)
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		modHC := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			var body struct {
				Stage string `json:"stage"`
			}
			_ = json.Unmarshal(raw, &body)
			payload := `{"block":false}`
			if body.Stage == "output" {
				payload = `{"block":true,"labels":["pii"]}`
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(payload)),
			}, nil
		})}
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
			Moderator: moderation.HTTP{URL: "http://mod.test/check", Client: modHC},
			Loops: extloop.NewRegistry([]extloop.Server{{
				Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.unused.test",
			}}, &http.Client{}),
		})
		tokens := testOutboxCodec(t)
		srv := httptest.NewServer((&httpapi.Server{Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
		defer srv.Close()
		client, err := sdk.NewClient(srv.URL, "biz", []string{string(outbox.OutputBlocked), string(outbox.OutputDelivered)}, nil, srv.Client())
		executionMust(t, err)
		view, err := client.Discover(t.Context())
		executionMust(t, err)
		part := view.GetPartitions()[0]

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		seedRunningExecution(t, core, sid, sub.RunID)

		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "prop-mod", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: st.Executions[sub.RunID].StateRev,
			ConsumedSeq: st.Seq, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Intents: []*v1.EffectIntent{makeOutputIntent(t, "o1", "u", "secret raw text")},
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil)
		executionMust(t, err)

		st, err = core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		effectID := st.Executions[sub.RunID].EffectIDs[0]
		handled, err := core.Service.DeliverPendingOutput(t.Context(), st, sub.RunID, sub.RunID, 1)
		executionMust(t, err)
		if !handled {
			t.Fatal("expected DeliverPendingOutput to handle moderation block")
		}
		envs, _ := readOutboxV2Until(t, client, part.GetHandle(), part.GetRecoveryToken(), 1)
		if len(envs) != 1 || envs[0].GetKind() != string(outbox.OutputBlocked) ||
			envs[0].GetReason() != "moderation_blocked" || envs[0].GetRunId() != sub.RunID ||
			envs[0].GetProposalId() != "prop-mod" || envs[0].GetEffectId() != effectID {
			t.Fatalf("unexpected envelopes for moderation_blocked: %+v", envs)
		}
	})

	t.Run("source_revoked", func(t *testing.T) {
		clk := clock.Real{}
		stores := app.Memory(clk)
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
			Loops: extloop.NewRegistry([]extloop.Server{{
				Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.unused.test",
			}}, &http.Client{}),
		})
		tokens := testOutboxCodec(t)
		srv := httptest.NewServer((&httpapi.Server{Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
		defer srv.Close()
		client, err := sdk.NewClient(srv.URL, "biz", []string{string(outbox.OutputBlocked), string(outbox.OutputDelivered)}, nil, srv.Client())
		executionMust(t, err)
		view, err := client.Discover(t.Context())
		executionMust(t, err)
		part := view.GetPartitions()[0]

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		seedRunningExecution(t, core, sid, sub.RunID)

		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		intent := makeOutputIntent(t, "o-rev", "u", "derived answer")
		intent.SourceDependencies = []*v1.SourceVersion{{SourceKind: "doc", SourceId: "doc-1", SourceEpoch: 1}}
		_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "prop-rev", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: st.Executions[sub.RunID].StateRev,
			ConsumedSeq: st.Seq, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Intents: []*v1.EffectIntent{intent},
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil)
		executionMust(t, err)

		_, err = core.Service.RevokeSource(t.Context(), service.RevokeSourceRequest{
			BusinessLine: "biz", EndUser: "user",
			Kind: "doc", ID: "doc-1", MinValidEpoch: 2, Reason: "erasure",
		})
		executionMust(t, err)

		st, err = core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		effectID := st.Executions[sub.RunID].EffectIDs[0]
		handled, err := core.Service.DeliverPendingOutput(t.Context(), st, sub.RunID, sub.RunID, 1)
		executionMust(t, err)
		if !handled {
			t.Fatal("expected DeliverPendingOutput to handle source_revoked block")
		}
		envs, _ := readOutboxV2Until(t, client, part.GetHandle(), part.GetRecoveryToken(), 1)
		if len(envs) != 1 || envs[0].GetKind() != string(outbox.OutputBlocked) ||
			envs[0].GetReason() != "source_revoked" || envs[0].GetRunId() != sub.RunID ||
			envs[0].GetProposalId() != "prop-rev" || envs[0].GetEffectId() != effectID {
			t.Fatalf("unexpected envelopes for source_revoked: %+v", envs)
		}
	})

	t.Run("barrier_exhausted", func(t *testing.T) {
		clk := clock.Real{}
		stores := app.Memory(clk)
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)

		var core *app.Core
		var sid string
		var calls atomic.Int32
		mux := v2DecideMux(func(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			for _, f := range req.GetNewFacts() {
				if rr := f.GetRunRequested(); rr != nil {
					for _, b := range rr.GetInput() {
						if strings.Contains(b.GetText().GetText(), "steer-") {
							return &v1.Proposal{
								ProposalId: "prop-done", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
								ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
								Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
								Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
							}, nil
						}
					}
				}
			}
			n := calls.Add(1)
			if _, err := core.Service.Submit(ctx, sid, model.TextBlocks(fmt.Sprintf("steer-%d", n))); err != nil {
				return nil, err
			}
			return &v1.Proposal{
				ProposalId: fmt.Sprintf("prop-%d", n), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
			}, nil
		})
		hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec.Result(), nil
		})}
		core = app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
			Loops: extloop.NewRegistry([]extloop.Server{{
				Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, MaxBarrierRetries: 1, URL: "http://v2.barrier.test",
			}}, hc),
		})
		tokens := testOutboxCodec(t)
		srv := httptest.NewServer((&httpapi.Server{Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
		defer srv.Close()
		client, err := sdk.NewClient(srv.URL, "biz", []string{string(outbox.OutputBlocked)}, nil, srv.Client())
		executionMust(t, err)
		view, err := client.Discover(t.Context())
		executionMust(t, err)
		part := view.GetPartitions()[0]

		sid, err = core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("init"))
		executionMust(t, err)
		w := runtime.New(core.WorkerConfig("w1", workqueue.Pool{}, nil))
		runWorkerSteps(t, w, 20, func() bool {
			st, err := core.Service.Load(t.Context(), sid)
			executionMust(t, err)
			return st.Active() == nil && len(st.Summaries()) >= 2
		})
		envs, _ := readOutboxV2Until(t, client, part.GetHandle(), part.GetRecoveryToken(), 1)
		if len(envs) != 1 || envs[0].GetKind() != string(outbox.OutputBlocked) ||
			envs[0].GetReason() != "barrier_exhausted" || envs[0].GetRunId() != sub.RunID {
			t.Fatalf("unexpected envelopes for barrier_exhausted: %+v", envs)
		}
	})

	t.Run("interrupted", func(t *testing.T) {
		clk := clock.Real{}
		pool, notifier := pgtest.Fresh(t)
		stores := app.Postgres(pool, notifier, clk)
		agents, err := agentdef.NewRegistry(&agentdef.Def{
			Name: "companion", Version: "1",
			Loop:    &agentdef.LoopRef{Server: "main"},
			Context: agentdef.Context{Scope: agentdef.ScopeRun},
		})
		executionMust(t, err)
		core := app.NewCore(stores, app.Options{
			Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
			Loops: extloop.NewRegistry([]extloop.Server{{
				Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.unused.test",
			}}, &http.Client{}),
		})
		tokens := testOutboxCodec(t)
		srv := httptest.NewServer((&httpapi.Server{Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
		defer srv.Close()
		client, err := sdk.NewClient(srv.URL, "biz", []string{string(outbox.OutputBlocked), string(outbox.OutputDelivered)}, nil, srv.Client())
		executionMust(t, err)
		view, err := client.Discover(t.Context())
		executionMust(t, err)
		part := view.GetPartitions()[0]

		sid, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
		executionMust(t, err)
		sub, err := core.Service.Submit(t.Context(), sid, model.TextBlocks("hi"))
		executionMust(t, err)
		seedRunningExecution(t, core, sid, sub.RunID)

		st, err := core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		_, err = core.Service.SubmitProposal(t.Context(), sid, &v1.Proposal{
			ProposalId: "prop-int", ExecId: sub.RunID, ExecEpoch: 1, ExpectedStateRev: st.Executions[sub.RunID].StateRev,
			ConsumedSeq: st.Seq, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Intents: []*v1.EffectIntent{makeOutputIntent(t, "o-int", "u", "pending output")},
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil)
		executionMust(t, err)

		st, err = core.Service.Load(t.Context(), sid)
		executionMust(t, err)
		effectID := st.Executions[sub.RunID].EffectIDs[0]

		// 派发前中断 Run，须在取消未派发 OUTPUT 同一事务原子产出 output_blocked(reason="interrupted")。
		executionMust(t, core.Service.Interrupt(t.Context(), sid, sub.RunID))
		envs, _ := readOutboxV2Until(t, client, part.GetHandle(), part.GetRecoveryToken(), 1)
		if len(envs) != 1 || envs[0].GetKind() != string(outbox.OutputBlocked) ||
			envs[0].GetReason() != "interrupted" || envs[0].GetRunId() != sub.RunID ||
			envs[0].GetProposalId() != "prop-int" || envs[0].GetEffectId() != effectID {
			t.Fatalf("unexpected envelopes for interrupted: %+v", envs)
		}
	})
}

func TestExecutionV2OutboxEffectReconciliationAndRecovery410(t *testing.T) {
	clk := clock.Real{}
	pool, notifier := pgtest.Fresh(t)
	stores := app.Postgres(pool, notifier, clk)
	agents, err := agentdef.NewRegistry(&agentdef.Def{
		Name: "companion", Version: "1",
		Loop:    &agentdef.LoopRef{Server: "main"},
		Context: agentdef.Context{Scope: agentdef.ScopeRun},
	})
	executionMust(t, err)

	var reconciled atomic.Bool
	stub := &y5AdapterStub{
		onDispatch: func(_ context.Context, _ effect.Effect) (*effect.Evidence, error) {
			// 无即时回执：停留在 DispatchStarted 等待对账器推进。
			return nil, nil
		},
		onPoll: func(_ context.Context, _ effect.Effect) (*effect.Evidence, error) {
			return nil, nil
		},
	}
	var _ = &reconciled
	var mu sync.Mutex
	var steps []string
	mux := v2DecideMux(func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		mu.Lock()
		n := len(steps)
		steps = append(steps, fmt.Sprintf("step-%d", n))
		mu.Unlock()
		if n == 0 {
			capIntent := makeBoundIntent(t, "cap-1", v1.EffectKind_EFFECT_KIND_CAPABILITY,
				"external.crm", "v1", "external.crm", "crm://item/1", map[string]any{"x": 1})
			interIntent := makeBoundIntent(t, "inter-1", v1.EffectKind_EFFECT_KIND_INTERACTION,
				"", "", "user", "confirm://action", map[string]any{"kind": "confirm", "version": 1})
			outIntent := makeOutputIntent(t, "out-ok", "user", "delivered text")
			return &v1.Proposal{
				ProposalId: "prop-step-0", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
				Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
				Intents: []*v1.EffectIntent{capIntent, interIntent, outIntent},
				Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
			}, nil
		}
		return &v1.Proposal{
			ProposalId: fmt.Sprintf("prop-step-%d", n), ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(), ConsumedSeq: req.GetFactsThrough(),
			Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
		}, nil
	})
	hc := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	core := app.NewCore(stores, app.Options{
		Clock: clk, IDs: ids.Sequential, Agents: agents, Blobs: artifact.NewMemBlobs(),
		EffectAdapters: map[string]effect.AdapterClient{"external.crm": stub},
		Loops: extloop.NewRegistry([]extloop.Server{{
			Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://v2.y6.test",
		}}, hc),
	})
	tokens := testOutboxCodec(t)
	srv := httptest.NewServer((&httpapi.Server{Service: core.Service, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
	defer srv.Close()

	allKinds := []string{
		string(outbox.OutputDelivered),
		string(outbox.OutputBlocked),
		string(outbox.InteractionPending),
		string(outbox.EffectUnknown),
		string(outbox.EffectReconciled),
		string(outbox.EffectReconciledAfterClose),
	}
	client, err := sdk.NewClient(srv.URL, "biz", allKinds, nil, srv.Client())
	executionMust(t, err)
	view, err := client.Discover(t.Context())
	executionMust(t, err)
	part := view.GetPartitions()[0]

	// 1. 第一条会话：同时产出 effect_unknown + interaction_pending + output_delivered -> 对账推进 effect_reconciled -> 关闭后再收晚到证据 effect_reconciled_after_close。
	sid1, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub1, err := core.Service.Submit(t.Context(), sid1, model.TextBlocks("go"))
	executionMust(t, err)
	seedRunningExecution(t, core, sid1, sub1.RunID)

	st1, err := core.Service.Load(t.Context(), sid1)
	executionMust(t, err)
	capIntent := makeBoundIntent(t, "cap-1", v1.EffectKind_EFFECT_KIND_CAPABILITY,
		"external.crm", "v1", "external.crm", "crm://item/1", map[string]any{"x": 1})
	interIntent := makeBoundIntent(t, "inter-1", v1.EffectKind_EFFECT_KIND_INTERACTION,
		"", "", "user", "confirm://action", map[string]any{"kind": "confirm", "version": 1})
	outIntent := makeOutputIntent(t, "out-ok", "user", "delivered text")
	_, err = core.Service.SubmitProposal(t.Context(), sid1, &v1.Proposal{
		ProposalId: "prop-step-0", ExecId: sub1.RunID, ExecEpoch: 1,
		ExpectedStateRev: st1.Executions[sub1.RunID].StateRev, ConsumedSeq: st1.Seq,
		Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Intents: []*v1.EffectIntent{capIntent, interIntent, outIntent},
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS},
	}, nil)
	executionMust(t, err)
	_ = steps
	_ = mux

	st1, err = core.Service.Load(t.Context(), sid1)
	executionMust(t, err)
	capEffectID := st1.Executions[sub1.RunID].EffectIDs[0]
	outEffectID := st1.Executions[sub1.RunID].EffectIDs[2]

	// 派发外部 capability（立即 unknown）、interaction（interaction_pending）和内置 output（output_delivered）。
	for _, fn := range []func(context.Context, *session.State) (bool, error){
		func(ctx context.Context, st *session.State) (bool, error) {
			return core.DispatchPendingEffect(ctx, st, sub1.RunID, sub1.RunID, 1)
		},
		func(ctx context.Context, st *session.State) (bool, error) {
			return core.DispatchPendingEffect(ctx, st, sub1.RunID, sub1.RunID, 1)
		},
		func(ctx context.Context, st *session.State) (bool, error) {
			return core.Service.DeliverPendingOutput(ctx, st, sub1.RunID, sub1.RunID, 1)
		},
	} {
		st1, err = core.Service.Load(t.Context(), sid1)
		executionMust(t, err)
		handled, err := fn(t.Context(), st1)
		executionMust(t, err)
		if !handled {
			t.Fatal("expected effect dispatch/delivery to handle pending effect")
		}
	}

	got1, cursor := readOutboxV2Until(t, client, part.GetHandle(), part.GetRecoveryToken(), 3)
	seen := map[outbox.Kind]bool{}
	var sawOutReconciled bool
	for _, env := range got1 {
		seen[outbox.Kind(env.GetKind())] = true
		if env.GetKind() == string(outbox.OutputDelivered) && env.GetEffectId() != outEffectID {
			t.Fatalf("wrong output effect id: %+v", env)
		}
		if env.GetKind() == string(outbox.EffectReconciled) && env.GetCallId() == outEffectID {
			sawOutReconciled = true
		}
	}
	if !sawOutReconciled {
		t.Fatalf("missing output effect_reconciled in first batch: %+v", got1)
	}
	for _, k := range []outbox.Kind{outbox.InteractionPending, outbox.OutputDelivered} {
		if !seen[k] {
			t.Fatalf("missing %s in first batch: %+v", k, got1)
		}
	}

	// 将对账时间与截止期拨早并用 Reconciler 超时落盘 UNKNOWN -> effect_unknown；
	// 随后开启延迟证据并在关闭前后记录迟到证据 -> effect_reconciled 与 effect_reconciled_after_close。
	_, err = pool.Exec(t.Context(), `UPDATE effects SET next_reconcile_at = $1, reconcile_until = $1, accepts_late_evidence = true WHERE session_id = $2 AND effect_id = $3`,
		time.Unix(0, 0), sid1, capEffectID)
	executionMust(t, err)
	executionMust(t, core.Reconciler(nil).Step(t.Context(), 10))
	gotUnknown, cursor := readOutboxV2Until(t, client, part.GetHandle(), cursor, 1)
	if gotUnknown[0].GetKind() != string(outbox.EffectUnknown) || gotUnknown[0].GetCallId() != capEffectID {
		t.Fatalf("expected effect_unknown for %s, got %+v", capEffectID, gotUnknown[0])
	}

	capRow, err := stores.Effects.Get(t.Context(), effect.Key{SessionID: sid1, EffectID: capEffectID})
	executionMust(t, err)
	executionMust(t, core.Service.RecordEffectEvidence(t.Context(), effect.Evidence{
		Key: capRow.Key, AdapterID: capRow.AdapterID, Recipient: capRow.Recipient,
		ParamsSHA256: capRow.ParamsSHA256, DispatchEpoch: capRow.DispatchEpoch,
		ReceiverReceiptID: "rcpt-ok", Outcome: effect.Succeeded,
	}))
	got2, cursor := readOutboxV2Until(t, client, part.GetHandle(), cursor, 1)
	if got2[0].GetKind() != string(outbox.EffectReconciled) || got2[0].GetCallId() != capEffectID {
		t.Fatalf("expected effect_reconciled for %s, got %+v", capEffectID, got2[0])
	}

	executionMust(t, core.Service.Close(t.Context(), sid1, "user", "done"))
	executionMust(t, core.Service.RecordEffectEvidence(t.Context(), effect.Evidence{
		Key: capRow.Key, AdapterID: capRow.AdapterID, Recipient: capRow.Recipient,
		ParamsSHA256: capRow.ParamsSHA256, DispatchEpoch: capRow.DispatchEpoch,
		ReceiverReceiptID: "rcpt-late-after-close", Outcome: effect.FailedConfirmed,
	}))
	got3, cursor := readOutboxV2Until(t, client, part.GetHandle(), cursor, 1)
	if got3[0].GetKind() != string(outbox.EffectReconciledAfterClose) || got3[0].GetCallId() != capEffectID {
		t.Fatalf("expected effect_reconciled_after_close, got %+v", got3[0])
	}

	// 2. 第二条会话写入一条 output_blocked，随后 RotateEpoch 触发 410 outbox_epoch_changed，再通过 recovery 端点恢复公开事实。
	sid2, err := core.Service.Create(t.Context(), service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "companion"})
	executionMust(t, err)
	sub2, err := core.Service.Submit(t.Context(), sid2, model.TextBlocks("block me"))
	executionMust(t, err)
	seedRunningExecution(t, core, sid2, sub2.RunID)

	st2, err := core.Service.Load(t.Context(), sid2)
	executionMust(t, err)
	_, err = core.Service.SubmitProposal(t.Context(), sid2, &v1.Proposal{
		ProposalId: "prop-2", ExecId: sub2.RunID, ExecEpoch: 1, ExpectedStateRev: st2.Executions[sub2.RunID].StateRev,
		ConsumedSeq: st2.Seq, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Intents: []*v1.EffectIntent{makeOutputIntent(t, "o-blk", "u", "blocked text")},
		Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
	}, nil)
	executionMust(t, err)
	executionMust(t, core.Service.Interrupt(t.Context(), sid2, sub2.RunID))
	readOutboxV2Until(t, client, part.GetHandle(), cursor, 1)

	type epochRotator interface {
		RotateEpoch(context.Context) error
	}
	executionMust(t, stores.Outbox.(epochRotator).RotateEpoch(t.Context()))
	if _, err := client.Read(t.Context(), part.GetHandle(), cursor, 10); !errors.Is(err, sdk.ErrEpoch) {
		t.Fatalf("expected 410 ErrEpoch after RotateEpoch, got %v", err)
	}

	newView, err := client.Discover(t.Context())
	executionMust(t, err)
	newPart := newView.GetPartitions()[0]
	acct, err := client.Account(t.Context(), newPart.GetHandle(), newPart.GetRecoveryToken(), "user", "", 10)
	executionMust(t, err)
	if len(acct.GetSessionIds()) != 2 {
		t.Fatalf("expected 2 sessions in account recovery, got %v", acct.GetSessionIds())
	}

	var sawDeliveredFact, sawBlockedFact bool
	for _, sid := range acct.GetSessionIds() {
		afterSeq := uint64(0)
		snapshotSeq := uint64(0)
		for {
			factsPage, err := client.Facts(t.Context(), newPart.GetHandle(), newPart.GetRecoveryToken(), sid, afterSeq, snapshotSeq, 50)
			executionMust(t, err)
			snapshotSeq = factsPage.GetSnapshotSeq()
			afterSeq = factsPage.GetThroughSeq()
			for _, f := range factsPage.GetFacts() {
				if f.GetOutputDelivered() != nil {
					sawDeliveredFact = true
				}
				if f.GetOutputBlocked() != nil && f.GetOutputBlocked().GetReason() == "interrupted" {
					sawBlockedFact = true
				}
			}
			if !factsPage.GetMore() {
				break
			}
		}
	}
	if !sawDeliveredFact || !sawBlockedFact {
		t.Fatalf("recovery facts missing output events: delivered=%v blocked=%v", sawDeliveredFact, sawBlockedFact)
	}
}
