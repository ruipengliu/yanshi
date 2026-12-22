package app_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/agent/card"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/interaction"
	"yanshi/internal/lifecycle"
	"yanshi/internal/model"
	"yanshi/internal/outbox"
	"yanshi/internal/outbox/outboxtest"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

var errInteractionReplyLost = errors.New("transaction committed but reply was lost")

type lostInputReply struct{ eventlog.WakingLog }

func (w lostInputReply) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	n, err := w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, envelopes, events...)
	if err == nil {
		err = errInteractionReplyLost
	}
	return n, err
}

func TestPersistentInteractionAcceptance(t *testing.T) {
	for _, mode := range []string{"memory", "postgres", "sharded_postgres"} {
		t.Run(mode, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(1700000000, 0))
			gen := ids.Sequential("persistent-interactions")
			sid, err := gen.Session("user")
			executionMust(t, err)
			var stores app.Stores
			switch mode {
			case "memory":
				stores = app.Memory(clk)
			case "postgres":
				pool, notifier := pgtest.Fresh(t)
				stores = app.Postgres(pool, notifier, clk)
			case "sharded_postgres":
				locator := splitLocator(t)
				sid = keysIn(t, locator, 1, "user")
				parts := map[int]app.Stores{}
				for shardID := range 2 {
					pool, notifier := pgtest.FreshAt(t, pgtest.Database(t))
					parts[shardID] = app.PostgresShard(pool, notifier, clk, locator, shardID)
				}
				stores, err = app.Sharded(t.Context(), locator, parts, app.ShardOptions{})
				executionMust(t, err)
			}
			t.Run("input", func(t *testing.T) {
				checkPersistentInput(t, stores, sid, clk, gen)
			})
			t.Run("interaction", func(t *testing.T) {
				// 改用新 Session，同时让双库装配的另一片也参与写入。
				sid, err := gen.Session("another-user")
				executionMust(t, err)
				if mode == "sharded_postgres" {
					sid = keysIn(t, splitLocator(t), 0, "user")
				}
				checkPersistentResponse(t, stores, sid, clk, gen)
			})
			t.Run("expiredFirstResponse", func(t *testing.T) {
				expiring, err := gen.Session("expire-user")
				executionMust(t, err)
				checkExpiredFirstResponse(t, stores, expiring, clk, gen)
			})
			t.Run("nulBackfillAndUnknownQuestion", func(t *testing.T) {
				legacy, err := gen.Session("user")
				executionMust(t, err)
				checkNULBackfillAndUnknownQuestion(t, stores, legacy, clk, gen)
			})
			t.Run("legacyResponseAfterRedo", func(t *testing.T) {
				legacy, err := gen.Session("user")
				executionMust(t, err)
				checkLegacyResponseAfterRedo(t, stores, legacy, clk, gen)
			})
			t.Run("openWithNULSourceRun", func(t *testing.T) {
				legacy, err := gen.Session("user")
				executionMust(t, err)
				checkOpenWithNULSourceRun(t, stores, legacy, clk, gen)
			})
			if mode != "memory" {
				t.Run("longKeysColdBackfill", func(t *testing.T) {
					legacy, err := gen.Session("long-keys-user")
					executionMust(t, err)
					if mode == "sharded_postgres" {
						legacy = keysIn(t, splitLocator(t), 1, "long-keys-user")
					}
					checkLongKeysColdBackfill(t, stores, legacy, clk, gen)
				})
			}
		})
	}
}

func checkPersistentInput(t *testing.T, stores app.Stores, sid string, clk clock.Clock, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	executionMust(t, err)
	opts := app.Options{Clock: clk, Agents: agents, Blobs: artifact.NewMemBlobs(), IDs: func(string) ids.Generator { return gen }}
	core := app.NewCore(stores, opts)
	st := &session.State{SessionID: sid}
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "biz", EndUser: "user", Agent: &v1.AgentRef{Name: "a", Version: "1"},
	}}}))
	submit := core.Service.SubmitWithID
	text := model.TextBlocks("提交")
	core.Store.Waking = lostInputReply{stores.Waking}
	if res, err := submit(ctx, sid, "first", text); res != nil || !errors.Is(err, errInteractionReplyLost) {
		t.Fatalf("lost input reply: %+v, %v", res, err)
	}
	core.Store.Waking = stores.Waking
	first, err := submit(ctx, sid, "first", text)
	if err != nil || first == nil || !first.Duplicate || first.Steered {
		t.Fatalf("first retry: %+v, %v", first, err)
	}
	st, err = core.Service.Load(ctx, sid)
	executionMust(t, err)
	events := []*v1.Event{{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: first.RunID, Attempt: 1}}}}
	for i := range session.MaxRecentInputs + 1 {
		events = append(events, &v1.Event{Payload: &v1.Event_Steered{Steered: &v1.Steered{
			RunId: first.RunID, InputId: fmt.Sprintf("steer-%d", i), Input: text,
		}}})
	}
	executionMust(t, core.Store.Commit(ctx, st, events...))
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ContextCompacted{
		ContextCompacted: &v1.ContextCompacted{RunId: first.RunID, Attempt: 1, ThroughSeq: 2},
	}}))
	if st.Input("first") != nil || st.Snapshot().GetVersion() != session.ProjectionVersion {
		t.Fatal("fixture did not evict first input")
	}
	executionMust(t, stores.Snapshots.Put(ctx, st.Snapshot()))
	restarted := app.NewCore(stores, opts)
	// 两个端同时提交新键，乐观冲突的一方必须复用首次接受记录。
	type answer struct {
		res *service.SubmitResult
		err error
	}
	barrier := make(chan struct{})
	done := make(chan answer, 2)
	for range 2 {
		go func() {
			<-barrier
			res, err := restarted.Service.SubmitWithID(ctx, sid, "shared", text)
			done <- answer{res, err}
		}()
	}
	close(barrier)
	a, b := <-done, <-done
	for _, hit := range []answer{a, b} {
		if hit.err != nil || hit.res == nil || hit.res.RunID != first.RunID || !hit.res.Steered {
			t.Fatalf("device result: %+v, %v", hit.res, hit.err)
		}
	}
	if a.res.Duplicate == b.res.Duplicate {
		t.Fatalf("expected one steer and one replay: %+v, %+v", a.res, b.res)
	}
	replayed, err := restarted.Service.SubmitWithID(ctx, sid, "first", text)
	if err != nil || replayed == nil || *replayed != *first {
		t.Fatalf("restart changed old receipt: %+v, %v", replayed, err)
	}
	status, err := restarted.Service.InputStatus(ctx, sid, "first")
	if err != nil || !status.Found || status.AcceptedSeq != 2 || status.AsOfSeq != st.Seq+1 {
		t.Fatalf("unexpected acceptance history: %+v, %v", status, err)
	}
	t.Run("coldConcurrentRedo", func(t *testing.T) {
		checkConcurrentRedo(t, restarted, sid)
	})
}

func checkConcurrentRedo(t *testing.T, core *app.Core, sid string) {
	t.Helper()
	ctx := t.Context()
	s := core.Service
	st, err := s.Load(ctx, sid)
	executionMust(t, err)
	executionMust(t, s.Interrupt(ctx, sid, st.Active().ID))
	sub, err := s.SubmitWithID(ctx, sid, "redo-source", model.TextBlocks("重答原输入"))
	executionMust(t, err)
	st, err = s.Load(ctx, sid)
	executionMust(t, err)
	r := sub.RunID
	c := &v1.Card{CardId: "card", CallId: "card-call", Title: "确认", Buttons: []*v1.CardButton{{Id: "ok", Label: "好"}}}
	executionMust(t, core.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: r, Attempt: 1}}},
		&v1.Event{Payload: &v1.Event_AssistantMessage{AssistantMessage: &v1.AssistantMessage{RunId: r, Attempt: 1,
			ToolCalls: []*v1.ToolCall{{CallId: c.CallId, Capability: card.Capability, ArgumentsJson: "{}"}}}}},
		&v1.Event{Payload: &v1.Event_ToolCallStarted{ToolCallStarted: &v1.ToolCallStarted{RunId: r, Attempt: 1, CallId: c.CallId}}},
		&v1.Event{Payload: &v1.Event_ToolResult{ToolResult: &v1.ToolResult{RunId: r, Attempt: 1, CallId: c.CallId,
			Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Card{Card: c}}}}}},
		&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: r, Attempt: 1}}},
	))
	executionMust(t, core.Stores.Interactions.DeleteSession(ctx, sid))
	barrier := make(chan struct{})
	done := make(chan error, 2)
	for _, inputID := range []string{"redo-A", "redo-B"} {
		go func() {
			<-barrier
			_, err := s.Redo(ctx, sid, inputID, r)
			done <- err
		}()
	}
	close(barrier)
	a, b := <-done, <-done
	if !((a == nil && errors.Is(b, service.ErrConflict)) || (b == nil && errors.Is(a, service.ErrConflict))) {
		t.Fatalf("expected one redo and one conflict: %v, %v", a, b)
	}
	row, err := core.Stores.Interactions.Lookup(ctx, sid, interaction.CardActionID(c.CallId, "ok"), st.Seq+1)
	if err != nil || row.InvalidatedSeq != st.Seq+1 || row.RespondedSeq != 0 {
		t.Fatalf("redo invalidation: %+v, %v", row, err)
	}
}

type ambiguousInteractionBackfill struct {
	interaction.Store
	before func()
	after  func()
}

func (x ambiguousInteractionBackfill) BackfillPage(ctx context.Context, sid string, seq uint64, events []*v1.Event) error {
	x.before()
	err := x.Store.BackfillPage(ctx, sid, seq, events)
	x.after()
	return errors.Join(err, errInteractionReplyLost)
}

func proposeInteraction(t *testing.T, stores app.Stores, sid, sourceRun string, clk *clock.Fake, gen ids.Generator) (*app.Core, string) {
	t.Helper()
	ctx := t.Context()
	core, proposal, _ := newExecutionCore(t, stores, clk, gen)
	s := core.Service
	s.ResolveEffect = func(context.Context, *session.State, *v1.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{AdapterID: "device", ReconcileUntil: clk.Now().Add(time.Hour), AllowWithoutApproval: true,
			LocalDestination: true, Capability: &v1.AdapterCapabilitySpec{
				CapabilityId: "confirm", CapabilityVersion: "v1", CanonicalizerVersion: "jcs",
			}}, nil
	}
	st := &session.State{SessionID: sid}
	events := []*v1.Event{{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "biz", EndUser: "user"}}}}
	legacyNUL := strings.ContainsRune(sourceRun, 0)
	if legacyNUL {
		// 模拟 0044 之前的 Run 日志，旧文本输入索引保持冷态。
		executionMust(t, core.Store.Commit(ctx, st, events...))
		executionMust(t, stores.InputAcceptances.DeleteSession(ctx, sid))
		events = nil
	}
	if sourceRun != "" {
		events = append(events, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: sourceRun, Input: model.TextBlocks("原输入"),
		}}})
		if legacyNUL {
			// 中断可保留历史 Run，且不生成旧种类的完成信封。
			events = append(events, &v1.Event{Payload: &v1.Event_RunInterrupted{RunInterrupted: &v1.RunInterrupted{RunId: sourceRun}}})
		} else {
			events = append(events,
				&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: sourceRun, Attempt: 1}}},
				&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: sourceRun, Attempt: 1}}},
			)
		}
	}
	events = append(events, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
		ExecId: proposal.GetExecId(), ExecEpoch: 1, BizVersion: "v1", RunId: sourceRun,
	}}})
	executionMust(t, core.Store.Commit(ctx, st, events...))
	proposal.ConsumedSeq = st.Seq
	intent := proposal.Intents[0]
	intent.Kind = v1.EffectKind_EFFECT_KIND_INTERACTION
	intent.CapabilityId, intent.CapabilityVersion = "", ""
	intent.Recipient, intent.SafetyProjection.Recipient = "user", "user"
	proposal.Control.Kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS
	result, err := s.SubmitProposal(ctx, sid, proposal, nil)
	executionMust(t, err)
	return core, result.GetEffectIdsByIntent()[intent.GetIntentId()]
}

func checkExpiredFirstResponse(t *testing.T, stores app.Stores, sid string, clk *clock.Fake, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	core, id := proposeInteraction(t, stores, sid, "", clk, gen)
	ttl := time.Minute
	executionMust(t, core.Service.OpenInteraction(ctx, sid, service.InteractionOpenRequest{
		EffectID: id, Version: 1, Kind: "confirm", Deadline: clk.Now().Add(ttl),
	}))
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	clk.Advance(ttl)
	err = core.Service.RespondInteraction(ctx, sid, service.InteractionResponse{
		EffectID: id, Version: 1, ResponseID: "late", Responder: "user/phone", ResponseSHA256: strings.Repeat("a", 64),
	})
	if !errors.Is(err, service.ErrConflict) {
		t.Fatalf("expired first response: %v", err)
	}
	seq, err := stores.Interactions.Watermark(ctx, sid)
	if err != nil || seq != st.Seq {
		t.Fatalf("expired response advanced watermark: %d, %v", seq, err)
	}
}

func checkPersistentResponse(t *testing.T, stores app.Stores, sid string, clk *clock.Fake, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	core, id := proposeInteraction(t, stores, sid, "", clk, gen)
	s := core.Service
	executionMust(t, stores.Interactions.DeleteSession(ctx, sid))
	deadline := clk.Now().Add(time.Minute)
	executionMust(t, s.OpenInteraction(ctx, sid, service.InteractionOpenRequest{
		EffectID: id, Version: 1, Kind: "confirm", Deadline: deadline, ResponderScope: []string{"user"},
	}))
	st, err := s.Load(ctx, sid)
	executionMust(t, err)
	page := outboxtest.Published(t, stores.Outbox, outbox.Request{BusinessLine: "biz", Kinds: []outbox.Kind{outbox.InteractionPending}}, 1)
	if page.Events[0].CallID != id || page.Events[0].Seq != st.Seq {
		t.Fatalf("pending envelope: %+v", page)
	}
	newResponse := func(responseID, responder string) service.InteractionResponse {
		meta, err := core.Artifacts.Put(ctx, sid, "answer.txt", "text/plain", strings.NewReader(responseID))
		executionMust(t, err)
		return service.InteractionResponse{EffectID: id, Version: 1, ResponseID: responseID,
			Responder: responder, ResponseSHA256: meta.SHA256, ResponseRef: artifact.URI(meta.ID)}
	}
	response := newResponse("answer-a", "user/phone")
	other := newResponse("answer-b", "user/tablet")
	tx := s.ExecutionTransaction
	var drop atomic.Bool
	s.ExecutionTransaction = func(ctx context.Context, sid string, run func(context.Context, service.ExecutionStores) error) error {
		err := tx(ctx, sid, run)
		if err == nil && drop.CompareAndSwap(false, true) {
			return errInteractionReplyLost
		}
		return err
	}
	barrier := make(chan struct{})
	type outcome struct {
		response service.InteractionResponse
		err      error
	}
	done := make(chan outcome, 2)
	for _, r := range []service.InteractionResponse{response, other} {
		go func() {
			<-barrier
			done <- outcome{r, s.RespondInteraction(ctx, sid, r)}
		}()
	}
	close(barrier)
	a, b := <-done, <-done
	if errors.Is(b.err, errInteractionReplyLost) {
		a, b = b, a
	}
	if !errors.Is(a.err, errInteractionReplyLost) || !errors.Is(b.err, service.ErrConflict) {
		t.Fatalf("device outcomes: %v, %v", a.err, b.err)
	}
	s.ExecutionTransaction = tx
	clk.Advance(time.Minute)
	executionMust(t, s.RespondInteraction(ctx, sid, a.response))
	mismatch := a.response
	mismatch.ResponseSHA256 = b.response.ResponseSHA256
	if err := s.RespondInteraction(ctx, sid, mismatch); !errors.Is(err, service.ErrConflict) {
		t.Fatalf("same reference with another digest: %v", err)
	}
	executionMust(t, core.Store.Sync(ctx, st))
	row, err := stores.Interactions.Lookup(ctx, sid, id, st.Seq)
	if err != nil || row.RespondedSeq != st.Seq-1 || row.ResponseID != a.response.ResponseID || row.ResponseDigest != a.response.ResponseSHA256 {
		t.Fatalf("committed response: %+v, %v", row, err)
	}
	executionMust(t, s.CancelEffect(ctx, sid, id))
	executionMust(t, s.RespondInteraction(ctx, sid, a.response))
	executionMust(t, core.Store.Sync(ctx, st))
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionClosed{
		SessionClosed: &v1.SessionClosed{By: "user"},
	}}))
	executionMust(t, s.RespondInteraction(ctx, sid, a.response))
	executionMust(t, stores.Interactions.DeleteSession(ctx, sid))
	backfillCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.Interactions = ambiguousInteractionBackfill{Store: stores.Interactions, before: func() {
		_, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "biz", RequestedAt: clk.Now()})
		executionMust(t, err)
		executionMust(t, stores.Log.Delete(ctx, sid))
	}, after: cancel}
	if err := s.RespondInteraction(backfillCtx, sid, a.response); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("tombstone did not win ambiguous backfill: %v", err)
	}
	if found, err := stores.Interactions.HasSession(ctx, sid); found || err != nil {
		t.Fatalf("index residue after deletion: %v, %v", found, err)
	}
}

func checkNULBackfillAndUnknownQuestion(t *testing.T, stores app.Stores, sid string, clk *clock.Fake, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	core, _, _ := newExecutionCore(t, stores, clk, gen)
	seedExecution(t, ctx, core.Store, sid)
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	// 旧执行即使从未打开交互，也必须允许索引越过这个绑定事件。
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
		ExecId: "legacy\x00exec", RunId: "legacy\x00run", ExecEpoch: 1, BizVersion: "v1",
	}}}))
	executionMust(t, stores.Interactions.DeleteSession(ctx, sid))
	api := (&httpapi.Server{Service: core.Service}).Handler()
	request := httptest.NewRequestWithContext(ctx, http.MethodPost,
		"/v1/sessions/"+sid+"/answers/missing%00question", strings.NewReader(`{"text":"确认"}`))
	response := httptest.NewRecorder()
	api.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), `"code":"not_found"`) {
		t.Fatalf("unknown question: status=%d body=%s", response.Code, response.Body.String())
	}
	seq, err := stores.Interactions.Watermark(ctx, sid)
	if err != nil || seq != st.Seq {
		t.Fatalf("backfill stopped at legacy execution: watermark=%d want=%d err=%v", seq, st.Seq, err)
	}
}

func checkOpenWithNULSourceRun(t *testing.T, stores app.Stores, sid string, clk *clock.Fake, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	const sourceRun = "legacy\x00run"
	core, id := proposeInteraction(t, stores, sid, sourceRun, clk, gen)
	executionMust(t, stores.Interactions.DeleteSession(ctx, sid))
	executionMust(t, core.Service.OpenInteraction(ctx, sid, service.InteractionOpenRequest{
		EffectID: id, Version: 1, Kind: "confirm",
	}))
	st, err := core.Service.Load(ctx, sid)
	executionMust(t, err)
	row, err := stores.Interactions.Lookup(ctx, sid, id, st.Seq)
	executionMust(t, err)
	if row.OpenedSeq != st.Seq || row.SourceRunID != sourceRun {
		t.Fatalf("interaction lost legacy run: %+v", row)
	}
	envelopes, err := stores.Outbox.List(ctx, "biz")
	executionMust(t, err)
	envelopes = slices.DeleteFunc(envelopes, func(e outbox.Envelope) bool { return e.SessionID != sid })
	if len(envelopes) != 1 || envelopes[0].Kind != outbox.InteractionPending ||
		envelopes[0].Seq != row.OpenedSeq || envelopes[0].CallID != id || envelopes[0].RunID != "" {
		t.Fatalf("unexpected envelopes: %+v", envelopes)
	}
}

func checkLongKeysColdBackfill(t *testing.T, stores app.Stores, sid string, clk *clock.Fake, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	longID := func() string {
		var raw [8 << 10]byte
		rand.Read(raw[:])
		return hex.EncodeToString(raw[:])
	}
	execID, idleExecID, sourceRun, interactionID := longID(), longID(), longID(), longID()
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "a", Version: "1", Model: "echo/any"})
	executionMust(t, err)
	core := app.NewCore(stores, app.Options{Clock: clk, Agents: agents, Blobs: artifact.NewMemBlobs(), IDs: func(string) ids.Generator { return gen }})
	st := &session.State{SessionID: sid}
	executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "biz", EndUser: "long-keys-user", Agent: &v1.AgentRef{Name: "a", Version: "1"},
	}}}))
	// 模拟 0049 发布前已写入的历史，使后续追加保留冷水位。
	executionMust(t, stores.Interactions.DeleteSession(ctx, sid))
	executionMust(t, core.Store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{RunId: sourceRun, Input: model.TextBlocks("原输入")}}},
		&v1.Event{Payload: &v1.Event_AttemptStarted{AttemptStarted: &v1.AttemptStarted{RunId: sourceRun, Attempt: 1}}},
		&v1.Event{Payload: &v1.Event_RunCompleted{RunCompleted: &v1.RunCompleted{RunId: sourceRun, Attempt: 1}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: idleExecID, ExecEpoch: 1, BizVersion: "v1",
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: execID, RunId: sourceRun, ExecEpoch: 1, BizVersion: "v1",
		}}},
		&v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: interactionID, AdapterId: "device", CapabilityVersion: "v1",
		}}},
		&v1.Event{Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
			InteractionId: interactionID, ExecId: execID, Kind: "confirm", Version: 1,
		}}},
	))
	watermark, err := stores.Interactions.Watermark(ctx, sid)
	executionMust(t, err)
	if watermark != 0 {
		t.Fatalf("fixture is not cold: watermark=%d", watermark)
	}
	_, err = core.Service.Redo(ctx, sid, "redo-long-source", sourceRun)
	executionMust(t, err)
	watermark, err = stores.Interactions.Watermark(ctx, sid)
	executionMust(t, err)
	if watermark != st.Seq+1 {
		t.Fatalf("redo did not advance backfill: watermark=%d want=%d", watermark, st.Seq+1)
	}
	row, err := stores.Interactions.Lookup(ctx, sid, interactionID, watermark)
	executionMust(t, err)
	if row.ID != interactionID || row.ExecID != execID || row.SourceRunID != sourceRun ||
		row.OpenedSeq != st.Seq || row.InvalidatedSeq != watermark {
		t.Fatalf("long keys did not survive backfill and Redo: interaction=%t exec=%t source=%t opened=%d invalidated=%d",
			row.ID == interactionID, row.ExecID == execID, row.SourceRunID == sourceRun, row.OpenedSeq, row.InvalidatedSeq)
	}
}

type countedInteractionWake struct {
	eventlog.WakingLog
	calls *int
}

func (w countedInteractionWake) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	*w.calls++
	return w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, envelopes, events...)
}

func checkLegacyResponseAfterRedo(t *testing.T, stores app.Stores, sid string, clk *clock.Fake, gen ids.Generator) {
	t.Helper()
	ctx := t.Context()
	const sourceRun = "original"
	core, id := proposeInteraction(t, stores, sid, sourceRun, clk, gen)
	s := core.Service
	const version = 2
	executionMust(t, s.OpenInteraction(ctx, sid, service.InteractionOpenRequest{
		EffectID: id, Kind: "confirm", Version: version, Deadline: clk.Now().Add(time.Minute), ResponderScope: []string{"user"},
	}))
	opened, err := s.Load(ctx, sid)
	executionMust(t, err)
	// 合法 Redo 现在会阻止首次响应，旧写者仍可能在之后接受它。
	executionMust(t, core.Store.CommitAndWake(ctx, opened, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
		RunId: "redone", InputId: "redo", RedoOf: sourceRun, Input: opened.Run(sourceRun).Request.GetInput(),
	}}}))
	redoSeq := opened.Seq
	input := service.InteractionResponse{EffectID: id, Version: version, ResponseID: "answer-legacy",
		Responder: "user/phone", ResponseSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("已确认")))}
	tx := s.ExecutionTransaction
	wakes := 0
	s.ExecutionTransaction = func(ctx context.Context, sid string, run func(context.Context, service.ExecutionStores) error) error {
		return tx(ctx, sid, func(ctx context.Context, st service.ExecutionStores) error {
			st.Store.Waking = countedInteractionWake{WakingLog: st.Store.Waking, calls: &wakes}
			return run(ctx, st)
		})
	}
	executionMust(t, s.ExecutionTransaction(ctx, sid, func(ctx context.Context, st service.ExecutionStores) error {
		projection, err := st.Store.Load(ctx, sid)
		if err != nil {
			return err
		}
		key := effect.Key{SessionID: sid, EffectID: id}
		row, err := st.Effects.Get(ctx, key)
		if err != nil {
			return err
		}
		_, inserted, err := st.Effects.RecordEvidence(ctx, effect.Evidence{
			Key: key, ReceiverReceiptID: input.ResponseID, AdapterID: row.AdapterID, Recipient: row.Recipient,
			ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded,
		})
		if err != nil {
			return err
		}
		if !inserted {
			return errors.New("legacy response did not create a receipt")
		}
		return st.Store.CommitAndWake(ctx, projection,
			&v1.Event{Payload: &v1.Event_InteractionResponded{InteractionResponded: &v1.InteractionResponded{
				InteractionId: id, Version: input.Version, ResponseId: input.ResponseID,
				Responder: input.Responder, ResponseSha256: input.ResponseSHA256,
			}}},
			&v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: id, FactId: input.ResponseID, ReceiverReceiptId: input.ResponseID, DispatchEpoch: uint64(row.DispatchEpoch),
				OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE,
			}}},
		)
	}))
	before, err := s.Load(ctx, sid)
	executionMust(t, err)
	if before.Seq != redoSeq+2 || wakes != 1 {
		t.Fatalf("legacy append: seq=%d wakes=%d", before.Seq, wakes)
	}
	executionMust(t, stores.Interactions.DeleteSession(ctx, sid))
	executionMust(t, s.RespondInteraction(ctx, sid, input))
	after, err := s.Load(ctx, sid)
	executionMust(t, err)
	if after.Seq != before.Seq || wakes != 1 {
		t.Fatalf("legacy response retry altered seq or wake: seq=%d wakes=%d", after.Seq, wakes)
	}
	row, err := stores.Interactions.Lookup(ctx, sid, id, after.Seq)
	executionMust(t, err)
	if row.InvalidatedSeq != redoSeq || row.RespondedSeq != redoSeq+1 || row.ResponseID != input.ResponseID {
		t.Fatalf("backfilled legacy response: %+v", row)
	}
}
