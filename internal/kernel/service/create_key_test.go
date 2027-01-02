package service_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func keyedCreateService(t *testing.T) (*service.Service, *clock.Fake, service.CreateRequest) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	reg, err := target.NewRegistry(
		&target.Target{BusinessLine: "bl", ID: "a", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"}},
		&target.Target{BusinessLine: "bl", ID: "a", Version: "2", Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"}},
		&target.Target{BusinessLine: "bl", ID: "b", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"}},
		&target.Target{BusinessLine: "other", ID: "a", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	svc := &service.Service{
		Store:   &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, Clock: clk, IDs: ids.Sequential("id")},
		Targets: testTargets{reg}, Index: cores.Index, Deletions: cores.Deletions,
		SessionKeySecret: []byte("yanshi-test-session-key-secret-v1"),
	}
	return svc, clk, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "a", IdempotencyKey: "intent-1"}
}

func TestKeyedCreateReplay(t *testing.T) {
	ctx := context.Background()
	svc, clk, req := keyedCreateService(t)
	req.TargetVersion = "1"
	req.DeleteAt = clk.Now().Add(time.Hour)
	id, replay, err := svc.CreateWithReplay(ctx, req)
	if err != nil || replay || id == "" {
		t.Fatalf("first create = %q, %v, %v", id, replay, err)
	}
	implicit := req
	implicit.TargetVersion = ""
	implicit.DeleteAt = req.DeleteAt.Add(999 * time.Millisecond)
	if got, replay, err := svc.CreateWithReplay(ctx, implicit); err != nil || !replay || got != id {
		t.Fatalf("replay without explicit version, same deadline second = %q, %v, %v", got, replay, err)
	}
	for name, change := range map[string]func(*service.CreateRequest){
		"target":   func(r *service.CreateRequest) { r.TargetID = "b" },
		"version":  func(r *service.CreateRequest) { r.TargetVersion = "2" },
		"deadline": func(r *service.CreateRequest) { r.DeleteAt = r.DeleteAt.Add(time.Second) },
		"unset":    func(r *service.CreateRequest) { r.DeleteAt = time.Time{} },
	} {
		t.Run(name, func(t *testing.T) {
			other := req
			change(&other)
			if _, err := svc.Create(ctx, other); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("changed params: %v", err)
			}
		})
	}
	events, err := eventlog.ReadAll(ctx, svc.Store.Log, id, 0)
	if err != nil || len(events) != 1 || events[0].GetSessionCreated() == nil {
		t.Fatalf("replays changed the Event log: %v, %v", events, err)
	}
	clk.Advance(2 * time.Hour)
	if got, err := svc.Create(ctx, req); err != nil || got != id {
		t.Fatalf("replay before cleanup with an elapsed deadline = %q, %v", got, err)
	}
	expired := req
	expired.IdempotencyKey = "new-key"
	if _, err := svc.Create(ctx, expired); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("new Session with elapsed deadline = %v", err)
	}
	if err := svc.Delete(ctx, id, "retention", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Create(ctx, req); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("replay after deletion = %v", err)
	}
}

func TestKeyedCreateScopeAndValidation(t *testing.T) {
	ctx := context.Background()
	svc, _, req := keyedCreateService(t)
	otherLine, otherUser := req, req
	otherLine.BusinessLine, otherUser.EndUser = "other", "other"
	seen := map[string]bool{}
	for _, r := range []service.CreateRequest{req, otherLine, otherUser} {
		id, err := svc.Create(ctx, r)
		if err != nil || id == "" || seen[id] {
			t.Fatalf("scope %s/%s = %q, %v", r.BusinessLine, r.EndUser, id, err)
		}
		seen[id] = true
	}
	valid := req
	valid.IdempotencyKey = strings.Repeat("AZaz09._:-", 12) + "aaaaaaaa"
	if _, err := svc.Create(ctx, valid); err != nil {
		t.Fatalf("128 allowed bytes: %v", err)
	}
	for _, key := range []string{"space here", "line\nbreak", "键", "/", strings.Repeat("a", 129)} {
		invalid := req
		invalid.IdempotencyKey = key
		if _, err := svc.Create(ctx, invalid); !errors.Is(err, service.ErrInvalid) {
			t.Fatalf("key %q = %v", key, err)
		}
	}
	specified := req
	specified.SessionID, _ = ids.SessionID("specified", req.EndUser)
	if _, err := svc.Create(ctx, specified); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("explicit ID with key = %v", err)
	}
	svc.SessionKeySecret = nil
	if _, err := svc.Create(ctx, req); !errors.Is(err, service.ErrInvalid) || !strings.Contains(err.Error(), "idempotency keys are not configured") {
		t.Fatalf("unconfigured keys = %v", err)
	}
	req.IdempotencyKey = ""
	if _, err := svc.Create(ctx, req); err != nil {
		t.Fatalf("unkeyed create = %v", err)
	}
}

func TestKeyedCreatePartialIndex(t *testing.T) {
	ctx := context.Background()
	svc, clk, req := keyedCreateService(t)
	req.DeleteAt = clk.Now().Add(time.Hour)
	id, err := ids.KeyedSessionID(svc.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Index.Put(ctx, &lifecycle.Session{ID: id, BusinessLine: req.BusinessLine, EndUser: req.EndUser,
		TargetID: req.TargetID, CreatedAt: clk.Now(), LastInputAt: clk.Now(), DeleteAt: req.DeleteAt}); err != nil {
		t.Fatal(err)
	}
	otherTarget, otherDeadline := req, req
	otherTarget.TargetID = "b"
	otherDeadline.DeleteAt = req.DeleteAt.Add(time.Second)
	for _, r := range []service.CreateRequest{otherTarget, otherDeadline} {
		if _, err := svc.Create(ctx, r); !errors.Is(err, service.ErrConflict) {
			t.Fatalf("changed half-written create = %v", err)
		}
	}
	if events, err := eventlog.ReadAll(ctx, svc.Store.Log, id, 0); err != nil || len(events) != 0 {
		t.Fatalf("conflicting request wrote events: %v, %v", events, err)
	}
	if got, replay, err := svc.CreateWithReplay(ctx, req); err != nil || replay || got != id {
		t.Fatalf("resume half-written create = %q, %v, %v", got, replay, err)
	}
}

func TestKeyedCreateChecksStoredScope(t *testing.T) {
	ctx := context.Background()
	for _, where := range []string{"event", "index business line", "index EndUser"} {
		t.Run(where, func(t *testing.T) {
			svc, clk, req := keyedCreateService(t)
			id, err := ids.KeyedSessionID(svc.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
			if err != nil {
				t.Fatal(err)
			}
			switch where {
			case "event":
				if _, err := svc.Create(ctx, service.CreateRequest{SessionID: id, BusinessLine: "other",
					EndUser: req.EndUser, TargetID: req.TargetID, TargetVersion: "1"}); err != nil {
					t.Fatal(err)
				}
			default:
				row := &lifecycle.Session{ID: id, BusinessLine: req.BusinessLine, EndUser: req.EndUser,
					TargetID: req.TargetID, CreatedAt: clk.Now(), LastInputAt: clk.Now()}
				if where == "index business line" {
					row.BusinessLine = "other"
				} else {
					row.EndUser = "other"
				}
				if _, err := svc.Index.Put(ctx, row); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := svc.Create(ctx, req); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("keyed create with foreign %s = %v", where, err)
			}
			if _, err := svc.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
				BusinessLine: req.BusinessLine, EndUser: req.EndUser, RequestID: "del-test", RequestedAt: clk.Now(),
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Create(ctx, req); !errors.Is(err, service.ErrNotFound) {
				t.Fatalf("create during account deletion = %v", err)
			}
			if _, err := svc.Deletions.Get(ctx, id); !errors.Is(err, lifecycle.ErrNotFound) {
				t.Fatalf("marked foreign %s for deletion: %v", where, err)
			}
			barrier, err := svc.Deletions.GetEndUser(ctx, req.BusinessLine, req.EndUser)
			if err != nil || len(barrier.Sessions) != 0 {
				t.Fatalf("foreign %s in deletion request: %+v, %v", where, barrier, err)
			}
		})
	}
}

func TestKeyedCreateReplayWithdrawsForEndUserBarrier(t *testing.T) {
	ctx := context.Background()
	svc, clk, req := keyedCreateService(t)
	id, err := svc.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// 只写屏障，模拟注销没有把首次创建列入清理的交错。
	barrier, err := svc.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: req.BusinessLine, EndUser: req.EndUser, RequestID: "del-test", RequestedAt: clk.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := svc.Create(ctx, req); got != "" || !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("replay during account deletion = %q, %v", got, err)
	}
	tombstone, err := svc.Deletions.Get(ctx, id)
	if err != nil {
		t.Fatalf("missing Session tombstone: %v", err)
	}
	if tombstone.RequestID != barrier.RequestID || tombstone.Reason != "account_deletion" {
		t.Fatalf("Session tombstone = %+v, want account deletion %s", tombstone, barrier.RequestID)
	}
	barrier, err = svc.Deletions.GetEndUser(ctx, req.BusinessLine, req.EndUser)
	if err != nil {
		t.Fatal(err)
	}
	if len(barrier.Sessions) != 1 || barrier.Sessions[0] != id {
		t.Fatalf("EndUser Sessions = %v, want [%s]", barrier.Sessions, id)
	}
}

func TestSpecifiedCreateDoesNotWithdrawForeignSession(t *testing.T) {
	ctx := t.Context()
	svc, clk, req := keyedCreateService(t)
	id, err := svc.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	other := service.CreateRequest{BusinessLine: "other", EndUser: req.EndUser, TargetID: req.TargetID, SessionID: id}
	if _, err := svc.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: other.BusinessLine, EndUser: other.EndUser, RequestID: "del-other", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	for _, index := range []lifecycle.Index{svc.Index, nil} {
		svc.Index = index
		if _, err := svc.Create(ctx, other); !errors.Is(err, service.ErrNotFound) {
			t.Fatalf("create during account deletion = %v", err)
		}
		if got, replay, err := svc.CreateWithReplay(ctx, req); err != nil || got != id || !replay {
			t.Fatalf("replay in original business line = %q, %v, %v", got, replay, err)
		}
	}
}

type hookedCreateTx struct {
	storage.SessionTx
	before, after func()
}

func (l *hookedCreateTx) Transact(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if run := l.before; run != nil {
		l.before = nil
		run()
	}
	res, err := l.SessionTx.Transact(ctx, scope, fn)
	if err == nil && l.after != nil {
		l.after()
	}
	return res, err
}

func TestConcurrentKeyedCreate(t *testing.T) {
	for _, different := range []bool{false, true} {
		name := "same parameters"
		if different {
			name = "different parameters"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			svc, _, req := keyedCreateService(t)
			other := req
			if different {
				other.TargetID = "b"
			}
			tx := &hookedCreateTx{SessionTx: svc.Store.SessionTx}
			svc.Store.SessionTx = tx
			var otherID string
			// 第二次创建也读到空日志，但第一次已写索引。相同参数时让第二次先提交。
			tx.before = func() {
				var err error
				otherID, err = svc.Create(ctx, other)
				if different && !errors.Is(err, service.ErrConflict) || !different && err != nil {
					t.Fatalf("in-flight create = %q, %v", otherID, err)
				}
			}
			id, replay, err := svc.CreateWithReplay(ctx, req)
			if err != nil || id == "" || replay == different || (!different && id != otherID) {
				t.Fatalf("first request = %q, %v, %v; second ID = %q", id, replay, err, otherID)
			}
			events, err := eventlog.ReadAll(ctx, svc.Store.Log, id, 0)
			if err != nil || len(events) != 1 || events[0].GetSessionCreated().GetTarget().GetTargetId() != req.TargetID {
				t.Fatalf("Event log = %v, %v", events, err)
			}
		})
	}
}

type createBarrierReads struct {
	lifecycle.Deletions
	err error
}

func (d createBarrierReads) GetEndUser(ctx context.Context, businessLine, endUser string) (*lifecycle.EndUserTombstone, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d.err != nil {
		return nil, d.err
	}
	return d.Deletions.GetEndUser(ctx, businessLine, endUser)
}

func TestKeyedCreateBarrierReadFailure(t *testing.T) {
	ctx := context.Background()
	svc, _, req := keyedCreateService(t)
	id, err := svc.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	deletions, readErr := svc.Deletions, errors.New("cannot read EndUser deletion barrier")
	svc.Deletions = createBarrierReads{Deletions: deletions, err: readErr}
	if _, err := svc.Create(ctx, req); !errors.Is(err, readErr) || errors.Is(err, service.ErrNotFound) {
		t.Fatalf("replay during barrier failure = %v", err)
	}
	if _, err := deletions.Get(ctx, id); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("replay wrote a tombstone: %v", err)
	}
	next := req
	next.IdempotencyKey = "another-intent"
	if _, err := svc.Create(ctx, next); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("first create during barrier failure = %v", err)
	}
	svc.Deletions = deletions
	if _, err := svc.Create(ctx, next); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("retry of withdrawn create = %v", err)
	}
	if got, err := svc.Create(ctx, req); err != nil || got != id {
		t.Fatalf("retry of existing Session = %q, %v", got, err)
	}
}

func TestKeyedCreateConflictCannotWithdrawWinner(t *testing.T) {
	ctx := t.Context()
	svc, _, winner := keyedCreateService(t)
	winner.TargetVersion = "1"
	loser := winner
	loser.TargetVersion = "2" // 版本只在日志里绑定，两个请求都能通过索引检查。
	deletions := svc.Deletions
	readErr := errors.New("cannot read EndUser deletion barrier")
	tx := &hookedCreateTx{SessionTx: svc.Store.SessionTx}
	svc.Store.SessionTx = tx
	var id string
	tx.before = func() {
		var err error
		id, err = svc.Create(ctx, winner)
		if err != nil {
			t.Fatal(err)
		}
		// 获胜方成功通过注销复查后，失败方才遇到临时读故障。
		svc.Deletions = createBarrierReads{Deletions: deletions, err: readErr}
	}
	if got, replay, err := svc.CreateWithReplay(ctx, loser); got != "" || replay || !errors.Is(err, readErr) || !errors.Is(err, service.ErrConflict) {
		t.Errorf("conflicting create = %q, %v, %v", got, replay, err)
	}
	if _, err := deletions.Get(ctx, id); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatalf("conflict withdrew another request's Session: %v", err)
	}
	svc.Deletions = deletions
	if got, replay, err := svc.CreateWithReplay(ctx, winner); got != id || !replay || err != nil {
		t.Fatalf("replay of winning request = %q, %v, %v", got, replay, err)
	}
}

type failedCreateTx struct {
	storage.SessionTx
	before func()
	err    error
}

func (l *failedCreateTx) Transact(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if run := l.before; run != nil {
		l.before = nil
		run()
		return storage.SessionCommitResult{}, l.err
	}
	return l.SessionTx.Transact(ctx, scope, fn)
}

func TestKeyedCreateUnknownAppendCannotWithdrawWinner(t *testing.T) {
	ctx := t.Context()
	svc, _, req := keyedCreateService(t)
	deletions := svc.Deletions
	readErr := errors.New("owner store unavailable")
	tx := &failedCreateTx{SessionTx: svc.Store.SessionTx, err: readErr}
	svc.Store.SessionTx = tx
	var id string
	tx.before = func() {
		// 同键请求先补写并获得确认。本次追加在异库前查即失败，未进入会话库。
		var err error
		id, err = svc.Create(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		svc.Deletions = createBarrierReads{Deletions: deletions, err: readErr}
	}
	if got, replay, err := svc.CreateWithReplay(ctx, req); got != "" || replay || !errors.Is(err, readErr) || errors.Is(err, service.ErrNotFound) {
		t.Errorf("failed create = %q, %v, %v", got, replay, err)
	}
	if _, err := deletions.Get(ctx, id); !errors.Is(err, lifecycle.ErrNotFound) {
		t.Fatal("a different writer withdrew the acknowledged Session")
	}
	svc.Deletions = deletions
	if got, replay, err := svc.CreateWithReplay(ctx, req); got != id || !replay || err != nil {
		t.Fatalf("retry of acknowledged Session = %q, %v, %v", got, replay, err)
	}
}

func TestKeyedCreateCannotWithdrawAcknowledgedReplay(t *testing.T) {
	ctx := t.Context()
	svc, _, req := keyedCreateService(t)
	deletions := svc.Deletions
	tx := &hookedCreateTx{SessionTx: svc.Store.SessionTx}
	svc.Store.SessionTx = tx
	readErr := errors.New("owner store unavailable")
	var acknowledged string
	tx.after = func() {
		// 首次写入已经提交，原请求尚未复查。另一请求看见了事实并成功重放。
		id, replay, err := svc.CreateWithReplay(ctx, req)
		if id == "" || !replay || err != nil {
			t.Fatalf("concurrent replay = %q, %v, %v", id, replay, err)
		}
		acknowledged = id
		svc.Deletions = createBarrierReads{Deletions: deletions, err: readErr}
	}
	if got, err := svc.Create(ctx, req); got != "" || !errors.Is(err, readErr) || errors.Is(err, service.ErrNotFound) {
		t.Errorf("failed original create = %q, %v", got, err)
	}
	svc.Deletions = deletions
	if got, replay, err := svc.CreateWithReplay(ctx, req); got == "" || got != acknowledged || !replay || err != nil {
		t.Fatalf("retry of acknowledged replay = %q, %v, %v", got, replay, err)
	}
	if _, err := svc.DeleteEndUser(ctx, req.BusinessLine, req.EndUser); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Create(ctx, req); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("a real erasure must still win: %v", err)
	}
}

type eraseDuringReplay struct {
	lifecycle.Deletions
	req service.CreateRequest
}

func (d eraseDuringReplay) ConfirmCreationReplay(ctx context.Context, id string) error {
	if err := d.Deletions.ConfirmCreationReplay(ctx, id); err != nil {
		return err
	}
	_, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
		BusinessLine: d.req.BusinessLine, EndUser: d.req.EndUser, RequestID: "erase", RequestedAt: time.Now(),
	})
	return err
}

func TestKeyedCreateErasureWhileConfirmingReplay(t *testing.T) {
	ctx := t.Context()
	svc, _, req := keyedCreateService(t)
	id, err := svc.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	svc.Deletions = eraseDuringReplay{Deletions: svc.Deletions, req: req}
	if got, replay, err := svc.CreateWithReplay(ctx, req); got != "" || replay || !errors.Is(err, service.ErrNotFound) {
		t.Errorf("replayed after erasure = %q, %v, %v", got, replay, err)
	}
	if tomb, err := svc.Deletions.Get(ctx, id); err != nil || tomb.RequestID != "erase" {
		t.Fatalf("creation was not tracked by erasure: %v", err)
	}
}

func TestKeyedCreateDisconnectAfterAppend(t *testing.T) {
	svc, _, req := keyedCreateService(t)
	ctx, disconnect := context.WithCancel(context.Background())
	defer disconnect()
	svc.Store.SessionTx = &hookedCreateTx{SessionTx: svc.Store.SessionTx, after: disconnect}
	svc.Deletions = createBarrierReads{Deletions: svc.Deletions}
	_, _ = svc.Create(ctx, req) // 连接已断，首次创建结果无法送达。
	id, replay, err := svc.CreateWithReplay(context.Background(), req)
	if err != nil || !replay || id == "" {
		t.Fatalf("retry after disconnection = %q, %v, %v", id, replay, err)
	}
}

// ambiguousCreateTx 写入成功后仍报告失败：提交结果未知，st.Created 无法据此确认本次写入。
type ambiguousCreateTx struct {
	storage.SessionTx
	err error
}

func (l ambiguousCreateTx) Transact(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	if _, err := l.SessionTx.Transact(ctx, scope, fn); err != nil {
		return storage.SessionCommitResult{}, err
	}
	return storage.SessionCommitResult{}, l.err
}

func TestKeyedCreateAmbiguousAppendWithdrawsOnBarrierFailure(t *testing.T) {
	ctx := context.Background()
	svc, _, req := keyedCreateService(t)
	appendErr, readErr := errors.New("append outcome unknown"), errors.New("cannot read EndUser deletion barrier")
	svc.Store.SessionTx = ambiguousCreateTx{SessionTx: svc.Store.SessionTx, err: appendErr}
	deletions := svc.Deletions
	svc.Deletions = createBarrierReads{Deletions: deletions, err: readErr}
	if _, err := svc.Create(ctx, req); err == nil {
		t.Fatal("ambiguous append during barrier failure succeeded")
	}
	id, err := ids.KeyedSessionID(svc.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := deletions.Get(ctx, id); err != nil {
		t.Fatalf("ambiguous keyed create was not withdrawn: %v", err)
	}
	svc.Deletions = deletions
	if _, err := svc.Create(ctx, req); !errors.Is(err, service.ErrNotFound) {
		t.Fatalf("retry of withdrawn create = %v", err)
	}
}

func TestEntryARolloutPreservesKeyedBindingOnDisable(t *testing.T) {
	ctx := t.Context()
	svc, _, req := keyedCreateService(t)
	version := "v2"
	svc.SelectCreationVersion = func(_, _ string) string { return version }
	id, err := svc.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	version = "v1"
	got, retried, err := svc.CreateWithReplay(ctx, req)
	if err != nil || got != id || !retried {
		t.Fatalf("retry = %q, %v, %v", got, retried, err)
	}
	requireBinding := func(id, want string) {
		t.Helper()
		st, err := svc.Store.Load(ctx, id)
		if err != nil || st.Seq != 1 || st.CreatedEnvelope.GetBizVersion() != want {
			t.Fatalf("binding = %v, %v", st, err)
		}
		if snap, err := session.FromSnapshot(st.Snapshot()); err != nil || snap.CreatedEnvelope.GetBizVersion() != want {
			t.Fatalf("failed to restore creation binding: %v", err)
		}
	}
	requireBinding(id, "v2")
	req.IdempotencyKey = "after-disable"
	newID, err := svc.Create(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	requireBinding(newID, "v1")
}

type lookupFailingIndex struct {
	lifecycle.Index
	err error
}

func (x lookupFailingIndex) Get(context.Context, string, string) (*lifecycle.Session, error) {
	return nil, x.err
}

func TestKeyedCreateReadsIndexOnlyWhenAlreadyBound(t *testing.T) {
	ctx := t.Context()
	svc, clk, req := keyedCreateService(t)
	readErr := errors.New("cannot read Session index")
	svc.Index = lookupFailingIndex{Index: svc.Index, err: readErr}
	id, replay, err := svc.CreateWithReplay(ctx, req)
	if err != nil || id == "" || replay {
		t.Fatalf("fresh insert depended on a second read: %q, %v, %v", id, replay, err)
	}
	req.IdempotencyKey = "partial"
	id, err = ids.KeyedSessionID(svc.SessionKeySecret, req.BusinessLine, req.EndUser, req.IdempotencyKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Index.Put(ctx, &lifecycle.Session{ID: id, BusinessLine: req.BusinessLine, EndUser: req.EndUser, TargetID: req.TargetID, CreatedAt: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.CreateWithReplay(ctx, req); !errors.Is(err, readErr) {
		t.Fatalf("reused index without verifying its binding: %v", err)
	}
	if events, err := eventlog.ReadAll(ctx, svc.Store.Log, id, 0); err != nil || len(events) != 0 {
		t.Fatalf("unverified index wrote events: %v, %v", events, err)
	}
}
