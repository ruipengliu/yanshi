package pgnode_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/clock"
	"yanshi/internal/node"
	"yanshi/internal/node/nodetest"
	"yanshi/internal/node/pgnode"
	"yanshi/internal/pg"
	"yanshi/internal/pg/pgtest"
)

func TestDirectory(t *testing.T) {
	nodetest.RunDirectory(t, func(t *testing.T, c clock.Clock) node.Directory {
		pool, n := pgtest.Fresh(t)
		return pgnode.NewDirectory(pool, n, c)
	})
}

func TestInbox(t *testing.T) {
	nodetest.RunInbox(t, func(t *testing.T) node.Inbox { return pgnode.NewInbox(pgtest.Fresh(t)) })
}

func TestScopeCleanup(t *testing.T) {
	nodetest.RunScopeCleanup(t, func(t *testing.T) (node.Directory, node.Inbox) {
		pool, n := pgtest.Fresh(t)
		return pgnode.NewDirectory(pool, n, clock.Real{}), pgnode.NewInbox(pool, n)
	})
}

func assertInboxCounts(t *testing.T, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, user, id string, calls, versions int) {
	t.Helper()
	var gotCalls, gotVersions int
	err := q.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM inbox WHERE end_user = $1 AND node_id = $2),
		       (SELECT count(*) FROM inbox_versions WHERE end_user = $1 AND node_id = $2)`, user, id).
		Scan(&gotCalls, &gotVersions)
	if err != nil || gotCalls != calls || gotVersions != versions {
		t.Fatalf("Inbox %s/%s: %d calls, %d versions, %v (want %d, %d)", user, id, gotCalls, gotVersions, err, calls, versions)
	}
}

func TestDeleteEndUserInboxUsesBarrierTransaction(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	d, in := pgnode.NewDirectory(pool, n, clock.Real{}), pgnode.NewInbox(pool, n)
	ctx := t.Context()
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	if _, _, err := d.Register(ctx, node.Info{NodeID: "device", Scope: scope}); err != nil {
		t.Fatal(err)
	}
	if err := in.Put(ctx, "u", "device", &v1.Invoke{CallId: "call"}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := d.DeleteEndUser(pg.WithTx(ctx, pool, tx), "bl", "u"); err != nil {
		t.Fatal(err)
	}
	assertInboxCounts(t, tx, "u", "device", 0, 0)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	assertInboxCounts(t, pool, "u", "device", 1, 1)
	if err := d.DeleteEndUser(ctx, "bl", "u"); err != nil {
		t.Fatal(err)
	}
	assertInboxCounts(t, pool, "u", "device", 0, 0)
}

func TestInboxWithdrawalsDoNotRecreateVersion(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	in, ctx := pgnode.NewInbox(pool, n), t.Context()
	const sid = "ses_v1_000_000_s"
	sandboxID := capname.SandboxNodeID(sid)
	call := &v1.Invoke{SessionId: sid, CallId: "call"}
	for _, id := range []string{sandboxID, "device", "unversioned"} {
		if err := in.Put(ctx, "u", id, call); err != nil {
			t.Fatal(err)
		}
	}
	// 模拟只剩一个迟到调用的状态，使撤回确实删除正文而非走空操作分支。
	if _, err := pool.Exec(ctx, `DELETE FROM inbox_versions WHERE end_user = 'u' AND node_id IN ('unversioned', $1)`, sandboxID); err != nil {
		t.Fatal(err)
	}
	done := waitInbox(t, n, in, sandboxID, 0)
	if err := in.Remove(ctx, "u", sandboxID, "call"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("withdrawal with no stored version did not wake Wait(0): %v", err)
	}
	assertInboxCounts(t, pool, "u", sandboxID, 0, 0)
	if err := in.Put(ctx, "u", sandboxID, call); err != nil {
		t.Fatal(err)
	}
	if err := in.RemoveSession(ctx, "u", sid); err != nil {
		t.Fatal(err)
	}
	assertInboxCounts(t, pool, "u", sandboxID, 0, 0)
	assertInboxCounts(t, pool, "u", "unversioned", 0, 0)
	assertInboxCounts(t, pool, "u", "device", 0, 1)
}

func waitInbox(t *testing.T, notifier *pg.Notifier, in *pgnode.Inbox, id string, version uint64) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	for !notifier.Ready() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err := notifier.WaitFor(ctx, pg.TopicInbox, "1:u"+id+":", func(context.Context) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- in.Wait(ctx, "u", id, version) }()
	time.Sleep(30 * time.Millisecond)
	return done
}

func TestDeleteScopeNotifiesWaitWithoutVersion(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	d, in := pgnode.NewDirectory(pool, n, clock.Real{}), pgnode.NewInbox(pool, n)
	ctx := t.Context()
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	if _, _, err := d.Register(ctx, node.Info{NodeID: "device", Scope: scope}); err != nil {
		t.Fatal(err)
	}
	done := waitInbox(t, n, in, "device", 0)
	if ids, err := d.DeleteScope(ctx, scope); err != nil || len(ids) != 1 || ids[0] != "device" {
		t.Fatalf("deleted Nodes = %v, %v", ids, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("scope deletion did not wake Wait(0): %v", err)
	}
	assertInboxCounts(t, pool, "u", "device", 0, 0)
}

func TestDeleteEndUserNotifiesOnCommitEvenWithVersionABA(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	d, in := pgnode.NewDirectory(pool, n, clock.Real{}), pgnode.NewInbox(pool, n)
	ctx := t.Context()
	scope := node.Scope{BusinessLine: "bl", EndUser: "u"}
	if _, _, err := d.Register(ctx, node.Info{NodeID: "device", Scope: scope}); err != nil {
		t.Fatal(err)
	}
	if err := in.Put(ctx, "u", "device", &v1.Invoke{CallId: "old"}); err != nil {
		t.Fatal(err)
	}
	done := waitInbox(t, n, in, "device", 1)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := d.DeleteEndUser(pg.WithTx(ctx, pool, tx), "bl", "u"); err != nil {
		t.Fatal(err)
	}
	// 让等待方重新读库时只能看到 1，验证通知自身足以唤醒。
	data, err := proto.Marshal(&v1.Invoke{CallId: "new"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO inbox (node_id, call_id, data, ord, session_id, end_user)
		VALUES ('device', 'new', $1, nextval('inbox_seq'), '', 'u')`, data); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO inbox_versions (end_user, node_id, version) VALUES ('u', 'device', 1)`); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		t.Fatalf("wait returned before cleanup committed: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("committed notification did not wake Wait(1): %v", err)
	}
	if items, v, err := in.Pending(ctx, "u", "device"); err != nil || v != 1 || len(items) != 1 || items[0].GetCallId() != "new" {
		t.Fatalf("recreated Inbox = %v, version %d, %v", items, v, err)
	}
}
