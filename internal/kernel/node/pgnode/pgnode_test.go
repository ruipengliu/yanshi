package pgnode_test

import (
	"errors"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestDirectory(t *testing.T) {
	nodetest.RunDirectory(t, func(t *testing.T, c clock.Clock) node.Directory {
		pool, notifier := pgtest.Fresh(t)
		return pgnode.NewDirectory(pool, notifier, c)
	})
}

func TestInbox(t *testing.T) {
	nodetest.RunInbox(t, func(t *testing.T) node.Inbox { return pgnode.NewInbox(pgtest.Fresh(t)) })
}

func TestDeletion(t *testing.T) {
	nodetest.RunDeletion(t, func(t *testing.T, c clock.Clock) (node.Directory, node.Inbox) {
		pool, notifier := pgtest.Fresh(t)
		return pgnode.NewDirectory(pool, notifier, c), pgnode.NewInbox(pool, notifier)
	})
}

func TestLateInboxRemoveDoesNotRecreateVersion(t *testing.T) {
	pool, notifier := pgtest.Fresh(t)
	ctx := t.Context()
	in := pgnode.NewInbox(pool, notifier)
	// 模拟清扫正文后、清扫版本前提交的迟到调用。
	if _, err := pool.Exec(ctx, `
		INSERT INTO inbox (end_user, node_id, call_id, session_id, ord, data)
		VALUES ('u', 'n', 'call', 'ses_v1_000_000_s', nextval('inbox_seq'), ''::bytea)`); err != nil {
		t.Fatal(err)
	}
	if err := in.Remove(ctx, "u", "n", "call"); err != nil {
		t.Fatal(err)
	}
	if items, v, err := in.PendingItems(ctx, "u", "n"); err != nil || len(items) != 0 || v != 0 {
		t.Fatalf("late removal left %d calls, version %d, %v", len(items), v, err)
	}
}

func TestUnknownPayloadVersion(t *testing.T) {
	pool, n := pgtest.Fresh(t)
	ctx := t.Context()
	in := pgnode.NewInbox(pool, n)
	if _, err := pool.Exec(ctx, `INSERT INTO inbox(end_user,node_id,call_id,session_id,ord,data,payload_version)
 VALUES ('u','pc','call','s',nextval('inbox_seq'),''::bytea,2)`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := in.PendingItems(ctx, "u", "pc"); !errors.Is(err, node.ErrUnsupportedPayload) {
		t.Fatal(err)
	}
}
