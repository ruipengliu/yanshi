package wiring_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestCreationReplayAndWithdrawal(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			stores := wiring.Memory(clock.Real{})
			if backend == "postgres" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
				defer func() {
					var count int
					if err := pool.QueryRow(ctx, `SELECT count(*) FROM session_creation_replays`).Scan(&count); err != nil || count != 0 {
						t.Errorf("replays after deletion = %d, %v", count, err)
					}
				}()
			}
			d := stores.Deletions
			for i := range 10 {
				sid := fmt.Sprintf("ses_v1_000_000_replay%d", i)
				appendOne := func(seq uint64) {
					t.Helper()
					if _, err := stores.SessionTx.Transact(ctx, lifecycle.SessionOnly(sid), func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
						return storage.SessionCommit{ExpectedSeq: seq, Events: []*v1.Event{{Id: fmt.Sprintf("e%d", seq)}}}, nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				appendOne(0)
				tomb := &lifecycle.Tombstone{SessionID: sid, BusinessLine: "biz", Reason: "account_deletion", RequestedAt: time.Now()}
				var confirmErr error
				var result chan error
				switch i {
				case 0:
					confirmErr = d.ConfirmCreationReplay(ctx, sid)
				case 1:
					appendOne(1)
				case 2:
					// 先撤回，后重放。
				default:
					result = make(chan error, 1)
					go func() { result <- d.ConfirmCreationReplay(ctx, sid) }()
				}
				marked, err := d.WithdrawCreation(ctx, tomb)
				if result != nil {
					confirmErr = <-result
				} else if i == 2 {
					confirmErr = d.ConfirmCreationReplay(ctx, sid)
				}
				if err != nil || i < 2 && marked || i == 2 && !marked || marked && !errors.Is(confirmErr, lifecycle.ErrGone) || !marked && confirmErr != nil {
					t.Fatalf("case %d: withdrew=%v, err=%v, confirm=%v", i, marked, err, confirmErr)
				}
				if !marked {
					if markedAgain, err := d.WithdrawCreation(ctx, tomb); err != nil || markedAgain {
						t.Fatalf("late withdrawal: %v, %v", markedAgain, err)
					}
					if ok, err := d.Mark(ctx, tomb); !ok || err != nil {
						t.Fatalf("real deletion: %v, %v", ok, err)
					}
				}
				if err := d.ConfirmCreationReplay(ctx, sid); !errors.Is(err, lifecycle.ErrGone) {
					t.Fatalf("replay after deletion: %v", err)
				}
				rows, err := stores.Outbox.List(ctx, "biz")
				if err != nil || len(rows) != i+1 || rows[i].Kind != outbox.SessionDeleted || rows[i].SessionID != sid {
					t.Fatalf("expected exactly one deletion, got %d across %d sessions: %v", len(rows), i+1, err)
				}
			}
		})
	}
}
