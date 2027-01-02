package e2e

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type eraseDuringRecovery struct {
	outbox.Reader
	deletions lifecycle.Deletions
	heads     atomic.Int32
}

func (r *eraseDuringRecovery) Head(ctx context.Context, req outbox.Request) (string, error) {
	head, err := r.Reader.Head(ctx, req)
	// 无游标的发现不参与计数。第二次核对世代发生在读完本页之后。
	if err == nil && req.After != "" && r.heads.Add(1) == 2 {
		_, err = r.deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{
			BusinessLine: "biz", EndUser: "user", RequestID: "erase", RequestedAt: time.Now(),
		})
	}
	return head, err
}

func TestOutboxV1RecoveryErasureDuringEpochCheck(t *testing.T) {
	for _, target := range []string{"account", "session"} {
		t.Run(target, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.Real{}
			stores := wiring.Memory(clk)
			k := wiring.New(stores, wiring.Options{Clock: clk})
			const sid = "ses_v1_000_000_origin"
			seedExecution(ctx, t, k.Store, sid)
			if _, err := stores.Index.Put(ctx, &lifecycle.Session{ID: sid, BusinessLine: "biz", EndUser: "user"}); err != nil {
				t.Fatal(err)
			}
			reader := &eraseDuringRecovery{Reader: stores.Outbox, deletions: stores.Deletions}
			srv := httptest.NewServer((&httpapi.Server{Service: k.Service, Outbox: reader, OutboxTokens: testOutboxCodec(t)}).Handler())
			defer srv.Close()
			client, err := sdk.NewClient(srv.URL, "biz", nil, nil, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			view, err := client.Discover(ctx)
			if err != nil {
				t.Fatal(err)
			}
			part := view.GetPartitions()[0]
			if target == "session" {
				page, err := client.Facts(ctx, part.GetHandle(), part.GetRecoveryToken(), sid, 0, 0, 10)
				if !errors.Is(err, sdk.ErrDeleted) || len(page.GetFacts()) != 0 {
					t.Errorf("point read after erasure returned %d facts, err=%v", len(page.GetFacts()), err)
				}
			} else {
				page, err := client.Account(ctx, part.GetHandle(), part.GetRecoveryToken(), "user", "", 10)
				if err != nil || len(page.GetSessionIds()) != 0 || page.GetNextSession() != "" {
					t.Errorf("account page after erasure returned %d IDs, err=%v", len(page.GetSessionIds()), err)
				}
			}
			if gone, err := lifecycle.EndUserDeleted(ctx, stores.Deletions, "biz", "user"); err != nil || !gone {
				t.Fatal("erasure did not run")
			}
		})
	}
}

func TestOutboxV1SDKExpired(t *testing.T) {
	cores := memstore.New(memstore.Options{}).CoreStores()
	store := cores.Outbox
	tokens := testOutboxCodec(t)
	srv := httptest.NewServer((&httpapi.Server{Outbox: store, OutboxTokens: tokens}).Handler())
	defer srv.Close()
	client, err := sdk.NewClient(srv.URL, "bl", nil, nil, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	state := newABACheckpoint()
	key := sdk.PartitionKey{Handle: tokens.Handle("bl", 0), Single: true}
	var expired bool
	c, err := sdk.NewConsumer(client, abaAccounts{}, state, sdk.Options{Observe: func(tr sdk.Transition) {
		expired = expired || tr.Kind == sdk.CursorExpired
	}})
	if err != nil {
		t.Fatal(err)
	}
	abaUntil(t, c, abaFollowing(state, key))
	old := state.data.progress[key].Cursor
	ev := outbox.Envelope{
		EnvelopeID: outbox.ID("ses_v1_000_000_a", 1, outbox.SessionClosed), BusinessLine: "bl", EndUser: "u",
		SessionID: "ses_v1_000_000_a", Seq: 1, Kind: outbox.SessionClosed,
	}
	if _, err := cores.SessionTx.Transact(t.Context(), storage.Scope{SessionID: "ses_v1_000_000_a", BusinessLine: "bl", EndUser: "u"}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
		return storage.SessionCommit{
			ExpectedSeq: 0,
			Outbox:      []outbox.Envelope{ev},
			Events: []*v1.Event{{
				Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}},
			}},
		}, nil
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(10, 0)
	for _, at := range []time.Time{now, now.Add(outbox.Retention)} {
		if err := store.Maintain(t.Context(), clock.NewFake(at).Now, 100); err != nil {
			t.Fatal(err)
		}
	}
	abaUntil(t, c, func() bool {
		p := state.data.progress[key]
		return p.Phase == sdk.Follow && p.Round == 2
	})
	p := state.data.progress[key]
	if !expired || p.Head == "" || p.Cursor == old {
		t.Fatalf("SDK did not re-discover after 410: %+v", p)
	}
}

func TestOutboxV1RecoveryInvalidSessionID(t *testing.T) {
	tokens := testOutboxCodec(t)
	ctx := t.Context()
	stores := wiring.Memory(clock.Real{})
	svc := &service.Service{Store: &session.Store{Log: stores.Log, SessionTx: stores.SessionTx}}
	srv := httptest.NewServer((&httpapi.Server{Service: svc, Outbox: stores.Outbox, OutboxTokens: tokens}).Handler())
	defer srv.Close()
	client, err := sdk.NewClient(srv.URL, "bl", nil, nil, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	view, err := client.Discover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	part := view.GetPartitions()[0]
	page, err := client.Facts(ctx, part.GetHandle(), part.GetRecoveryToken(), "invalid-id", 0, 0, 1)
	if err == nil || !strings.Contains(err.Error(), "HTTP 404") || errors.Is(err, sdk.ErrDeleted) || page != nil {
		t.Fatalf("malformed session must return an unconfirmed 404: %v, %v", page, err)
	}
}

func testOutboxCodec(t *testing.T) *outbox.TokenCodec {
	t.Helper()
	codec, err := outbox.NewTokenCodec(outbox.TokenConfig{ActiveKID: "test",
		Keys: map[string][]byte{"test": bytes.Repeat([]byte{1}, 32)}, PartitionKey: bytes.Repeat([]byte{2}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	return codec
}
