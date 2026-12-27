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

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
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

func TestOutboxV2RecoveryErasureDuringEpochCheck(t *testing.T) {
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

func TestOutboxV2Topology(t *testing.T) {
	ctx := t.Context()
	locator := func(boundary int, version string) shard.Locator {
		t.Helper()
		table, err := shard.NewTable(shard.Config{Shards: []int{0, 1, 2}, Ranges: []shard.Range{
			{First: 0, Last: boundary, Shard: 0}, {First: boundary + 1, Last: 511, Shard: 1},
			{First: 512, Last: 1023, Shard: 2},
		}})
		if err != nil {
			t.Fatal(err)
		}
		l, err := shard.NewLocator(table, version)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	before, after := locator(255, "before"), locator(127, "after")
	parts := map[int]wiring.Stores{}
	for _, id := range before.Shards() {
		parts[id] = wiring.MemoryShard(clock.Real{}, before)
	}
	tokens := testOutboxCodec(t)
	gateway := func(loc shard.Locator) (*httptest.Server, *sdk.Client) {
		t.Helper()
		s, err := wiring.Sharded(ctx, loc, parts, wiring.ShardOptions{})
		if err != nil {
			t.Fatal(err)
		}
		api := &httpapi.Server{Outbox: s.Outbox, OutboxTokens: tokens, OutboxWait: time.Millisecond}
		srv := httptest.NewServer(api.Handler())
		t.Cleanup(srv.Close)
		client, err := sdk.NewClient(srv.URL, "bl", nil, nil, srv.Client())
		if err != nil {
			t.Fatal(err)
		}
		return srv, client
	}
	_, oldClient := gateway(before)
	oldView, err := oldClient.Discover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	activeH := map[string]string{}
	for _, part := range oldView.GetPartitions() {
		activeH[part.GetHandle()] = part.GetRecoveryToken()
	}
	for _, id := range []int{0, 1} {
		if err := parts[id].Outbox.(*memoutbox.Store).RotateEpoch(ctx); err != nil {
			t.Fatal(err)
		}
	}
	event := outbox.Envelope{EnvelopeID: outbox.ID("stable", 1, outbox.ExecutionCompleted), Kind: outbox.ExecutionCompleted,
		SessionID: "stable", BusinessLine: "bl", Seq: 1}
	if err := parts[2].Outbox.(*memoutbox.Store).Commit(ctx, []outbox.Envelope{event}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, newClient := gateway(after)
	view, err := newClient.Discover(ctx)
	if err != nil || view.GetTopologyVersion() == oldView.GetTopologyVersion() {
		t.Fatalf("topology was not rediscovered: %v", err)
	}
	stable := tokens.Handle("bl", 2)
	page, err := newClient.Read(ctx, stable, activeH[stable], 1)
	if err != nil || len(page.GetEvents()) != 1 || page.GetEvents()[0].GetEnvelopeId() != event.EnvelopeID {
		t.Fatalf("unmoved partition rejected old cursor: %v %v", page, err)
	}
	for _, id := range []int{0, 1} {
		handle := tokens.Handle("bl", id)
		if _, err := newClient.Read(ctx, handle, activeH[handle], 1); !errors.Is(err, sdk.ErrEpoch) {
			t.Fatalf("moved partition %d accepted stale cursor: %v", id, err)
		}
	}
}

func TestOutboxV2SDKExpired(t *testing.T) {
	store := memoutbox.New()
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
	if err := store.Commit(t.Context(), nil, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(10, 0)
	for _, at := range []time.Time{now, now.Add(outbox.Retention)} {
		if err := store.Maintain(t.Context(), clock.NewFake(at), 100); err != nil {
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

func TestOutboxV2RecoveryInvalidSessionID(t *testing.T) {
	tokens := testOutboxCodec(t)
	for _, tt := range []struct {
		name    string
		locator shard.Locator
	}{{"single", shard.DefaultLocator()}, {"multi", splitLocator(t)}} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			parts := map[int]wiring.Stores{}
			for _, id := range tt.locator.Shards() {
				parts[id] = wiring.MemoryShard(clock.Real{}, tt.locator)
			}
			stores, err := wiring.Sharded(ctx, tt.locator, parts, wiring.ShardOptions{})
			if err != nil {
				t.Fatal(err)
			}
			svc := &service.Service{Store: &session.Store{Log: stores.Log}}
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
			if len(parts) > 1 {
				other := keysIn(t, tt.locator, 1, "owner")
				page, err := client.Facts(ctx, part.GetHandle(), part.GetRecoveryToken(), other, 0, 0, 1)
				if err != nil || !page.GetOutOfPartition() {
					t.Fatalf("valid session on another partition: %v, %v", page, err)
				}
			}
		})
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
