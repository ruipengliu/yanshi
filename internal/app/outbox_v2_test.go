package app_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/httpapi"
	"yanshi/internal/outbox"
	"yanshi/internal/outbox/memoutbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/shard"
)

func TestOutboxV2TopologyAndV1Compatibility(t *testing.T) {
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
	parts := map[int]app.Stores{}
	for _, id := range before.Shards() {
		parts[id] = app.MemoryShard(clock.Real{}, before)
	}
	tokens := testOutboxCodec(t)
	gateway := func(loc shard.Locator) (*httptest.Server, *sdk.Client) {
		t.Helper()
		s, err := app.Sharded(ctx, loc, parts, app.ShardOptions{})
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
	oldServer, oldClient := gateway(before)
	oldView, err := oldClient.Discover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	activeH := map[string]string{}
	for _, part := range oldView.GetPartitions() {
		activeH[part.GetHandle()] = part.GetRecoveryToken()
	}
	var oldV1 struct {
		Shards []struct {
			Shard int
			Next  string
		}
	}
	if code := legacyOutbox(t, oldServer, "/v1/outbox/shards?business_line=bl", &oldV1); code != http.StatusOK ||
		len(oldV1.Shards) != 3 || oldV1.Shards[2].Shard != 2 {
		t.Fatalf("legacy discovery: %d, %+v", code, oldV1)
	}
	legacyCursor := oldV1.Shards[2].Next
	body, _, ok := strings.Cut(legacyCursor, ".")
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if !ok || err != nil || !strings.Contains(string(raw), `"shard":2`) {
		t.Fatalf("legacy cursor wire format changed: %s", raw)
	}
	for _, id := range []int{0, 1} {
		if err := parts[id].Outbox.(*memoutbox.Store).RotateEpoch(ctx); err != nil {
			t.Fatal(err)
		}
	}
	event := outbox.Envelope{EnvelopeID: outbox.ID("stable", 1, outbox.Question), Kind: outbox.Question,
		SessionID: "stable", BusinessLine: "bl", Seq: 1}
	if err := parts[2].Outbox.(*memoutbox.Store).Commit(ctx, []outbox.Envelope{event}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	newServer, newClient := gateway(after)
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
	var legacy outbox.Page
	base := "/v1/outbox?business_line=bl&shard=2&limit=1&after="
	if code := legacyOutbox(t, newServer, base+url.QueryEscape(legacyCursor), &legacy); code != http.StatusOK ||
		len(legacy.Events) != 1 || legacy.Events[0] != event {
		t.Fatalf("legacy read: %d %+v", code, legacy)
	}
	var legacyError struct{ Code, Reason string }
	rotated := "/v1/outbox?business_line=bl&shard=0&after=" + url.QueryEscape(oldV1.Shards[0].Next)
	if code := legacyOutbox(t, newServer, rotated, &legacyError); code != http.StatusGone ||
		legacyError.Code != "gone" || legacyError.Reason != "outbox_epoch_changed" {
		t.Fatalf("legacy epoch error: %d %+v", code, legacyError)
	}
	if _, err := newClient.Read(ctx, stable, legacyCursor, 1); err == nil || errors.Is(err, sdk.ErrEpoch) {
		t.Fatalf("v2 accepted a legacy cursor: %v", err)
	}
}

func legacyOutbox(t *testing.T, srv *httptest.Server, path string, body any) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if err := json.NewDecoder(r.Body).Decode(body); err != nil {
		t.Fatal(err)
	}
	return r.StatusCode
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
			parts := map[int]app.Stores{}
			for _, id := range tt.locator.Shards() {
				parts[id] = app.MemoryShard(clock.Real{}, tt.locator)
			}
			stores, err := app.Sharded(ctx, tt.locator, parts, app.ShardOptions{})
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
			if !errors.Is(err, sdk.ErrDeleted) || page.GetOutOfPartition() {
				t.Fatalf("malformed session must return 404: %v, %v", page, err)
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
