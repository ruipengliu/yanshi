package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	sdk "github.com/ruipengliu/yanshi/sdk/go/outbox"
)

type abaDatabase struct {
	pool     *pgxpool.Pool
	notifier *pg.Notifier
}

type abaGateway struct {
	handler atomic.Value
}

type abaDrill struct {
	t       *testing.T
	ctx     context.Context
	db      [2]abaDatabase
	gates   [2]*abaGateway
	urls    [2]string
	tokens  *outbox.TokenCodec
	stores  wiring.Stores
	offline atomic.Bool
	stopped bool
}

func newABADrill(t *testing.T) *abaDrill {
	t.Helper()
	d := &abaDrill{t: t, ctx: t.Context()}
	for i := range d.db {
		d.db[i].pool, d.db[i].notifier = pgtest.FreshAt(t, pgtest.Database(t))
		gate := &abaGateway{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gate.handler.Load().(http.Handler).ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		d.gates[i], d.urls[i] = gate, srv.URL
	}
	d.tokens = testOutboxCodec(t)
	return d
}

func (d *abaDrill) must(err error) {
	d.t.Helper()
	if err != nil {
		d.t.Fatal(err)
	}
}

func (d *abaDrill) install(loc shard.Locator) {
	d.t.Helper()
	version, identity := loc.Identity()
	wantSum := sha256.Sum256([]byte(version + "\x00" + identity))
	wantTopology := hex.EncodeToString(wantSum[:])
	for i, gate := range d.gates {
		parts := make(map[int]wiring.Stores)
		for _, id := range loc.Shards() {
			db := d.db[id]
			parts[id] = pgwiring.PostgresShard(db.pool, db.notifier, clock.Real{}, loc, id)
		}
		stores, err := wiring.Sharded(d.ctx, loc, parts, wiring.ShardOptions{Available: func(ctx context.Context, id int) error {
			if id == 1 && d.offline.Load() {
				return shard.ErrUnavailable
			}
			return nil
		}})
		d.must(err)
		svc := &service.Service{Store: &session.Store{Log: stores.Log}, Deletions: stores.Deletions, Index: stores.Index}
		api := &httpapi.Server{Service: svc, Outbox: stores.Outbox, OutboxTokens: d.tokens}
		gate.handler.Store(api.Handler())
		if i == 0 {
			d.stores = stores
		}
	}
	for _, base := range d.urls {
		request, err := http.NewRequestWithContext(d.ctx, http.MethodGet, base+"/v2/outbox/partitions?business_line=bl", nil)
		d.must(err)
		resp, err := http.DefaultClient.Do(request)
		d.must(err)
		var view struct {
			TopologyVersion string `json:"topologyVersion"`
		}
		err = json.NewDecoder(resp.Body).Decode(&view)
		_ = resp.Body.Close()
		d.must(err)
		if resp.StatusCode != 200 || view.TopologyVersion != wantTopology {
			d.t.Fatalf("process reports %+v, want topology %s (%s/%s)", view, wantTopology, version, identity)
		}
	}
}

func (d *abaDrill) create(sid, owner string) {
	d.t.Helper()
	if d.stopped {
		d.t.Fatal("create while migration is stopped")
	}
	now := time.Now()
	_, err := d.stores.Log.Append(d.ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{Time: timestamppb.New(now),
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: owner, Target: &v2.TargetRef{TargetId: "dev", Version: "1"}}}})
	d.must(err)
	_, err = d.stores.Index.Put(d.ctx, &lifecycle.Session{ID: sid, BusinessLine: "bl", EndUser: owner,
		CreatedAt: now, LastInputAt: now})
	d.must(err)
}

func (d *abaDrill) close(sid, owner string) string {
	d.t.Helper()
	if d.stopped {
		d.t.Fatal("close while migration is stopped")
	}
	id := outbox.ID(sid, 2, outbox.SessionClosed)
	now := time.Now()
	env := outbox.Envelope{EnvelopeID: id, BusinessLine: "bl", EndUser: owner, SessionID: sid, Seq: 2, Kind: outbox.SessionClosed}
	_, err := d.stores.Log.Append(d.ctx, lifecycle.SessionOnly(sid), 1, []outbox.Envelope{env}, &v2.Event{Time: timestamppb.New(now),
		Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{Reason: "fixture"}}})
	d.must(err)
	d.must(d.stores.Index.MarkClosed(d.ctx, owner, sid, now))
	return id
}

func (d *abaDrill) markDeleted(sid, owner string) string {
	d.t.Helper()
	if d.stopped {
		d.t.Fatal("delete while migration is stopped")
	}
	marked, err := d.stores.Deletions.Mark(d.ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl",
		Reason: "erasure", RequestID: "test-request", RequestedAt: time.Now()})
	d.must(err)
	if !marked {
		d.t.Fatal("expected new tombstone")
	}
	// 先删索引，让未追平消费者必须走已知 ID 的确认分支。
	d.must(d.stores.Index.Delete(d.ctx, owner, sid))
	return outbox.ID(sid, 0, outbox.SessionDeleted)
}

var abaSessionTables = []string{"events", "sessions", "session_tombstones", "input_acceptance_state", "interaction_index_state", "interaction_executions", "interactions"}

func (d *abaDrill) migrate(src, dst int, loc shard.Locator, sessions []string, drain func(), trace *abaTrace) {
	d.t.Helper()
	d.stopped = true
	trace.add("stop")
	from, to := d.db[src].pool, d.db[dst].pool
	pgtest.AwaitXminHorizon(d.t, from)
	pgtest.AwaitXminHorizon(d.t, to)
	if drain != nil {
		drain()
		trace.add("drain")
	}
	tx, err := to.Begin(d.ctx)
	d.must(err)
	defer tx.Rollback(d.ctx)
	for _, table := range abaSessionTables {
		tableName := pgx.Identifier{table}.Sanitize()
		rows, err := from.Query(d.ctx, "SELECT * FROM "+tableName+" WHERE session_id=ANY($1)", sessions)
		d.must(err)
		var columns []string
		for _, desc := range rows.FieldDescriptions() {
			columns = append(columns, desc.Name)
		}
		values, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) ([]any, error) { return row.Values() })
		d.must(err)
		if len(values) != 0 {
			n, err := tx.CopyFrom(d.ctx, pgx.Identifier{table}, columns, pgx.CopyFromRows(values))
			d.must(err)
			if n != int64(len(values)) {
				d.t.Fatalf("%s copied %d of %d", table, n, len(values))
			}
		}
		digest := "SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)), '[]')::text FROM " + tableName + " t WHERE session_id=ANY($1)"
		var source, target string
		d.must(from.QueryRow(d.ctx, digest, sessions).Scan(&source))
		d.must(tx.QueryRow(d.ctx, digest, sessions).Scan(&target))
		if source != target {
			d.t.Fatalf("copy validation failed for %s", table)
		}
	}
	d.must(tx.Commit(d.ctx))
	for _, sid := range sessions {
		for _, kind := range []shard.Kind{shard.SessionData, shard.SessionIndex} {
			id, err := loc.Locate(shard.Target{Kind: kind, Key: sid})
			d.must(err)
			if id != dst {
				d.t.Fatalf("copy placement for %s: got %d, want %d", kind, id, dst)
			}
		}
	}
	_, err = from.Exec(d.ctx, "DELETE FROM outbox WHERE session_id=ANY($1)", sessions)
	d.must(err)
	trace.add("copy")
	trace.add(fmt.Sprintf("switchTable(%t)", len(loc.Shards()) == 1))
	d.install(loc)
	trace.add("rolloutDone")
	d.must((pgoutbox.Store{Pool: from, Shard: src}).RotateEpoch(d.ctx))
	d.must((pgoutbox.Store{Pool: to, Shard: dst}).RotateEpoch(d.ctx))
	trace.add("rotate")
	for _, table := range abaSessionTables {
		_, err := from.Exec(d.ctx, "DELETE FROM "+pgx.Identifier{table}.Sanitize()+" WHERE session_id=ANY($1)", sessions)
		d.must(err)
	}
	for _, table := range slices.Sorted(maps.Keys(pg.Tables)) {
		key := pg.Tables[table]
		if table == "sessions" {
			key = pg.TableKey{Class: pg.BySession, Column: "session_id"}
		}
		if key.Class != pg.BySession {
			continue
		}
		ids := sessions
		if key.Derived != "" {
			ids = make([]string, len(sessions))
			for i, sid := range sessions {
				ids[i] = "sbx_" + sid
			}
		}
		var n int
		d.must(from.QueryRow(d.ctx, "SELECT count(*) FROM "+pgx.Identifier{table}.Sanitize()+
			" WHERE "+pgx.Identifier{key.Column}.Sanitize()+"=ANY($1)", ids).Scan(&n))
		if n != 0 {
			d.t.Fatalf("source retained %d rows in %s", n, table)
		}
	}
	d.stopped = false
	trace.add("resume")
}

func abaOwner(target int) string {
	for i := 0; ; i++ {
		owner := fmt.Sprintf("owner-%d", i)
		if shard.Hash(owner)/512 == target {
			return owner
		}
	}
}

func abaID(t *testing.T, loc shard.Locator, target int, owner, label string) string {
	t.Helper()
	for i := 0; ; i++ {
		id, err := ids.SessionID(fmt.Sprintf("%s-%d", label, i), owner)
		if err != nil {
			t.Fatal(err)
		}
		sh, err := loc.Locate(shard.Target{Kind: shard.SessionData, Key: id})
		if err != nil {
			t.Fatal(err)
		}
		if sh == target {
			return id
		}
	}
}

func abaUntil(t *testing.T, c *sdk.Consumer, done func() bool) {
	t.Helper()
	for range 400 {
		if done() {
			return
		}
		if _, err := c.Cycle(t.Context()); err != nil && !errors.Is(err, errLostOutboxCommit) {
			t.Fatal(err)
		}
	}
	t.Fatal("consumer did not converge")
}

func abaFollowing(state *abaCheckpoint, keys ...sdk.PartitionKey) func() bool {
	return func() bool {
		for _, key := range keys {
			if state.data.progress[key].Phase != sdk.Follow {
				return false
			}
		}
		return true
	}
}

func TestOutboxV2ABA(t *testing.T) {
	d := newABADrill(t)
	single, dual := shard.DefaultLocator(), splitLocator(t)
	d.install(single)
	ownerA, ownerB := abaOwner(0), abaOwner(1)
	stable := abaID(t, dual, 0, ownerA, "stable")
	notice := abaID(t, dual, 0, ownerA, "notice")
	gone := abaID(t, dual, 1, ownerB, "gone")
	survivor := abaID(t, dual, 1, ownerB, "survivor")
	reason := abaID(t, dual, 1, ownerB, "reason")
	trace := newABATrace(gone)
	moving := []string{gone, survivor, reason}
	d.create(gone, ownerB)
	trace.add(`write("s1")`)
	d.create(stable, ownerA)
	trace.add(`write("s2")`)
	d.create(survivor, ownerB)
	d.create(reason, ownerB)
	pgtest.AwaitXminHorizon(t, d.db[0].pool)

	client, err := sdk.NewClient(d.urls[0], "bl", nil, nil, &http.Client{Timeout: 5 * time.Second})
	d.must(err)
	client2, err := sdk.NewClient(d.urls[1], "bl", nil, nil, &http.Client{Timeout: 5 * time.Second})
	d.must(err)
	start, err := client.Discover(d.ctx)
	d.must(err)
	singleKey := sdk.PartitionKey{Handle: start.GetPartitions()[0].GetHandle(), Single: true}
	accounts := abaAccounts{ownerA, ownerB}
	slices.Sort(accounts)
	activeState, pausedState := newABACheckpoint(), newABACheckpoint()
	newConsumer := func(source sdk.Source, accounts abaAccounts, state *abaCheckpoint, observe func(sdk.Transition)) *sdk.Consumer {
		c, err := sdk.NewConsumer(source, accounts, state, sdk.Options{PageSize: 1,
			DiscoverInterval: time.Nanosecond, PollInterval: time.Nanosecond, Observe: observe})
		d.must(err)
		return c
	}
	active := newConsumer(client, accounts, activeState, nil)
	paused := newConsumer(client2, accounts, pausedState, trace.observe)
	abaUntil(t, active, abaFollowing(activeState, singleKey))
	abaUntil(t, paused, abaFollowing(pausedState, singleKey))
	oldCursor := pausedState.data.progress[singleKey].Cursor
	if pausedState.data.sessions[gone].SingleSeenRound != 1 {
		t.Fatal("expected durable single partition round 1")
	}
	// 接下来暂停该消费者，直到两个迁移都结束。
	hold, err := d.db[0].pool.Begin(d.ctx)
	d.must(err)
	defer hold.Rollback(d.ctx)
	_, err = hold.Exec(d.ctx, "SELECT pg_current_xact_id()")
	d.must(err)
	d.create(notice, ownerA)
	deliver := d.close(notice, ownerA)
	before, err := client.Read(d.ctx, singleKey.Handle, oldCursor, 10)
	d.must(err)
	if len(before.GetEvents()) != 0 {
		t.Fatal("long transaction did not hold xmin")
	}
	d.must(hold.Commit(d.ctx))
	pgtest.AwaitXminHorizon(t, d.db[0].pool)
	activeState.lose = true
	_, err = active.Cycle(d.ctx)
	if !errors.Is(err, errLostOutboxCommit) || !activeState.data.claims[deliver] {
		t.Fatalf("the envelope and cursor must commit despite the lost reply: %v", err)
	}
	active = newConsumer(repeatOutboxPage{Source: client, from: oldCursor}, accounts, activeState, nil)
	if n, err := active.Cycle(d.ctx); err != nil || n != 0 {
		t.Fatalf("replayed page duplicated a committed effect: %d %v", n, err)
	}
	active = newConsumer(client, accounts, activeState, nil)
	reasonEvent := d.markDeleted(reason, ownerB)

	d.migrate(0, 1, dual, moving, func() {
		abaUntil(t, active, func() bool { return activeState.data.applied[reasonEvent] == "erasure" })
		page, err := client.Read(d.ctx, singleKey.Handle, activeState.data.progress[singleKey].Cursor, 1)
		d.must(err)
		if len(page.GetEvents()) != 0 {
			t.Fatal("first migration did not drain")
		}
	}, trace)
	dualView, err := client.Discover(d.ctx)
	d.must(err)
	if dualView.GetTopologyVersion() == start.GetTopologyVersion() || len(dualView.GetPartitions()) != 2 {
		t.Fatal("expansion not visible")
	}
	a, b := sdk.PartitionKey{Handle: d.tokens.Handle("bl", 0)}, sdk.PartitionKey{Handle: d.tokens.Handle("bl", 1)}
	abaUntil(t, active, abaFollowing(activeState, a, b))
	if activeState.data.progress[singleKey].Phase != "" || activeState.data.progress[b].Round != 1 ||
		activeState.data.sessions[survivor].SingleSeenRound != 1 {
		t.Fatal("single and multi progress did not maintain independent rounds")
	}

	revA, revB := activeState.data.progress[a].Revision, activeState.data.progress[b].Revision
	d.offline.Store(true)
	view, err := client.Discover(d.ctx)
	d.must(err)
	var offline bool
	for _, p := range view.GetPartitions() {
		offline = offline || p.GetHandle() == b.Handle && p.GetStatus() == v2.OutboxPartitionStatus_OUTBOX_PARTITION_STATUS_UNAVAILABLE &&
			p.GetRecoveryToken() == ""
	}
	if !offline {
		t.Fatal("offline partition was hidden from discovery")
	}
	_, err = active.Cycle(d.ctx)
	d.must(err)
	if activeState.data.progress[a].Revision <= revA || activeState.data.progress[b].Revision != revB {
		t.Fatal("offline partition blocked or reset consumption")
	}
	d.offline.Store(false)

	lostDeletion := d.markDeleted(gone, ownerB)
	trace.add(`deleteSession("s1")`)
	missedClose := d.close(survivor, ownerB)
	stableClose := d.close(stable, ownerA)
	trace.add(`write("s2")`)
	pgtest.AwaitXminHorizon(t, d.db[1].pool)
	pending, err := client.Read(d.ctx, b.Handle, activeState.data.progress[b].Cursor, 10)
	d.must(err)
	if !slices.ContainsFunc(pending.GetEvents(), func(e *v2.OutboxEnvelope) bool { return e.GetEnvelopeId() == lostDeletion }) {
		t.Fatal("return migration must leave a deletion undrained")
	}
	d.migrate(1, 0, single, moving, nil, trace)
	after, err := client2.Discover(d.ctx)
	d.must(err)
	if after.GetTopologyVersion() != start.GetTopologyVersion() || after.GetPartitions()[0].GetHandle() != singleKey.Handle {
		t.Fatal("test did not reach the same logical topology")
	}
	if _, err := client.Read(d.ctx, singleKey.Handle, oldCursor, 1); !errors.Is(err, sdk.ErrEpoch) {
		t.Fatalf("ABA old cursor: %v", err)
	}
	// 稳定 Session 的账号本轮遗漏；已知 ID 读取仍可补上关闭事件。
	paused = newConsumer(client2, abaAccounts{ownerB}, pausedState, trace.observe)
	abaUntil(t, paused, func() bool {
		p := pausedState.data.progress[singleKey]
		return p.Phase == sdk.Follow && p.Round == 2
	})
	if !pausedState.data.confirmed[gone] || !pausedState.data.sessions[gone].Gone || pausedState.data.claims[lostDeletion] ||
		pausedState.data.confirmed[stable] || pausedState.data.facts[stable] != 2 ||
		pausedState.data.facts[survivor] != 2 || pausedState.data.claims[missedClose] {
		t.Fatalf("paused consumer failed to converge: %+v", pausedState.data)
	}
	abaUntil(t, active, abaFollowing(activeState, singleKey))
	if activeState.data.progress[singleKey].Round != 2 || !activeState.data.sessions[gone].Gone ||
		activeState.data.applied[reasonEvent] != "erasure" || !activeState.data.claims[deliver] {
		t.Fatal("active consumer lost converged state or deletion reason")
	}
	post := abaID(t, dual, 0, ownerA, "post")
	d.create(post, ownerA)
	afterRecovery := d.close(post, ownerA)
	pgtest.AwaitXminHorizon(t, d.db[0].pool)
	abaUntil(t, paused, func() bool { return pausedState.data.claims[afterRecovery] })
	abaUntil(t, active, func() bool { return activeState.data.claims[afterRecovery] })
	if len(pausedState.data.applied) != 1 || len(activeState.data.applied) != 3 ||
		pausedState.data.claims[stableClose] || pausedState.data.claims[missedClose] {
		t.Fatal("catch-up lost or replayed an envelope")
	}
	trace.write(t)
}

// 重发真实 HTTP 页，验证业务库回包丢失后即使同一信封再次出现也不会重复处理。
type repeatOutboxPage struct {
	sdk.Source
	from string
}

func (r repeatOutboxPage) Read(ctx context.Context, handle, _ string, limit int) (*v2.ReadOutboxResponse, error) {
	return r.Source.Read(ctx, handle, r.from, limit)
}
