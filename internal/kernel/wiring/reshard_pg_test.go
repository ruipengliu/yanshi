package wiring_test

import (
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/pg/reshard"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestOnlineSlotMigrationAndHotSwap(t *testing.T) {
	ctx := t.Context()
	p0, n0 := pgtest.Fresh(t)
	p1, n1 := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(1700000000, 0))

	locV1, err := shard.ParseDeployment([]byte(`{
		"version": "v1",
		"table": {"shards": [0, 1], "ranges": [{"first": 0, "last": 511, "shard": 0}, {"first": 512, "last": 1023, "shard": 1}]}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	parts := map[int]wiring.Stores{
		0: wiring.PostgresShard(p0, n0, clk, locV1, 0),
		1: wiring.PostgresShard(p1, n1, clk, locV1, 1),
	}
	stores, err := wiring.Sharded(ctx, locV1, parts, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 找到哈希槽位落在 0..127 的 EndUser。
	user := ""
	for i := range 5000 {
		cand := "u_" + string(rune('a'+i%26)) + "_" + time.Unix(int64(i), 0).Format("150405")
		if slot := shard.Hash(cand); slot < 128 {
			user = cand
			break
		}
	}
	if user == "" {
		t.Fatal("failed to pick user in slots 0..127")
	}
	gen := ids.Random()
	var sid string
	var slot int
	for range 5000 {
		cand, err := gen.Session(user)
		if err != nil {
			t.Fatal(err)
		}
		s, err := shard.SessionSlotOf(cand)
		if err != nil {
			t.Fatal(err)
		}
		if s < 128 {
			sid, slot = cand, s
			break
		}
	}
	if sid == "" {
		t.Fatal("failed to generate session in slots 0..127")
	}
	if _, err := stores.Log.Append(ctx, sid, 0, nil, &v2.Event{
		Id:      "ev1",
		Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: user}},
	}); err != nil {
		t.Fatal(err)
	}

	rep, err := reshard.MoveSlots(ctx, p0, p1, []int{slot}, reshard.Options{TargetShard: 1, DrainTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("MoveSlots failed: %v", err)
	}
	if !rep.EventsMatch || rep.SessionsSeen != 1 {
		t.Fatalf("unexpected report: %+v", rep)
	}

	// 校验源库围栏已落盘，并热切换路由表到分片 1。
	fences, err := pg.ListSlotFences(ctx, p0)
	if err != nil || fences[slot] != shard.SlotFenced {
		t.Fatalf("expected slot %d fenced on source: %v, %v", slot, fences, err)
	}
	locV2, err := shard.ParseDeployment([]byte(`{
		"version": "v2",
		"table": {"shards": [0, 1], "ranges": [
			{"first": 0, "last": 127, "shard": 1},
			{"first": 128, "last": 511, "shard": 0},
			{"first": 512, "last": 1023, "shard": 1}
		]}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.SwapLocator(locV2); err != nil {
		t.Fatal(err)
	}

	// 热切后继续向目标分片追加事件，应无丢失且序号连续。
	if _, err := stores.Log.Append(ctx, sid, 1, nil, &v2.Event{
		Id:      "ev2",
		Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "e1", InputId: "i1"}},
	}); err != nil {
		t.Fatalf("post-cutover Append failed: %v", err)
	}
	evs, err := stores.Log.Read(ctx, sid, 0, 0)
	if err != nil || len(evs) != 2 {
		t.Fatalf("expected 2 events after cutover, got %d, %v", len(evs), err)
	}
	if got, _ := p1.Exec(ctx, `SELECT 1`); got.RowsAffected() != 1 {
		t.Fatal("destination unreachable")
	}
	var dstEvents int
	if err := p1.QueryRow(ctx, `SELECT count(*) FROM events WHERE session_id = $1`, sid).Scan(&dstEvents); err != nil || dstEvents != 2 {
		t.Fatalf("expected 2 events on shard 1, got %d, %v", dstEvents, err)
	}
}
