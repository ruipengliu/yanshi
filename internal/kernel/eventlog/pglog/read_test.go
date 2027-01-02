package pglog_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func messageBatch(n, size int) []*v1.Event {
	events := make([]*v1.Event, n)
	for i := range events {
		events[i] = &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			Kind: v1.EffectKind_EFFECT_KIND_OUTPUT,
			Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{
				ParamsJson: bytes.Repeat([]byte{byte(i)}, size),
			}},
		}}}
	}
	return events
}

// 读完下一批日志后，已返回的事件仍须持有独立的 bytes 和未知字段。
func TestReadRetainsEventBytes(t *testing.T) {
	ctx := t.Context()
	log := pglog.New(pgtest.Fresh(t))
	want := messageBatch(96, 4096)
	for i, e := range want {
		e.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 50000, protowire.BytesType), bytes.Repeat([]byte{byte(i)}, 128)))
	}
	if _, err := log.CommitBatch(ctx, lifecycle.SessionOnly("s"), 0, nil, nil, nil, want...); err != nil {
		t.Fatal(err)
	}
	got, err := log.Read(ctx, "s", 0, len(want))
	if err != nil || len(got) != len(want) {
		t.Fatalf("读取日志条数 %d: %v", len(got), err)
	}
	again, err := log.Read(ctx, "s", 1, 0)
	if err != nil || len(again) != len(want)-1 {
		t.Fatalf("再次读取日志条数 %d: %v", len(again), err)
	}
	again[0].GetEffectDispatched().GetOutput().ParamsJson[0]++
	for i, e := range got {
		if !proto.Equal(e, want[i]) {
			t.Fatalf("第 %d 个事件随读缓冲区变化", i)
		}
	}
}

// TestReadRejectsLegacySchemaVersion 验证读到非当前纯 v1 schema_version 行时 Fail-closed，避免误解码不兼容事件字节。
func TestReadRejectsLegacySchemaVersion(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	log := pglog.New(pool, n)
	raw, err := proto.Marshal(&v1.Event{SessionId: "legacy", Seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events (session_id, seq, data, schema_version) VALUES ($1, 1, $2, 99)`, "legacy", raw); err != nil {
		t.Fatal(err)
	}
	if _, err := log.Read(ctx, "legacy", 0, 10); !errors.Is(err, pglog.ErrUnsupportedEventSchema) {
		t.Fatalf("expected ErrUnsupportedEventSchema, got %v", err)
	}
}

func BenchmarkReadEvents(b *testing.B) {
	log := pglog.New(pgtest.Fresh(b))
	for _, tc := range []struct{ n, size int }{{1, 128}, {128, 256}, {128, 8192}} {
		sid := fmt.Sprintf("%dx%d", tc.n, tc.size)
		if _, err := log.CommitBatch(b.Context(), lifecycle.SessionOnly(sid), 0, nil, nil, nil, messageBatch(tc.n, tc.size)...); err != nil {
			b.Fatal(err)
		}
		b.Run(sid, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(tc.n * tc.size))
			for b.Loop() {
				rows, err := log.Read(b.Context(), sid, 0, 0)
				if err != nil || len(rows) != tc.n {
					b.Fatalf("读取日志条数 %d: %v", len(rows), err)
				}
			}
		})
	}
}

// 查询使用行键定位，公开订阅和增量重放使用消息中的身份。行与消息不能各自可信却彼此矛盾。
func TestReadersRejectBrokenEventIdentity(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	log := pglog.New(pool, n)
	for _, name := range []string{"session", "sequence", "row", "gap"} {
		t.Run(name, func(t *testing.T) {
			batch := messageBatch(3, 17)
			if _, err := log.CommitBatch(ctx, lifecycle.SessionOnly(name), 0, nil, nil, nil, batch...); err != nil {
				t.Fatal(err)
			}
			bad := proto.CloneOf(batch[2])
			seq := 3
			switch name {
			case "session":
				bad.SessionId = "another"
			case "sequence":
				bad.Seq = 4
			case "row":
				seq = 4
			case "gap":
				seq = 4
				bad.Seq = 4
			}
			raw, err := proto.Marshal(bad)
			if err != nil {
				t.Fatal(err)
			}
			tag, err := pool.Exec(ctx, `UPDATE events SET seq=$1,data=$2 WHERE session_id=$3 AND seq=3`, seq, raw, name)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("fixture %v: %v", tag, err)
			}
			if got, err := log.Read(ctx, name, 1, 10); err == nil || len(got) > 0 {
				t.Errorf("Read returned a partial or inconsistent log, rows=%d err=%v", len(got), err)
			}
			if got, err := log.LoadProjection(ctx, name, true, true); err == nil || len(got.Events) > 0 {
				t.Errorf("LoadProjection returned a partial or inconsistent log, rows=%d err=%v", len(got.Events), err)
			}
			if got, err := log.SyncProjection(ctx, lifecycle.Scope{SessionID: name}, 1); err == nil || len(got.Events) > 0 {
				t.Errorf("SyncProjection returned a partial or inconsistent log, rows=%d err=%v", len(got.Events), err)
			}
			if got, err := log.Read(ctx, name, 0, 2); err != nil || len(got) != 2 {
				t.Errorf("valid prefix rows=%d err=%v", len(got), err)
			}
		})
	}
}
