package pglog_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func messageBatch(n, size int) []*v2.Event {
	events := make([]*v2.Event, n)
	for i := range events {
		events[i] = &v2.Event{Payload: &v2.Event_OutputDelivered{OutputDelivered: &v2.OutputDelivered{
			ParamsJson: bytes.Repeat([]byte{byte(i)}, size),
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
	if _, err := log.Append(ctx, "s", 0, nil, want...); err != nil {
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
	again[0].GetOutputDelivered().ParamsJson[0]++
	for i, e := range got {
		if !proto.Equal(e, want[i]) {
			t.Fatalf("第 %d 个事件随读缓冲区变化", i)
		}
	}
}

// TestReadRejectsLegacySchemaVersion 验证读到存量 schema_version=1 行时 Fail-closed，避免将 v1 字节误解码为 v2.Event。
func TestReadRejectsLegacySchemaVersion(t *testing.T) {
	ctx := t.Context()
	pool, n := pgtest.Fresh(t)
	log := pglog.New(pool, n)
	raw, err := proto.Marshal(&v2.Event{SessionId: "legacy", Seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events (session_id, seq, data, schema_version) VALUES ($1, 1, $2, 1)`, "legacy", raw); err != nil {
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
		if _, err := log.Append(b.Context(), sid, 0, nil, messageBatch(tc.n, tc.size)...); err != nil {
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
