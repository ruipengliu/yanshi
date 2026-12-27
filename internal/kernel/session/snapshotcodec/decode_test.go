package snapshotcodec

import (
	"bytes"
	"os"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func compressedFixture(t testing.TB, marker byte, n int) (*v2.SessionSnapshot, []byte) {
	t.Helper()
	snap := &v2.SessionSnapshot{SessionId: "s", Seq: 8, EffectDisclosures: map[string][]byte{"e": bytes.Repeat([]byte{marker}, n)}}
	frame, err := Encode(snap)
	if err != nil || len(frame) == 0 || frame[0] != compressed {
		t.Fatalf("expected compressed frame: %v", err)
	}
	return snap, frame
}

func TestDecodedSnapshotOwnsAllBytes(t *testing.T) {
	// 下一次还原可以立即改写工作区。已返回的消息不得共享工作区或另一会话的字段。
	first, frame := compressedFixture(t, 17, 1<<16)
	other, second := compressedFixture(t, 31, 1<<16)
	got, err := Decode(frame, "s", 8)
	if err != nil {
		t.Fatal(err)
	}
	clear(frame)
	for range 16 {
		if _, err := Decode(second, "s", 7); err == nil {
			t.Fatal("accepted wrong sequence")
		}
		s, err := Decode(second, "s", 8)
		if err != nil || !proto.Equal(s, other) {
			t.Fatalf("independent decode: %v", err)
		}
		clear(s.GetEffectDisclosures()["e"])
	}
	if !proto.Equal(got, first) {
		t.Fatal("overwrote a previously decoded field")
	}
}

const payloadSize = 1 << 20

func BenchmarkCompressedSnapshotDecode(b *testing.B) {
	_, frame := compressedFixture(b, 17, payloadSize)
	b.ReportAllocs()
	b.SetBytes(payloadSize)
	for b.Loop() {
		s, err := Decode(frame, "s", 8)
		if err != nil || len(s.GetEffectDisclosures()["e"]) != payloadSize {
			b.Fatalf("decode: %v", err)
		}
	}
}

func TestCompressedSnapshotMemory(t *testing.T) {
	if os.Getenv("YANSHI_BENCH_GATE") != "1" {
		t.Skip("run via make bench-gate")
	}
	// 单一字节字段需要一次持有载荷的内存分配，不能为每次解压再分配整份明文。
	const maxBytes = payloadSize + payloadSize/4
	n := testing.Benchmark(BenchmarkCompressedSnapshotDecode).AllocedBytesPerOp()
	if n == 0 || n > maxBytes {
		t.Fatalf("snapshot decode allocated %d bytes/op, budget %d", n, maxBytes)
	}
	t.Logf("snapshot decode: %d bytes/op", n)
}
