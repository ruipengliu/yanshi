package snapshotcodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

func TestCodec(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		method     byte
	}{
		{"small", "owner", plain},
		{"repeated", strings.Repeat("owner", 1<<17), compressed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := &v2.SessionSnapshot{SessionId: "session", Seq: 23, Created: &v2.SessionCreated{BusinessLine: tc.text}}
			wire, err := Encode(snap)
			if err != nil || len(wire) < 5 || wire[0] != tc.method {
				t.Fatalf("encoding %d bytes, err %v", len(wire), err)
			}
			for _, p := range []int{0, 1, len(wire) / 2, len(wire) - 1} {
				wire[p] ^= 1
				if got, err := Decode(wire, "session", 23); got != nil || !errors.Is(err, ErrCorrupt) {
					t.Errorf("accepted corruption at offset %d", p)
				}
				wire[p] ^= 1
			}
			for _, key := range []struct {
				sid string
				seq uint64
			}{{"session", 0}, {"session", 24}, {"unrelated", 23}} {
				if got, err := Decode(wire, key.sid, key.seq); got != nil || !errors.Is(err, ErrCorrupt) {
					t.Error("accepted wrong row")
				}
			}
			got, err := Decode(wire, "session", 23)
			clear(wire)
			if err != nil || !proto.Equal(got, snap) {
				t.Errorf("round trip or ownership: %v", err)
			}
		})
	}
}

func TestUncompressibleSnapshot(t *testing.T) {
	// 使用高熵的 protobuf 未知字段，确保压缩没有收益时保留普通编码。
	blob := make([]byte, 32<<10)
	r := rand.New(rand.NewPCG(17, 1))
	for i := range blob {
		blob[i] = byte(r.Uint32())
	}
	snap := &v2.SessionSnapshot{SessionId: "s", Seq: 1}
	field := binary.AppendUvarint(nil, 50000<<3|2)
	field = binary.AppendUvarint(field, uint64(len(blob)))
	snap.ProtoReflect().SetUnknown(append(field, blob...))
	wire, err := Encode(snap)
	if err != nil || wire[0] != plain || len(wire) != proto.Size(snap)+5 {
		t.Fatalf("unexpected expansion, size %d err %v", len(wire), err)
	}
	got, err := Decode(wire, "s", 1)
	clear(wire)
	if err != nil || !proto.Equal(got, snap) {
		t.Fatalf("unknown field not preserved: %v", err)
	}
}

func TestRejectMalformedSnapshotFrame(t *testing.T) {
	seal := func(frame []byte) []byte {
		return binary.LittleEndian.AppendUint32(frame, crc32.Checksum(frame, crc32.MakeTable(crc32.Castagnoli)))
	}
	small := &v2.SessionSnapshot{SessionId: "s", Seq: 1}
	raw, err := proto.Marshal(small)
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{
		nil, {plain}, {compressed, 0, 0, 0}, raw,
		seal(append([]byte{0}, raw...)),
		seal([]byte{plain, 0xff}),
		seal([]byte{compressed, 0xff}),
		seal([]byte{compressed, 48, 1}),
		seal(binary.AppendUvarint([]byte{compressed}, maxDecoded+1)),
		seal(append([]byte{compressed}, bytes.Repeat([]byte{0xff}, 12)...)),
	} {
		if got, err := Decode(data, "s", 1); got != nil || !errors.Is(err, ErrCorrupt) {
			t.Errorf("accepted invalid frame length %d", len(data))
		}
	}
	for _, snap := range []*v2.SessionSnapshot{nil, {SessionId: "s"}, {Seq: 1}} {
		if _, err := Encode(snap); err == nil {
			t.Error("accepted incomplete snapshot identity")
		}
	}
}
