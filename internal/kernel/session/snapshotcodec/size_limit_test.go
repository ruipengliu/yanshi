package snapshotcodec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestEncodeAndDecodeRejectOversizedPlainSnapshot(t *testing.T) {
	const sid = "ses_v1_000_000_big"
	snap := &v1.SessionSnapshot{
		SessionId: sid,
		Seq:       1,
		Created:   &v1.SessionCreated{BusinessLine: string(make([]byte, maxDecoded+1))},
	}
	if _, err := Encode(snap); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Encode oversized snapshot err = %v, want ErrTooLarge", err)
	}
	frame := make([]byte, 1+maxDecoded+1+crc32.Size)
	frame[0] = plain
	end := len(frame) - crc32.Size
	binary.LittleEndian.PutUint32(frame[end:], crc32.Checksum(frame[:end], checksumTable))
	if _, err := Decode(frame, sid, 1); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Decode oversized plain frame err = %v, want ErrCorrupt", err)
	}
}
