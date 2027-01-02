// Package snapshotcodec 定义投影缓存的存储格式，供独立读取和日志联合读取共用。
// 字节布局为编码号、载荷、CRC32C（小端）。校验只用于发现意外损坏，不提供真实性证明。
package snapshotcodec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"

	"github.com/klauspost/compress/s2"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	plain       byte = 1
	compressed  byte = 2
	minCompress      = 4 << 10
	maxDecoded       = 64 << 20
)

var (
	ErrCorrupt    = tracing.NewError("snapshot_corrupt", "session: corrupt snapshot")
	ErrTooLarge   = tracing.NewError("snapshot_too_large", "session: snapshot exceeds max size")
	checksumTable = crc32.MakeTable(crc32.Castagnoli)
)

// Encode 仅压缩可在限定空间内还原、且压缩确有收益的快照；超过 maxDecoded 时显式拒绝。
func Encode(snap *v1.SessionSnapshot) ([]byte, error) {
	if snap.GetSessionId() == "" || snap.GetSeq() == 0 || snap.GetSeq() > math.MaxInt64 {
		return nil, errors.New("session: invalid snapshot identity")
	}
	frame := make([]byte, 1, 1+proto.Size(snap)+crc32.Size)
	frame[0] = plain
	frame, err := (proto.MarshalOptions{}).MarshalAppend(frame, snap)
	if err != nil {
		return nil, err
	}
	raw := frame[1:]
	if len(raw) > maxDecoded {
		return nil, ErrTooLarge
	}
	if len(raw) >= minCompress {
		dst := make([]byte, 1, 1+s2.MaxEncodedLen(len(raw))+crc32.Size)
		block := s2.EncodeBetter(dst[1:], raw)
		if len(block) < len(raw) {
			dst[0] = compressed
			frame = dst[:1+len(block)]
		}
	}
	return binary.LittleEndian.AppendUint32(frame, crc32.Checksum(frame, checksumTable)), nil
}

// Decode 先检查存储字节和声明的解压大小，再解析并检查数据库行的身份。
// 结果不引用输入，可在下一行覆盖驱动缓冲区之前直接解码。
func Decode(data []byte, sessionID string, seq uint64) (*v1.SessionSnapshot, error) {
	if len(data) <= 1+crc32.Size || sessionID == "" || seq == 0 || seq > math.MaxInt64 {
		return nil, ErrCorrupt
	}
	end := len(data) - crc32.Size
	if crc32.Checksum(data[:end], checksumTable) != binary.LittleEndian.Uint32(data[end:]) {
		return nil, ErrCorrupt
	}
	raw := data[1:end]
	switch data[0] {
	case plain:
		if len(raw) > maxDecoded {
			return nil, ErrCorrupt
		}
	case compressed:
		n, err := s2.DecodedLen(raw)
		if err != nil || n <= 0 || n > maxDecoded {
			return nil, ErrCorrupt
		}
		buf, bucket := borrowWorkspace(n)
		if bucket != nil {
			defer returnWorkspace(buf, bucket)
		}
		raw, err = s2.Decode(buf, raw)
		if err != nil {
			return nil, ErrCorrupt
		}
	default:
		return nil, ErrCorrupt
	}
	snap := &v1.SessionSnapshot{}
	if err := (proto.UnmarshalOptions{NoLazyDecoding: true}).Unmarshal(raw, snap); err != nil || snap.GetSessionId() != sessionID || snap.GetSeq() != seq {
		return nil, ErrCorrupt
	}
	return snap, nil
}

// DecodeOwner 解码快照所有者 (business_line, end_user)；损坏或缺失创建事实时返回空串。
func DecodeOwner(data []byte, sessionID string, seq uint64) (string, string) {
	if snap, err := Decode(data, sessionID, seq); err == nil && snap.GetCreated() != nil {
		return snap.GetCreated().GetBusinessLine(), snap.GetCreated().GetEndUser()
	}
	return "", ""
}
