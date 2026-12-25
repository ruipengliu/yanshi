package nodesdk

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// AtomicLedger serializes controlled starts across executors sharing a ledger.
// Only a newer delivery of the same command may advance a started record.
// On a lost claim, existing is the current record. On advancement it carries
// the original start time so a concurrent retry cannot extend its window.
type AtomicLedger interface {
	Ledger
	ClaimStarted(callID string, rec *Record) (claimed bool, existing *Record, err error)
}

// MemLedger is a non-persistent Ledger implementation intended for tests.
type MemLedger struct {
	mu sync.Mutex
	m  map[string]*Record
}

func NewMemLedger() *MemLedger { return &MemLedger{m: map[string]*Record{}} }

func (l *MemLedger) Get(id string) (*Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r := l.m[id]; r != nil {
		cp := *r
		cp.Result = proto.CloneOf(r.Result)
		return &cp, nil
	}
	return &Record{}, nil
}

// ClaimStarted atomically records a new call or advances a matching delivery.
func (l *MemLedger) ClaimStarted(id string, rec *Record) (bool, *Record, error) {
	if rec == nil || rec.State != StateStarted || rec.EffectID == "" || rec.CommandBindingSHA256 == "" {
		return false, nil, ErrControlledRejected
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	next := *rec
	next.Result = nil
	var existing *Record
	if old := l.m[id]; old != nil && old.State != StateNew {
		if old.State != StateStarted || old.SessionID != rec.SessionID || old.EffectID != rec.EffectID ||
			old.CommandBindingSHA256 != rec.CommandBindingSHA256 || old.DispatchEpoch > rec.DispatchEpoch ||
			(old.DispatchEpoch == rec.DispatchEpoch && old.DeliveryNo >= rec.DeliveryNo) {
			cp := *old
			cp.Result = proto.CloneOf(old.Result)
			return false, &cp, nil
		}
		next.FirstStartedAt = old.FirstStartedAt
		cp := next
		existing = &cp
	}
	l.m[id] = &next
	return true, existing, nil
}

func (l *MemLedger) Put(id string, r *Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	cp := *r
	cp.Result = proto.CloneOf(r.Result)
	l.m[id] = &cp
	return nil
}

func (l *MemLedger) Forget(sessionID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, r := range l.m {
		if r.SessionID == sessionID {
			delete(l.m, id)
		}
	}
	return nil
}

func (l *MemLedger) Prune(before time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, r := range l.m {
		if r.UpdatedAt.Before(before) {
			delete(l.m, id)
		}
	}
	return nil
}

// FileLedger stores each call_id record as a file under Dir using fsync and atomic rename.
type FileLedger struct{ Dir string }

var (
	safeID           = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	structuredCallID = regexp.MustCompile(`^[A-Za-z0-9_:-]{1,512}$`)
)

func (l FileLedger) path(id string) (string, error) {
	if safeID.MatchString(id) {
		return filepath.Join(l.Dir, id), nil
	}
	if structuredCallID.MatchString(id) {
		sum := sha256.Sum256([]byte(id))
		return filepath.Join(l.Dir, "h_"+hex.EncodeToString(sum[:])), nil
	}
	return "", errors.New("invalid call id")
}

// Y3：状态、代次与序号（各 8 字节大端）、两个时间的二进制编码、五个字符串，
// 变长字段各带 varint 长度前缀。仅 StateDone 追加 InvokeResult。
// 文件格式 v2：魔数 "Y2"、State（1 字节）、UpdatedAt（Unix 纳秒，8 字节大端）、
// SessionID 长度（2 字节大端）与内容，其余为 InvokeResult 的 protobuf 编码。
// v1（早期版本写下的文件）：首字节为 State，其余为 InvokeResult；读取时兼容，更新时间取文件修改时间。
const fileMagic = "Y3"

func decodeRecord(id string, b []byte, modTime time.Time) (*Record, error) {
	if len(b) == 0 {
		return nil, errors.New("corrupt ledger record " + id)
	}
	r := &Record{UpdatedAt: modTime}
	if bytes.HasPrefix(b, []byte(fileMagic)) {
		if len(b) < 19 {
			return nil, errors.New("corrupt ledger header")
		}
		r.State = State(b[2])
		r.DispatchEpoch = binary.BigEndian.Uint64(b[3:11])
		r.DeliveryNo = binary.BigEndian.Uint64(b[11:19])
		b = b[19:]
		for _, ts := range []*time.Time{&r.UpdatedAt, &r.FirstStartedAt} {
			raw, n := protowire.ConsumeBytes(b)
			if n < 0 || ts.UnmarshalBinary(raw) != nil {
				return nil, errors.New("corrupt ledger timestamp")
			}
			b = b[n:]
		}
		for _, field := range []*string{&r.SessionID, &r.EffectID, &r.ExecutionJTI, &r.ApprovalJTI, &r.CommandBindingSHA256} {
			val, n := protowire.ConsumeString(b)
			if n < 0 {
				return nil, errors.New("corrupt ledger metadata")
			}
			*field = val
			b = b[n:]
		}
	} else if bytes.HasPrefix(b, []byte("Y2")) {
		if len(b) < 13 {
			return nil, errors.New("corrupt ledger record " + id)
		}
		r.State = State(b[2])
		r.UpdatedAt = time.Unix(0, int64(binary.BigEndian.Uint64(b[3:11])))
		n := int(binary.BigEndian.Uint16(b[11:13]))
		if len(b) < 13+n {
			return nil, errors.New("corrupt ledger record " + id)
		}
		r.SessionID = string(b[13 : 13+n])
		b = b[13+n:]
	} else {
		r.State = State(b[0])
		b = b[1:]
	}
	if r.State > StateDone || (r.State != StateDone && len(b) != 0) {
		return nil, errors.New("corrupt ledger state")
	}
	if r.State == StateDone {
		r.Result = &v2.InvokeResult{}
		if err := proto.Unmarshal(b, r.Result); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (l FileLedger) Get(id string) (*Record, error) {
	p, err := l.path(id)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return &Record{}, nil
	}
	if err != nil {
		return nil, err
	}
	fi, err := os.Stat(p)
	if err != nil {
		return nil, err
	}
	return decodeRecord(id, b, fi.ModTime())
}

// each 遍历全部记录；读取失败的文件跳过（由 Prune 按修改时间兜底清理）。
func (l FileLedger) each(fn func(path string, r *Record) error) error {
	entries, err := os.ReadDir(l.Dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() || !safeID.MatchString(e.Name()) {
			continue
		}
		p := filepath.Join(l.Dir, e.Name())
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		r, err := decodeRecord(e.Name(), b, fi.ModTime())
		if err != nil {
			r = &Record{UpdatedAt: fi.ModTime()}
		}
		if err := fn(p, r); err != nil {
			return err
		}
	}
	return nil
}

func (l FileLedger) Forget(sessionID string) error {
	return l.each(func(p string, r *Record) error {
		if r.SessionID == sessionID {
			return removeIfExists(p)
		}
		return nil
	})
}

func (l FileLedger) Prune(before time.Time) error {
	return l.each(func(p string, r *Record) error {
		if r.UpdatedAt.Before(before) {
			return removeIfExists(p)
		}
		return nil
	})
}

func removeIfExists(p string) error {
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (l FileLedger) Put(id string, r *Record) error {
	p, err := l.path(id)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(l.Dir, 0o700); err != nil {
		return err
	}
	b := append([]byte(fileMagic), byte(r.State))
	b = binary.BigEndian.AppendUint64(b, r.DispatchEpoch)
	b = binary.BigEndian.AppendUint64(b, r.DeliveryNo)
	for _, ts := range []time.Time{r.UpdatedAt, r.FirstStartedAt} {
		raw, err := ts.MarshalBinary()
		if err != nil {
			return err
		}
		b = protowire.AppendBytes(b, raw)
	}
	for _, v := range []string{r.SessionID, r.EffectID, r.ExecutionJTI, r.ApprovalJTI, r.CommandBindingSHA256} {
		b = protowire.AppendString(b, v)
	}
	if r.State == StateDone {
		rb, err := proto.Marshal(r.Result)
		if err != nil {
			return err
		}
		b = append(b, rb...)
	}
	f, err := os.CreateTemp(l.Dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), p)
}

// HasSession reports whether any record belongs to sessionID (intended for tests and simulations verifying complete erasure).
func (l *MemLedger) HasSession(sessionID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.m {
		if r.SessionID == sessionID {
			return true
		}
	}
	return false
}
