package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// AtomicLedger serializes controlled starts across executors sharing a ledger.
// Only a newer delivery of the same command may advance a started record.
// On a lost claim, existing is the current record. On advancement it carries
// the original start time so a concurrent retry cannot extend its window.
type AtomicLedger interface {
	Ledger
	ClaimStarted(callID string, rec *Record) (claimed bool, existing *Record, err error)
	// CompleteStarted commits only the current owner's result. Deleted, completed,
	// or superseded claims must never be recreated or overwritten.
	CompleteStarted(callID string, rec *Record) error
}

// MemLedger is a non-persistent Ledger implementation intended for tests.
type MemLedger struct {
	mu     sync.Mutex
	m      map[string]*Record
	active map[string]bool
}

func NewMemLedger() *MemLedger { return &MemLedger{m: map[string]*Record{}} }

// ErrClaimLost means that the attempt no longer owns the persisted start.
var ErrClaimLost = errors.New("node: call claim lost")

func copyRecord(r *Record) *Record {
	if r == nil {
		return &Record{}
	}
	cp := *r
	cp.Result = proto.CloneOf(r.Result)
	return &cp
}

func (l *MemLedger) Get(id string) (*Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return copyRecord(l.m[id]), nil
}

// 内存和文件账本共享同一套投递推进条件。不能用后到的时间延长首次执行窗口。
func nextClaim(old, rec *Record) (next, existing *Record, err error) {
	if rec == nil || rec.State != StateStarted || rec.EffectID == "" || rec.CommandBindingSHA256 == "" || rec.FirstStartedAt.IsZero() {
		return nil, nil, ErrControlledRejected
	}
	cp := *rec
	cp.Result = nil
	if old == nil || old.State == StateNew {
		return &cp, nil, nil
	}
	if old.State != StateStarted || old.FirstStartedAt.IsZero() || old.SessionID != rec.SessionID ||
		old.EffectID != rec.EffectID || old.CommandBindingSHA256 != rec.CommandBindingSHA256 ||
		old.DispatchEpoch > rec.DispatchEpoch || (old.DispatchEpoch == rec.DispatchEpoch && old.DeliveryNo >= rec.DeliveryNo) {
		return nil, copyRecord(old), nil
	}
	cp.FirstStartedAt = old.FirstStartedAt
	return &cp, copyRecord(&cp), nil
}

func ownsStart(id string, old, done *Record) bool {
	return old != nil && old.State == StateStarted && done != nil && done.State == StateDone &&
		done.Result != nil && done.Result.CallId == id && old.SessionID == done.SessionID &&
		old.EffectID == done.EffectID && old.CommandBindingSHA256 == done.CommandBindingSHA256 &&
		old.DispatchEpoch == done.DispatchEpoch && old.DeliveryNo == done.DeliveryNo &&
		old.ExecutionJTI == done.ExecutionJTI && old.ApprovalJTI == done.ApprovalJTI &&
		old.FirstStartedAt.Equal(done.FirstStartedAt)
}

// ClaimStarted atomically records a new call or advances a matching delivery.
func (l *MemLedger) ClaimStarted(id string, rec *Record) (bool, *Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	next, existing, err := nextClaim(l.m[id], rec)
	if next != nil {
		l.m[id] = next
	}
	return next != nil, existing, err
}

// CompleteStarted saves the receipt only if this delivery still owns the call.
func (l *MemLedger) CompleteStarted(id string, rec *Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !ownsStart(id, l.m[id], rec) {
		return ErrClaimLost
	}
	l.m[id] = copyRecord(rec)
	return nil
}

func (l *MemLedger) Put(id string, r *Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.m[id] = copyRecord(r)
	return nil
}

func (l *MemLedger) tryBeginCall(id string) (func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active[id] {
		return nil, nil
	}
	if l.active == nil {
		l.active = make(map[string]bool)
	}
	l.active[id] = true
	return func() { l.mu.Lock(); delete(l.active, id); l.mu.Unlock() }, nil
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
		if !l.active[id] && r.UpdatedAt.Before(before) {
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
	// 结构化编号的文件名前缀不能再作为另一条普通调用的编号使用。
	if safeID.MatchString(id) {
		if len(id) == 66 && id[:2] == "h_" {
			if _, err := hex.DecodeString(id[2:]); err == nil {
				return "", errors.New("reserved call id")
			}
		}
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
		ts := binary.BigEndian.Uint64(b[3:11])
		r.UpdatedAt = time.Unix(0, int64(ts)) //nolint:gosec // G115: legacy Y2 format encodes UnixNano as big-endian uint64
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
	if r.State == StateNew || r.State > StateDone || (r.State != StateDone && len(b) != 0) {
		return nil, errors.New("corrupt ledger state")
	}
	if r.State == StateDone {
		r.Result = &v1.InvokeResult{}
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
	r, err := readRecord(p)
	if errors.Is(err, os.ErrNotExist) {
		return &Record{}, nil
	}
	if err == nil && r.State == StateDone && r.Result.GetCallId() != id {
		return nil, errors.New("node: invalid stored call id")
	}
	return r, err
}

// 内容与旧格式的时间戳必须来自同一个已打开的文件。
func readRecord(path string) (*Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return decodeRecord(filepath.Base(path), b, info.ModTime())
}

// 清理和替换共用元数据锁。无法读出的记录不能当成从未执行过。
func (l FileLedger) clean(remove func(*Record) bool, skipRunning bool) error {
	return l.transaction(func() error {
		entries, err := os.ReadDir(l.Dir)
		if err != nil {
			return err
		}
		var result error
		changed := false
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() {
				continue
			}
			p := filepath.Join(l.Dir, name)
			// 崩溃可能留下未重命名的临时结果。持锁时不会有写入者使用它。
			if !strings.HasPrefix(name, ".tmp-") {
				if !safeID.MatchString(name) {
					continue
				}
				r, err := readRecord(p)
				if err != nil {
					result = errors.Join(result, err)
					continue
				}
				if !remove(r) {
					continue
				}
				if skipRunning {
					busy, err := l.busy(name)
					if err != nil {
						result = errors.Join(result, err)
						continue
					}
					if busy {
						continue
					}
				}
			}
			if err := removeIfExists(p); err != nil {
				result = errors.Join(result, err)
			} else {
				changed = true
			}
		}
		if changed {
			result = errors.Join(result, syncLedgerDir(l.Dir))
		}
		return result
	})
}

func (l FileLedger) Forget(sessionID string) error {
	return l.clean(func(r *Record) bool { return r.SessionID == sessionID }, false)
}

func (l FileLedger) Prune(before time.Time) error {
	return l.clean(func(r *Record) bool { return r.UpdatedAt.Before(before) }, true)
}

func removeIfExists(p string) error {
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (l FileLedger) Put(id string, r *Record) error {
	return l.transaction(func() error { return l.write(id, r) })
}

// ClaimStarted serializes delivery claims across processes sharing the directory.
func (l FileLedger) ClaimStarted(id string, rec *Record) (bool, *Record, error) {
	var next, existing *Record
	err := l.transaction(func() error {
		old, err := l.Get(id)
		if err != nil {
			return err
		}
		next, existing, err = nextClaim(old, rec)
		if err != nil || next == nil {
			return err
		}
		return l.write(id, next)
	})
	if err != nil {
		return false, nil, err
	}
	return next != nil, existing, nil
}

// CompleteStarted saves the receipt only if this delivery still owns the call.
func (l FileLedger) CompleteStarted(id string, done *Record) error {
	return l.transaction(func() error {
		old, err := l.Get(id)
		if err != nil {
			return err
		}
		if !ownsStart(id, old, done) {
			return ErrClaimLost
		}
		return l.write(id, done)
	})
}

func (l FileLedger) write(id string, r *Record) error {
	p, err := l.path(id)
	if err != nil {
		return err
	}
	if r == nil || (r.State != StateStarted && r.State != StateDone) || (r.State == StateDone && (r.Result == nil || r.Result.CallId != id)) {
		return errors.New("node: invalid ledger record")
	}
	b := append([]byte(fileMagic), byte(r.State)) //nolint:gosec // G115: r.State validated above to be StateStarted or StateDone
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
	defer func() { _ = os.Remove(f.Name()) }()
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return replaceRecord(f.Name(), p)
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
