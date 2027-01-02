package sim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var errSimArchiveFault = errors.New("sim: injected archive blob fault")

// simArchiveBlobs 是带确定性故障注入的内存对象存储。
// 仅在 Put/Delete（归档键）上使用独立的 w.archiveRNG 注入故障，Get 保持无故障与零 RNG 消耗，
// 从而确保内存与 PostgreSQL 差分模拟在快照水合时机差异下仍保持完全相同的随机流。
type simArchiveBlobs struct {
	w    *World
	mu   sync.Mutex
	data map[string][]byte
}

func newSimArchiveBlobs(w *World) *simArchiveBlobs {
	return &simArchiveBlobs{w: w, data: map[string][]byte{}}
}

func (b *simArchiveBlobs) injectWriteFault() bool {
	return b.w.faults && b.w.opts.Archives && b.w.archiveRNG.Float64() < 0.15
}

func (b *simArchiveBlobs) Put(_ context.Context, key string, r io.Reader) error {
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if strings.HasPrefix(key, "archives/") && b.injectWriteFault() {
		b.w.Stats.ArchiveFaults++
		// 半数故障在落盘后丢失确认，验证后台 staging 租约围栏与回收。
		if b.w.archiveRNG.Float64() < 0.5 {
			b.mu.Lock()
			b.data[key] = raw
			b.mu.Unlock()
		}
		return errSimArchiveFault
	}
	b.mu.Lock()
	b.data[key] = raw
	b.mu.Unlock()
	return nil
}

func (b *simArchiveBlobs) Get(_ context.Context, key string) (io.ReadCloser, error) {
	b.mu.Lock()
	raw, ok := b.data[key]
	b.mu.Unlock()
	if !ok {
		return nil, blob.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (b *simArchiveBlobs) Copy(_ context.Context, src, dst string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw, ok := b.data[src]
	if !ok {
		return blob.ErrNotFound
	}
	b.data[dst] = slices.Clone(raw)
	return nil
}

func (b *simArchiveBlobs) Delete(_ context.Context, key string) error {
	if strings.HasPrefix(key, "archives/") && b.injectWriteFault() {
		b.w.Stats.ArchiveFaults++
		return errSimArchiveFault
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.data[key]; !ok {
		return blob.ErrNotFound
	}
	delete(b.data, key)
	if strings.HasPrefix(key, "archives/") {
		b.w.Stats.ArchiveDeletes++
	}
	return nil
}

func (b *simArchiveBlobs) hasKey(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.data[key]
	return ok
}

func (b *simArchiveBlobs) archiveKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for k := range maps.Keys(b.data) {
		if strings.HasPrefix(k, "archives/") {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func archiveKeyPrefix(sessionID string) string {
	sum := sha256.Sum256([]byte(sessionID))
	return "archives/" + hex.EncodeToString(sum[:16]) + "/"
}

func (w *World) stepArchive(ctx context.Context) error {
	if !w.opts.Archives || w.store.Archives == nil || w.archiveBlobs == nil {
		return nil
	}
	// 运行一次 Sweep（覆盖自动归档已关闭会话与回收过期/废弃冷段）。
	if err := w.janitors[0].Sweep(ctx); err != nil {
		if !w.faults || (!errors.Is(err, errSimArchiveFault) && !errors.Is(err, session.ErrArchiveUnavailable)) {
			return err
		}
	}
	// 另选一个活跃会话执行显式安全水位归档压缩，确保短生命周期仿真同样覆盖热尾裁剪与跨冷热回读。
	if len(w.sessions) == 0 {
		return nil
	}
	sid := w.sessions[w.archiveRNG.IntN(len(w.sessions))]
	st, err := w.store.Load(ctx, sid)
	if err != nil {
		if errors.Is(err, session.ErrGone) || errors.Is(err, session.ErrArchiveUnavailable) {
			return nil
		}
		return nil
	}
	if st.Closed != nil || st.Seq <= 3 {
		return nil
	}
	throughSeq := st.Seq - 2
	for _, ex := range st.Executions.All {
		if ex == nil || !ex.Active {
			continue
		}
		if ex.ConsumedSeq == 0 {
			return nil
		}
		if ex.ConsumedSeq < throughSeq {
			throughSeq = ex.ConsumedSeq
		}
	}
	if throughSeq == 0 {
		return nil
	}
	_, compacted, err := w.store.ArchiveSession(ctx, sid, throughSeq)
	if err != nil {
		if w.faults && (errors.Is(err, errSimArchiveFault) || errors.Is(err, session.ErrArchiveUnavailable) || errors.Is(err, session.ErrArchiveTooLarge) || errors.Is(err, session.ErrGone) || errors.Is(err, eventlog.ErrConflict) || errors.Is(err, storage.ErrNotReady)) {
			return nil
		}
		if errors.Is(err, session.ErrArchiveTooLarge) || errors.Is(err, session.ErrGone) || errors.Is(err, eventlog.ErrConflict) || errors.Is(err, storage.ErrNotReady) {
			return nil
		}
		return fmt.Errorf("archive %s through %d: %w", sid, throughSeq, err)
	}
	if compacted {
		w.Stats.ArchiveCompactions++
	}
	return nil
}

func (w *World) checkArchiveInvariants(ctx context.Context, completed []string, liveBlobs map[string]bool) error {
	if !w.opts.Archives || w.store.Archives == nil || w.archiveBlobs == nil {
		return nil
	}
	keys := w.archiveBlobs.archiveKeys()
	for _, sid := range completed {
		if _, has, err := w.store.Archives.GetManifest(ctx, sid); err != nil {
			return fmt.Errorf("invariant(SealedArchive): get manifest for deleted %s: %w", sid, err)
		} else if has {
			return fmt.Errorf("invariant(SealedArchive): deleted session %s retains archive manifest", sid)
		}
		pfx := archiveKeyPrefix(sid)
		for _, k := range keys {
			if strings.HasPrefix(k, pfx) {
				return fmt.Errorf("invariant(SealedArchive): deleted session %s leaked archive blob %s", sid, k)
			}
		}
	}
	if st, ok, err := w.store.ArchiveObjectStats(ctx); err != nil {
		return fmt.Errorf("invariant(SealedArchive): ArchiveObjectStats: %w", err)
	} else if ok && (st.Staging != 0 || st.Obsolete != 0) {
		return fmt.Errorf("invariant(SealedArchive): residual archive objects staging=%d obsolete=%d", st.Staging, st.Obsolete)
	}
	if len(keys) != len(liveBlobs) {
		return fmt.Errorf("invariant(SealedArchive): archive blob count %d != live segment blob count %d", len(keys), len(liveBlobs))
	}
	for _, k := range keys {
		if !liveBlobs[k] {
			return fmt.Errorf("invariant(SealedArchive): orphan archive blob %s not referenced by live segments", k)
		}
	}
	return nil
}
