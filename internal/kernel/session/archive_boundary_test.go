package session_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type customErrBlobStore struct {
	data      map[string][]byte
	getErr    error
	deleteErr error
}

func (b *customErrBlobStore) Put(_ context.Context, key string, r io.Reader) error {
	raw, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	b.data[key] = raw
	return nil
}

func (b *customErrBlobStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	if b.getErr != nil {
		return nil, b.getErr
	}
	raw, ok := b.data[key]
	if !ok {
		return nil, blob.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (b *customErrBlobStore) Copy(_ context.Context, src, dst string) error {
	raw, ok := b.data[src]
	if !ok {
		return blob.ErrNotFound
	}
	b.data[dst] = append([]byte(nil), raw...)
	return nil
}

func (b *customErrBlobStore) Delete(_ context.Context, key string) error {
	if b.deleteErr != nil {
		return b.deleteErr
	}
	if _, ok := b.data[key]; !ok {
		return blob.ErrNotFound
	}
	delete(b.data, key)
	return nil
}

func seedArchiveStore(t *testing.T, blobs blob.Store) (*session.Store, storage.ArchiveStore, string, storage.ArchiveManifest) {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	cores := memstore.New(memstore.Options{Now: clk.Now, CanRepairSnapshot: session.CanRepairDecodedSnapshot}).CoreStores()
	st := &session.Store{
		Log:       cores.Log,
		SessionTx: cores.SessionTx,
		Clock:     clk,
		Snapshots: cores.Snapshots,
		Deletions: cores.Deletions,
		Archives:  cores.Archives,
		Blobs:     blobs,
	}
	sid := "ses_arch_bound"
	scope := lifecycle.Scope{SessionID: sid, BusinessLine: "bl", EndUser: "u1"}
	err := seedSessionEvents(t.Context(), cores.SessionTx, scope,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "bl", EndUser: "u1", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec_1", InputId: "in_1", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "hello archive"}}}},
		}}},
	)
	if err != nil {
		t.Fatal(err)
	}
	manifest, archived, err := st.ArchiveSession(t.Context(), sid, 2)
	if err != nil || !archived {
		t.Fatalf("ArchiveSession = (%+v, %v, %v)", manifest, archived, err)
	}
	return st, cores.Archives, sid, manifest
}

func TestArchiveBoundaryErrorsAndIdempotentPurge(t *testing.T) {
	ctx := t.Context()

	t.Run("missing_artifact_err_not_found_is_corrupt_not_unavailable", func(t *testing.T) {
		blobs := artifact.NewMemBlobs()
		st, _, sid, manifest := seedArchiveStore(t, blobs)
		if err := blobs.Delete(ctx, manifest.Segments[0].BlobKey); err != nil {
			t.Fatal(err)
		}
		_, err := st.ReadHistoryPage(ctx, sid, 0, 10)
		if !errors.Is(err, session.ErrArchiveCorrupt) || errors.Is(err, session.ErrArchiveUnavailable) {
			t.Fatalf("missing blob via MemBlobs err = %v, want ErrArchiveCorrupt", err)
		}
	})

	t.Run("truncated_blob_is_corrupt", func(t *testing.T) {
		blobs := &customErrBlobStore{data: map[string][]byte{}}
		st, _, sid, manifest := seedArchiveStore(t, blobs)
		key := manifest.Segments[0].BlobKey
		blobs.data[key] = blobs.data[key][:len(blobs.data[key])-3]
		_, err := st.ReadHistoryPage(ctx, sid, 0, 10)
		if !errors.Is(err, session.ErrArchiveCorrupt) {
			t.Fatalf("truncated blob err = %v, want ErrArchiveCorrupt", err)
		}
	})

	t.Run("digest_mismatch_same_size_is_corrupt", func(t *testing.T) {
		blobs := &customErrBlobStore{data: map[string][]byte{}}
		st, _, sid, manifest := seedArchiveStore(t, blobs)
		key := manifest.Segments[0].BlobKey
		raw := append([]byte(nil), blobs.data[key]...)
		raw[0] ^= 0xff
		blobs.data[key] = raw
		_, err := st.ReadHistoryPage(ctx, sid, 0, 10)
		if !errors.Is(err, session.ErrArchiveCorrupt) {
			t.Fatalf("corrupt digest err = %v, want ErrArchiveCorrupt", err)
		}
	})

	t.Run("oversized_declared_and_actual_fail_closed_with_too_large", func(t *testing.T) {
		blobs := &customErrBlobStore{data: map[string][]byte{}}
		st, _, sid, manifest := seedArchiveStore(t, blobs)
		seg := manifest.Segments[0]
		st.MaxArchiveSegmentBytes = seg.SizeBytes - 1
		_, err := st.ReadHistoryPage(ctx, sid, 0, 10)
		if !errors.Is(err, session.ErrArchiveTooLarge) || !errors.Is(err, session.ErrArchiveUnavailable) {
			t.Fatalf("declared oversized err = %v, want ErrArchiveTooLarge+ErrArchiveUnavailable", err)
		}
		// 恢复上限但把底层对象替换为超过硬上限的载荷，防止 manifest 虚报小尺寸引发 OOM。
		st.MaxArchiveSegmentBytes = seg.SizeBytes + 4
		blobs.data[seg.BlobKey] = bytes.Repeat([]byte("A"), int(seg.SizeBytes+16))
		_, err = st.ReadHistoryPage(ctx, sid, 0, 10)
		if !errors.Is(err, session.ErrArchiveTooLarge) || !errors.Is(err, session.ErrArchiveUnavailable) {
			t.Fatalf("actual oversized err = %v, want ErrArchiveTooLarge+ErrArchiveUnavailable", err)
		}
	})

	t.Run("remote_unavailable_is_unavailable_not_corrupt", func(t *testing.T) {
		blobs := &customErrBlobStore{data: map[string][]byte{}}
		st, _, sid, _ := seedArchiveStore(t, blobs)
		blobs.getErr = errors.New("s3 timeout")
		_, err := st.ReadHistoryPage(ctx, sid, 0, 10)
		if !errors.Is(err, session.ErrArchiveUnavailable) || errors.Is(err, session.ErrArchiveCorrupt) || errors.Is(err, session.ErrArchiveTooLarge) {
			t.Fatalf("remote unavailable err = %v, want plain ErrArchiveUnavailable", err)
		}
	})

	t.Run("purge_idempotent_when_blob_delete_returns_not_found", func(t *testing.T) {
		blobs := &customErrBlobStore{data: map[string][]byte{}}
		st, _, sid, manifest := seedArchiveStore(t, blobs)
		delete(blobs.data, manifest.Segments[0].BlobKey)
		// 首次 Purge：Blob 已缺失返回 blob.ErrNotFound，应幂等收敛并清理清单。
		if err := st.PurgeArchive(ctx, sid); err != nil {
			t.Fatalf("first PurgeArchive with missing blob = %v, want nil", err)
		}
		// 再次 Purge：同样幂等成功。
		if err := st.PurgeArchive(ctx, sid); err != nil {
			t.Fatalf("second PurgeArchive = %v, want nil", err)
		}
		// 模拟经 server.spiBlobStoreAdapter 包装返回 artifact.ErrNotFound 时同样收敛。
		blobs2 := &customErrBlobStore{data: map[string][]byte{}}
		st2, _, sid2, _ := seedArchiveStore(t, blobs2)
		blobs2.deleteErr = artifact.ErrNotFound
		if err := st2.PurgeArchive(ctx, sid2); err != nil {
			t.Fatalf("PurgeArchive with artifact.ErrNotFound = %v, want nil", err)
		}
	})
}
