// Package artifacttest 是 artifact.BlobStore 与 artifact.MetaStore 实现的一致性测试套件。
package artifacttest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
)

func RunBlob(t *testing.T, newStore func(t *testing.T) artifact.BlobStore) {
	ctx := context.Background()
	t.Run("PutGetDelete", func(t *testing.T) {
		s := newStore(t)
		data := bytes.Repeat([]byte("yanshi"), 100000) // 600KB，跨越缓冲区
		if err := s.Put(ctx, "k1", bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		rc, err := s.Get(ctx, "k1")
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("read back %d bytes, err %v", len(got), err)
		}
		if err := s.Delete(ctx, "k1"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get(ctx, "k1"); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatalf("get after delete err = %v", err)
		}
		if err := s.Delete(ctx, "k1"); err != nil {
			t.Fatalf("delete missing err = %v", err)
		}
	})
	t.Run("MissingIsNotFound", func(t *testing.T) {
		if _, err := newStore(t).Get(ctx, "nope"); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("Copy", func(t *testing.T) {
		s := newStore(t)
		data := bytes.Repeat([]byte("copy"), 50000)
		if err := s.Put(ctx, "c1", bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		if err := s.Copy(ctx, "c1", "c2"); err != nil {
			t.Fatal(err)
		}
		// 两份互不影响：删除来源后副本仍在。
		if err := s.Delete(ctx, "c1"); err != nil {
			t.Fatal(err)
		}
		rc, err := s.Get(ctx, "c2")
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("copy read back %d bytes, err %v", len(got), err)
		}
		if err := s.Copy(ctx, "c1", "c3"); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatalf("copy of missing err = %v", err)
		}
		if _, err := s.Get(ctx, "c3"); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatalf("failed copy left dst: %v", err)
		}
	})
	t.Run("FailedPutLeavesNothing", func(t *testing.T) {
		s := newStore(t)
		err := s.Put(ctx, "k2", io.MultiReader(strings.NewReader("partial"), errReader{}))
		if err == nil {
			t.Fatal("put with failing reader succeeded")
		}
		if rc, err := s.Get(ctx, "k2"); err == nil {
			b, _ := io.ReadAll(rc)
			_ = rc.Close()
			t.Fatalf("partial object visible: %q", b)
		}
	})
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

func RunMeta(t *testing.T, newStore func(t *testing.T) artifact.MetaStore) {
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Session 与工件 ID 都须带版本，存储按其中的槽位定位。
	const (
		s1    = "ses_v1_000_000_s1"
		s2    = "ses_v1_000_000_s2"
		artA  = "art_v1_000_a"
		artB  = "art_v1_000_b"
		artZZ = "art_v1_000_zz"
	)
	t.Run("BlockSession", func(t *testing.T) {
		s := newStore(t)
		for _, m := range []*artifact.Meta{
			{ID: artA, SessionID: s1, CreatedAt: t0},
			{ID: artB, SessionID: s2, CreatedAt: t0},
			{ID: artZZ, SessionID: s1, CreatedAt: t0, PurgeState: artifact.PurgePurged},
		} {
			if err := s.Create(ctx, m); err != nil {
				t.Fatal(err)
			}
		}
		for _, at := range []time.Time{t0, t0.Add(time.Hour)} {
			if err := s.BlockSession(ctx, s1, at); err != nil {
				t.Fatal(err)
			}
		}
		list, err := s.List(ctx, s1)
		if err != nil || len(list) != 2 || list[0].PurgeState != artifact.PurgeBlocked || !list[0].BlockedAt.Equal(t0) ||
			list[1].PurgeState != artifact.PurgePurged {
			t.Fatalf("cleanup metadata = %+v, %v", list, err)
		}
		m, err := s.Lookup(ctx, artA)
		if err != nil || m.PurgeState != artifact.PurgeBlocked || !m.BlockedAt.Equal(t0) {
			t.Fatalf("blocked metadata = %+v, %v", m, err)
		}
		m, err = s.Get(ctx, s2, artB)
		if err != nil || m.PurgeState != artifact.PurgeActive || !m.BlockedAt.IsZero() {
			t.Fatalf("foreign metadata = %+v, %v", m, err)
		}
	})

	t.Run("CreateGetList", func(t *testing.T) {
		s := newStore(t)
		for i, tok := range []string{"b", "a", "c"} {
			sid := s1
			if tok == "c" {
				sid = s2
			}
			if err := s.Create(ctx, &artifact.Meta{ID: "art_v1_000_" + tok, SessionID: sid, Name: tok + ".txt", MimeType: "text/plain",
				Size: int64(i), SHA256: "h" + tok, CreatedAt: t0.Add(time.Duration(i) * time.Second)}); err != nil {
				t.Fatal(err)
			}
		}
		m, err := s.Get(ctx, s1, artA)
		if err != nil || m.Name != "a.txt" || m.Size != 1 || m.SHA256 != "ha" || !m.CreatedAt.Equal(t0.Add(time.Second)) {
			t.Fatalf("get = %+v, %v", m, err)
		}
		// 路由到同一库仍不构成归属：错误 Session 既读不到，也不能删除元数据。
		if _, err := s.Get(ctx, s2, artA); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatalf("foreign get: %v", err)
		}
		if err := s.Delete(ctx, s2, artA); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get(ctx, s1, artA); err != nil {
			t.Fatalf("foreign delete removed owner data: %v", err)
		}
		if row, err := s.Lookup(ctx, artA); err != nil || row.SessionID != s1 {
			t.Fatalf("lookup: %+v, %v", row, err)
		}
		list, err := s.List(ctx, s1)
		if err != nil || len(list) != 2 || list[0].ID != artB || list[1].ID != artA {
			t.Fatalf("list = %+v, %v", list, err)
		}
		if _, err := s.Get(ctx, s1, artZZ); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatalf("missing err = %v", err)
		}
		if err := s.Delete(ctx, s1, artA); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Get(ctx, s1, artA); !errors.Is(err, artifact.ErrNotFound) {
			t.Fatal("deleted meta still present")
		}
		if list, _ := s.List(ctx, s1); len(list) != 1 {
			t.Fatalf("list after delete = %d", len(list))
		}
		if err := s.Delete(ctx, s1, artA); err != nil {
			t.Fatalf("delete is not idempotent: %v", err)
		}
	})
}
