package artifact_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type deletingBlobs struct {
	artifact.BlobStore
	deletions lifecycle.Deletions
	sid, id   string
}

func (b *deletingBlobs) Put(ctx context.Context, id string, r io.Reader) error {
	if err := b.BlobStore.Put(ctx, id, r); err != nil {
		return err
	}
	b.id = id
	_, err := b.deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: b.sid, Reason: "end_user", RequestedAt: time.Now()})
	return err
}

func TestImmutableArtifact(t *testing.T) {
	for _, name := range []string{"fs", "pg-fs"} {
		t.Run(name, func(t *testing.T) {
			s := service(t, 32)
			if name == "pg-fs" {
				pool, _ := pgtest.Fresh(t)
				s.Meta = pgartifact.Meta{Pool: pool}
			}
			ctx := t.Context()
			sid, err := s.IDs.Session("user")
			if err != nil {
				t.Fatal(err)
			}
			s.Deletions = memstore.New(memstore.Options{}).CoreStores().Deletions
			defer func() {
				if err := s.DeleteSession(ctx, sid); err != nil {
					t.Error(err)
				}
			}()
			put := func(value string) (*artifact.Meta, error) {
				return s.PutImmutable(ctx, sid, "result.txt", "text/plain", []byte(value))
			}
			var wg sync.WaitGroup
			for range 6 {
				wg.Go(func() {
					if _, err := put("result"); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			list, err := s.List(ctx, sid)
			if err != nil || len(list) != 1 {
				t.Fatalf("got %d artifacts, err=%v", len(list), err)
			}
			_, r, err := s.Open(ctx, sid, list[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(r)
			r.Close()
			if err != nil || string(body) != "result" {
				t.Fatal("并发写入破坏工件", err)
			}
			// 模拟对象写入后、登记元数据前 Session 被删除。
			b := &deletingBlobs{BlobStore: s.Blobs, deletions: s.Deletions, sid: sid}
			s.Blobs = b
			if _, err := put("second"); !errors.Is(err, artifact.ErrNotFound) {
				t.Fatal("未拒绝删除中的写入", err)
			}
			if _, err := s.Meta.Get(ctx, sid, b.id); !errors.Is(err, artifact.ErrNotFound) {
				t.Fatal("元数据未撤回", err)
			}
			if r, err := s.Blobs.Get(ctx, b.id); err == nil {
				r.Close()
				t.Fatal("对象未撤回")
			} else if !errors.Is(err, artifact.ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := put("result"); !errors.Is(err, artifact.ErrNotFound) {
				t.Fatal("墓碑后允许重放", err)
			}
		})
	}
}
