package artifact_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/artifacttest"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/s3blob"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestMemMeta(t *testing.T) {
	artifacttest.RunMeta(t, func(*testing.T) artifact.MetaStore { return artifact.NewMemMeta() })
}

func TestPGMeta(t *testing.T) {
	artifacttest.RunMeta(t, func(t *testing.T) artifact.MetaStore {
		pool, _ := pgtest.Fresh(t)
		return pgartifact.Meta{Pool: pool}
	})
}

func TestMemBlobs(t *testing.T) {
	artifacttest.RunBlob(t, func(*testing.T) artifact.BlobStore { return artifact.NewMemBlobs() })
}

func TestFSBlob(t *testing.T) {
	artifacttest.RunBlob(t, func(t *testing.T) artifact.BlobStore { return fsblob.Store{Dir: t.TempDir()} })
}

// S3Config 返回测试用对象存储配置；未设置 YANSHI_TEST_S3 时跳过。
func s3Store(t *testing.T) artifact.BlobStore {
	endpoint := os.Getenv("YANSHI_TEST_S3")
	if endpoint == "" {
		t.Skip("YANSHI_TEST_S3 not set")
	}
	s, err := s3blob.New(context.Background(), s3blob.Config{
		Endpoint: endpoint, AccessKey: "yanshi", SecretKey: "yanshi-dev-secret", Bucket: "yanshi-test",
		Prefix: t.Name() + "/" + time.Now().Format("150405.000000") + "/",
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestS3Blob(t *testing.T) {
	artifacttest.RunBlob(t, s3Store)
}

func service(t *testing.T, max int64) *artifact.Service {
	return &artifact.Service{Meta: artifact.NewMemMeta(), Blobs: fsblob.Store{Dir: t.TempDir()},
		IDs: ids.Sequential("x"), Clock: clock.Real{}, MaxSize: max}
}

func TestServicePutOpen(t *testing.T) {
	s := service(t, 0)
	data := []byte("周一例会纪要")
	m, err := s.Put(context.Background(), "ses_v1_000_000_ses1", "../../notes.txt", "", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if m.Name != "notes.txt" || m.MimeType != "text/plain; charset=utf-8" || m.Size != int64(len(data)) || m.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("meta = %+v", m)
	}
	got, rc, err := s.Open(context.Background(), m.SessionID, m.ID)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(b, data) || got.ID != m.ID {
		t.Fatalf("open = %q", b)
	}
	if !strings.Contains(artifact.Describe(m.Block().GetMedia()), m.ID+": notes.txt") {
		t.Fatalf("describe = %s", artifact.Describe(m.Block().GetMedia()))
	}
}

func TestServiceRejectsOversize(t *testing.T) {
	s := service(t, 10)
	_, err := s.Put(context.Background(), "ses_v1_000_000_ses1", "big.bin", "", bytes.NewReader(make([]byte, 11)))
	if !errors.Is(err, artifact.ErrTooLarge) {
		t.Fatalf("err = %v", err)
	}
	if list, _ := s.List(context.Background(), "ses_v1_000_000_ses1"); len(list) != 0 {
		t.Fatalf("oversize artifact recorded: %+v", list)
	}
	if _, err := s.Put(context.Background(), "ses_v1_000_000_ses1", "ok.bin", "", bytes.NewReader(make([]byte, 10))); err != nil {
		t.Fatalf("exactly-at-limit err = %v", err)
	}
}

func TestServiceArtifactSlot(t *testing.T) {
	ctx := context.Background()
	sid, err := ids.Sequential("session").Session("u")
	if err != nil {
		t.Fatal(err)
	}
	for _, sessionID := range []string{sid} {
		s := service(t, 0)
		want, err := ids.SessionSlotOf(sessionID)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			m, err := s.Put(ctx, sessionID, "note.txt", "text/plain", strings.NewReader("data"))
			if err != nil {
				t.Fatal(err)
			}
			slot, err := ids.SlotOf(m.ID)
			if err != nil || slot != want || m.SessionID != sessionID {
				t.Fatalf("artifact %s: %d, %v; want %d", m.ID, slot, err, want)
			}
			id, ok := artifact.ParseURI(artifact.URI(m.ID))
			if !ok || id != m.ID {
				t.Fatalf("URI round trip: %s", m.ID)
			}
			_, rc, err := s.Open(ctx, sessionID, id)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(rc)
			rc.Close()
			if err != nil || string(data) != "data" {
				t.Fatalf("blob round trip: %q, %v", data, err)
			}
		}
	}
	s := service(t, 0)
	if _, err := s.Put(ctx, "ses_v1_100_000_x", "note.txt", "text/plain", strings.NewReader("data")); err == nil {
		t.Fatal("malformed Session accepted")
	}
	if rows, err := s.List(ctx, "ses_v1_100_000_x"); err != nil || len(rows) != 0 {
		t.Fatalf("malformed Session left metadata: %v, %v", rows, err)
	}
}

// 委托交接的复制：副本属于目标 Session、内容相同，重复复制返回同一份；来源必须属于声称的 Session；
// 目标 Session 已删除时撤回副本。
func TestServiceCopy(t *testing.T) {
	ctx := context.Background()
	s := service(t, 0)
	dels := lifecycle.NewMemDeletions()
	s.Deletions = dels
	const parent, child, other = "ses_v1_000_000_p", "ses_v1_001_000_c", "ses_v1_002_000_o"
	src, err := s.Put(ctx, parent, "report.pdf", "application/pdf", strings.NewReader("pdf bytes"))
	if err != nil {
		t.Fatal(err)
	}
	const dst = "art_v1_001_copy"
	m, err := s.Copy(ctx, parent, src.ID, child, dst)
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != dst || m.SessionID != child || m.Name != src.Name || m.MimeType != src.MimeType || m.Size != src.Size || m.SHA256 != src.SHA256 {
		t.Fatalf("copy meta = %+v, source %+v", m, src)
	}
	_, rc, err := s.Open(ctx, child, dst)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "pdf bytes" {
		t.Fatalf("copy content = %q", b)
	}
	if again, err := s.Copy(ctx, parent, src.ID, child, dst); err != nil || again.ID != dst || !again.CreatedAt.Equal(m.CreatedAt) {
		t.Fatalf("repeated copy = %+v, %v", again, err)
	}
	// 来源须属于声称的 Session：别的 Session 的工件与不存在的一样。
	if _, err := s.Copy(ctx, other, src.ID, child, "art_v1_001_copy2"); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("foreign source err = %v", err)
	}
	// 删除来源 Session 的工件不影响副本。
	if err := s.DeleteSession(ctx, parent); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Stat(ctx, child, dst); err != nil {
		t.Fatalf("copy gone with source: %v", err)
	}
	// 目标 Session 已有删除记录：先写后查撤回副本。
	src2, err := s.Put(ctx, other, "a.txt", "text/plain", strings.NewReader("a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: child, Reason: "end_user", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Copy(ctx, other, src2.ID, child, "art_v1_001_copy3"); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("copy into deleted session err = %v", err)
	}
	if _, err := s.Stat(ctx, child, "art_v1_001_copy3"); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("copy into deleted session left metadata: %v", err)
	}
}

func TestBlockedArtifactsAreHiddenUntilPurged(t *testing.T) {
	ctx := t.Context()
	s := service(t, 0)
	sid, err := s.IDs.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.Put(ctx, sid, "data.txt", "text/plain", strings.NewReader("test"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.BlockSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Stat(ctx, sid, m.ID); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blocked stat = %v", err)
	}
	if _, err := s.Lookup(ctx, m.ID); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blocked lookup = %v", err)
	}
	if _, r, err := s.Open(ctx, sid, m.ID); r != nil || !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blocked open = %v, %v", r, err)
	}
	if list, err := s.List(ctx, sid); err != nil || len(list) != 0 {
		t.Fatalf("blocked list = %v, %v", list, err)
	}
	if m, err := s.Meta.Get(ctx, sid, m.ID); err != nil || m.PurgeState != artifact.PurgeBlocked {
		t.Fatalf("cleanup metadata = %+v, %v", m, err)
	}
	if err := s.DeleteSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Blobs.Get(ctx, m.ID); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blob still present = %v", err)
	}
}

func TestExactSnapshotIsolation(t *testing.T) {
	ctx := t.Context()
	s := service(t, 0)
	const sid = "ses_v1_000_000_ses1"
	const other = "ses_v1_000_000_ses2"
	data := bytes.Repeat([]byte("工具原始参数"), 9000)
	ref, err := s.PutExactSnapshot(ctx, sid, data)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := s.PutExactSnapshot(ctx, sid, data); err != nil || again != ref {
		t.Fatal("同一快照重放未复用", err)
	}
	id, ok := artifact.ParseURI(ref)
	if !ok {
		t.Fatal("无效快照引用")
	}
	if visible, err := s.List(ctx, sid); err != nil || len(visible) != 0 {
		t.Fatal("快照出现在附件中", err)
	}
	if _, err := s.Stat(ctx, sid, id); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("可作为普通附件授权", err)
	}
	if _, err := s.Lookup(ctx, id); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("可查询快照元数据", err)
	}
	if _, _, err := s.Open(ctx, sid, id); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("可直接下载快照", err)
	}
	if _, err := s.Copy(ctx, sid, id, other, "copy"); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("可复制快照", err)
	}
	if _, err := s.ReadExactSnapshot(ctx, other, ref); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("跨会话读取成功", err)
	}
	if got, err := s.ReadExactSnapshot(ctx, sid, ref); err != nil || !bytes.Equal(data, got) {
		t.Fatal("恢复不完整", err)
	}
	if err := s.Blobs.Put(ctx, id, bytes.NewReader(bytes.Repeat([]byte("x"), len(data)))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadExactSnapshot(ctx, sid, ref); err == nil {
		t.Fatal("未识别快照损坏")
	}
	if err := s.BlockSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadExactSnapshot(ctx, sid, ref); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("封读后仍可恢复", err)
	}
}

func TestExactSnapshotOrigin(t *testing.T) {
	ctx := t.Context()
	s := service(t, 0)
	const sid = "ses_v1_000_000_ses1"
	const kind = "application/vnd.yanshi.exact-snapshot"
	for _, typ := range []string{kind, strings.ToUpper(kind) + "; charset=binary"} {
		if _, err := s.Put(ctx, sid, "exact-snapshot", typ, strings.NewReader("x")); err == nil {
			t.Error("普通上传伪造快照")
		}
	}
	if rows, err := s.Meta.List(ctx, sid); err != nil || len(rows) != 0 {
		t.Error("普通上传残留", err)
	}
	// 模拟旧存储中的同名同类型记录，其摘要和内容一致，但 ID 并非由内容派生。
	id := "art_v1_000_forged"
	if err := s.Meta.Create(ctx, &artifact.Meta{SessionID: sid, ID: id, Name: "exact-snapshot", MimeType: kind, Size: 1, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("x")))}); err != nil {
		t.Fatal(err)
	}
	if err := s.Blobs.Put(ctx, id, strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReadExactSnapshot(ctx, sid, artifact.URI(id)); err == nil {
		t.Fatal("错误接受普通 ID")
	}
}

type snapshotReadBlobs struct {
	artifact.BlobStore
	onRead func()
}

func (b snapshotReadBlobs) Get(ctx context.Context, id string) (io.ReadCloser, error) {
	r, err := b.BlobStore.Get(ctx, id)
	b.onRead()
	return r, err
}

func TestExactSnapshotDeletionDuringRead(t *testing.T) {
	ctx := t.Context()
	s := service(t, 0)
	s.Deletions = lifecycle.NewMemDeletions()
	const sid = "ses_v1_000_000_ses1"
	data := []byte("snapshot")
	ref, err := s.PutExactSnapshot(ctx, sid, data)
	if err != nil {
		t.Fatal(err)
	}
	s.Blobs = snapshotReadBlobs{s.Blobs, func() {
		if _, err := s.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, Reason: "end_user", RequestedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}}
	if got, err := s.ReadExactSnapshot(ctx, sid, ref); !errors.Is(err, artifact.ErrNotFound) || got != nil {
		t.Fatal("读取期间删除后仍返回内容", err)
	}
	if _, err := s.PutExactSnapshot(ctx, sid, data); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatal("删除后仍能重放写入", err)
	}
}

func TestMissingBlobStoreFailsClosed(t *testing.T) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_session"
	s := service(t, 0)
	upload := func() (*artifact.Meta, error) {
		return s.Put(ctx, sid, "file", "text/plain", strings.NewReader("input"))
	}
	m, err := upload()
	if err != nil {
		t.Fatal(err)
	}
	ref, err := s.PutExactSnapshot(ctx, sid, []byte("checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	// 只剩元数据可用。读写正文都应返回错误，清理必须先封读并保留待重试记录。
	store := s.Blobs
	s.Blobs = nil
	if got, err := upload(); got != nil || !errors.Is(err, artifact.ErrUnavailable) {
		t.Error("upload succeeded")
	}
	if got, err := s.PutExactSnapshot(ctx, sid, []byte("another")); got != "" || !errors.Is(err, artifact.ErrUnavailable) {
		t.Error("snapshot write succeeded")
	}
	if got, err := s.ReadExactSnapshot(ctx, sid, ref); got != nil || !errors.Is(err, artifact.ErrUnavailable) {
		t.Error("snapshot read succeeded")
	}
	if got, r, err := s.Open(ctx, sid, m.ID); r != nil || got != nil || !errors.Is(err, artifact.ErrUnavailable) {
		t.Error("attachment read succeeded")
	}
	if got, err := s.Copy(ctx, sid, m.ID, "ses_v1_000_000_dst", "art_v1_000_000_dst"); got != nil || !errors.Is(err, artifact.ErrUnavailable) {
		t.Error("copy succeeded")
	}
	if err := s.DeleteSession(ctx, sid); !errors.Is(err, artifact.ErrUnavailable) {
		t.Fatal("deletion was confirmed")
	}
	if got, err := s.Meta.Get(ctx, sid, m.ID); err != nil || got == nil || !got.Blocked() {
		t.Fatalf("missing cleanup record: %v", err)
	}
	s.Blobs = store
	if err := s.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if _, err := s.Meta.Get(ctx, sid, m.ID); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("metadata survived: %v", err)
	}
	if _, err := store.Get(ctx, m.ID); !errors.Is(err, artifact.ErrNotFound) {
		t.Fatalf("blob survived: %v", err)
	}
}
