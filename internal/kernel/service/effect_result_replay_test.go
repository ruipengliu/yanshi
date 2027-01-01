package service_test

import (
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestEffectResultReplay(t *testing.T) {
	s, sid, _ := executionService(t)
	a := &artifact.Service{Meta: memstore.New(memstore.Options{}).CoreStores().ArtifactMeta, Blobs: artifact.NewMemBlobs(),
		IDs: s.Store.IDs, Clock: s.Store.Clock, Deletions: s.Deletions}
	s.Artifacts = a
	// 回执写入后、提交证据前退出。重建服务后并发重放同一份结果。
	type result struct {
		ref, digest string
		err         error
	}
	write := func(value string) result {
		ref, digest, _, err := s.StoreEffectResultArtifact(t.Context(), sid, "effect", 1, &v1.EffectResultBody{Content: testTextBlocks(value)})
		return result{ref, digest, err}
	}
	const n = 12
	results := make(chan result, n)
	for range n {
		go func() { results <- write("one") }()
	}
	want := <-results
	if want.err != nil || want.ref == "" {
		t.Fatal(want)
	}
	for range n - 1 {
		if got := <-results; got != want {
			t.Errorf("replay = %v, want %v", got, want)
		}
	}
	restarted := *a
	s.Artifacts = &restarted
	if got := write("one"); got != want {
		t.Errorf("restart = %v, want %v", got, want)
	}
	if got := write("two"); got.err != nil || got.ref == want.ref || got.digest == want.digest {
		t.Errorf("distinct evidence = %v", got)
	}
	if all, err := a.List(t.Context(), sid); err != nil || len(all) != 2 {
		t.Fatalf("artifacts = %d, err = %v", len(all), err)
	}
}
