package artifact

import (
	"bytes"
	"context"
	"io"
	"sync"

	spiblob "github.com/ruipengliu/yanshi/spi/blob"
)

// MemBlobs 是 BlobStore 的进程内实现，用于测试与模拟。
type MemBlobs struct {
	mu sync.Mutex
	m  map[string][]byte
}

func NewMemBlobs() *MemBlobs { return &MemBlobs{m: map[string][]byte{}} }

func (s *MemBlobs) Put(_ context.Context, key string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[key] = b
	return nil
}

func (s *MemBlobs) Get(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.m[key]
	if !ok {
		return nil, spiblob.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (s *MemBlobs) Copy(_ context.Context, src, dst string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.m[src]
	if !ok {
		return spiblob.ErrNotFound
	}
	s.m[dst] = bytes.Clone(b)
	return nil
}

func (s *MemBlobs) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, key)
	return nil
}
