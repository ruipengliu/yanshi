package lifecycle_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/lifecycletest"
)

func TestMemIndex(t *testing.T) {
	lifecycletest.RunIndex(t, func(*testing.T) lifecycle.Index { return lifecycle.NewMemIndex() })
}

func TestMemDeletions(t *testing.T) {
	lifecycletest.RunDeletions(t, func(*testing.T) lifecycle.Deletions { return lifecycle.NewMemDeletions() })
}

func TestMemStableDeletion(t *testing.T) {
	lifecycletest.RunStableDeletion(t, lifecycle.NewMemIndex(), lifecycle.NewMemDeletions())
}
