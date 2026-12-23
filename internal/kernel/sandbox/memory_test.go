package sandbox_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/sandboxtest"
)

func TestMemActivity(t *testing.T) {
	sandboxtest.RunActivity(t, func(*testing.T) sandbox.Activity { return sandbox.NewMemActivity() })
}
