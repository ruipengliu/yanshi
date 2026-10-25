package xinli_test

import (
	"testing"
	"yanshi/internal/xinli"
	"yanshi/internal/xinli/xinlitest"
)

func TestMemoryStore(t *testing.T) {
	xinlitest.Run(t, func(*testing.T) xinli.Store { return xinli.NewMemStore() })
}
