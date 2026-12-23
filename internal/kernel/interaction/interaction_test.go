package interaction_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/interactiontest"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestConsistency(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		interactiontest.Run(t, func(*testing.T) interaction.Store { return interaction.NewMem() })
	})
	t.Run("postgres", func(t *testing.T) {
		interactiontest.Run(t, func(t *testing.T) interaction.Store {
			pool, _ := pgtest.Fresh(t)
			return pginteraction.Store{Pool: pool}
		})
	})
}
