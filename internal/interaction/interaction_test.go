package interaction_test

import (
	"testing"

	"yanshi/internal/interaction"
	"yanshi/internal/interaction/interactiontest"
	"yanshi/internal/interaction/pginteraction"
	"yanshi/internal/pg/pgtest"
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
