package pgxinli_test

import (
	"testing"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/xinli"
	"yanshi/internal/xinli/pgxinli"
	"yanshi/internal/xinli/xinlitest"
)

func TestStore(t *testing.T) {
	xinlitest.Run(t, func(t *testing.T) xinli.Store {
		pool, _ := pgtest.Fresh(t)
		return pgxinli.Store{Pool: pool}
	})
}
