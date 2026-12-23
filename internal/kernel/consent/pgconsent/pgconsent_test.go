package pgconsent_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/consent/consenttest"
	"github.com/ruipengliu/yanshi/internal/kernel/consent/pgconsent"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestStore(t *testing.T) {
	consenttest.Run(t, func(t *testing.T) consent.Store {
		pool, _ := pgtest.Fresh(t)
		return pgconsent.Store{Pool: pool}
	})
}
