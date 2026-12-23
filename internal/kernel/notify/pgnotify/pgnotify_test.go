package pgnotify_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/notify/notifytest"
	"github.com/ruipengliu/yanshi/internal/kernel/notify/pgnotify"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestRegistry(t *testing.T) {
	notifytest.Run(t, func(t *testing.T) notify.Registry {
		pool, _ := pgtest.Fresh(t)
		return pgnotify.Registry{Pool: pool}
	})
}
