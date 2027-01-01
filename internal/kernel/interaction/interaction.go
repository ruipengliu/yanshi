// Package interaction 从不可变日志派生纯 v1 交互的开启、消费及失效位置。
package interaction

import (
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	ErrNotReady error = spi.NewError("interaction_index_not_ready", "interaction index not ready", storage.ErrNotReady)
	ErrGap      error = spi.NewError("interaction_index_gap", "interaction index: non-contiguous backfill", storage.ErrGap)
)

type (
	Row     = storage.InteractionRecord
	Store   = storage.InteractionIndexStore
	Changes = storage.InteractionChanges
)

// RequiresWatermark 报告该批追加是否要在提交时完成旧交互的失效。
func RequiresWatermark(events []*v1.Event) bool {
	return storage.InteractionRequiresWatermark(events)
}

// Apply 解释交互生命周期事件（InteractionOpened、InteractionResponded、取消、重答与关闭）。
func Apply(changes Changes, seq uint64, e *v1.Event) {
	storage.ApplyInteractionEvent(changes, seq, e)
}

func ValidatePage(sid string, after uint64, events []*v1.Event) error {
	err := storage.ValidateEventPage(sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return ErrGap
	}
	return err
}
