package eventlog

import (
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	// ErrInputIndexGap 表示输入索引回填页存在序号缺口或归属错误。
	ErrInputIndexGap error = spi.NewError("input_index_gap", "input index: non-contiguous backfill", storage.ErrGap)
	// ErrInputIndexNotReady 表示输入接受索引尚未追平请求的日志序号。
	ErrInputIndexNotReady error = spi.NewError("input_index_not_ready", "input acceptance index not ready", storage.ErrNotReady)
	// ErrInteractionIndexNotReady 表示交互索引尚未追平请求的日志序号。
	ErrInteractionIndexNotReady error = spi.NewError("interaction_index_not_ready", "interaction index not ready", storage.ErrNotReady)
	// ErrInteractionIndexGap 表示交互索引回填页存在序号缺口或归属错误。
	ErrInteractionIndexGap error = spi.NewError("interaction_index_gap", "interaction index: non-contiguous backfill", storage.ErrGap)
)

type (
	InputAcceptance       = storage.InputAcceptance
	InputIndexState       = storage.InputIndexState
	InputIndexStore       = storage.InputIndexStore
	InteractionRecord     = storage.InteractionRecord
	InteractionIndexStore = storage.InteractionIndexStore
	InteractionChanges    = storage.InteractionChanges
)

// ExtractInputAcceptance 按日志分配的序号推进输入索引水位。
func ExtractInputAcceptance(st InputIndexState, sid string, seq uint64, e *v1.Event) (InputIndexState, *InputAcceptance) {
	return storage.ExtractInputAcceptance(st, sid, seq, e)
}

// ApplyInputPage 归约一页新增事件，允许已提交的回填页重试。
func ApplyInputPage(st InputIndexState, sid string, after uint64, events []*v1.Event) (InputIndexState, []InputAcceptance, error) {
	next, rows, err := storage.ApplyInputPage(st, sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return next, nil, ErrInputIndexGap
	}
	return next, rows, err
}

// ValidateInputPage 防止水位跳过缺失事件或接收错误 Session 的历史。
func ValidateInputPage(sid string, after uint64, events []*v1.Event) error {
	err := storage.ValidateEventPage(sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return ErrInputIndexGap
	}
	return err
}

// InteractionRequiresWatermark 报告该批追加是否要在提交时完成旧交互的失效。
func InteractionRequiresWatermark(events []*v1.Event) bool {
	return storage.InteractionRequiresWatermark(events)
}

// ApplyInteractionEvent 解释交互生命周期事件。
func ApplyInteractionEvent(changes InteractionChanges, seq uint64, e *v1.Event) {
	storage.ApplyInteractionEvent(changes, seq, e)
}

// ValidateInteractionPage 校验交互索引回填页的连续性与归属。
func ValidateInteractionPage(sid string, after uint64, events []*v1.Event) error {
	err := storage.ValidateEventPage(sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return ErrInteractionIndexGap
	}
	return err
}
