// Package inputindex 按 Session 索引从事件日志重建的输入接受记录。
package inputindex

import (
	"errors"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	ErrGap      error = spi.NewError("input_index_gap", "input index: non-contiguous backfill", storage.ErrGap)
	ErrNotReady error = spi.NewError("input_index_not_ready", "input acceptance index not ready", storage.ErrNotReady)
)

type (
	Acceptance = storage.InputAcceptance
	IndexState = storage.InputIndexState
	Store      = storage.InputIndexStore
)

// Extract 按日志分配的序号推进水位。PG 直到提交成功才为调用方的事件填入这些序号。
func Extract(st IndexState, sid string, seq uint64, e *v1.Event) (IndexState, *Acceptance) {
	return storage.ExtractInputAcceptance(st, sid, seq, e)
}

// ApplyPage 归约一页新增事件，允许已提交的回填页重试。
func ApplyPage(st IndexState, sid string, after uint64, events []*v1.Event) (IndexState, []Acceptance, error) {
	next, rows, err := storage.ApplyInputPage(st, sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return next, nil, ErrGap
	}
	return next, rows, err
}

// ValidatePage 防止水位跳过缺失事件或接收错误 Session 的历史。
func ValidatePage(sid string, after uint64, events []*v1.Event) error {
	err := storage.ValidateEventPage(sid, after, events)
	if errors.Is(err, storage.ErrGap) {
		return ErrGap
	}
	return err
}
