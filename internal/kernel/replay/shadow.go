package replay

import (
	"context"
	"errors"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

var (
	ErrOriginalUnavailable = errors.New("replay: original unavailable")
	ErrVersionIncompatible = errors.New("replay: build cannot interpret this sample")
)

// Observe 用本构建的归约器处理固定前缀，再交给只读观察器。发布对照使用不同构建各自的结果。
func Observe(ctx context.Context, src Source, cut Cut, inspect func(*session.State, []*v2.Event) error) (SkipReason, error) {
	events, skip, err := readPrefix(ctx, src, cut)
	if err != nil || skip != "" {
		return skip, err
	}
	st, err := session.Reduce(events)
	var inspectErr error
	if err != nil {
		inspectErr = ErrVersionIncompatible
	} else {
		inspectErr = inspect(st, events)
	}
	if skip, err := access(ctx, src, cut); err != nil || skip != "" {
		return skip, err
	}
	if errors.Is(inspectErr, ErrOriginalUnavailable) {
		return OriginalUnavailable, nil
	}
	return "", inspectErr
}

type Difference string

const (
	InputReceipts Difference = "input_receipts"
	Waiting       Difference = "waiting"
	Invalidated   Difference = "invalidated"
	EffectAxes    Difference = "effect_axes"
	PublicFeed    Difference = "public_feed"
	ModelRequest  Difference = "model_request"
	OutboxIDs     Difference = "outbox_ids"
	Version       Difference = "version_incompatible"
	SourceStatus  Difference = "source_status"
)
