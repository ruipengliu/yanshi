// Package replay 对授权的不可变事件前缀做只读归约。
package replay

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type Cut struct {
	SessionID  string `json:"session_id"`
	ThroughSeq uint64 `json:"through_seq"`
}

type SkipReason string

const (
	Deleted             SkipReason = "deleted"
	Revoked             SkipReason = "revoked"
	OriginalUnavailable SkipReason = "original_unavailable"
)

func (r SkipReason) Valid() bool {
	return r == "" || r == Deleted || r == Revoked || r == OriginalUnavailable
}

// Source 只提供读权。Access 须检查授权、删除、期限及当前来源撤权，且在这些屏障不可确认时返回错误。
type Source interface {
	Access(context.Context, Cut) (SkipReason, error)
	Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error)
}

type Result struct {
	State *session.State
	Skip  SkipReason
}

func Replay(ctx context.Context, src Source, cut Cut) (Result, error) {
	events, skip, err := readPrefix(ctx, src, cut)
	if err != nil || skip != "" {
		return Result{Skip: skip}, err
	}
	st, reduceErr := session.Reduce(events)
	if skip, err = access(ctx, src, cut); err != nil || skip != "" {
		return Result{Skip: skip}, err
	}
	return Result{State: st}, reduceErr
}

func access(ctx context.Context, src Source, cut Cut) (SkipReason, error) {
	reason, err := src.Access(ctx, cut)
	if !reason.Valid() {
		return "", errors.New("replay: invalid access decision")
	}
	return reason, err
}

func readPrefix(ctx context.Context, src Source, cut Cut) ([]*v2.Event, SkipReason, error) {
	if src == nil || cut.SessionID == "" || cut.ThroughSeq == 0 {
		return nil, "", errors.New("replay: session ID and positive through_seq are required")
	}
	if skip, err := access(ctx, src, cut); err != nil || skip != "" {
		return nil, skip, err
	}
	var events []*v2.Event
	for after := uint64(0); after < cut.ThroughSeq; {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		limit := int(min(cut.ThroughSeq-after, 512))
		page, err := src.Read(ctx, cut.SessionID, after, limit)
		if err != nil {
			return nil, "", err
		}
		if len(page) == 0 {
			// 读取中可能已经擦除。优先保存屏障给出的具体原因。
			if skip, err := access(ctx, src, cut); err != nil || skip != "" {
				return nil, skip, err
			}
			return nil, OriginalUnavailable, nil
		}
		if len(page) > limit {
			return nil, "", errors.New("replay: source returned more events than requested")
		}
		for _, e := range page {
			after++
			if e.GetSessionId() != cut.SessionID || e.GetSeq() != after {
				return nil, "", fmt.Errorf("replay: invalid event at seq %d", after)
			}
			events = append(events, proto.CloneOf(e))
		}
	}
	if skip, err := access(ctx, src, cut); err != nil || skip != "" {
		return nil, skip, err
	}
	return events, "", nil
}
