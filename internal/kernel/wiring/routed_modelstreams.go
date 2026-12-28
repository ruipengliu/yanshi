package wiring

import (
	"context"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type routedModelStreams struct{ r *storeRouter }

var _ modelstream.Store = routedModelStreams{}
var _ modelstream.Pruner = routedModelStreams{}

func (x routedModelStreams) Update(ctx context.Context, key modelstream.Key, change modelstream.Change) (modelstream.Record, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (modelstream.Record, error) {
		return s.ModelStreams.Update(ctx, key, change)
	})
}

func (x routedModelStreams) Get(ctx context.Context, key modelstream.Key) (modelstream.Record, error) {
	return routeValue(ctx, x.r, shard.SessionData, key.SessionID, func(ctx context.Context, s *Stores) (modelstream.Record, error) {
		return s.ModelStreams.Get(ctx, key)
	})
}

func (x routedModelStreams) Due(ctx context.Context, limit int) ([]modelstream.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	batches, err := collect(ctx, x.r, "model_streams.due", false, func(ctx context.Context, s *Stores) ([]modelstream.Record, error) {
		return s.ModelStreams.Due(ctx, limit)
	})
	// 各片分别限批后，仍需遵守整次扫描的两类上限。先交付到期租约。
	rows := appendStreamBatch(nil, batches, limit, func(r modelstream.Record) bool {
		return r.Status == modelstream.Active
	})
	rows = appendStreamBatch(rows, batches, limit, func(r modelstream.Record) bool {
		return r.Status != modelstream.Active && r.Usage != nil
	})
	return rows, err
}

// collect 已轮转起始分片。每轮每片取一条，两类独立推进，避免积压的分片
// 占满全部名额。只复制切片头，不改另一类扫描将要读取的记录。
func appendStreamBatch(rows []modelstream.Record, batches [][]modelstream.Record, limit int, match func(modelstream.Record) bool) []modelstream.Record {
	remaining := slices.Clone(batches)
	for {
		before := len(rows)
		for i, batch := range remaining {
			j := slices.IndexFunc(batch, match)
			if j < 0 {
				remaining[i] = nil
				continue
			}
			rows = append(rows, batch[j])
			remaining[i] = batch[j+1:]
			limit--
			if limit == 0 {
				return rows
			}
		}
		if len(rows) == before {
			return rows
		}
	}
}

func (x routedModelStreams) DeleteSession(ctx context.Context, sid string) error {
	return routeErr(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) error {
		return s.ModelStreams.DeleteSession(ctx, sid)
	})
}

func (x routedModelStreams) HasSession(ctx context.Context, sid string) (bool, error) {
	return routeValue(ctx, x.r, shard.SessionData, sid, func(ctx context.Context, s *Stores) (bool, error) {
		return s.ModelStreams.HasSession(ctx, sid)
	})
}

func (x routedModelStreams) Subscribe(ctx context.Context, sid string) (<-chan struct{}, func()) {
	s, err := x.r.pick(ctx, shard.SessionData, sid)
	if err != nil {
		// 未能订阅时，owner 能在续租时重查取消记录。
		return nil, func() {}
	}
	return s.ModelStreams.Subscribe(ctx, sid)
}

func (x routedModelStreams) PruneSettled(ctx context.Context, ephemeralBefore, generationBefore time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	parts, err := collect(ctx, x.r, "model_streams.prune", false, func(ctx context.Context, s *Stores) (int, error) {
		p, ok := s.ModelStreams.(modelstream.Pruner)
		if !ok {
			return 0, nil
		}
		return p.PruneSettled(ctx, ephemeralBefore, generationBefore, limit)
	})
	var total int
	for _, n := range parts {
		total += n
	}
	return total, err
}
