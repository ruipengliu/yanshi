package app

import (
	"context"

	"yanshi/internal/modelgw/modelstream"
	"yanshi/internal/shard"
)

type routedModelStreams struct{ r *storeRouter }

var _ modelstream.Store = routedModelStreams{}

func (x routedModelStreams) Update(ctx context.Context, key modelstream.Key, change modelstream.Change) (modelstream.Record, error) {
	s, err := x.r.pick(ctx, shard.SessionData, key.SessionID)
	if err != nil {
		return modelstream.Record{}, err
	}
	return s.ModelStreams.Update(ctx, key, change)
}

func (x routedModelStreams) Get(ctx context.Context, key modelstream.Key) (modelstream.Record, error) {
	s, err := x.r.pick(ctx, shard.SessionData, key.SessionID)
	if err != nil {
		return modelstream.Record{}, err
	}
	return s.ModelStreams.Get(ctx, key)
}

func (x routedModelStreams) Due(ctx context.Context, limit int) ([]modelstream.Record, error) {
	batches, err := collect(ctx, x.r, "model_streams.due", false, func(ctx context.Context, s *Stores) ([]modelstream.Record, error) {
		return s.ModelStreams.Due(ctx, limit)
	})
	var rows []modelstream.Record
	for _, batch := range batches {
		rows = append(rows, batch...)
	}
	return rows, err
}

func (x routedModelStreams) DeleteSession(ctx context.Context, sid string) error {
	s, err := x.r.pick(ctx, shard.SessionData, sid)
	if err != nil {
		return err
	}
	return s.ModelStreams.DeleteSession(ctx, sid)
}

func (x routedModelStreams) HasSession(ctx context.Context, sid string) (bool, error) {
	s, err := x.r.pick(ctx, shard.SessionData, sid)
	if err != nil {
		return false, err
	}
	return s.ModelStreams.HasSession(ctx, sid)
}

func (x routedModelStreams) Subscribe(ctx context.Context, sid string) (<-chan struct{}, func()) {
	s, err := x.r.pick(ctx, shard.SessionData, sid)
	if err != nil {
		// 未能订阅时，owner 能在续租时重查取消记录。
		return nil, func() {}
	}
	return s.ModelStreams.Subscribe(ctx, sid)
}
