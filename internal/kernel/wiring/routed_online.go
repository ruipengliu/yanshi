package wiring

import (
	"context"

	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 普通在线调用的选片和存储操作共用一次超时，归属校验仍由底层负责。
// 长等待沿用调用方的期限，无上下文的沙箱账本也单独选片。
func routeErr(ctx context.Context, r *storeRouter, kind shard.Kind, key string, call func(context.Context, *Stores) error) error {
	ctx, cancel := r.attempt(ctx)
	defer cancel()
	s, err := r.pick(ctx, kind, key)
	if err != nil {
		return err
	}
	return call(ctx, s)
}

func routeValue[T any](ctx context.Context, r *storeRouter, kind shard.Kind, key string, call func(context.Context, *Stores) (T, error)) (T, error) {
	ctx, cancel := r.attempt(ctx)
	defer cancel()
	s, err := r.pick(ctx, kind, key)
	if err != nil {
		var zero T
		return zero, err
	}
	return call(ctx, s)
}

func routePair[T, U any](ctx context.Context, r *storeRouter, kind shard.Kind, key string, call func(context.Context, *Stores) (T, U, error)) (T, U, error) {
	ctx, cancel := r.attempt(ctx)
	defer cancel()
	s, err := r.pick(ctx, kind, key)
	if err != nil {
		var first T
		var second U
		return first, second, err
	}
	return call(ctx, s)
}
