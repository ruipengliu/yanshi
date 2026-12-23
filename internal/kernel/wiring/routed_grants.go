package wiring

import (
	"context"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type routedGrants struct{ r *storeRouter }

func (x routedGrants) Create(ctx context.Context, g *grant.Grant) error {
	ctx, cancel := x.r.attempt(ctx)
	defer cancel()
	s, err := x.r.pick(ctx, shard.EndUser, g.EndUser)
	if err != nil {
		return err
	}
	return s.Grants.Create(ctx, g)
}

func (x routedGrants) Get(ctx context.Context, endUser, id string) (*grant.Grant, error) {
	ctx, cancel := x.r.attempt(ctx)
	defer cancel()
	s, err := x.r.pick(ctx, shard.EndUser, endUser)
	if err != nil {
		return nil, err
	}
	return s.Grants.Get(ctx, endUser, id)
}

func (x routedGrants) Revoke(ctx context.Context, endUser, id string, at time.Time) error {
	ctx, cancel := x.r.attempt(ctx)
	defer cancel()
	s, err := x.r.pick(ctx, shard.EndUser, endUser)
	if err != nil {
		return err
	}
	return s.Grants.Revoke(ctx, endUser, id, at)
}

func (x routedGrants) List(ctx context.Context, endUser, businessLine string) ([]*grant.Grant, error) {
	ctx, cancel := x.r.attempt(ctx)
	defer cancel()
	s, err := x.r.pick(ctx, shard.EndUser, endUser)
	if err != nil {
		return nil, err
	}
	return s.Grants.List(ctx, endUser, businessLine)
}

func (x routedGrants) ToReader(ctx context.Context, endUser, to string) ([]*grant.Grant, error) {
	ctx, cancel := x.r.attempt(ctx)
	defer cancel()
	s, err := x.r.pick(ctx, shard.EndUser, endUser)
	if err != nil {
		return nil, err
	}
	return s.Grants.ToReader(ctx, endUser, to)
}

func (x routedGrants) DeleteBusinessLine(ctx context.Context, endUser, businessLine string) error {
	ctx, cancel := x.r.attempt(ctx)
	defer cancel()
	s, err := x.r.pick(ctx, shard.EndUser, endUser)
	if err != nil {
		return err
	}
	return s.Grants.DeleteBusinessLine(ctx, endUser, businessLine)
}
