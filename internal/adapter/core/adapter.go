// Package core 定义效果接收方的能力契约与审批验签入口。
package core

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type Adapter interface {
	Specs(ctx context.Context) ([]*v1.AdapterCapabilitySpec, error)
	Prepare(ctx context.Context, req *v1.PrepareRequest) (*v1.PrepareResponse, error)
	Dispatch(ctx context.Context, req *v1.DispatchRequest) (*v1.DispatchResponse, error)
	Reconcile(ctx context.Context, req *v1.ReconcileRequest) (*v1.ReconcileResponse, error)
	Cancel(ctx context.Context, req *v1.CancelEffectRequest) (*v1.CancelEffectResponse, error)
}
