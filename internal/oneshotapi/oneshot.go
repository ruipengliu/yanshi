// Package oneshotapi 定义兼容 HTTP 单次调用路由的契约。
package oneshotapi

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model/operation"
	"yanshi/internal/shard"
)

var (
	ErrNotFound       = errors.New("oneshot not found")
	ErrInvalid        = errors.New("invalid oneshot input")
	ErrSchema         = errors.New("oneshot output does not match schema")
	ErrProvider       = errors.New("oneshot model call failed")
	ErrInternal       = errors.New("oneshot service unavailable")
	ErrStorageTimeout = errors.New("oneshot storage timeout")
	// ErrRequestReadTimeout 保留请求期限在读库时到达的来源，供 HTTP 沿用分片错误契约。
	ErrRequestReadTimeout = fmt.Errorf("oneshot storage read: %w", context.DeadlineExceeded)
)

type Request struct{ BusinessLine, EndUser, Name, Input string }

type Result struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Model   string `json:"model"`
	Output  any    `json:"output"`
	// Usage 仅供评测统计；失败时也保留已消耗的数量。
	Usage *v1.Usage `json:"-"`
}

type Caller interface {
	Call(context.Context, Request) (*Result, error)
}

type CallerFunc func(context.Context, Request) (*Result, error)

func (f CallerFunc) Call(ctx context.Context, req Request) (*Result, error) { return f(ctx, req) }

// Processor 只接收入口为本次请求封装的权限。
type Processor func(context.Context, Request, operation.Admitter) (*Result, error)

// AdmissionError 由受信入口调用，先按来源识别存储故障，再映射调用时限。
func AdmissionError(err error) error {
	switch {
	case errors.Is(err, shard.ErrUnavailable):
		return shard.ErrUnavailable
	case errors.Is(err, operation.ErrDeletionCheck), errors.Is(err, operation.ErrQuotaCheck):
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return ErrStorageTimeout
		}
		return ErrInternal
	case errors.Is(err, operation.ErrNotConfigured):
		return ErrInternal
	case errors.Is(err, operation.ErrDeleted), errors.Is(err, operation.ErrDenied):
		return ErrNotFound
	}
	return err
}
