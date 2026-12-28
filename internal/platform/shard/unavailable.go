package shard

import (
	"fmt"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var ErrUnavailable = tracing.NewError("shard_unavailable", "shard_unavailable")

// Unavailable 不携带 SQL、DSN 或用户数据，调用方可安全返回可重试错误。
func Unavailable(id int) error { return fmt.Errorf("shard %d: %w", id, ErrUnavailable) }
