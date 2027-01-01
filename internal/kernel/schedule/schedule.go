// Package schedule 校验极简的单次延时唤醒（WakeAt）声明。
// 复杂周期日历与本地时区规则由上层或外部调度器在到期时投递输入，内核只维护绝对 UTC 时间戳。
package schedule

import (
	"fmt"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrInvalid 表示唤醒时间声明非法（例如缺失、早于当前时刻或超过允许跨度）。
var ErrInvalid = tracing.NewError("schedule_invalid", "schedule: invalid wake time")

// MaxHorizon 限制单次唤醒时间距今的最大跨度（10 年）。
const MaxHorizon = 10 * 365 * 24 * time.Hour

// ValidateDueAt 校验单次唤醒时间 dueAt 必须为严格晚于 now 且不超过最大跨度的非零时间戳。
func ValidateDueAt(dueAt, now time.Time) (time.Time, error) {
	if dueAt.IsZero() {
		return time.Time{}, fmt.Errorf("%w: due_at is required", ErrInvalid)
	}
	utc := dueAt.UTC()
	nowUTC := now.UTC()
	if !utc.After(nowUTC) {
		return time.Time{}, fmt.Errorf("%w: due_at must be in the future", ErrInvalid)
	}
	if utc.Sub(nowUTC) > MaxHorizon {
		return time.Time{}, fmt.Errorf("%w: due_at exceeds maximum horizon", ErrInvalid)
	}
	return utc, nil
}

// ParseDueAt 解析 RFC3339 绝对时间戳并校验其有效性。
func ParseDueAt(raw string, now time.Time) (time.Time, error) {
	if raw == "" {
		return time.Time{}, fmt.Errorf("%w: due_at is required", ErrInvalid)
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid RFC3339 timestamp", ErrInvalid)
	}
	return ValidateDueAt(t, now)
}
