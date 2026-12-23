package capability

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func text(s string) []*v2.ContentBlock {
	return []*v2.ContentBlock{{Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: s}}}}
}

// ClockNow 返回当前时间，可选时区。
func ClockNow(c clock.Clock) Capability {
	return Func{
		S: Spec{
			Name:        "clock_now",
			Description: "Returns the current date and time. Optional IANA time zone, e.g. Asia/Shanghai.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"tz":{"type":"string"}}}`),
			Idempotent:  true,
			ReadOnly:    true,
			Risk:        v2.Risk_RISK_LOW,
		},
		Fn: func(_ context.Context, inv Invocation) ([]*v2.ContentBlock, error) {
			var in struct {
				TZ string `json:"tz"`
			}
			if inv.Arguments != "" {
				if err := json.Unmarshal([]byte(inv.Arguments), &in); err != nil {
					return nil, fmt.Errorf("invalid arguments: %w", err)
				}
			}
			if in.TZ == "" && inv.State != nil {
				in.TZ = inv.State.Created.GetTimeZone()
			}
			loc := time.Local
			if in.TZ != "" {
				l, err := time.LoadLocation(in.TZ)
				if err != nil {
					return nil, err
				}
				loc = l
			}
			return text(c.Now().In(loc).Format(time.RFC3339 + " Monday")), nil
		},
	}
}
