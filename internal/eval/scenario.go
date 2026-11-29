package eval

import (
	"fmt"
	"time"
)

func isolatedClock(c *Case) bool {
	return c.Now != "" || advancesSchedule(c)
}

func validateScenarioTime(c *Case) error {
	if c.Now != "" {
		if _, err := time.Parse(time.RFC3339Nano, c.Now); err != nil {
			return fmt.Errorf("now must be RFC3339 with time zone: %w", err)
		}
	}
	return nil
}

// 场景时钟允许从过去启动，之后只向前拨。
func scenarioClock(cases []*Case) (*offsetClock, error) {
	clk := &offsetClock{}
	for _, c := range cases {
		if c.Now == "" {
			continue
		}
		if len(cases) != 1 {
			return nil, fmt.Errorf("now requires an isolated trial")
		}
		at, err := time.Parse(time.RFC3339Nano, c.Now)
		if err != nil {
			return nil, fmt.Errorf("now must be RFC3339 with time zone: %w", err)
		}
		clk.offset = at.Sub(time.Now())
	}
	return clk, nil
}
