package main

import (
	"maps"
	"slices"
	"time"
)

// 每个延迟分布只保存出现过的桶。微秒值向上保留四位有效数字，
// 相对误差小于千分之一。最大值单独保留，分位数不会越过实测上界。
type benchHistogram struct {
	bins  map[int64]int
	n     int
	maxUS int64
}

func (h *benchHistogram) add(d time.Duration) {
	if h.bins == nil {
		h.bins = make(map[int64]int)
	}
	us := max(0, d.Microseconds())
	step := int64(1)
	for us >= 10_000*step {
		step *= 10
	}
	upper := (us + step - 1) / step * step
	h.bins[upper]++
	h.n++
	h.maxUS = max(h.maxUS, us)
}

func (h *benchHistogram) percentiles() map[string]float64 {
	if h.n == 0 {
		return nil
	}
	// 最近秩法。小样本时 p99 也能反映最慢的那条请求。
	ranks := []struct {
		name     string
		permille int64
	}{{"p50", 500}, {"p90", 900}, {"p95", 950}, {"p99", 990}, {"p99.9", 999}}
	out := map[string]float64{"max": float64(h.maxUS) / 1000}
	var seen int64
	for _, upper := range slices.Sorted(maps.Keys(h.bins)) {
		seen += int64(h.bins[upper])
		for len(ranks) > 0 && 1000*seen >= int64(h.n)*ranks[0].permille {
			out[ranks[0].name] = float64(min(upper, h.maxUS)) / 1000
			ranks = ranks[1:]
		}
		if len(ranks) == 0 {
			break
		}
	}
	return out
}
