package decider

import "time"

// SetNegotiateNowForTest 替换协商缓存使用的时钟，供测试验证 TTL 过期。
func SetNegotiateNowForTest(fn func() time.Time) func() {
	prev := negotiateNow
	negotiateNow = fn
	return func() { negotiateNow = prev }
}
