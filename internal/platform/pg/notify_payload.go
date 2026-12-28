package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"
)

func notifierSchemaPrefix(pool *pgxpool.Pool) string {
	if pool == nil {
		return ""
	}
	sp := pool.Config().ConnConfig.RuntimeParams["search_path"]
	seg, _, _ := strings.Cut(sp, ",")
	seg = strings.Trim(strings.TrimSpace(seg), "\"")
	if seg == "" || strings.EqualFold(seg, "public") || seg == "$user" {
		return ""
	}
	if len(seg) <= 32 {
		safe := true
		for i := range len(seg) {
			c := seg[i]
			if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
				safe = false
				break
			}
		}
		if safe {
			return seg + "_"
		}
	}
	h := sha256.Sum256([]byte(seg))
	return "s_" + hex.EncodeToString(h[:6]) + "_"
}

func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	// 在 [0.75*d, 1.25*d] 范围内随机抖动，打散故障切换后的多实例重连波峰。
	return time.Duration(float64(d) * (0.75 + 0.5*rand.Float64())) //nolint:gosec // G404: non-security reconnect jitter
}

// calibrateLoop 按节拍执行重连后的重查与轮转校准。
func (n *Notifier) calibrateLoop(ctx context.Context) {
	t := time.NewTicker(calibrateTick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n.calibrate(calibrateTick)
		}
	}
}

// MaxNotifyPayloadBytes 为 PostgreSQL pg_notify（上限 8000 字节）预留安全余量。
const (
	MaxNotifyPayloadBytes = 7900
	// maxNotifyKeyBytes 为末尾可能附带的 ":<uint64>"（最多 21 字节）及余量预留空间，
	// 保证 SafeNotifyKey 与 SafeNotifyPayload 对任意超长键产生完全一致的前缀。
	maxNotifyKeyBytes = MaxNotifyPayloadBytes - 24
)

// SafeNotifyKey 对超长通知键按 UTF-8 字符边界截断并附加 SHA-256 摘要，使订阅索引与通知负载严格一致。
func SafeNotifyKey(key string) string {
	if len(key) <= maxNotifyKeyBytes {
		return key
	}
	sum := sha256.Sum256([]byte(key))
	hashSuffix := "~" + hex.EncodeToString(sum[:8])
	keep := maxNotifyKeyBytes - len(hashSuffix)
	if keep < 0 {
		keep = 0
	}
	// 回退到 UTF-8 字符起始字节，避免截断多字节字符触发 22021 错误。
	for keep > 0 && !utf8.RuneStart(key[keep]) {
		keep--
	}
	return key[:keep] + hashSuffix
}

// SafeNotifyPayload 确保通知负载字节长度严格小于 MaxNotifyPayloadBytes，
// 防止 PostgreSQL 22023（payload string too long）导致业务事务回滚。
// 超长负载与键复用 SafeNotifyKey 保持一致，若末尾带 ":<uint64>" 版本号则尽量保留。
func SafeNotifyPayload(payload string) string {
	base, suffix := payload, ""
	if i := strings.LastIndexByte(payload, ':'); i > 0 && len(payload)-i <= 21 {
		if _, err := strconv.ParseUint(payload[i+1:], 10, 64); err == nil {
			base, suffix = payload[:i], payload[i:]
		}
	}
	if len(payload) < MaxNotifyPayloadBytes && len(base) <= maxNotifyKeyBytes {
		return payload
	}
	return SafeNotifyKey(base) + suffix
}

// calibrate 唤醒一批订阅者重查：先是重连后待重查的键（每秒 RecheckRate 个），再按轮转顺序校准
// （额度按"每个键每 CalibrateInterval 一次"累积，每秒不超过 CalibrateBudget）。
// 退订键随游标推进惰性交换移除，避免每 100ms 持有 n.mu 全量扫描 n.ring。
func (n *Notifier) calibrate(tick time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for range max(int(n.RecheckRate*tick.Seconds()), 1) {
		if len(n.pending) == 0 {
			break
		}
		k := n.pending[len(n.pending)-1]
		n.pending = n.pending[:len(n.pending)-1]
		wake(n.subs[k], true)
	}
	if len(n.subs) == 0 {
		if len(n.ring) > 0 {
			clear(n.ring)
			n.ring = n.ring[:0]
			clear(n.inRing)
		}
		n.cursor = 0
		n.credit = 0
		return
	}
	if n.CalibrateInterval <= 0 || len(n.ring) == 0 {
		n.credit = 0
		return
	}
	limit := n.CalibrateBudget * tick.Seconds()
	n.credit = min(n.credit+float64(len(n.subs))*tick.Seconds()/n.CalibrateInterval.Seconds(), max(limit, 1))
	maxSkips := max(int(n.credit)*8, 64)
	skips := 0
	for n.credit >= 1 && len(n.ring) > 0 {
		if n.cursor >= len(n.ring) {
			n.cursor = 0
		}
		k := n.ring[n.cursor]
		if len(n.subs[k]) == 0 {
			delete(n.inRing, k)
			last := len(n.ring) - 1
			n.ring[n.cursor] = n.ring[last]
			n.ring[last] = ""
			n.ring = n.ring[:last]
			skips++
			if skips >= maxSkips {
				break
			}
			continue
		}
		wake(n.subs[k], true)
		n.cursor++
		n.credit--
	}
}
