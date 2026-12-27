package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// 聚合多个事务的提示，避免持有业务锁时排队执行 NOTIFY。多进程可并发处理
// 遗留记录。发送和删除在同一事务提交，断连或通知队列满时可安全重试。
const relaySQL = `
    WITH target AS (
        SELECT ($2::text = '' OR current_schema() = $2) AND
            ($3::text = '' OR EXISTS (SELECT FROM public.shard_identity
                WHERE singleton AND instance_id::text = $3 AND shard_id = $4)) AS valid
    ), picked AS (
        SELECT id FROM event_notifications WHERE (SELECT valid FROM target)
        ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED
    ), sent AS (
        DELETE FROM event_notifications e USING picked p WHERE e.id = p.id
        RETURNING e.channel, e.payload, e.enqueued_at
    )
    SELECT (SELECT valid FROM target), count(*), coalesce(extract(epoch FROM statement_timestamp() - min(enqueued_at)), 0)::float8,
        (SELECT count(*) FROM (
            SELECT pg_notify(channel, payload)
            FROM (SELECT DISTINCT channel, payload FROM sent) unique_signals
        ) notifications)
    FROM sent`

const (
	relayLimit    = 512
	relayInterval = 4 * time.Millisecond
	relayRecovery = time.Second
)

type notificationRelay struct {
	notifier *Notifier
	// 只在本次 LISTEN 生命周期内复用同一物理连接的跨库探测结果。
	// 目标 schema 和分片仍在消费通知的语句中逐批核对。
	verified map[*pgx.Conn]notificationTarget
	refresh  time.Time
}

func (r *notificationRelay) batch(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := r.notifier.pool.Acquire(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Release()
	if now := time.Now(); !now.Before(r.refresh) {
		clear(r.verified)
		r.refresh = now.Add(relayRecovery)
	}
	target, ok := r.verified[conn.Conn()]
	if !ok {
		target, err = r.notifier.verifyConnection(ctx, conn.Conn())
		if err != nil {
			_ = conn.Conn().Close(ctx)
			return false, err
		}
		r.verified[conn.Conn()] = target
	}
	var valid bool
	var rows, signals int
	var age float64
	if err := conn.QueryRow(ctx, relaySQL, relayLimit, target.schema, target.shard.Instance, target.shard.Shard).Scan(&valid, &rows, &age, &signals); err != nil {
		delete(r.verified, conn.Conn())
		return false, err
	}
	if !valid {
		delete(r.verified, conn.Conn())
		_ = conn.Conn().Close(ctx)
		return false, errors.New("pg: notification target changed")
	}
	if rows > 0 {
		metrics.EventRelayPublished.WithLabelValues().Add(float64(signals))
		metrics.EventRelayDelay.WithLabelValues().Observe(max(0, age))
	}
	return rows == relayLimit, nil
}

// 本进程提交后主动唤醒。定期查询覆盖独立事务、提交应答丢失和写者退出。
// 合并窗口和失败退避期间不受新写入打断，避免单个进程形成重试风暴。
func (n *Notifier) relayLoop(ctx context.Context) {
	// 启动时立即执行一次，验证投递通道并接手遗留记录。只有空闲期才接受
	// 主动唤醒，合并窗口和故障退避都由计时器控制。
	relay := notificationRelay{notifier: n, verified: make(map[*pgx.Conn]notificationTarget)}
	timer := time.NewTimer(0)
	defer timer.Stop()
	var wake <-chan struct{}
	var failures int
	defer func() {
		n.relayReady.Store(false)
		if failures > 0 {
			metrics.EventRelayUnavailable.Dec()
		}
	}()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			wake = nil
			timer.Reset(relayInterval)
			continue
		case <-timer.C:
		}
		// 清掉读取快照之前的重复提示，读取期间的新提交仍能触发下一批。
		select {
		case <-n.committed:
		default:
		}
		full, err := relay.batch(ctx)
		if ctx.Err() != nil {
			return
		}
		n.relayReady.Store(err == nil)
		if err != nil {
			if failures == 0 {
				metrics.EventRelayUnavailable.Inc()
			}
			failures++
			if failures == 1 || failures%60 == 0 {
				n.logger.Warn("event notifications pending", "err_code", tracing.ErrorCode(err))
			}
			wake = nil
			timer.Reset(relayRecovery)
			continue
		}
		if failures > 0 {
			metrics.EventRelayUnavailable.Dec()
			failures = 0
		}
		if full {
			wake = nil
			timer.Reset(0)
		} else {
			wake = n.committed
			timer.Reset(relayRecovery)
		}
	}
}
