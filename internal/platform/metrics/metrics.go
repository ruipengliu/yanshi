// Package metrics 定义 yanshi 的 Prometheus 指标。
//
// 指标只是旁路观测，不参与任何决策，因此可以在 Worker.Step 的同步路径上直接累加，
// 不影响确定性模拟测试。
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry 是进程内全部指标的注册表；导出器通过 Handler 读取，是否暴露 HTTP 端点由导出器决定。
var Registry = prometheus.NewRegistry()

func init() {
	Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), pools)
}

func counter(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "yanshi", Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

func histogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "yanshi", Name: name, Help: help, Buckets: buckets}, labels)
	Registry.MustRegister(h)
	return h
}

func gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "yanshi", Name: name, Help: help}, labels)
	Registry.MustRegister(g)
	return g
}

func gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "yanshi", Name: name, Help: help})
	Registry.MustRegister(g)
	return g
}

// latency 覆盖 1ms 到约 1 分钟；execDuration 覆盖到小时级。
var (
	latency      = prometheus.ExponentialBuckets(0.001, 2, 17)
	execDuration = prometheus.ExponentialBuckets(0.05, 2, 18)
)

var (
	EventRelayUnavailable       = gauge("event_relay_unavailable", "投递事件提示失败且尚未恢复的本进程数据库连接池数。")
	EventRelayDelay             = histogram("event_relay_delay_seconds", "成功投递批次中最早一条提示从写入到投递事务读取的秒数。", latency)
	EventRelayPublished         = counter("event_relay_published_total", "已提交的事件提示数量，合并相同提示后计数。")
	OutboxWatermarkLag          = gaugeVec("outbox_watermark_lag_transactions", "当前事务上界与安全水位的距离。", "shard")
	OutboxOldestTransaction     = gaugeVec("outbox_oldest_transaction_seconds", "最老活跃事务的年龄。", "shard")
	OutboxConsumerLag           = gaugeVec("outbox_consumer_lag_transactions", "最近读取返回位置距安全水位的事务数；不代表业务处理确认。", "shard", "business_line")
	OutboxRows                  = gaugeVec("outbox_retained_rows", "出站保留行数。", "shard")
	OutboxBytes                 = gaugeVec("outbox_retained_bytes", "出站存储字节数，PG 含索引与待回收空间，内存为信封 JSON 大小。", "shard")
	ExecutionsFinished          = counter("executions_finished_total", "进入终态的 Execution；target = id@version，用于比较灰度版本。", "status", "target")
	ExecutionDuration           = histogram("execution_duration_seconds", "Execution 从请求到终态的时长。", execDuration, "status", "target")
	ExecutionEpochs             = counter("execution_epochs_total", "开始的 Execution epoch；kind = start | takeover | resume。", "kind")
	CommitConflicts             = counter("commit_conflicts_total", "追加事件时的乐观并发冲突。")
	SessionLoadEvents           = histogram("session_load_events", "加载 Session 时回放的事件数（最新快照之后的部分）。", prometheus.ExponentialBuckets(1, 2, 16))
	SessionLoad                 = histogram("session_load_seconds", "认领 Session 时读取并投影日志的耗时。", latency)
	QueuePromoted               = counter("queue_promoted_total", "从到期表移回工作队列的项数。")
	QueueClaims                 = counter("queue_claims_total", "Worker 认领工作队列的结果；result = ok | empty | error。", "result")
	QueueWait                   = histogram("queue_wait_seconds", "工作在被认领之前已可认领多久（排队等待）；priority = interactive | resumed | background。", execDuration, "queue", "priority")
	AdmissionRejections         = counter("admission_rejections_total", "因交互工作积压过高而拒绝的新 Run（Submit 准入）。", "business_line")
	QueueReady                  = gaugeVec("queue_ready", "可认领而尚未被认领的工作数（积压），由 Janitor 所在进程定期统计。", "queue", "business_line", "priority")
	QueueOldestWait             = gaugeVec("queue_oldest_wait_seconds", "积压中等得最久的工作已等待的时长，由 Janitor 所在进程定期统计。", "queue", "business_line", "priority")
	Handoffs                    = counter("handoffs_total", "Worker 把 Run 移交给其他 Worker；reason = pool（交互 Worker 移交长任务）| shutdown（优雅停机）。", "reason")
	DisconnectWakes             = counter("disconnect_wakes_total", "设备下线时唤醒的、有调用在等它的 Session。")
	HTTPRequests                = counter("http_requests_total", "对外 API 请求。", "route", "code")
	HTTPDuration                = histogram("http_request_duration_seconds", "对外 API 请求耗时（流式接口为连接时长）。", latency, "route")
	NodesConnected              = gauge("nodes_connected", "本进程网关上已接入的 Node 连接数。")
	HandshakesRejected          = counter("handshakes_rejected_total", "因同时进行的接入握手过多而以 503 拒绝的连接（网关重启后的重连风暴）。")
	ReleaseReloadErrors         = counter("release_reload_errors_total", "发布配置重新加载被拒绝（校验失败，保留原配置）的次数。")
	StreamCancelGateway         = histogram("stream_cancel_gateway_seconds", "从收到取消到网关封住输出代次的耗时。kind = text | call。", latency, "kind")
	TraceExportDropped          = counter("trace_export_dropped_total", "异步追踪导出队列已满或失败时丢弃的 Span 数量。", "reason")
	ReconcileErrors             = counter("effect_reconcile_errors_total", "Effect reconciliation failures by stage.", "stage")
	ReconcilePending            = gauge("effect_reconcile_pending", "Effects scheduled for reconciliation.")
	ReconcileUnknown            = gauge("effect_reconcile_unknown", "Effects with unknown outcomes.")
	ReconcileOldest             = gauge("effect_reconcile_oldest_seconds", "Age of oldest pending dispatch in seconds.")
	ArchiveObjects              = gaugeVec("archive_objects", "封存冷归档对象账本中各状态冷对象数量；state = staging | active | obsolete。", "state")
	ArchiveObjectsReclaimed     = counter("archive_objects_reclaimed_total", "后台对账回收的孤立或过期冷归档对象数。")
	ArchiveReconcileErrors      = counter("archive_reconcile_errors_total", "冷归档对象后台对账删除失败次数。")
	ArchiveCompactionsTotal     = counter("archive_compactions_total", "自动封存冷归档尝试次数；trigger = closed | idle，result = compacted | skipped | error。", "trigger", "result")
	ArchiveCompactedEventsTotal = counter("archive_compacted_events_total", "自动冷归档累计封存的事件数。")
	ArchiveCompactedBytesTotal  = counter("archive_compacted_bytes_total", "自动冷归档累计写入的压缩对象字节数。")
	ArchiveCompactionDuration   = histogram("archive_compaction_duration_seconds", "单次自动封存冷归档耗时。", latency)
)

// PoolStats 是数据库连接池的统计来源（由 pgxpool.Pool.Stat 适配）。
type PoolStats func() (acquired, total, max int32, acquireCount, waitedCount int64, acquireTime time.Duration)

// Since 返回自 t 以来的秒数。
func Since(t time.Time) float64 { return time.Since(t).Seconds() }

// Handler 以 Prometheus 文本格式输出全部指标。
func Handler() http.Handler { return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{}) }
