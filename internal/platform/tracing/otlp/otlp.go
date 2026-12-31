// Package otlp 提供零 OpenTelemetry SDK 依赖的 OTLP/HTTP JSON 零 PII 追踪导出器。
package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
)

const (
	defaultBatchSize     = 128
	defaultFlushInterval = 2 * time.Second
	defaultQueueSize     = 4096
	defaultTimeout       = 5 * time.Second
	maxRespDiscard       = 4 << 10
)

var (
	errInvalidEndpoint = tracing.NewError("otlp_invalid_endpoint", "otlp: invalid endpoint")
	errExportStatus    = tracing.NewError("otlp_export_status", "otlp: non-2xx collector response")
	errExportNetwork   = tracing.NewError("otlp_export_network", "otlp: collector request failed")
)

// Config 配置标准 OTLP/HTTP JSON 追踪导出器。
type Config struct {
	Endpoint      string
	ServiceName   string
	Roles         []string
	BearerToken   string
	Headers       map[string]string
	Timeout       time.Duration
	BatchSize     int
	FlushInterval time.Duration
	QueueSize     int
	Client        *http.Client
	Logger        *slog.Logger
}

// Exporter 实现 spi/observability.SpanExporter，异步批量推送零 PII SpanRecord。
type Exporter struct {
	endpoint      string
	serviceName   string
	roles         string
	bearerToken   string
	headers       map[string]string
	batchSize     int
	flushInterval time.Duration
	client        *http.Client
	logger        *slog.Logger

	mu     sync.Mutex
	closed bool
	ch     chan spiobs.SpanRecord
	done   chan struct{}
}

var _ spiobs.SpanExporter = (*Exporter)(nil)

// New 校验配置并启动后台批量导出循环。
func New(cfg Config) (*Exporter, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%w: endpoint must be a valid http(s) URL", errInvalidEndpoint)
	}
	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = "yanshi"
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = defaultFlushInterval
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = defaultQueueSize
	}
	client := cfg.Client
	if client == nil {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = defaultTimeout
		}
		client = &http.Client{Timeout: timeout}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	headers := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		if strings.TrimSpace(k) != "" {
			headers[k] = v
		}
	}
	e := &Exporter{
		endpoint:      u.String(),
		serviceName:   serviceName,
		roles:         strings.Join(cfg.Roles, ","),
		bearerToken:   strings.TrimSpace(cfg.BearerToken),
		headers:       headers,
		batchSize:     batchSize,
		flushInterval: flushInterval,
		client:        client,
		logger:        logger,
		ch:            make(chan spiobs.SpanRecord, queueSize),
		done:          make(chan struct{}),
	}
	go e.run()
	return e, nil
}

// ExportSpan 非阻塞入队零 PII Span；队列饱和或已关闭时仅累加丢弃指标。
func (e *Exporter) ExportSpan(span spiobs.SpanRecord) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		metrics.TraceExportDropped.WithLabelValues("closed").Inc()
		return
	}
	select {
	case e.ch <- span:
	default:
		metrics.TraceExportDropped.WithLabelValues("queue_full").Inc()
	}
	e.mu.Unlock()
}

// Shutdown 停止接收新 Span 并在 ctx 截止前排空已有队列。
func (e *Exporter) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.ch)
	}
	e.mu.Unlock()
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Exporter) run() {
	defer close(e.done)
	ticker := time.NewTicker(e.flushInterval)
	defer ticker.Stop()

	batch := make([]spiobs.SpanRecord, 0, e.batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := e.sendBatch(batch); err != nil {
			metrics.TraceExportDropped.WithLabelValues("send_error").Add(float64(len(batch)))
			e.logger.Warn("otlp span export failed", "count", len(batch), "err_code", tracing.ErrorCode(err))
		}
		batch = batch[:0]
	}

	for {
		select {
		case span, ok := <-e.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, span)
			if len(batch) >= e.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (e *Exporter) sendBatch(spans []spiobs.SpanRecord) error {
	payload, err := encodeOTLPJSON(e.serviceName, e.roles, spans)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return errExportNetwork
	}
	req.Header.Set("Content-Type", "application/json")
	if e.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+e.bearerToken)
	}
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return err
		}
		return errExportNetwork
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxRespDiscard))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errExportStatus
	}
	return nil
}

type otlpPayload struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}

type otlpResourceSpans struct {
	Resource   otlpResource     `json:"resource"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScopeSpans struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name string `json:"name"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	Kind              int            `json:"kind"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Status            otlpStatus     `json:"status"`
}

type otlpStatus struct {
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string `json:"stringValue,omitempty"`
	IntValue    *string `json:"intValue,omitempty"`
}

func strAttr(k, v string) otlpKeyValue {
	return otlpKeyValue{Key: k, Value: otlpAnyValue{StringValue: &v}}
}

func intAttr(k string, v int64) otlpKeyValue {
	s := strconv.FormatInt(v, 10)
	return otlpKeyValue{Key: k, Value: otlpAnyValue{IntValue: &s}}
}

func encodeOTLPJSON(serviceName, roles string, spans []spiobs.SpanRecord) ([]byte, error) {
	resAttrs := []otlpKeyValue{strAttr("service.name", serviceName)}
	if roles != "" {
		resAttrs = append(resAttrs, strAttr("yanshi.roles", roles))
	}
	outSpans := make([]otlpSpan, 0, len(spans))
	for _, s := range spans {
		start := s.Start.UTC()
		if start.IsZero() {
			start = time.Now().UTC()
		}
		end := start.Add(max(s.Duration, 0))
		attrs := make([]otlpKeyValue, 0, 12)
		if s.Outcome != "" {
			attrs = append(attrs, strAttr("yanshi.outcome", s.Outcome))
		}
		if s.ErrorCode != "" {
			attrs = append(attrs, strAttr("yanshi.err_code", s.ErrorCode))
		}
		if s.SessionID != "" {
			attrs = append(attrs, strAttr("yanshi.session_id", s.SessionID))
		}
		if s.ExecID != "" {
			attrs = append(attrs, strAttr("yanshi.exec_id", s.ExecID))
		}
		if s.CallID != "" {
			attrs = append(attrs, strAttr("yanshi.call_id", s.CallID))
		}
		if s.Worker != "" {
			attrs = append(attrs, strAttr("yanshi.worker", s.Worker))
		}
		if s.EffectID != "" {
			attrs = append(attrs, strAttr("yanshi.effect_id", s.EffectID))
		}
		if s.Kind != "" {
			attrs = append(attrs, strAttr("yanshi.kind", s.Kind))
		}
		if s.BizVersion != "" {
			attrs = append(attrs, strAttr("yanshi.biz_version", s.BizVersion))
		}
		if s.LinkTraceID != "" {
			attrs = append(attrs, strAttr("yanshi.link_trace_id", s.LinkTraceID))
		}
		if s.ExecEpoch > 0 {
			attrs = append(attrs, intAttr("yanshi.exec_epoch", int64(s.ExecEpoch))) //nolint:gosec // G115: bounded epoch value
		}
		if s.Turn > 0 {
			attrs = append(attrs, intAttr("yanshi.turn", int64(s.Turn)))
		}
		if s.Retries > 0 {
			attrs = append(attrs, intAttr("yanshi.retries", int64(s.Retries)))
		}
		if s.Deltas > 0 {
			attrs = append(attrs, intAttr("yanshi.deltas", int64(s.Deltas)))
		}
		if s.FirstTokenMS > 0 {
			attrs = append(attrs, intAttr("yanshi.first_token_ms", s.FirstTokenMS))
		}
		if s.QueueWaitMS > 0 {
			attrs = append(attrs, intAttr("yanshi.queue_wait_ms", s.QueueWaitMS))
		}
		if s.FirstDeltaMS > 0 {
			attrs = append(attrs, intAttr("yanshi.first_delta_ms", s.FirstDeltaMS))
		}

		status := otlpStatus{Code: 1} // STATUS_CODE_OK
		if s.ErrorCode != "" || s.Outcome == "error" || s.Outcome == "failed" || s.Outcome == "timeout" {
			status = otlpStatus{Code: 2, Message: s.ErrorCode} // STATUS_CODE_ERROR
		}
		outSpans = append(outSpans, otlpSpan{
			TraceID:           s.TraceID,
			SpanID:            s.SpanID,
			ParentSpanID:      s.ParentSpanID,
			Name:              s.Name,
			Kind:              1, // SPAN_KIND_INTERNAL
			StartTimeUnixNano: strconv.FormatInt(start.UnixNano(), 10),
			EndTimeUnixNano:   strconv.FormatInt(end.UnixNano(), 10),
			Attributes:        attrs,
			Status:            status,
		})
	}
	return json.Marshal(otlpPayload{
		ResourceSpans: []otlpResourceSpans{{
			Resource: otlpResource{Attributes: resAttrs},
			ScopeSpans: []otlpScopeSpans{{
				Scope: otlpScope{Name: "github.com/ruipengliu/yanshi"},
				Spans: outSpans,
			}},
		}},
	})
}
