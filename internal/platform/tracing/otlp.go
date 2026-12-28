package tracing

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

const (
	defaultQueueSize     = 2048
	defaultBatchSize     = 256
	defaultFlushInterval = 2 * time.Second
	defaultServiceName   = "yanshi"
)

// ExporterConfig 配置零第三方 SDK 的 OTLP/HTTP JSON Exporter。
type ExporterConfig struct {
	Endpoint      string
	ServiceName   string
	InstanceID    string
	Roles         string
	Headers       map[string]string
	QueueSize     int
	BatchSize     int
	FlushInterval time.Duration
	Client        *http.Client
}

// Exporter 使用有界非阻塞队列批量导出只含 ID、枚举、计数与耗时的零 PII Span。
type Exporter struct {
	url           string
	serviceName   string
	instanceID    string
	roles         string
	headers       map[string]string
	client        *http.Client
	batchSize     int
	flushInterval time.Duration

	ch           chan otlpSpan
	dropped      atomic.Uint64
	exportErrors atomic.Uint64
	done         chan struct{}
	mu           sync.Mutex
	closed       bool
}

// NewExporter 创建并启动 OTLP/HTTP JSON Exporter。endpoint 为空时返回 nil。
func NewExporter(cfg ExporterConfig) (*Exporter, error) {
	ep := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if ep == "" {
		return nil, nil
	}
	if !strings.HasSuffix(ep, "/v1/traces") {
		ep += "/v1/traces"
	}
	svc := strings.TrimSpace(cfg.ServiceName)
	if svc == "" {
		svc = defaultServiceName
	}
	qsize := cfg.QueueSize
	if qsize <= 0 {
		qsize = defaultQueueSize
	}
	bsize := cfg.BatchSize
	if bsize <= 0 {
		bsize = defaultBatchSize
	}
	interval := cfg.FlushInterval
	if interval <= 0 {
		interval = defaultFlushInterval
	}
	client := http.Client{Timeout: 10 * time.Second}
	if cfg.Client != nil {
		client = *cfg.Client
	}
	// 只向显式配置的接收端提交数据与凭据。客户端和传输层可由调用方共享。
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	hdrs := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		hdrs[k] = v
	}
	e := &Exporter{
		url:           ep,
		serviceName:   svc,
		instanceID:    strings.TrimSpace(cfg.InstanceID),
		roles:         strings.TrimSpace(cfg.Roles),
		headers:       hdrs,
		client:        &client,
		batchSize:     bsize,
		flushInterval: interval,
		ch:            make(chan otlpSpan, qsize),
		done:          make(chan struct{}),
	}
	go e.run()
	return e, nil
}

// Dropped 返回因队列已满而被丢弃的 Span 总数。
func (e *Exporter) Dropped() uint64 {
	if e == nil {
		return 0
	}
	return e.dropped.Load()
}

// ExportErrors 返回批量发送 OTLP 请求失败的次数。
func (e *Exporter) ExportErrors() uint64 {
	if e == nil {
		return 0
	}
	return e.exportErrors.Load()
}

func (e *Exporter) enqueueFields(traceID, spanID, parentSpanID, name string, flags byte, start, end time.Time, outcome Outcome, rawAttrs []slog.Attr) {
	if e == nil || flags&1 == 0 || traceID == "" {
		return
	}
	attrs := make([]otlpKeyValue, 0, len(rawAttrs)+1)
	attrs = append(attrs, stringKV(FieldOutcome, outcomes[outcome]))
	var links []otlpLink
	for _, a := range rawAttrs {
		attrs = append(attrs, slogAttrToOTLP(a))
		if a.Key == FieldLinkTraceID {
			if lt := a.Value.String(); lt != "" {
				links = append(links, otlpLink{TraceID: lt})
			}
		}
	}
	statusCode := 1 // STATUS_CODE_OK
	if outcome == Failed || outcome == Error || outcome == Timeout {
		statusCode = 2 // STATUS_CODE_ERROR
	}
	item := otlpSpan{
		TraceID:           traceID,
		SpanID:            spanID,
		ParentSpanID:      parentSpanID,
		Name:              name,
		Kind:              1, // SPAN_KIND_INTERNAL
		StartTimeUnixNano: strconv.FormatInt(start.UnixNano(), 10),
		EndTimeUnixNano:   strconv.FormatInt(end.UnixNano(), 10),
		Attributes:        attrs,
		Links:             links,
		Status:            otlpStatus{Code: statusCode},
	}
	// 编码不持锁。最后一次入队与关闭共享一个原子边界，网络导出不阻塞请求。
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	select {
	case e.ch <- item:
		e.mu.Unlock()
	default:
		e.mu.Unlock()
		e.dropped.Add(1)
		metrics.OTLPSpansDropped.WithLabelValues().Inc()
	}
}

func (e *Exporter) run() {
	defer close(e.done)
	ticker := time.NewTicker(e.flushInterval)
	defer ticker.Stop()
	batch := make([]otlpSpan, 0, e.batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := e.sendBatch(ctx, batch); err != nil {
			e.exportErrors.Add(1)
			metrics.OTLPExportErrors.WithLabelValues().Inc()
		}
		cancel()
		clear(batch)
		batch = batch[:0]
	}
	for {
		select {
		case item, ok := <-e.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, item)
			if len(batch) >= e.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// Shutdown 停止接收新 Span 并排空剩余批次。
func (e *Exporter) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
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

func (e *Exporter) sendBatch(ctx context.Context, spans []otlpSpan) error {
	resAttrs := []otlpKeyValue{stringKV("service.name", e.serviceName)}
	if e.instanceID != "" {
		resAttrs = append(resAttrs, stringKV("service.instance.id", e.instanceID))
	}
	if e.roles != "" {
		resAttrs = append(resAttrs, stringKV("yanshi.roles", e.roles))
	}
	payload := otlpRequest{
		ResourceSpans: []otlpResourceSpan{{
			Resource: otlpResource{
				Attributes: resAttrs,
			},
			ScopeSpans: []otlpScopeSpan{{
				Scope: otlpScope{Name: "github.com/ruipengliu/yanshi/tracing"},
				Spans: spans,
			}},
		}},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("otlp export status %d", resp.StatusCode)
	}
	return nil
}

type otlpRequest struct {
	ResourceSpans []otlpResourceSpan `json:"resourceSpans"`
}

type otlpResourceSpan struct {
	Resource   otlpResource    `json:"resource"`
	ScopeSpans []otlpScopeSpan `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScopeSpan struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name string `json:"name"`
}

type otlpLink struct {
	TraceID string `json:"traceId"`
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
	Links             []otlpLink     `json:"links,omitempty"`
	Status            otlpStatus     `json:"status"`
}

type otlpStatus struct {
	Code int `json:"code"`
}

type otlpKeyValue struct {
	Key   string  `json:"key"`
	Value otlpAny `json:"value"`
}

type otlpAny struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

func stringKV(k, v string) otlpKeyValue {
	return otlpKeyValue{Key: k, Value: otlpAny{StringValue: &v}}
}

func slogAttrToOTLP(a slog.Attr) otlpKeyValue {
	switch a.Value.Kind() {
	case slog.KindInt64:
		s := strconv.FormatInt(a.Value.Int64(), 10)
		return otlpKeyValue{Key: a.Key, Value: otlpAny{IntValue: &s}}
	case slog.KindUint64:
		s := strconv.FormatUint(a.Value.Uint64(), 10)
		return otlpKeyValue{Key: a.Key, Value: otlpAny{IntValue: &s}}
	case slog.KindFloat64:
		f := a.Value.Float64()
		return otlpKeyValue{Key: a.Key, Value: otlpAny{DoubleValue: &f}}
	default:
		s := a.Value.String()
		return otlpKeyValue{Key: a.Key, Value: otlpAny{StringValue: &s}}
	}
}
