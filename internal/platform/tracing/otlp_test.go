package tracing

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

func counterValue(t *testing.T, v interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	if err := v.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

func TestOTLPExporterFlushesZeroPIISpans(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	var gotCT string
	var received []otlpSpan
	var serviceName, instanceID, roles string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req otlpRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode otlp payload: %v", err)
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotPath = r.URL.Path
		gotCT = r.Header.Get("Content-Type")
		for _, rs := range req.ResourceSpans {
			for _, attr := range rs.Resource.Attributes {
				if attr.Value.StringValue == nil {
					continue
				}
				switch attr.Key {
				case "service.name":
					serviceName = *attr.Value.StringValue
				case "service.instance.id":
					instanceID = *attr.Value.StringValue
				case "yanshi.roles":
					roles = *attr.Value.StringValue
				}
			}
			for _, ss := range rs.ScopeSpans {
				received = append(received, ss.Spans...)
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:      srv.URL,
		ServiceName:   "yanshi-test",
		InstanceID:    "node-01",
		Roles:         "gateway,worker",
		QueueSize:     16,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewWithExporter(nil, exp)
	s := tr.Start(EffectDispatch, Session("s1"), Exec("r1"), EffectID("eff_1"), Count(Retries, 2))
	s.End(Error)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := exp.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/v1/traces" || gotCT != "application/json" {
		t.Fatalf("unexpected request: path=%q ct=%q", gotPath, gotCT)
	}
	if serviceName != "yanshi-test" || instanceID != "node-01" || roles != "gateway,worker" {
		t.Fatalf("resource attrs = (service=%q instance=%q roles=%q)", serviceName, instanceID, roles)
	}
	if len(received) != 1 {
		t.Fatalf("got %d spans, want 1", len(received))
	}
	sp := received[0]
	if sp.Name != "effect.dispatch" || sp.TraceID != TraceID("r1") || sp.Status.Code != 2 {
		t.Fatalf("unexpected exported span: %+v", sp)
	}
	attrs := map[string]string{}
	for _, kv := range sp.Attributes {
		switch {
		case kv.Value.StringValue != nil:
			attrs[kv.Key] = *kv.Value.StringValue
		case kv.Value.IntValue != nil:
			attrs[kv.Key] = *kv.Value.IntValue
		}
	}
	if attrs[FieldSession] != "s1" || attrs[FieldEffectID] != "eff_1" || attrs[FieldOutcome] != "error" || attrs[FieldRetries] != "2" {
		t.Fatalf("unexpected attributes: %+v", attrs)
	}
}

func TestOTLPExporterDropsWhenQueueFull(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:      srv.URL,
		QueueSize:     1,
		BatchSize:     1,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewWithExporter(nil, exp)
	droppedBefore := counterValue(t, metrics.OTLPSpansDropped.WithLabelValues())
	for range 50 {
		tr.Start(ModelCall, Session("s")).End(OK)
	}
	if exp.Dropped() == 0 {
		t.Fatal("expected dropped count > 0 when bounded queue saturates")
	}
	if got := counterValue(t, metrics.OTLPSpansDropped.WithLabelValues()); got <= droppedBefore {
		t.Fatalf("OTLPSpansDropped counter did not increase: before=%v after=%v", droppedBefore, got)
	}
	_ = exp.Shutdown(context.Background())
}

func TestOTLPRemoteRunAutoLinkAndMetrics(t *testing.T) {
	var mu sync.Mutex
	var received []otlpSpan
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req otlpRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		mu.Lock()
		for _, rs := range req.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				received = append(received, ss.Spans...)
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:      srv.URL,
		QueueSize:     16,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewWithExporter(nil, exp)
	inReq := httptest.NewRequest(http.MethodPost, "/v2/sessions", nil)
	const remoteTID = "4bf92f3577b34da6a3ce929d0e0e4736"
	inReq.Header.Set(HeaderTraceparent, "00-"+remoteTID+"-00f067aa0ba902b7-01")
	ctx, _, ok := ExtractHTTP(inReq)
	if !ok {
		t.Fatal("ExtractHTTP failed")
	}
	// 直接在 StartWithRemote 传入 Run。
	s1, _ := tr.StartWithRemote(ctx, ExecSubmit, Session("s1"), Exec("exec_direct"))
	s1.End(OK)
	// 在 StartWithRemote 之后通过 Set 补录 Run。
	s2, _ := tr.StartWithRemote(ctx, ExecSubmit, Session("s2"))
	s2.Set(Exec("exec_later"))
	child := s2.Child(ModelCall)
	child.End(OK)
	s2.End(OK)

	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Fatalf("got %d spans, want 3", len(received))
	}
	wantLinks := map[string]bool{
		TraceID("exec_direct"): false,
		TraceID("exec_later"):  false,
	}
	for _, sp := range received {
		if sp.TraceID != remoteTID {
			t.Fatalf("span %s traceID = %q, want %q", sp.Name, sp.TraceID, remoteTID)
		}
		if len(sp.Links) != 1 {
			t.Fatalf("span %s links = %+v, want 1 link", sp.Name, sp.Links)
		}
		if _, ok := wantLinks[sp.Links[0].TraceID]; !ok {
			t.Fatalf("span %s unexpected link traceId %q", sp.Name, sp.Links[0].TraceID)
		}
		wantLinks[sp.Links[0].TraceID] = true
	}
	for k, seen := range wantLinks {
		if !seen {
			t.Fatalf("missing link traceId %q", k)
		}
	}

	// 验证 OTLPExportErrors 计数在发送失败时累加。
	errBefore := counterValue(t, metrics.OTLPExportErrors.WithLabelValues())
	errExp, err := NewExporter(ExporterConfig{Endpoint: "http://127.0.0.1:0", BatchSize: 1, FlushInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	errTr := NewWithExporter(nil, errExp)
	errTr.Start(ModelCall, Session("s")).End(OK)
	_ = errExp.Shutdown(context.Background())
	if errExp.ExportErrors() == 0 {
		t.Fatal("expected export errors > 0")
	}
	if got := counterValue(t, metrics.OTLPExportErrors.WithLabelValues()); got <= errBefore {
		t.Fatalf("OTLPExportErrors counter did not increase: before=%v after=%v", errBefore, got)
	}
}

// 在构造导出属性与实际入队之间关闭。队列排空后不能遗留无人再读取的记录。
type delayedAttribute struct{ started, resume chan struct{} }

func (d delayedAttribute) String() string {
	close(d.started)
	<-d.resume
	return "test"
}

func TestOTLPShutdownDuringEncode(t *testing.T) {
	collector := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("export after shutdown")
	}))
	defer collector.Close()
	exp, err := NewExporter(ExporterConfig{Endpoint: collector.URL})
	if err != nil {
		t.Fatal(err)
	}
	attr := delayedAttribute{make(chan struct{}), make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		exp.enqueueFields("trace", "span", "", "test", 1, time.Now(), time.Now(), OK, []slog.Attr{slog.Any("delay", attr)})
	}()
	select {
	case <-attr.started:
	case <-time.After(2 * time.Second):
		t.Fatal("missing encode barrier")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err = exp.Shutdown(ctx)
	close(attr.resume)
	<-done
	if err != nil || len(exp.ch) != 0 || exp.Shutdown(ctx) != nil {
		t.Fatal("orphan span after shutdown")
	}
}

func TestOTLPDoesNotRedirectTelemetry(t *testing.T) {
	var forwarded atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { forwarded.Store(true) }))
	defer other.Close()
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer collector.Close()
	client := collector.Client()
	exp, err := NewExporter(ExporterConfig{Endpoint: collector.URL, Client: client, Headers: map[string]string{"X-Collector": "private"}})
	if err != nil {
		t.Fatal(err)
	}
	NewWithExporter(nil, exp).Start(ModelCall).End(OK)
	if err := exp.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if forwarded.Load() || exp.ExportErrors() != 1 || client.CheckRedirect != nil {
		t.Fatal("collector redirect forwarded telemetry or changed the caller's client")
	}
}
