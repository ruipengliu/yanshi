package tracing

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseAndFormatTraceparent(t *testing.T) {
	valid := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tc, ok := ParseTraceparent(valid)
	if !ok {
		t.Fatalf("expected valid traceparent")
	}
	if tc.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || tc.SpanID != "00f067aa0ba902b7" || tc.Flags != 1 {
		t.Fatalf("unexpected parsed TraceContext: %+v", tc)
	}
	if got := FormatTraceparent(tc); got != valid {
		t.Fatalf("FormatTraceparent = %q, want %q", got, valid)
	}

	// Future versions (>= 01) with extra trailing fields are accepted per W3C spec.
	if _, ok := ParseTraceparent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-extra"); !ok {
		t.Fatal("expected future version traceparent to be accepted")
	}

	for _, bad := range []string{
		"",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
		"00-1234-00f067aa0ba902b7-01",
	} {
		if _, ok := ParseTraceparent(bad); ok {
			t.Errorf("expected %q to be rejected", bad)
		}
	}
}

func TestValidTracestate(t *testing.T) {
	if !ValidTracestate("vendor1=val1,vendor2=val2") {
		t.Fatal("expected valid tracestate")
	}
	if ValidTracestate("") || ValidTracestate("invalid-no-eq") || ValidTracestate(strings.Repeat("a=b,", 40)) || ValidTracestate("k="+strings.Repeat("x", 600)) {
		t.Fatal("expected invalid tracestate values to be rejected")
	}
}

func TestHTTPExtractInjectAndRemoteSpan(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req := httptest.NewRequest(http.MethodPost, "/v2/sessions", nil)
	req.Header.Set(HeaderTraceparent, incoming)
	req.Header.Set(HeaderTracestate, "rojo=00f067aa0ba902b7")

	ctx, tc, ok := ExtractHTTP(req)
	if !ok || tc.State != "rojo=00f067aa0ba902b7" {
		t.Fatalf("ExtractHTTP failed: ok=%v tc=%+v", ok, tc)
	}
	// Fallback injection without active local span preserves inbound headers.
	h1 := http.Header{}
	InjectHTTP(ctx, h1)
	if got := h1.Get(HeaderTraceparent); got != incoming {
		t.Fatalf("fallback traceparent = %q, want %q", got, incoming)
	}
	if got := h1.Get(HeaderTracestate); got != tc.State {
		t.Fatalf("fallback tracestate = %q, want %q", got, tc.State)
	}

	// StartWithRemote keeps the inbound trace ID even after Set(Exec(...)).
	tr := NewWithExporter(nil, nil)
	if tr.Enabled() {
		t.Fatal("tracer without logger or exporter must stay disabled")
	}
	exp, err := NewExporter(ExporterConfig{Endpoint: "http://127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer exp.Shutdown(context.Background())
	tr = NewWithExporter(nil, exp)
	span, sctx := tr.StartWithRemote(ctx, ExecSubmit, Session("s1"))
	span.Set(Exec("r1"))
	defer span.End(OK)

	h2 := http.Header{}
	InjectHTTP(sctx, h2)
	childTC, ok := ParseTraceparent(h2.Get(HeaderTraceparent))
	if !ok {
		t.Fatalf("invalid injected child traceparent: %q", h2.Get(HeaderTraceparent))
	}
	if childTC.TraceID != tc.TraceID {
		t.Fatalf("child traceID = %q, want remote %q", childTC.TraceID, tc.TraceID)
	}
	if childTC.SpanID == tc.SpanID {
		t.Fatal("child span must have its own spanID")
	}
	if h2.Get(HeaderTracestate) != tc.State {
		t.Fatalf("child tracestate = %q, want %q", h2.Get(HeaderTracestate), tc.State)
	}
}

func TestSpanTraceContextConcurrentAndUnsampled(t *testing.T) {
	// 无 Run ID 的父子 Span 必须共享同一个稳定的 fallback TraceID，且并发调用 TraceContext 无数据竞争。
	var received int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received++
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	exp, err := NewExporter(ExporterConfig{Endpoint: srv.URL, BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewWithExporter(nil, exp)
	parent := tr.Start(ExecSubmit, Session("s1"))
	child := parent.Child(ModelCall)
	ptc, ok1 := parent.TraceContext()
	ctc, ok2 := child.TraceContext()
	if !ok1 || !ok2 || ptc.TraceID == "" || ptc.TraceID != ctc.TraceID {
		t.Fatalf("parent/child traceID mismatch: parent=%+v child=%+v", ptc, ctc)
	}
	done := make(chan TraceContext, 8)
	for range 8 {
		go func() {
			got, _ := parent.TraceContext()
			done <- got
		}()
	}
	for range 8 {
		if got := <-done; got.TraceID != ptc.TraceID {
			t.Fatalf("concurrent TraceContext drifted: got %q want %q", got.TraceID, ptc.TraceID)
		}
	}
	child.End(OK)
	parent.End(OK)

	// 远端 flags=00（未采样）必须保持 flags=00 且不被 OTLP 导出。
	req := httptest.NewRequest(http.MethodGet, "/v2/sessions", nil)
	req.Header.Set(HeaderTraceparent, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
	req.Header.Add(HeaderTracestate, "a=1")
	req.Header.Add(HeaderTracestate, "b=2")
	ctx, rtc, ok := ExtractHTTP(req)
	if !ok || rtc.Flags != 0 || rtc.State != "a=1,b=2" {
		t.Fatalf("ExtractHTTP unsampled: ok=%v tc=%+v", ok, rtc)
	}
	unsampled, _ := tr.StartWithRemote(ctx, ExecSubmit)
	utc, ok := unsampled.TraceContext()
	if !ok || utc.Flags != 0 {
		t.Fatalf("unsampled span must keep flags=0, got %+v", utc)
	}
	unsampled.End(OK)
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if received != 2 {
		t.Fatalf("expected 2 sampled OTLP exports (skipping unsampled span), got %d", received)
	}
}
