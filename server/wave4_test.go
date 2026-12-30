package server_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spiconfig "github.com/ruipengliu/yanshi/spi/config"
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spirealtime "github.com/ruipengliu/yanshi/spi/realtime"
)

type stubSPIRealtimeProvider struct {
	mu       sync.Mutex
	lastRef  string
	lastCfg  spirealtime.Config
	sessions []*stubSPIRealtimeSession
}

func (p *stubSPIRealtimeProvider) Has(ref string) bool {
	return ref == "corp/duplex-v1"
}

func (p *stubSPIRealtimeProvider) Open(_ context.Context, ref string, cfg spirealtime.Config) (spirealtime.Session, error) {
	s := &stubSPIRealtimeSession{
		events: make(chan spirealtime.Event, 16),
	}
	p.mu.Lock()
	p.lastRef = ref
	p.lastCfg = cfg
	p.sessions = append(p.sessions, s)
	p.mu.Unlock()
	return s, nil
}

type stubSPIRealtimeSession struct {
	mu       sync.Mutex
	frames   []spirealtime.MediaFrame
	controls []spirealtime.ControlSignal
	tools    [][2]string
	context  [][]spirealtime.Turn
	closed   atomic.Bool
	events   chan spirealtime.Event
}

func (s *stubSPIRealtimeSession) SendFrame(f spirealtime.MediaFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
	return nil
}

func (s *stubSPIRealtimeSession) SendControl(sig spirealtime.ControlSignal) error {
	s.mu.Lock()
	s.controls = append(s.controls, sig)
	s.mu.Unlock()
	return nil
}

func (s *stubSPIRealtimeSession) ToolResult(callID, output string) error {
	s.mu.Lock()
	s.tools = append(s.tools, [2]string{callID, output})
	s.mu.Unlock()
	return nil
}

func (s *stubSPIRealtimeSession) AddContext(turns []spirealtime.Turn) error {
	s.mu.Lock()
	s.context = append(s.context, slices.Clone(turns))
	s.mu.Unlock()
	return nil
}

func (s *stubSPIRealtimeSession) Events() <-chan spirealtime.Event { return s.events }

func (s *stubSPIRealtimeSession) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.events)
	}
	return nil
}

func TestWave4CustomSPIRealtimeProviderThroughModelGateway(t *testing.T) {
	prov := &stubSPIRealtimeProvider{}
	reg := newDefaultWave3Registry()
	reg.MustRegisterRealtime("corp-rt", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spirealtime.BuildOptions) (spirealtime.Provider, error) {
		return prov, nil
	})

	// Verify Preflight accepts strategies.realtime: corp-rt.
	cfg, err := server.LoadConfigBytes([]byte(`
version: 2
profile: local
strategies:
  realtime:
    provider: corp-rt
`), "", nil, reg)
	if err != nil {
		t.Fatalf("LoadConfigBytes: %v", err)
	}
	if _, err := server.Preflight(cfg, reg); err != nil {
		t.Fatalf("Preflight(strategies.realtime=corp-rt): %v", err)
	}

	// Verify wiring.ModelOptions.Realtime accepts realtime.Opener adapted from spi/realtime.Provider.
	var reported []usage.Entry
	var repMu sync.Mutex
	opener := server.AdaptSPIRealtimeForTest(prov)
	stores := wiring.Memory(clock.Real{})
	k := wiring.New(stores, wiring.Options{
		Clock: clock.Real{},
		Models: wiring.ModelOptions{
			Realtime: opener,
		},
		Limits: wiring.LimitOptions{
			Meter: &usage.Meter{
				Reporter: func(_ context.Context, e usage.Entry) error {
					repMu.Lock()
					reported = append(reported, e)
					repMu.Unlock()
					return nil
				},
			},
		},
	})
	if !k.ModelGateway.HasRealtime("corp/duplex-v1") {
		t.Fatal("expected ModelGateway.HasRealtime(corp/duplex-v1) to be true")
	}
	if k.ModelGateway.HasRealtime("unknown/model") {
		t.Fatal("expected ModelGateway.HasRealtime(unknown/model) to be false")
	}

	sess, err := k.ModelGateway.OpenRealtime(t.Context(), modelgw.Admission{
		Scope:         usage.Scope{SessionID: "ses-rt-1", BusinessLine: "acme", EndUser: "alice"},
		TargetID:      "assistant@1",
		AllowedModels: []string{"corp/duplex-v1"},
	}, "corp/duplex-v1", realtime.Config{
		Instructions: "be concise",
		Voice:        "neutral",
	})
	if err != nil {
		t.Fatalf("OpenRealtime: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if err := sess.Audio([]byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("Audio: %v", err)
	}
	if err := sess.Mute(true); err != nil {
		t.Fatalf("Mute: %v", err)
	}
	if err := sess.Say("hello"); err != nil {
		t.Fatalf("Say: %v", err)
	}
	if err := sess.CancelResponse(); err != nil {
		t.Fatalf("CancelResponse: %v", err)
	}
	if err := sess.ToolResult("call-1", `{"ok":true}`); err != nil {
		t.Fatalf("ToolResult: %v", err)
	}
	if err := sess.AddContext([]realtime.Turn{{Role: "user", Text: "hi"}}); err != nil {
		t.Fatalf("AddContext: %v", err)
	}

	prov.mu.Lock()
	spiSess := prov.sessions[0]
	gotCfg := prov.lastCfg
	prov.mu.Unlock()

	if gotCfg.InputCodec != "pcm16le" || gotCfg.InputSampleRate != realtime.InputSampleRate || gotCfg.OutputSampleRate != realtime.OutputSampleRate {
		t.Fatalf("unexpected negotiated spi/realtime Config: %+v", gotCfg)
	}

	// Emit mixed multimodal frames (video ignored by legacy audio adapter, audio + usage forwarded).
	spiSess.events <- spirealtime.Event{
		Kind:  spirealtime.EventMediaFrame,
		Frame: &spirealtime.MediaFrame{Kind: spirealtime.MediaVideo, Codec: "h264", Data: []byte{9, 9}},
	}
	spiSess.events <- spirealtime.Event{
		Kind:  spirealtime.EventMediaFrame,
		Frame: &spirealtime.MediaFrame{Kind: spirealtime.MediaAudio, Codec: "pcm16le", SampleRate: 24000, Channels: 1, Data: []byte{5, 6}},
	}
	spiSess.events <- spirealtime.Event{
		Kind: spirealtime.EventUsageReport,
		Usage: spirealtime.Usage{
			InputAudio:  40,
			OutputAudio: 60,
		},
	}
	spiSess.events <- spirealtime.Event{Kind: spirealtime.EventResponseDone}

	ev1 := <-sess.Events()
	if ev1.Kind != realtime.AssistantAudio || !slices.Equal(ev1.Audio, []byte{5, 6}) {
		t.Fatalf("expected AssistantAudio {5,6}, got %+v", ev1)
	}
	ev2 := <-sess.Events()
	if ev2.Kind != realtime.UsageReport || ev2.Usage.InputAudio != 40 || ev2.Usage.OutputAudio != 60 {
		t.Fatalf("expected UsageReport, got %+v", ev2)
	}
	ev3 := <-sess.Events()
	if ev3.Kind != realtime.ResponseDone {
		t.Fatalf("expected ResponseDone, got %+v", ev3)
	}

	repMu.Lock()
	gotReported := len(reported)
	repMu.Unlock()
	if gotReported == 0 {
		t.Fatal("expected ModelGateway meter Reporter to receive realtime call usage")
	}

	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !spiSess.closed.Load() {
		t.Fatal("expected underlying spi/realtime.Session to be closed")
	}
}

func TestWave4RealtimeDisabledOmitsCallManager(t *testing.T) {
	stores := wiring.Memory(clock.Real{})
	k := wiring.New(stores, wiring.Options{Clock: clock.Real{}})

	rtEnabled := gateway.New(k, gateway.Options{})
	if rtEnabled.Calls == nil || rtEnabled.Channels.Calls == nil {
		t.Fatal("expected Calls manager when DisableRealtime=false")
	}
	rtDisabled := gateway.New(k, gateway.Options{DisableRealtime: true})
	if rtDisabled.Calls != nil || rtDisabled.Channels.Calls != nil {
		t.Fatal("expected Calls manager to be nil when DisableRealtime=true")
	}

	// End-to-end boot with runtime.features.realtime: false and strategies.realtime: none.
	reg := newDefaultWave3Registry()
	addr := allocLoopbackAddr(t)
	_, stop := startWave3Server(t, reg, `
version: 2
profile: local
runtime:
  addr: "`+addr+`"
  features:
    realtime: false
strategies:
  realtime:
    provider: none
`)
	stop()
}

type failingByteSource struct {
	loads atomic.Int64
}

func (f *failingByteSource) Load(context.Context) (spiconfig.DocumentSnapshot, error) {
	f.loads.Add(1)
	return spiconfig.DocumentSnapshot{}, spi.NewError("should_not_load", "sources.providers must not be loaded when custom model strategy is active", nil)
}

func (f *failingByteSource) Watch(context.Context, func(spiconfig.DocumentSnapshot) error) error {
	return nil
}

func TestWave4CustomModelSkipsBuiltinProvidersSource(t *testing.T) {
	reg := newDefaultWave3Registry()
	badProviders := &failingByteSource{}
	reg.MustRegisterConfigSource("boom-providers", func(context.Context, spi.RawConfig) (spiconfig.ByteSource, error) {
		return badProviders, nil
	})
	extModel := &externalMeterModel{}
	reg.MustRegisterModel("corp-llm", server.StrategyMeta{}, func(context.Context, spi.RawConfig, spimodel.BuildOptions) (spimodel.Result, error) {
		return spimodel.Result{Provider: extModel}, nil
	})

	addr := allocLoopbackAddr(t)
	_, stop := startWave3Server(t, reg, `
version: 2
profile: local
runtime:
  addr: "`+addr+`"
sources:
  providers:
    provider: boom-providers
strategies:
  model:
    provider: corp-llm
`)
	defer stop()

	if badProviders.loads.Load() != 0 {
		t.Fatalf("expected custom model strategy to skip loading sources.providers, got %d loads", badProviders.loads.Load())
	}
}
