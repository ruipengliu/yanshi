package builtins

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spirealtime "github.com/ruipengliu/yanshi/spi/realtime"
	spispeech "github.com/ruipengliu/yanshi/spi/speech"
)

// --- Built-in Moderation factories (none, mock, http, failover) ---

func noneModerationFactory(_ context.Context, _ spi.RawConfig, opts spipolicy.BuildOptions) (spipolicy.Moderator, error) {
	if opts.Logger != nil {
		opts.Logger.Warn("content moderation is disabled (provider=none): not allowed in production")
	}
	return nil, nil
}

func mockModerationFactory(_ context.Context, raw spi.RawConfig, opts spipolicy.BuildOptions) (spipolicy.Moderator, error) {
	var mc ModerationMockConfig
	if err := raw.Decode(&mc); err != nil {
		return nil, err
	}
	m := moderation.Mock{Terms: moderation.MockTerms}
	if strings.TrimSpace(mc.TermsPath) != "" {
		terms, err := moderation.LoadTerms(mc.TermsPath)
		if err != nil {
			return nil, errors.New("cannot load moderation mock terms_path")
		}
		m.Terms = terms
	}
	metrics.ModerationMock.Set(1)
	if opts.Logger != nil {
		opts.Logger.Warn("content moderation uses the MOCK provider (keyword list): replace it with a real provider before launch", "terms", len(m.Terms))
	}
	return kernelModeratorToSPI{m: m}, nil
}

func httpModerationFactory(_ context.Context, raw spi.RawConfig, opts spipolicy.BuildOptions) (spipolicy.Moderator, error) {
	var hc ModerationHTTPConfig
	if err := raw.Decode(&hc); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(hc.Timeout, 3*time.Second)
	if err != nil {
		return nil, err
	}
	urls := collectModerationURLs(hc)
	if len(urls) == 0 {
		return nil, errors.New("moderation http requires url/urls or YANSHI_MODERATION_URL")
	}
	tokEnv := hc.TokenEnv
	if tokEnv == "" {
		tokEnv = "YANSHI_MODERATION_TOKEN"
	}
	tok := os.Getenv(tokEnv)
	if len(urls) == 1 {
		m, err := makeHTTPModerator(urls[0], tok, timeout, opts.Logger)
		if err != nil {
			return nil, err
		}
		return kernelModeratorToSPI{m: m}, nil
	}
	f := moderation.Failover{Timeout: timeout}
	for i, u := range urls {
		m, err := makeHTTPModerator(u, tok, timeout, opts.Logger)
		if err != nil {
			return nil, err
		}
		f.Names = append(f.Names, fmt.Sprintf("http-%d", i+1))
		f.Providers = append(f.Providers, m)
	}
	if opts.Logger != nil {
		opts.Logger.Info("content moderation failover", "providers", f.Names, "timeout", timeout)
	}
	return kernelModeratorToSPI{m: f}, nil
}

func failoverModerationFactory(reg *server.Registry) spipolicy.ModeratorFactory {
	return func(ctx context.Context, raw spi.RawConfig, opts spipolicy.BuildOptions) (spipolicy.Moderator, error) {
		var fc ModerationFailoverConfig
		if err := raw.Decode(&fc); err != nil {
			return nil, err
		}
		timeout, err := server.ParseDuration(fc.Timeout, 3*time.Second)
		if err != nil {
			return nil, err
		}
		if len(fc.Chain) == 0 {
			return nil, errors.New("moderation failover requires a non-empty chain")
		}
		f := moderation.Failover{Timeout: timeout}
		for _, item := range fc.Chain {
			if item.Provider == "none" {
				return nil, errors.New("moderation failover chain cannot include none")
			}
			subFactory, ok := reg.ModerationFactory(item.Provider)
			if !ok {
				return nil, fmt.Errorf("unknown moderation provider %q in failover chain", item.Provider)
			}
			subMod, err := subFactory(ctx, item.Config.AsRawConfig(), opts)
			if err != nil {
				return nil, err
			}
			f.Names = append(f.Names, item.Provider)
			f.Providers = append(f.Providers, spiModeratorToKernel{m: subMod})
		}
		if opts.Logger != nil {
			opts.Logger.Info("content moderation failover", "providers", f.Names, "timeout", timeout)
		}
		return kernelModeratorToSPI{m: f}, nil
	}
}

func makeHTTPModerator(endpointURL, token string, timeout time.Duration, logger *slog.Logger) (moderation.Moderator, error) {
	u, err := url.Parse(endpointURL)
	if err != nil || endpointURL == "" || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("moderation http requires an http(s) url")
	}
	var headers map[string]string
	if token != "" {
		headers = map[string]string{"Authorization": "Bearer " + token}
	}
	if logger != nil {
		logger.Info("content moderation uses HTTP webhook", "timeout", timeout)
	}
	return moderation.HTTP{URL: endpointURL, Headers: headers, Timeout: timeout}, nil
}

type kernelModeratorToSPI struct {
	m moderation.Moderator
}

func (a kernelModeratorToSPI) Check(ctx context.Context, req spipolicy.ModerationRequest) (spipolicy.ModerationVerdict, error) {
	stage := moderation.Input
	if req.Stage == spipolicy.StageOutput {
		stage = moderation.Output
	}
	imgs := make([]moderation.Image, len(req.Images))
	for i, img := range req.Images {
		imgs[i] = moderation.Image{ArtifactID: img.ArtifactID, MimeType: img.MimeType, Size: img.Size, SHA256: img.SHA256}
	}
	aud := make([]moderation.Audio, len(req.Audio))
	for i, x := range req.Audio {
		aud[i] = moderation.Audio{ArtifactID: x.ArtifactID, MimeType: x.MimeType, Size: x.Size, SHA256: x.SHA256}
	}
	v, err := a.m.Check(ctx, moderation.Request{
		Stage:        stage,
		BusinessLine: req.Tenant.BusinessLine,
		SessionID:    req.SessionID,
		Text:         req.Text,
		Images:       imgs,
		Audio:        aud,
	})
	if err != nil {
		return spipolicy.ModerationVerdict{}, err
	}
	return spipolicy.ModerationVerdict{Block: v.Block, Labels: v.Labels}, nil
}

type spiModeratorToKernel struct {
	m spipolicy.Moderator
}

func (a spiModeratorToKernel) Check(ctx context.Context, req moderation.Request) (moderation.Verdict, error) {
	if a.m == nil {
		return moderation.Verdict{}, nil
	}
	stage := spipolicy.StageInput
	if req.Stage == moderation.Output {
		stage = spipolicy.StageOutput
	}
	imgs := make([]spipolicy.MediaRef, len(req.Images))
	for i, img := range req.Images {
		imgs[i] = spipolicy.MediaRef{ArtifactID: img.ArtifactID, MimeType: img.MimeType, Size: img.Size, SHA256: img.SHA256}
	}
	aud := make([]spipolicy.MediaRef, len(req.Audio))
	for i, x := range req.Audio {
		aud[i] = spipolicy.MediaRef{ArtifactID: x.ArtifactID, MimeType: x.MimeType, Size: x.Size, SHA256: x.SHA256}
	}
	v, err := a.m.Check(ctx, spipolicy.ModerationRequest{
		Tenant:    spi.TenantContext{BusinessLine: req.BusinessLine},
		Stage:     stage,
		SessionID: req.SessionID,
		Text:      req.Text,
		Images:    imgs,
		Audio:     aud,
	})
	if err != nil {
		return moderation.Verdict{}, err
	}
	return moderation.Verdict{Block: v.Block, Labels: v.Labels}, nil
}

// --- Built-in Disclosure factories (none, http) ---

func noneDisclosureFactory(context.Context, spi.RawConfig, spipolicy.BuildOptions) ([]spipolicy.DisclosureHook, error) {
	return nil, nil
}

func httpDisclosureFactory(_ context.Context, raw spi.RawConfig, _ spipolicy.BuildOptions) ([]spipolicy.DisclosureHook, error) {
	var dc DisclosureHTTPConfig
	if err := raw.Decode(&dc); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(dc.Timeout, 3*time.Second)
	if err != nil {
		return nil, err
	}
	tokEnv := dc.TokenEnv
	if tokEnv == "" {
		tokEnv = "YANSHI_DISCLOSURE_HOOK_TOKEN"
	}
	tok := os.Getenv(tokEnv)
	hooks := make([]spipolicy.DisclosureHook, 0, len(dc.URLs))
	for _, rawURL := range dc.URLs {
		h, err := httpadapter.NewDisclosureHookClient(strings.TrimSpace(rawURL), tok, timeout, nil)
		if err != nil {
			return nil, fmt.Errorf("strategies.disclosure: %w", err)
		}
		hooks = append(hooks, kernelDisclosureToSPI{h: h})
	}
	return hooks, nil
}

type kernelDisclosureToSPI struct {
	h policy.RiskHook
}

func (a kernelDisclosureToSPI) TightenDisclosure(ctx context.Context, req spipolicy.DisclosureRequest, base spipolicy.DisclosureDecision) (spipolicy.DisclosureDecision, error) {
	kReq := policy.DisclosureRequest{
		Exit:         parseExitKind(req.ExitKind),
		SessionID:    req.SessionID,
		BusinessLine: req.Tenant.BusinessLine,
		EndUser:      req.Tenant.EndUser,
		Destination:  req.Recipient,
		Local:        req.LocalDestination,
	}
	kReq.Labels = req.Labels
	if req.Untrusted {
		kReq.Provenance = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
	}
	kBase := policy.DisclosureDecision{
		Decision:         policy.Allow,
		RequiredApproval: base.RequireApproval,
	}
	if !base.Allow {
		kBase.Decision = policy.Deny
	} else if base.RequireApproval {
		kBase.Decision = policy.RequireApproval
	}
	next, err := a.h.TightenDisclosure(ctx, kReq, kBase)
	if err != nil {
		return spipolicy.DisclosureDecision{}, err
	}
	return spipolicy.DisclosureDecision{
		Allow:           next.Decision != policy.Deny,
		RequireApproval: next.RequiredApproval || next.Decision == policy.RequireApproval,
	}, nil
}

func parseExitKind(name string) policy.ExitKind {
	switch name {
	case "reply_artifact":
		return policy.ExitReplyArtifact
	case "interaction_card":
		return policy.ExitInteractionCard
	case "capability_adapter":
		return policy.ExitCapabilityAdapter
	case "memory_schedule_write":
		return policy.ExitMemoryScheduleWrite
	case "external_loop":
		return policy.ExitExternalLoop
	case "third_party_a2a":
		return policy.ExitThirdPartyA2A
	default:
		return 0
	}
}

// --- Built-in Relay factories (deny-all, static, http) ---

func denyAllRelayFactory(context.Context, spi.RawConfig, spipolicy.BuildOptions) (spipolicy.RelayPolicy, error) {
	return nil, nil
}

func staticRelayFactory(_ context.Context, raw spi.RawConfig, _ spipolicy.BuildOptions) (spipolicy.RelayPolicy, error) {
	var rc RelayStaticConfig
	if err := raw.Decode(&rc); err != nil {
		return nil, err
	}
	allowed := make(map[string]map[string]bool)
	for i, entry := range rc.Allow {
		bl, dest, ok := strings.Cut(entry, "=")
		bl, dest = strings.TrimSpace(bl), strings.TrimSpace(dest)
		if !ok || bl == "" || dest == "" {
			return nil, fmt.Errorf("invalid static relay entry #%d (want business_line=destination or *)", i+1)
		}
		if allowed[bl] == nil {
			allowed[bl] = make(map[string]bool)
		}
		allowed[bl][dest] = true
	}
	return relayFunc(func(_ context.Context, t spi.TenantContext, destination string) (bool, error) {
		m := allowed[t.BusinessLine]
		return m != nil && (m["*"] || m[destination]), nil
	}), nil
}

func httpRelayFactory(_ context.Context, raw spi.RawConfig, _ spipolicy.BuildOptions) (spipolicy.RelayPolicy, error) {
	var hc RelayHTTPConfig
	if err := raw.Decode(&hc); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(hc.Timeout, 2*time.Second)
	if err != nil {
		return nil, err
	}
	tokEnv := hc.TokenEnv
	if tokEnv == "" {
		tokEnv = "YANSHI_RELAY_POLICY_TOKEN"
	}
	rc, err := httpadapter.NewRelayPolicyClient(hc.URL, os.Getenv(tokEnv), timeout, nil)
	if err != nil {
		return nil, fmt.Errorf("strategies.relay: %w", err)
	}
	return relayFunc(func(ctx context.Context, t spi.TenantContext, destination string) (bool, error) {
		return rc.AcceptRelay(ctx, t.BusinessLine, destination)
	}), nil
}

type relayFunc func(ctx context.Context, t spi.TenantContext, destination string) (bool, error)

func (f relayFunc) AllowRelay(ctx context.Context, t spi.TenantContext, destination string) (bool, error) {
	return f(ctx, t, destination)
}

// --- Built-in Speech & Notify Pusher/Waker factories ---

func noneSpeechFactory(context.Context, spi.RawConfig, spispeech.BuildOptions) (spispeech.Provider, error) {
	return nil, nil
}

func noneRealtimeFactory(context.Context, spi.RawConfig, spirealtime.BuildOptions) (spirealtime.Provider, error) {
	return nil, nil
}

func nonePusherFactory(context.Context, spi.RawConfig, spinotify.BuildOptions) (spinotify.Pusher, error) {
	return nil, nil
}

func logPusherFactory(_ context.Context, _ spi.RawConfig, opts spinotify.BuildOptions) (spinotify.Pusher, error) {
	return kernelPusherToSPI{p: notify.LogPusher{Logger: opts.Logger}}, nil
}

func webhookPusherFactory(_ context.Context, raw spi.RawConfig, opts spinotify.BuildOptions) (spinotify.Pusher, error) {
	var wc WebhookNotifyConfig
	if err := raw.Decode(&wc); err != nil {
		return nil, err
	}
	envName := wc.SecretEnv
	if envName == "" {
		envName = "YANSHI_PUSH_WEBHOOK_SECRET"
	}
	return kernelPusherToSPI{p: &notify.WebhookPusher{
		URL:    wc.URL,
		Secret: os.Getenv(envName),
		Clock:  funcClock{now: opts.Now},
	}}, nil
}

type kernelPusherToSPI struct {
	p notify.Pusher
}

func (a kernelPusherToSPI) Push(ctx context.Context, d spinotify.Device, m spinotify.Message) error {
	err := a.p.Push(ctx, &notify.Device{
		BusinessLine: d.Tenant.BusinessLine,
		EndUser:      d.Tenant.EndUser,
		DeviceID:     d.DeviceID,
		Platform:     d.Platform,
		Token:        d.Token,
	}, notify.Message{
		Kind:      notify.Kind(m.Kind),
		SessionID: m.SessionID,
		ExecID:    m.ExecID,
		CallID:    m.CallID,
		Failed:    m.Failed,
	})
	if errors.Is(err, notify.ErrInvalidToken) {
		return spinotify.ErrInvalidToken
	}
	return err
}

func noneWakerFactory(context.Context, spi.RawConfig, spinotify.BuildOptions) (spinotify.DeviceWaker, error) {
	return nil, nil
}

func webhookWakerFactory(_ context.Context, raw spi.RawConfig, opts spinotify.BuildOptions) (spinotify.DeviceWaker, error) {
	var wc WebhookNotifyConfig
	if err := raw.Decode(&wc); err != nil {
		return nil, err
	}
	envName := wc.SecretEnv
	if envName == "" {
		envName = "YANSHI_WAKE_WEBHOOK_SECRET"
	}
	w := &node.WebhookWaker{
		URL:    wc.URL,
		Secret: os.Getenv(envName),
		Clock:  funcClock{now: opts.Now},
		Logger: opts.Logger,
	}
	return wakerFunc(func(ctx context.Context, t spi.TenantContext, nodeID, _ string) error {
		w.Wake(ctx, &node.Info{
			NodeID: nodeID,
			Scope:  node.Scope{BusinessLine: t.BusinessLine, EndUser: t.EndUser},
		})
		return nil
	}), nil
}

type wakerFunc func(ctx context.Context, t spi.TenantContext, nodeID, sessionID string) error

func (f wakerFunc) Wake(ctx context.Context, t spi.TenantContext, nodeID, sessionID string) error {
	return f(ctx, t, nodeID, sessionID)
}
