package server

import (
	"fmt"
	"strings"

	spiauth "github.com/ruipengliu/yanshi/spi/auth"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spimodel "github.com/ruipengliu/yanshi/spi/model"
	spinotify "github.com/ruipengliu/yanshi/spi/notify"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spiratelimit "github.com/ruipengliu/yanshi/spi/ratelimit"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
)

func registerFactory[F any](r *Registry, domain Domain, m map[string]F, name string, meta StrategyMeta, factory F, isNil bool) error {
	name = strings.TrimSpace(name)
	if name == "" || isNil {
		return fmt.Errorf("server: %s name and factory are required", domain)
	}
	meta.Name = name
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := m[name]; exists {
		return fmt.Errorf("server: %s %q already registered", domain, name)
	}
	if r.strategies[domain] == nil {
		r.strategies[domain] = make(map[string]StrategyMeta)
	}
	r.strategies[domain][name] = meta
	m[name] = factory
	return nil
}

func lookupFactory[F any](r *Registry, m map[string]F, name string) (F, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := m[strings.TrimSpace(name)]
	return f, ok
}

// --- Blob ---

func (r *Registry) RegisterBlob(name string, meta StrategyMeta, factory spiblob.Factory) error {
	return registerFactory(r, DomainBlob, r.blobFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterBlob(name string, meta StrategyMeta, factory spiblob.Factory) {
	if err := r.RegisterBlob(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) BlobFactory(name string) (spiblob.Factory, bool) {
	return lookupFactory(r, r.blobFactories, name)
}

// --- Sandbox ---

func (r *Registry) RegisterSandbox(name string, meta StrategyMeta, factory spisandbox.Factory) error {
	return registerFactory(r, DomainSandbox, r.sandboxFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterSandbox(name string, meta StrategyMeta, factory spisandbox.Factory) {
	if err := r.RegisterSandbox(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) SandboxFactory(name string) (spisandbox.Factory, bool) {
	return lookupFactory(r, r.sandboxFactories, name)
}

// --- Auth ---

func (r *Registry) RegisterAuth(name string, meta StrategyMeta, factory spiauth.Factory) error {
	return registerFactory(r, DomainAuth, r.authFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterAuth(name string, meta StrategyMeta, factory spiauth.Factory) {
	if err := r.RegisterAuth(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) AuthFactory(name string) (spiauth.Factory, bool) {
	return lookupFactory(r, r.authFactories, name)
}

// --- KMS ---

func (r *Registry) RegisterKMS(name string, meta StrategyMeta, factory spikms.Factory) error {
	return registerFactory(r, DomainKMS, r.kmsFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterKMS(name string, meta StrategyMeta, factory spikms.Factory) {
	if err := r.RegisterKMS(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) KMSFactory(name string) (spikms.Factory, bool) {
	return lookupFactory(r, r.kmsFactories, name)
}

// --- Secrets ---

func (r *Registry) RegisterSecrets(name string, meta StrategyMeta, factory spisecrets.Factory) error {
	return registerFactory(r, DomainSecrets, r.secretsFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterSecrets(name string, meta StrategyMeta, factory spisecrets.Factory) {
	if err := r.RegisterSecrets(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) SecretsFactory(name string) (spisecrets.Factory, bool) {
	return lookupFactory(r, r.secretsFactories, name)
}

// --- Moderation ---

func (r *Registry) RegisterModeration(name string, meta StrategyMeta, factory spipolicy.ModeratorFactory) error {
	return registerFactory(r, DomainModeration, r.moderationFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterModeration(name string, meta StrategyMeta, factory spipolicy.ModeratorFactory) {
	if err := r.RegisterModeration(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) ModerationFactory(name string) (spipolicy.ModeratorFactory, bool) {
	return lookupFactory(r, r.moderationFactories, name)
}

// --- Disclosure ---

func (r *Registry) RegisterDisclosure(name string, meta StrategyMeta, factory spipolicy.DisclosureFactory) error {
	return registerFactory(r, DomainDisclosure, r.disclosureFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterDisclosure(name string, meta StrategyMeta, factory spipolicy.DisclosureFactory) {
	if err := r.RegisterDisclosure(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) DisclosureFactory(name string) (spipolicy.DisclosureFactory, bool) {
	return lookupFactory(r, r.disclosureFactories, name)
}

// --- Relay ---

func (r *Registry) RegisterRelay(name string, meta StrategyMeta, factory spipolicy.RelayFactory) error {
	return registerFactory(r, DomainRelay, r.relayFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterRelay(name string, meta StrategyMeta, factory spipolicy.RelayFactory) {
	if err := r.RegisterRelay(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) RelayFactory(name string) (spipolicy.RelayFactory, bool) {
	return lookupFactory(r, r.relayFactories, name)
}

// --- RateLimit ---

func (r *Registry) RegisterRateLimit(name string, meta StrategyMeta, factory spiratelimit.Factory) error {
	return registerFactory(r, DomainRateLimit, r.rateLimitFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterRateLimit(name string, meta StrategyMeta, factory spiratelimit.Factory) {
	if err := r.RegisterRateLimit(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) RateLimitFactory(name string) (spiratelimit.Factory, bool) {
	return lookupFactory(r, r.rateLimitFactories, name)
}

// --- Admission ---

func (r *Registry) RegisterAdmission(name string, meta StrategyMeta, factory spipolicy.AdmissionFactory) error {
	return registerFactory(r, DomainAdmission, r.admissionFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterAdmission(name string, meta StrategyMeta, factory spipolicy.AdmissionFactory) {
	if err := r.RegisterAdmission(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) AdmissionFactory(name string) (spipolicy.AdmissionFactory, bool) {
	return lookupFactory(r, r.admissionFactories, name)
}

// --- Model ---

func (r *Registry) RegisterModel(name string, meta StrategyMeta, factory spimodel.Factory) error {
	return registerFactory(r, DomainModel, r.modelFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterModel(name string, meta StrategyMeta, factory spimodel.Factory) {
	if err := r.RegisterModel(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) ModelFactory(name string) (spimodel.Factory, bool) {
	return lookupFactory(r, r.modelFactories, name)
}

// --- Notify Pusher & Waker ---

func (r *Registry) RegisterNotifyPusher(name string, meta StrategyMeta, factory spinotify.PusherFactory) error {
	return registerFactory(r, DomainNotifyPusher, r.notifyPusherFactory, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterNotifyPusher(name string, meta StrategyMeta, factory spinotify.PusherFactory) {
	if err := r.RegisterNotifyPusher(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) NotifyPusherFactory(name string) (spinotify.PusherFactory, bool) {
	return lookupFactory(r, r.notifyPusherFactory, name)
}

func (r *Registry) RegisterNotifyWaker(name string, meta StrategyMeta, factory spinotify.WakerFactory) error {
	return registerFactory(r, DomainNotifyWaker, r.notifyWakerFactory, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterNotifyWaker(name string, meta StrategyMeta, factory spinotify.WakerFactory) {
	if err := r.RegisterNotifyWaker(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) NotifyWakerFactory(name string) (spinotify.WakerFactory, bool) {
	return lookupFactory(r, r.notifyWakerFactory, name)
}

// --- Observability (Logging / Tracing / Metrics) ---

func (r *Registry) RegisterLogging(name string, meta StrategyMeta, factory spiobs.LogHandlerFactory) error {
	return registerFactory(r, DomainLogging, r.loggingFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterLogging(name string, meta StrategyMeta, factory spiobs.LogHandlerFactory) {
	if err := r.RegisterLogging(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) LoggingFactory(name string) (spiobs.LogHandlerFactory, bool) {
	return lookupFactory(r, r.loggingFactories, name)
}

func (r *Registry) RegisterTracing(name string, meta StrategyMeta, factory spiobs.SpanExporterFactory) error {
	return registerFactory(r, DomainTracing, r.tracingFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterTracing(name string, meta StrategyMeta, factory spiobs.SpanExporterFactory) {
	if err := r.RegisterTracing(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) TracingFactory(name string) (spiobs.SpanExporterFactory, bool) {
	return lookupFactory(r, r.tracingFactories, name)
}

func (r *Registry) RegisterMetrics(name string, meta StrategyMeta, factory spiobs.MetricsExporterFactory) error {
	return registerFactory(r, DomainMetrics, r.metricsFactories, name, meta, factory, factory == nil)
}

func (r *Registry) MustRegisterMetrics(name string, meta StrategyMeta, factory spiobs.MetricsExporterFactory) {
	if err := r.RegisterMetrics(name, meta, factory); err != nil {
		panic(err)
	}
}

func (r *Registry) MetricsFactory(name string) (spiobs.MetricsExporterFactory, bool) {
	return lookupFactory(r, r.metricsFactories, name)
}
