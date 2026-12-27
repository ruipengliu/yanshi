package main

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/extensions/a2a"
	"github.com/ruipengliu/yanshi/internal/extensions/httpadapter"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
)

// 公共目录与含对端凭据的登记文件分开解码，不接受扩展字段。
type catalogEntry struct {
	AdapterID              string         `json:"adapter_id"`
	ReceiverID             string         `json:"receiver_id"`
	BusinessLine           string         `json:"business_line"`
	TargetID               string         `json:"target_id"`
	TargetVersion          string         `json:"target_version"`
	Recipient              string         `json:"recipient"`
	Resource               string         `json:"resource"`
	Operation              string         `json:"operation"`
	Description            string         `json:"description"`
	ParamsSchemaJSON       jsontext.Value `json:"params_schema_json"`
	PolicyVersion          string         `json:"policy_version"`
	ReconcileTTL           string         `json:"reconcile_ttl"`
	ApprovalParams         []string       `json:"approval_params"`
	OptionalApprovalParams []string       `json:"optional_approval_params"`
	AllowedDestinations    []string       `json:"allowed_destinations"`
	ReadOnly               bool           `json:"read_only"`
	LocalDestination       *bool          `json:"local_destination"`
	ExitKind               string         `json:"exit_kind"`
	Risk                   string         `json:"risk"`
	ApprovalMode           string         `json:"approval_mode"`
	Spec                   jsontext.Value `json:"spec"`
}

func parseAdapterEndpoints(raw string) (map[string]string, error) {
	out := make(map[string]string)
	for i, item := range splitTrimmed(raw) {
		id, endpoint, ok := strings.Cut(item, "=")
		id, endpoint = strings.TrimSpace(id), strings.TrimSpace(endpoint)
		if !ok || id == "" || endpoint == "" || !validA2AURL(endpoint, false) {
			return nil, fmt.Errorf("invalid -adapter-endpoints entry #%d (want id=url)", i+1)
		}
		if _, dup := out[id]; dup {
			return nil, fmt.Errorf("duplicate -adapter-endpoints id at entry #%d", i+1)
		}
		out[id] = endpoint
	}
	return out, nil
}

func adapterEndpointToken(adapterID string) string {
	envName := "YANSHI_ADAPTER_TOKEN_" + strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(adapterID))
	if tok := strings.TrimSpace(os.Getenv(envName)); tok != "" {
		return tok
	}
	return strings.TrimSpace(os.Getenv("YANSHI_ADAPTER_TOKEN"))
}

func loadAdapterCatalog(path string) (*wiring.StaticAdapterCatalog, []wiring.AdapterRegistration, error) {
	return loadAdapterCatalogWithClients(path, nil)
}

func loadAdapterCatalogWithClients(path string, clients map[string]*httpadapter.Client) (*wiring.StaticAdapterCatalog, []wiring.AdapterRegistration, error) {
	raw, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G703: operator-supplied CLI config path
	if err != nil {
		return nil, nil, errors.New("cannot read -adapter-catalog")
	}
	var entries []catalogEntry
	if jsonv2.Unmarshal(raw, &entries, jsonv2.RejectUnknownMembers(true)) != nil || len(entries) == 0 {
		return nil, nil, errors.New("invalid -adapter-catalog")
	}
	regs := make([]wiring.AdapterRegistration, len(entries))
	for i, entry := range entries {
		r, err := entry.registration(clients[entry.AdapterID])
		if err != nil {
			return nil, nil, fmt.Errorf("invalid -adapter-catalog entry %d: %w", i, err)
		}
		regs[i] = r
	}
	catalog, err := wiring.NewStaticAdapterCatalog(regs...)
	if err != nil {
		return nil, nil, fmt.Errorf("-adapter-catalog: %w", err)
	}
	return catalog, regs, nil
}

func (e catalogEntry) registration(remote *httpadapter.Client) (wiring.AdapterRegistration, error) {
	r := wiring.AdapterRegistration{
		AdapterID: e.AdapterID, ReceiverID: e.ReceiverID, BusinessLine: e.BusinessLine, TargetID: e.TargetID, TargetVersion: e.TargetVersion,
		Recipient: e.Recipient, Resource: e.Resource, Operation: e.Operation, Description: e.Description,
		PolicyVersion: e.PolicyVersion, ApprovalParams: e.ApprovalParams, OptionalApprovalParams: e.OptionalApprovalParams,
		AllowedDestinations: e.AllowedDestinations, ReadOnly: e.ReadOnly, LocalDestination: e.LocalDestination,
		Risk:         map[string]v2.Risk{"low": v2.Risk_RISK_LOW, "high": v2.Risk_RISK_HIGH}[e.Risk],
		ApprovalMode: map[string]wiring.ApprovalMode{"always": wiring.ApprovalModeAlways, "taint_gated": wiring.ApprovalModeTaintGated, "exempt": wiring.ApprovalModeExempt}[e.ApprovalMode],
		Spec:         new(v2.AdapterCapabilitySpec),
	}
	switch e.ExitKind {
	case "":
	case "capability_adapter":
		r.ExitKind = policy.ExitCapabilityAdapter
	case "third_party_a2a":
		r.ExitKind = policy.ExitThirdPartyA2A
	default:
		return r, wiring.ErrInvalidAdapterRegistration
	}
	if e.ReconcileTTL != "" {
		ttl, err := time.ParseDuration(e.ReconcileTTL)
		if err != nil {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.ReconcileTTL = ttl
	}
	if len(e.ParamsSchemaJSON) > 0 {
		schema := e.ParamsSchemaJSON
		if schema.Kind() == '"' {
			var str string
			if jsonv2.Unmarshal(schema, &str) != nil {
				return r, wiring.ErrInvalidAdapterRegistration
			}
			schema = jsontext.Value(str)
		}
		if !schema.IsValid() || schema.Kind() != '{' {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.ParamsSchemaJSON = schema
	}
	// protojson 也接受驼峰别名和 optional_meta。先按目录白名单核对原始键名。
	var fields map[string]jsontext.Value
	if jsonv2.Unmarshal(e.Spec, &fields) != nil {
		return r, wiring.ErrInvalidAdapterRegistration
	}
	for name := range fields {
		switch name {
		case "capability_id", "capability_version", "canonicalizer_version", "idempotency_mode", "idempotency_window_seconds",
			"reconcile_mode", "cancel_mode", "requires_prepare", "allowed_data_labels":
		default:
			return r, wiring.ErrInvalidAdapterRegistration
		}
	}
	if protojson.Unmarshal(e.Spec, r.Spec) != nil {
		return r, wiring.ErrInvalidAdapterRegistration
	}
	if r.Spec.RequiresPrepare {
		if remote == nil || r.AdapterID == a2a.AdapterID {
			return r, wiring.ErrInvalidAdapterRegistration
		}
		r.Preparer = remote.Prepare
	}
	return r, nil
}

func verifyRemoteA2ACatalog(ctx context.Context, remote *a2a.Remote, regs []wiring.AdapterRegistration) error {
	descriptors, err := remote.Descriptors(ctx)
	if err != nil {
		return fmt.Errorf("A2A descriptor discovery: %w", err)
	}
	return verifyA2ACatalog(descriptors, regs)
}

func verifyA2ACatalog(descriptors []a2a.Descriptor, regs []wiring.AdapterRegistration) error {
	for _, r := range regs {
		if r.AdapterID != a2a.AdapterID {
			continue
		}
		matched := false
		for _, d := range descriptors {
			a, b := r.Spec, d.Spec
			if a == nil || b == nil || a.CapabilityId != b.CapabilityId || a.CapabilityVersion != b.CapabilityVersion {
				continue
			}
			if matched || r.AdapterID != d.AdapterID || r.ReceiverID != d.ReceiverID || r.Recipient != d.Recipient || r.Resource != d.Resource ||
				a.CanonicalizerVersion != b.CanonicalizerVersion || a.IdempotencyMode != b.IdempotencyMode ||
				a.IdempotencyWindowSeconds != b.IdempotencyWindowSeconds || a.ReconcileMode != b.ReconcileMode ||
				a.CancelMode != b.CancelMode || a.RequiresPrepare != b.RequiresPrepare ||
				len(d.BusinessLines) > 0 && (r.BusinessLine == "" || !slices.Contains(d.BusinessLines, r.BusinessLine)) {
				return errors.New("A2A descriptor mismatch")
			}
			matched = true
		}
		if !matched {
			return errors.New("missing A2A descriptor")
		}
	}
	return nil
}

func (cfg *serveConfig) configureAdapterCatalog(opts *wiring.Options) ([]wiring.AdapterRegistration, []wiring.AdapterRegistration, map[string]*httpadapter.Client, error) {
	var externalClients map[string]*httpadapter.Client
	if cfg.adapterEndpoints != "" && (cfg.roles["gateway"] || cfg.roles["worker"]) {
		endpoints, err := parseAdapterEndpoints(cfg.adapterEndpoints)
		if err != nil {
			return nil, nil, nil, err
		}
		externalClients = make(map[string]*httpadapter.Client, len(endpoints))
		for id, rawURL := range endpoints {
			if id == a2a.AdapterID {
				return nil, nil, nil, errors.New("use -a2a-adapter-url instead of -adapter-endpoints for a2a")
			}
			cl, err := httpadapter.New(id, rawURL, adapterEndpointToken(id), nil)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("-adapter-endpoints %q: %w", id, err)
			}
			externalClients[id] = cl
		}
	}
	var a2aRegs, extRegs []wiring.AdapterRegistration
	if cfg.adapterCatalog != "" && (cfg.roles["gateway"] || cfg.roles["worker"]) {
		catalog, entries, err := loadAdapterCatalogWithClients(cfg.adapterCatalog, externalClients)
		if err != nil {
			return nil, nil, nil, err
		}
		opts.AdapterCatalog = catalog
		for _, r := range entries {
			if r.AdapterID == a2a.AdapterID {
				a2aRegs = append(a2aRegs, r)
			} else if externalClients[r.AdapterID] != nil {
				extRegs = append(extRegs, r)
			}
		}
	}
	if len(a2aRegs) == 0 && (cfg.a2aAdapterURL != "" || cfg.roles["worker"] && cfg.a2aConfig != "") {
		return nil, nil, nil, errors.New("A2A worker requires an a2a registration in -adapter-catalog")
	}
	keys := opts.Security.KernelKeys
	var approvalDomains map[string]bool
	if cfg.roles["gateway"] && (cfg.production || cfg.kernelApprovalKeys != "") {
		approvalDomains = approvalSignerDomains(keys)
	}
	checkRegs := slices.Concat(a2aRegs, extRegs)
	for _, r := range checkRegs {
		line := r.BusinessLine
		if cfg.production && strings.TrimSpace(line) == "" {
			return nil, nil, nil, fmt.Errorf("-production requires an explicit business_line for adapter %q in -adapter-catalog", r.AdapterID)
		}
		if line == "" {
			continue
		}
		if approvalDomains != nil && !approvalDomains[line] {
			return nil, nil, nil, fmt.Errorf("missing -kernel-approval-keys signer for adapter %q business line %q", r.AdapterID, line)
		}
		if cfg.workerHandles(line) && (cfg.production || cfg.kernelExecutionKeys != "") && (keys == nil || !keys.CanSignExecutionProof(line)) {
			return nil, nil, nil, fmt.Errorf("missing -kernel-execution-keys signer for adapter %q business line %q", r.AdapterID, line)
		}
	}
	if len(a2aRegs) > 0 && cfg.roles["worker"] && cfg.a2aAdapterURL == "" && (cfg.production || !cfg.roles["adapter"] || cfg.a2aConfig == "") {
		return nil, nil, nil, errors.New("A2A worker requires -a2a-adapter-url")
	}
	return a2aRegs, extRegs, externalClients, nil
}

func (s *runtimeSetup) configureA2AWorker(ctx context.Context, cfg *serveConfig, token string, local *a2a.Adapter) error {
	if !cfg.roles["worker"] || len(s.a2aRegs) == 0 {
		return nil
	}
	var receiver a2a.Receiver
	if cfg.a2aAdapterURL != "" {
		if strings.TrimSpace(token) == "" {
			return errors.New("-a2a-adapter-url requires YANSHI_ADAPTER_TOKEN")
		}
		remote, err := a2a.NewRemote(cfg.a2aAdapterURL, token, nil)
		if err != nil {
			return err
		}
		if err := verifyRemoteA2ACatalog(ctx, remote, s.a2aRegs); err != nil {
			return err
		}
		receiver = remote
	} else {
		if cfg.production || local == nil || !cfg.roles["adapter"] || cfg.a2aConfig == "" {
			return errors.New("missing A2A receiver")
		}
		descriptors, err := local.Descriptors(ctx)
		if err != nil {
			return err
		}
		if err := verifyA2ACatalog(descriptors, s.a2aRegs); err != nil {
			return err
		}
		receiver = local
	}
	if s.opts.EffectAdapterFactories == nil {
		s.opts.EffectAdapterFactories = make(map[string]wiring.EffectAdapterFactory)
	}
	s.opts.EffectAdapterFactories[a2a.AdapterID] = func(services wiring.AdapterServices) effect.AdapterClient {
		return a2a.EffectClient{Receiver: receiver, RecordEvidence: services.RecordEvidence}
	}
	return nil
}

func (s *runtimeSetup) configureExternalAdapters(ctx context.Context, cfg *serveConfig) error {
	if !cfg.roles["worker"] || len(s.extClients) == 0 {
		return nil
	}
	byAdapter := make(map[string][]wiring.AdapterRegistration)
	for _, r := range s.extRegs {
		byAdapter[r.AdapterID] = append(byAdapter[r.AdapterID], r)
	}
	for id, cl := range s.extClients {
		regs := byAdapter[id]
		if len(regs) == 0 {
			continue
		}
		descs, err := cl.Descriptors(ctx)
		if err != nil {
			return fmt.Errorf("adapter %q descriptor discovery: %w", id, err)
		}
		if err := httpadapter.VerifyCatalog(descs, regs); err != nil {
			return fmt.Errorf("adapter %q: %w", id, err)
		}
		if s.opts.EffectAdapterFactories == nil {
			s.opts.EffectAdapterFactories = make(map[string]wiring.EffectAdapterFactory)
		}
		client := cl
		s.opts.EffectAdapterFactories[id] = func(wiring.AdapterServices) effect.AdapterClient {
			return client
		}
	}
	return nil
}
