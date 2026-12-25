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

func loadAdapterCatalog(path string) (*wiring.StaticAdapterCatalog, []wiring.AdapterRegistration, error) {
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
		r, err := entry.registration()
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

func (e catalogEntry) registration() (wiring.AdapterRegistration, error) {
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
	if protojson.Unmarshal(e.Spec, r.Spec) != nil || r.Spec.RequiresPrepare {
		return r, wiring.ErrInvalidAdapterRegistration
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

func (cfg *serveConfig) configureAdapterCatalog(opts *wiring.Options) ([]wiring.AdapterRegistration, error) {
	var regs []wiring.AdapterRegistration
	if cfg.adapterCatalog != "" && (cfg.roles["gateway"] || cfg.roles["worker"]) {
		catalog, entries, err := loadAdapterCatalog(cfg.adapterCatalog)
		if err != nil {
			return nil, err
		}
		opts.AdapterCatalog = catalog
		for _, r := range entries {
			if r.AdapterID == a2a.AdapterID {
				regs = append(regs, r)
			}
		}
	}
	if len(regs) == 0 {
		if cfg.a2aAdapterURL != "" || cfg.roles["worker"] && cfg.a2aConfig != "" {
			return nil, errors.New("A2A worker requires an a2a registration in -adapter-catalog")
		}
		return nil, nil
	}
	keys := opts.Security.KernelKeys
	var approvalDomains map[string]bool
	if cfg.roles["gateway"] && (cfg.production || cfg.kernelApprovalKeys != "") {
		approvalDomains = approvalSignerDomains(keys)
	}
	for _, r := range regs {
		line := r.BusinessLine
		if cfg.production && strings.TrimSpace(line) == "" {
			return nil, errors.New("-production requires an explicit business_line for A2A in -adapter-catalog")
		}
		if line == "" {
			continue
		}
		if approvalDomains != nil && !approvalDomains[line] {
			return nil, fmt.Errorf("missing -kernel-approval-keys signer for A2A business line %q", line)
		}
		if cfg.workerHandles(line) && (cfg.production || cfg.kernelExecutionKeys != "") && (keys == nil || !keys.CanSignExecutionProof(line)) {
			return nil, fmt.Errorf("missing -kernel-execution-keys signer for A2A business line %q", line)
		}
	}
	if cfg.roles["worker"] && cfg.a2aAdapterURL == "" && (cfg.production || !cfg.roles["adapter"] || cfg.a2aConfig == "") {
		return nil, errors.New("A2A worker requires -a2a-adapter-url")
	}
	return regs, nil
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
