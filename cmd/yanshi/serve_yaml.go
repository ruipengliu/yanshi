package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

type serveYAML struct {
	Production    *bool    `yaml:"production"`
	Roles         []string `yaml:"roles"`
	Addr          *string  `yaml:"addr"`
	PeerAddr      *string  `yaml:"peer_addr"`
	PeerAdvertise *string  `yaml:"peer_advertise"`
	LogFormat     *string  `yaml:"log_format"`
	Trace         *bool    `yaml:"trace"`
	Console       *bool    `yaml:"console"`
	Faults        *bool    `yaml:"faults"`
	Targets       *string  `yaml:"targets"`
	MCP           *string  `yaml:"mcp"`
	Pricing       *string  `yaml:"pricing"`
	Providers     *string  `yaml:"providers"`

	Storage *struct {
		Kind         *string `yaml:"kind"`
		Shards       *string `yaml:"shards"`
		PGDSN        *string `yaml:"pg_dsn"`
		PGListenDSN  *string `yaml:"pg_listen_dsn"`
		NotifyShards *int    `yaml:"notify_shards"`
		Migrate      *bool   `yaml:"migrate"`
		Blob         *string `yaml:"blob"`
		BlobDir      *string `yaml:"blob_dir"`
		S3Endpoint   *string `yaml:"s3_endpoint"`
		S3Bucket     *string `yaml:"s3_bucket"`
		S3SSL        *bool   `yaml:"s3_ssl"`
		S3IAMAuth    *bool   `yaml:"s3_iam_auth"`
	} `yaml:"storage"`

	Workers *struct {
		Count              *int    `yaml:"count"`
		InteractiveWorkers *int    `yaml:"interactive_workers"`
		Pool               *string `yaml:"pool"`
		BusinessLines      *string `yaml:"business_lines"`
		DrainTimeout       *string `yaml:"drain_timeout"`
		LeaseTTL           *string `yaml:"lease_ttl"`
		SandboxControllers *int    `yaml:"sandbox_controllers"`
	} `yaml:"workers"`

	Sandbox *struct {
		Kind             *string `yaml:"kind"`
		HTTPURL          *string `yaml:"http_url"`
		Image            *string `yaml:"image"`
		Runtime          *string `yaml:"runtime"`
		RuntimeClass     *string `yaml:"runtime_class"`
		K8sNamespace     *string `yaml:"k8s_namespace"`
		K8sAPI           *string `yaml:"k8s_api"`
		K8sTokenFile     *string `yaml:"k8s_token_file"`
		K8sCAFile        *string `yaml:"k8s_ca_file"`
		WorkspaceLimitMB *int    `yaml:"workspace_limit_mb"`
	} `yaml:"sandbox"`

	Security *struct {
		Auth                 *string  `yaml:"auth"`
		AuthAudience         *string  `yaml:"auth_audience"`
		BusinessLines        *string  `yaml:"businesslines"`
		InsecureRemote       *bool    `yaml:"insecure_remote"`
		OutboxV2Keys         *string  `yaml:"outbox_v2_keys"`
		SessionKeySecretFile *string  `yaml:"session_key_secret_file"`
		KernelApprovalKeys   *string  `yaml:"kernel_approval_keys"`
		KernelExecutionKeys  *string  `yaml:"kernel_execution_keys"`
		KernelStepKeys       *string  `yaml:"kernel_step_keys"`
		DisclosureHookURL    *string  `yaml:"disclosure_hook_url"`
		RelayPolicyURL       *string  `yaml:"relay_policy_url"`
		AllowRelay           []string `yaml:"allow_relay"`
	} `yaml:"security"`

	Adapters *struct {
		Catalog           *string `yaml:"catalog"`
		Endpoints         *string `yaml:"endpoints"`
		A2AAdapterURL     *string `yaml:"a2a_adapter_url"`
		A2AConfig         *string `yaml:"a2a_config"`
		AdapterAddr       *string `yaml:"adapter_addr"`
		AdapterURL        *string `yaml:"adapter_url"`
		AdapterJWKSFile   *string `yaml:"adapter_jwks_file"`
		AdapterJWKSURL    *string `yaml:"adapter_jwks_url"`
		ExecutionCheckURL *string `yaml:"execution_check_url"`
		PushWebhookURL    *string `yaml:"push_webhook_url"`
		WakeWebhookURL    *string `yaml:"wake_webhook_url"`
	} `yaml:"adapters"`

	Moderation *struct {
		Kind                 *string `yaml:"kind"`
		URL                  *string `yaml:"url"`
		Terms                *string `yaml:"terms"`
		Timeout              *string `yaml:"timeout"`
		AllowUnmoderatedProd *bool   `yaml:"allow_unmoderated_production"`
	} `yaml:"moderation"`

	Admission *struct {
		MaxActivePerUser        *int    `yaml:"max_active_per_user"`
		MaxReady                *int    `yaml:"max_ready"`
		ClusterMaxActivePerUser *int    `yaml:"cluster_max_active_per_user"`
		ClusterMaxReady         *int    `yaml:"cluster_max_ready"`
		MaxWait                 *string `yaml:"max_wait"`
		ResumeWait              *string `yaml:"resume_wait"`
	} `yaml:"admission"`

	Gateway *struct {
		UserRPS        *float64 `yaml:"user_rps"`
		UserBurst      *int     `yaml:"user_burst"`
		LineRPS        *float64 `yaml:"line_rps"`
		LineBurst      *int     `yaml:"line_burst"`
		MaxUserStreams *int     `yaml:"max_user_streams"`
	} `yaml:"gateway"`

	Models *struct {
		LoopModelConcurrency *int     `yaml:"loop_model_concurrency"`
		Timeout              *string  `yaml:"timeout"`
		Deadline             *string  `yaml:"deadline"`
		Retries              *int     `yaml:"retries"`
		Concurrency          *int     `yaml:"concurrency"`
		MinBackground        *int     `yaml:"min_background"`
		RPS                  *float64 `yaml:"rps"`
		BreakerThreshold     *int     `yaml:"breaker_threshold"`
		BreakerCooldown      *string  `yaml:"breaker_cooldown"`
		ASRModel             *string  `yaml:"asr_model"`
		TTSModel             *string  `yaml:"tts_model"`
		TTSVoice             *string  `yaml:"tts_voice"`
		ModelLimits          []string `yaml:"model_limits"`
	} `yaml:"models"`
}

func applyServeYAML(fs *flag.FlagSet, explicit map[string]bool, path string) error {
	clean := filepath.Clean(path)
	raw, err := os.ReadFile(clean) //nolint:gosec // G703: operator-supplied CLI config path
	if err != nil {
		return errors.New("cannot read -config file; check its path and permissions")
	}
	var doc serveYAML
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return formatSanitizedYAMLError(err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("parse -config: unexpected trailing YAML document")
	}

	setStr := func(name string, v *string) error {
		if v == nil || explicit[name] {
			return nil
		}
		expanded, err := expandStrictEnv(*v)
		if err != nil {
			return fmt.Errorf("invalid -config for -%s: %w", name, err)
		}
		if err := fs.Set(name, expanded); err != nil {
			return fmt.Errorf("invalid -config value for -%s", name)
		}
		return nil
	}
	setBool := func(name string, v *bool) error {
		if v == nil || explicit[name] {
			return nil
		}
		return fs.Set(name, strconv.FormatBool(*v))
	}
	setInt := func(name string, v *int) error {
		if v == nil || explicit[name] {
			return nil
		}
		return fs.Set(name, strconv.Itoa(*v))
	}
	setFloat := func(name string, v *float64) error {
		if v == nil || explicit[name] {
			return nil
		}
		return fs.Set(name, strconv.FormatFloat(*v, 'f', -1, 64))
	}

	checks := []func() error{
		func() error { return setBool("production", doc.Production) },
		func() error {
			if len(doc.Roles) == 0 || explicit["roles"] {
				return nil
			}
			return fs.Set("roles", strings.Join(doc.Roles, ","))
		},
		func() error { return setStr("addr", doc.Addr) },
		func() error { return setStr("peer-addr", doc.PeerAddr) },
		func() error { return setStr("peer-advertise", doc.PeerAdvertise) },
		func() error { return setStr("log-format", doc.LogFormat) },
		func() error { return setBool("trace", doc.Trace) },
		func() error { return setBool("console", doc.Console) },
		func() error { return setBool("faults", doc.Faults) },
		func() error { return setStr("targets", doc.Targets) },
		func() error { return setStr("mcp", doc.MCP) },
		func() error { return setStr("pricing", doc.Pricing) },
		func() error { return setStr("providers", doc.Providers) },
	}
	if s := doc.Storage; s != nil {
		checks = append(checks,
			func() error { return setStr("storage", s.Kind) },
			func() error { return setStr("shards", s.Shards) },
			func() error { return setStr("pg-dsn", s.PGDSN) },
			func() error { return setStr("pg-listen-dsn", s.PGListenDSN) },
			func() error { return setInt("notify-shards", s.NotifyShards) },
			func() error { return setBool("migrate", s.Migrate) },
			func() error { return setStr("blob", s.Blob) },
			func() error { return setStr("blob-dir", s.BlobDir) },
			func() error { return setStr("s3-endpoint", s.S3Endpoint) },
			func() error { return setStr("s3-bucket", s.S3Bucket) },
			func() error { return setBool("s3-ssl", s.S3SSL) },
			func() error { return setBool("s3-iam-auth", s.S3IAMAuth) },
		)
	}
	if w := doc.Workers; w != nil {
		checks = append(checks,
			func() error { return setInt("workers", w.Count) },
			func() error { return setInt("interactive-workers", w.InteractiveWorkers) },
			func() error { return setStr("worker-pool", w.Pool) },
			func() error { return setStr("worker-business-lines", w.BusinessLines) },
			func() error { return setStr("drain-timeout", w.DrainTimeout) },
			func() error { return setStr("lease-ttl", w.LeaseTTL) },
			func() error { return setInt("sandbox-controllers", w.SandboxControllers) },
		)
	}
	if sbx := doc.Sandbox; sbx != nil {
		checks = append(checks,
			func() error { return setStr("sandbox", sbx.Kind) },
			func() error { return setStr("sandbox-http-url", sbx.HTTPURL) },
			func() error { return setStr("sandbox-image", sbx.Image) },
			func() error { return setStr("sandbox-runtime", sbx.Runtime) },
			func() error { return setStr("sandbox-runtime-class", sbx.RuntimeClass) },
			func() error { return setStr("sandbox-k8s-namespace", sbx.K8sNamespace) },
			func() error { return setStr("sandbox-k8s-api", sbx.K8sAPI) },
			func() error { return setStr("sandbox-k8s-token-file", sbx.K8sTokenFile) },
			func() error { return setStr("sandbox-k8s-ca-file", sbx.K8sCAFile) },
			func() error { return setInt("sandbox-workspace-limit-mb", sbx.WorkspaceLimitMB) },
		)
	}
	if sec := doc.Security; sec != nil {
		checks = append(checks,
			func() error { return setStr("auth", sec.Auth) },
			func() error { return setStr("auth-audience", sec.AuthAudience) },
			func() error { return setStr("businesslines", sec.BusinessLines) },
			func() error { return setBool("insecure-remote", sec.InsecureRemote) },
			func() error { return setStr("outbox-v2-keys", sec.OutboxV2Keys) },
			func() error { return setStr("session-key-secret-file", sec.SessionKeySecretFile) },
			func() error { return setStr("kernel-approval-keys", sec.KernelApprovalKeys) },
			func() error { return setStr("kernel-execution-keys", sec.KernelExecutionKeys) },
			func() error { return setStr("kernel-step-keys", sec.KernelStepKeys) },
			func() error { return setStr("disclosure-hook-url", sec.DisclosureHookURL) },
			func() error { return setStr("relay-policy-url", sec.RelayPolicyURL) },
			func() error {
				if len(sec.AllowRelay) == 0 || explicit["allow-relay"] {
					return nil
				}
				return fs.Set("allow-relay", strings.Join(sec.AllowRelay, ","))
			},
		)
	}
	if a := doc.Adapters; a != nil {
		checks = append(checks,
			func() error { return setStr("adapter-catalog", a.Catalog) },
			func() error { return setStr("adapter-endpoints", a.Endpoints) },
			func() error { return setStr("a2a-adapter-url", a.A2AAdapterURL) },
			func() error { return setStr("a2a-config", a.A2AConfig) },
			func() error { return setStr("adapter-addr", a.AdapterAddr) },
			func() error { return setStr("adapter-url", a.AdapterURL) },
			func() error { return setStr("adapter-jwks-file", a.AdapterJWKSFile) },
			func() error { return setStr("adapter-jwks-url", a.AdapterJWKSURL) },
			func() error { return setStr("execution-check-url", a.ExecutionCheckURL) },
			func() error { return setStr("push-webhook-url", a.PushWebhookURL) },
			func() error { return setStr("wake-webhook-url", a.WakeWebhookURL) },
		)
	}
	if m := doc.Moderation; m != nil {
		checks = append(checks,
			func() error { return setStr("moderation", m.Kind) },
			func() error { return setStr("moderation-url", m.URL) },
			func() error { return setStr("moderation-terms", m.Terms) },
			func() error { return setStr("moderation-timeout", m.Timeout) },
			func() error { return setBool("allow-unmoderated-production", m.AllowUnmoderatedProd) },
		)
	}
	if ad := doc.Admission; ad != nil {
		checks = append(checks,
			func() error { return setInt("admission-max-active-per-user", ad.MaxActivePerUser) },
			func() error { return setInt("admission-max-ready", ad.MaxReady) },
			func() error { return setInt("admission-cluster-max-active-per-user", ad.ClusterMaxActivePerUser) },
			func() error { return setInt("admission-cluster-max-ready", ad.ClusterMaxReady) },
			func() error { return setStr("admission-max-wait", ad.MaxWait) },
			func() error { return setStr("admission-resume-wait", ad.ResumeWait) },
		)
	}
	if g := doc.Gateway; g != nil {
		checks = append(checks,
			func() error { return setFloat("gateway-user-rps", g.UserRPS) },
			func() error { return setInt("gateway-user-burst", g.UserBurst) },
			func() error { return setFloat("gateway-line-rps", g.LineRPS) },
			func() error { return setInt("gateway-line-burst", g.LineBurst) },
			func() error { return setInt("gateway-max-user-streams", g.MaxUserStreams) },
		)
	}
	if mo := doc.Models; mo != nil {
		checks = append(checks,
			func() error { return setInt("loop-model-concurrency", mo.LoopModelConcurrency) },
			func() error { return setStr("model-timeout", mo.Timeout) },
			func() error { return setStr("model-deadline", mo.Deadline) },
			func() error { return setInt("model-retries", mo.Retries) },
			func() error { return setInt("model-concurrency", mo.Concurrency) },
			func() error { return setInt("model-min-background", mo.MinBackground) },
			func() error { return setFloat("model-rps", mo.RPS) },
			func() error { return setInt("model-breaker-threshold", mo.BreakerThreshold) },
			func() error { return setStr("model-breaker-cooldown", mo.BreakerCooldown) },
			func() error { return setStr("asr-model", mo.ASRModel) },
			func() error { return setStr("tts-model", mo.TTSModel) },
			func() error { return setStr("tts-voice", mo.TTSVoice) },
			func() error {
				if explicit["model-limit"] {
					return nil
				}
				for _, spec := range mo.ModelLimits {
					if err := fs.Set("model-limit", spec); err != nil {
						return err
					}
				}
				return nil
			},
		)
	}
	for _, fn := range checks {
		if err := fn(); err != nil {
			return err
		}
	}
	return nil
}

var (
	yamlFieldNotFoundRe = regexp.MustCompile(`^line (\d+): field ([^ ]+) not found in type `)
	yamlTypeMismatchRe  = regexp.MustCompile(`^line (\d+): cannot unmarshal .+ into (.+)$`)
	yamlSyntaxLineRe    = regexp.MustCompile(`line (\d+):`)
	strictEnvNameRe     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// formatSanitizedYAMLError 返回带行号与脱敏字段/类型提示的结构化错误，绝不回显原始值、路径或敏感凭据。
func formatSanitizedYAMLError(err error) error {
	var typeErr *yaml.TypeError
	if errors.As(err, &typeErr) && len(typeErr.Errors) > 0 {
		parts := make([]string, 0, min(len(typeErr.Errors), 4))
		for _, msg := range typeErr.Errors {
			if len(parts) == 4 {
				parts = append(parts, "...")
				break
			}
			switch {
			case yamlFieldNotFoundRe.MatchString(msg):
				m := yamlFieldNotFoundRe.FindStringSubmatch(msg)
				parts = append(parts, fmt.Sprintf("line %s: unknown field %q", m[1], m[2]))
			case yamlTypeMismatchRe.MatchString(msg):
				m := yamlTypeMismatchRe.FindStringSubmatch(msg)
				parts = append(parts, fmt.Sprintf("line %s: type mismatch (expected %s)", m[1], strings.TrimSpace(m[2])))
			default:
				if m := yamlSyntaxLineRe.FindStringSubmatch(msg); len(m) == 2 {
					parts = append(parts, fmt.Sprintf("line %s: invalid value", m[1]))
				} else {
					parts = append(parts, "invalid field or type")
				}
			}
		}
		return fmt.Errorf("invalid -config YAML: %s", strings.Join(parts, "; "))
	}
	if m := yamlSyntaxLineRe.FindStringSubmatch(err.Error()); len(m) == 2 {
		return fmt.Errorf("invalid -config YAML at line %s: syntax error", m[1])
	}
	return errors.New("invalid -config YAML; check syntax, field names and types")
}

// expandStrictEnv 展开配置字符串中的 ${ENV_VAR} 引用（$$ 转义为字面 $）；
// 未定义变量或非法变量名一律安全失败，且错误中仅包含变量名，不泄露环境变量值。
func expandStrictEnv(raw string) (string, error) {
	if !strings.ContainsRune(raw, '$') {
		return raw, nil
	}
	var out strings.Builder
	out.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '$' {
			out.WriteByte(raw[i])
			continue
		}
		if i+1 < len(raw) && raw[i+1] == '$' {
			out.WriteByte('$')
			i++
			continue
		}
		if i+1 >= len(raw) || raw[i+1] != '{' {
			out.WriteByte('$')
			continue
		}
		end := strings.IndexByte(raw[i+2:], '}')
		if end < 0 {
			return "", errors.New("unclosed ${ENV_VAR} placeholder")
		}
		name := raw[i+2 : i+2+end]
		if !strictEnvNameRe.MatchString(name) {
			return "", fmt.Errorf("invalid environment variable name %q", name)
		}
		val, ok := os.LookupEnv(name)
		if !ok {
			return "", fmt.Errorf("environment variable %s is not set", name)
		}
		out.WriteString(val)
		i += 2 + end
	}
	return out.String(), nil
}
