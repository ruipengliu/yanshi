package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func productionEnvironment(t *testing.T) {
	t.Helper()
	t.Setenv("YANSHI_SHARDS", "/mounted/shards.json")
	t.Setenv("YANSHI_PEER_TOKEN", "test")
	t.Setenv("YANSHI_S3_ACCESS_KEY", "test")
	t.Setenv("YANSHI_S3_SECRET_KEY", "test")
	t.Setenv("YANSHI_MODERATION_URL", "https://moderation.example/filter")
}

func TestProductionRejectsDevelopmentSettings(t *testing.T) {
	productionEnvironment(t)
	args := []string{"-production", "-kernel-execution-keys=execution", "-kernel-approval-keys=approval", "-auth=jwt", "-storage=postgres", "-migrate=false", "-blob=s3", "-s3-ssl=true", "-moderation=http", "-sandbox=k8s", "-peer-addr=0.0.0.0:7070"}
	if _, err := parseServeConfig(args); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ arg, want string }{
		{"-kernel-execution-keys=", "-kernel-execution-keys"}, {"-kernel-approval-keys=", "-kernel-approval-keys"},
		{"-adapter-url=http://adapter.invalid", "-adapter-url"}, {"-execution-check-url=http://gateway.invalid", "-execution-check-url"},
		{"-adapter-url=https://user@adapter.invalid", "-adapter-url"}, {"-execution-check-url=https://gateway.invalid?", "-execution-check-url"},
		{"-adapter-url=https://adapter.invalid#", "-adapter-url"}, {"-execution-check-url=https://gateway.invalid/\\path", "-execution-check-url"},
		{"-auth=none", "-auth"}, {"-faults", "-faults"}, {"-console", "-console"}, {"-insecure-remote", "-insecure-remote"},
		{"-moderation=mock", "-moderation"}, {"-moderation=none", "-moderation"}, {"-moderation=http,mock", "-moderation"},
		{"-storage=memory", "-storage"}, {"-migrate=true", "-migrate"}, {"-blob=fs", "-blob"}, {"-sandbox=docker", "-sandbox"}, {"-sandbox-runtime-class=", "-sandbox-runtime-class"},
		{"-s3-ssl=false", "-s3-ssl"}, {"-moderation-url=", "-moderation-url"},
		{"-moderation-url=http://moderation.example/filter", "-moderation-url"},
		{"-moderation-url=https:///filter", "-moderation-url"},
	} {
		t.Run(tc.arg, func(t *testing.T) {
			if _, err := parseServeConfig(append(args, tc.arg)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("未在启动前拒绝 %s: %v", tc.arg, err)
			}
		})
	}
	t.Run("no-dsn", func(t *testing.T) {
		t.Setenv("YANSHI_SHARDS", "")
		t.Setenv("YANSHI_PG_DSN", "")
		if _, err := parseServeConfig(args); err == nil || !strings.Contains(err.Error(), "-pg-dsn") {
			t.Fatalf("未拒绝开发数据库: %v", err)
		}
	})
	for _, key := range []string{"YANSHI_PEER_TOKEN", "YANSHI_S3_ACCESS_KEY", "YANSHI_S3_SECRET_KEY"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "")
			if _, err := parseServeConfig(args); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("缺少 %s 仍可启动: %v", key, err)
			}
		})
	}
}

func TestTargetStepKeys(t *testing.T) {
	for _, tc := range []struct {
		role    string
		retired bool
	}{
		{"gateway", false},
		{"worker", true},
	} {
		t.Run(tc.role, func(t *testing.T) {
			targets, err := target.NewRegistry(
				&target.Target{BusinessLine: "biz", ID: "chat", Version: "v1", Retired: tc.retired, AllowedModels: []string{"openai/chat"}},
				&target.Target{BusinessLine: "local", ID: "offline", Version: "v1"},
			)
			if err != nil {
				t.Fatal(err)
			}
			keys, err := auth.NewKernelKeyring(clock.Real{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := keys.GenerateKey(auth.PurposeStepToken, "other", "other-step"); err != nil {
				t.Fatal(err)
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			roles := map[string]bool{tc.role: true}
			for _, ring := range []*auth.KernelKeyring{nil, keys} {
				err := checkTargetStepKeys(targets, ring, roles, true, logger)
				if err == nil || !strings.Contains(err.Error(), "step-token") || !strings.Contains(err.Error(), "biz") ||
					!strings.Contains(err.Error(), "chat") || !strings.Contains(err.Error(), "v1") {
					t.Fatalf("缺少目标业务线密钥时应拒绝启动并标明目标版本: %v", err)
				}
			}
			if err := checkTargetStepKeys(targets, nil, map[string]bool{"janitor": true}, true, logger); err != nil {
				t.Fatal(err)
			}
			logs.Reset()
			if err := checkTargetStepKeys(targets, nil, roles, false, logger); err != nil || !strings.Contains(logs.String(), "WARN") {
				t.Fatalf("非生产环境缺少签名密钥应只告警: %v, %s", err, logs.String())
			}
			if err := keys.GenerateKey(auth.PurposeStepToken, "biz", "biz-step"); err != nil {
				t.Fatal(err)
			}
			if err := checkTargetStepKeys(targets, keys, roles, true, logger); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPricingIncludesRetiredTarget(t *testing.T) {
	targets, err := target.NewRegistry(
		&target.Target{BusinessLine: "biz", ID: "chat", Version: "v1", Retired: true,
			AllowedModels: []string{"openai/old"}, AllowedRealtimeModels: []string{"openai/voice"}},
		&target.Target{BusinessLine: "biz", ID: "chat", Version: "v2", AllowedModels: []string{"openai/current"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	lines := []auth.BusinessLine{{Name: "biz", Quota: usage.Limits{Monthly: 10}}}
	path := filepath.Join(t.TempDir(), "pricing.yaml")
	writeProviderTestConfig(t, path, "models:\n  openai/current: {input: 1, output: 1}\n")
	_, _, err = loadPricing(path, lines, targets, slog.New(slog.DiscardHandler), cli.Providers{})
	assertProviderMissingPrice(t, err, "openai/old", true)
	assertProviderMissingPrice(t, err, "openai/voice", true)
	if _, _, err = loadPricing("", lines, targets, slog.New(slog.DiscardHandler), cli.Providers{}); err == nil ||
		!strings.Contains(err.Error(), "no -pricing file configured") {
		t.Fatalf("未在缺少 -pricing 文件时拒绝配额模式: %v", err)
	}
	assertProviderMissingPrice(t, err, "openai/current", true)
	if prices, _, err := loadPricing("", nil, targets, slog.New(slog.DiscardHandler), cli.Providers{}); err != nil || prices != nil {
		t.Fatalf("未在无配额且无 -pricing 文件时返回 nil 价格表: prices=%v err=%v", prices, err)
	}
}

func TestProductionPreservesRoleIsolation(t *testing.T) {
	t.Setenv("YANSHI_SHARDS", "")
	for _, args := range [][]string{
		{"-roles=adapter", "-a2a-config=a.json", "-production"},
		{"-roles=all", "-sandbox=docker", "-moderation=mock", "-faults"},
	} {
		if _, err := parseServeConfig(args); err != nil {
			t.Fatalf("角色隔离或本地默认值发生变化: %v", err)
		}
	}
}

// 直接解析仓库中各角色的启动参数，确保命令行与部署清单不会各自通过却互不兼容。
func TestProductionDeploymentArgs(t *testing.T) {
	productionEnvironment(t)
	base := "../../deploy/k8s/base"
	var count int
	for _, file := range []string{"worker.yaml", "gateway.yaml", "janitor.yaml", "sandbox-ctl.yaml"} {
		body, err := os.ReadFile(filepath.Join(base, file))
		if err != nil {
			t.Fatal(err)
		}
		dec := yaml.NewDecoder(strings.NewReader(string(body)))
		for {
			var object struct {
				Kind     string
				Metadata struct{ Name string }
				Spec     struct {
					Template struct {
						Spec struct {
							TerminationGracePeriodSeconds int `yaml:"terminationGracePeriodSeconds"`
							Containers                    []struct {
								Name string
								Args []string
							}
						}
					}
				}
			}
			if err := dec.Decode(&object); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if object.Kind != "Deployment" {
				continue
			}
			grace := object.Spec.Template.Spec.TerminationGracePeriodSeconds
			for _, container := range object.Spec.Template.Spec.Containers {
				if container.Name != "yanshi" {
					continue
				}
				count++
				args := container.Args
				if len(args) < 2 || args[0] != "serve" {
					t.Fatalf("%s 启动命令错误", file)
				}
				cfg, err := parseServeConfig(args[1:])
				if err != nil {
					t.Fatalf("%s 启动参数错误: %v", object.Metadata.Name, err)
				}
				if minGrace := int(cfg.drainTimeout.Seconds()) + 15; grace < minGrace {
					t.Errorf("%s terminationGracePeriodSeconds=%d 须至少大于 -drain-timeout(%s)+15s", object.Metadata.Name, grace, cfg.drainTimeout)
				}
				if cfg.roles["gateway"] {
					if cfg.admissionClusterMaxReady <= 0 || cfg.admissionClusterMaxActivePerUser <= 0 || cfg.admissionMaxWait <= 0 || cfg.gatewayMaxUserStreams <= 0 {
						t.Errorf("%s 网关缺少生产过载保护参数: ready=%d active=%d wait=%s streams=%d",
							object.Metadata.Name, cfg.admissionClusterMaxReady, cfg.admissionClusterMaxActivePerUser, cfg.admissionMaxWait, cfg.gatewayMaxUserStreams)
					}
				}
				if !cfg.roles["janitor"] {
					approval, execution := "approval-pub", "execution-pub"
					if cfg.roles["gateway"] {
						approval = "approval"
					}
					if cfg.roles["worker"] {
						execution = "execution"
					}
					if cfg.kernelApprovalKeys != "/etc/yanshi/keys/"+approval || cfg.kernelExecutionKeys != "/etc/yanshi/keys/"+execution {
						t.Errorf("%s 密钥目录与角色不匹配", object.Metadata.Name)
					}
				}
				if !cfg.production || !cfg.s3SSL {
					t.Errorf("%s 未开启生产检查或示例 S3 HTTPS", object.Metadata.Name)
				}
			}
		}
	}
	if count != 5 {
		t.Fatalf("仅检查了 %d 个部署", count)
	}
}

func TestProductionDefaultAdmissionLimits(t *testing.T) {
	productionEnvironment(t)
	base := []string{
		"-production", "-roles=gateway",
		"-kernel-execution-keys=execution", "-kernel-approval-keys=approval",
		"-auth=jwt", "-storage=postgres", "-migrate=false",
		"-blob=s3", "-s3-ssl=true", "-moderation=http", "-sandbox=k8s", "-peer-addr=0.0.0.0:7070",
	}
	cfg, err := parseServeConfig(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.admissionClusterMaxReady != defaultProdAdmissionClusterMaxReady ||
		cfg.admissionClusterMaxActivePerUser != defaultProdAdmissionClusterMaxActivePerUser ||
		cfg.admissionMaxWait != defaultProdAdmissionMaxWait ||
		cfg.gatewayMaxUserStreams != defaultProdGatewayMaxUserStreams {
		t.Fatalf("生产模式未自动应用默认过载保护: %+v", cfg)
	}
	// 显式传 0 允许运维有意识地关闭单项默认限制。
	optOut, err := parseServeConfig(append(base,
		"-admission-cluster-max-ready=0",
		"-admission-cluster-max-active-per-user=0",
		"-admission-max-wait=0s",
		"-gateway-max-user-streams=0",
	))
	if err != nil {
		t.Fatal(err)
	}
	if optOut.admissionClusterMaxReady != 0 || optOut.admissionClusterMaxActivePerUser != 0 ||
		optOut.admissionMaxWait != 0 || optOut.gatewayMaxUserStreams != 0 {
		t.Fatalf("显式置零未覆盖生产默认值: %+v", optOut)
	}
	// 显式使用分片级限制时不得同时注入集群级默认值，避免触发互斥校验错误。
	perShard, err := parseServeConfig(append(base, "-admission-max-ready=100", "-admission-max-active-per-user=8"))
	if err != nil {
		t.Fatal(err)
	}
	if perShard.admissionMaxReady != 100 || perShard.admissionClusterMaxReady != 0 ||
		perShard.admissionMaxActivePerUser != 8 || perShard.admissionClusterMaxActivePerUser != 0 {
		t.Fatalf("分片级限制与集群默认值冲突: %+v", perShard)
	}
}

func TestExecutionKeyRoleIsolation(t *testing.T) {
	pair := func() (string, string) {
		t.Helper()
		pub, priv, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		write := func(kind string, der []byte, err error) string {
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "bl.pem"), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
				t.Fatal(err)
			}
			return dir
		}
		sk, err := x509.MarshalPKCS8PrivateKey(priv)
		sign := write("PRIVATE KEY", sk, err)
		pk, err := x509.MarshalPKIXPublicKey(pub)
		return sign, write("PUBLIC KEY", pk, err)
	}
	approval, approvalPub := pair()
	execution, executionPub := pair()
	clk := clock.Real{}
	if _, err := loadRoleKeys("", approval, execution, true, false, clk); err == nil {
		t.Fatal("gateway accepted execution private key")
	}
	if _, err := loadRoleKeys("", approval, execution, false, true, clk); err == nil {
		t.Fatal("worker accepted approval private key")
	}
	if _, err := loadRoleKeys("", approvalPub, executionPub, false, true, clk); err == nil {
		t.Fatal("worker missing signer")
	}
	t.Setenv("YANSHI_SHARDS", "")
	cfg, err := parseServeConfig([]string{"-roles=gateway", "-kernel-approval-keys=" + approval, "-kernel-execution-keys=" + executionPub})
	if err != nil {
		t.Fatal(err)
	}
	gw, err := loadRoleKeys(cfg.kernelStepKeys, cfg.kernelApprovalKeys, cfg.kernelExecutionKeys, cfg.roles["gateway"], cfg.roles["worker"], clk)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := loadRoleKeys("", approvalPub, execution, false, true, clk)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("production target signers", func(t *testing.T) {
		dir := t.TempDir()
		writeProviderTestConfig(t, filepath.Join(dir, "target.yaml"), "targets:\n  - {business_line: other, id: chat, version: v1, decider: {url: https://decider.invalid}}\n")
		logger := slog.New(slog.DiscardHandler)
		for _, tc := range []struct{ role, approval, execution, missing string }{
			{"gateway", approval, executionPub, "-kernel-approval-keys"},
			{"worker", approvalPub, execution, "-kernel-execution-keys"},
		} {
			cfg, err := parseServeConfig([]string{"-roles=" + tc.role, "-targets=" + dir, "-kernel-approval-keys=" + tc.approval, "-kernel-execution-keys=" + tc.execution})
			if err != nil {
				t.Fatal(err)
			}
			// 单独验证装配逻辑，避免依赖部署的身份公钥及存储。
			cfg.production = true
			if _, err := prepareRuntime(cfg, nil, logger); err == nil || !strings.Contains(err.Error(), tc.missing) || !strings.Contains(err.Error(), "other") {
				t.Fatalf("%s signer: %v", tc.role, err)
			}
			if tc.role == "worker" {
				cfg.workerLines = []string{"bl"}
				setup, err := prepareRuntime(cfg, nil, logger)
				if err != nil {
					t.Fatal(err)
				}
				if !setup.opts.Security.RequireControlledDispatch {
					t.Fatal("未装配生产受控派发选项")
				}
			}
		}
	})
	if gw.CanSignExecutionProof("bl") || !worker.CanSignExecutionProof("bl") {
		t.Fatal("execution signer role mismatch")
	}
	w := httptest.NewRecorder()
	gw.JWKSHandler().ServeHTTP(w, httptest.NewRequest("GET", "/.well-known/yanshi-jwks.json", nil))
	var set auth.JWKS
	if err := json.Unmarshal(w.Body.Bytes(), &set); err != nil || len(set.Keys) != 2 {
		t.Fatal("missing public keys", err)
	}
	if set.Keys[1].Purpose != auth.PurposeExecutionProof || set.Keys[1].X != worker.JWKS().Keys[1].X {
		t.Fatal("wrong execution public key")
	}
	now := clk.Now()
	life := auth.KernelTokenLifetime{JTI: "approval", IssuedAt: now, ExpiresAt: now.Add(30 * time.Second)}
	digest := strings.Repeat("a", 64)
	a := auth.ApprovalProofBinding{Audience: "node", EffectID: "e", CapabilityVersion: "v1", Resource: "r", ParamsSHA256: digest, ProjectionSHA256: digest, Approver: "u"}
	if _, err := worker.SignApprovalProof("bl", a, life); err == nil {
		t.Fatal("worker signed approval")
	}
	token, err := gw.SignApprovalProof("bl", a, life)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.VerifyApprovalProof(token, "bl", a); err != nil {
		t.Fatal(err)
	}
	b := auth.ExecutionProofBinding{Audience: "node", AdapterID: "node", BusinessLine: "bl", EndUser: "u", SessionID: "s", ExecID: "run", EffectID: "e",
		ReceiverID: "pc", Recipient: "pc", Resource: "r", Operation: "write", CapabilityID: "write", CapabilityVersion: "v1", CanonicalizerVersion: "jcs", PolicyVersion: "v1",
		ParamsSHA256: digest, ProjectionSHA256: digest, DataLabelsSHA256: digest, ApprovalJTI: life.JTI, ApprovalRequired: true, ProtocolVersion: 1, DispatchEpoch: 1, DeliveryNo: 1, Deadline: life.ExpiresAt}
	life.JTI = "execution"
	token, err = worker.SignExecutionProof("bl", b, life)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gw.VerifyExecutionProof(token, "bl", b); err != nil {
		t.Fatal(err)
	}
}

func TestProductionMCPPreflight(t *testing.T) {
	conn := &mcpcap.Connector{Servers: []mcpcap.Server{{Name: "crm", BusinessLine: "biz"}}}
	cfg := &serveConfig{production: true, roles: map[string]bool{"adapter": true}}
	check := func(want string) {
		t.Helper()
		if err := cfg.configureMCPControlled(t.Context(), conn, nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("want %s, got %v", want, err)
		}
	}
	for _, role := range []string{"gateway", "worker"} {
		cfg.roles[role] = true
		check("active MCP")
		delete(cfg.roles, role)
	}
	check("-adapter-jwks")
	cfg.adapterJWKSFile = a2aTestFile(t, a2aTestJWKS(t))
	check("-execution-check-url")
	cfg.executionCheckURL = "http://gateway.invalid"
	check("-execution-check-url")
	cfg.executionCheckURL = "https://gateway.invalid"
	t.Setenv("YANSHI_EXECUTION_CHECK_TOKEN", "  ")
	check("YANSHI_EXECUTION_CHECK_TOKEN")
	t.Setenv("YANSHI_EXECUTION_CHECK_TOKEN", "test")
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{})
	if err := cfg.configureMCPControlled(t.Context(), conn, k); err != nil {
		t.Fatal(err)
	}
	if conn.Controlled == nil {
		t.Fatal("MCP 未默认强制受控")
	}
}

func TestProductionA2AWorkerLines(t *testing.T) {
	cfg := &serveConfig{production: true, roles: map[string]bool{"worker": true}, workerLines: []string{"other"}, a2aAdapterURL: "https://adapter.invalid", adapterCatalog: a2aTestFile(t, a2aCatalogJSON)}
	if _, _, _, err := cfg.configureAdapterCatalog(&wiring.Options{}); err != nil {
		t.Fatal(err)
	}
	cfg.adapterCatalog = a2aTestFile(t, strings.Replace(a2aCatalogJSON, `"business_line":"biz"`, `"business_line":""`, 1))
	if _, _, _, err := cfg.configureAdapterCatalog(&wiring.Options{}); err == nil || !strings.Contains(err.Error(), "business_line") {
		t.Fatalf("未拒绝通配业务线: %v", err)
	}
}
