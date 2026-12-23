package main

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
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
	args := []string{"-production", "-auth=jwt", "-storage=postgres", "-migrate=false", "-blob=s3", "-s3-ssl=true", "-moderation=http", "-sandbox=k8s", "-peer-addr=0.0.0.0:7070"}
	if _, err := parseServeConfig(args); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ arg, want string }{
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
	if err == nil || !strings.Contains(err.Error(), "openai/old") || !strings.Contains(err.Error(), "openai/voice") {
		t.Fatalf("未拒绝退役版本缺失的模型定价: %v", err)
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
							Containers []struct {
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
