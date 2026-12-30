package cli

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	sandboxdocker "github.com/ruipengliu/yanshi/internal/extensions/sandbox/docker"
	"github.com/ruipengliu/yanshi/internal/extensions/sandbox/httpsandbox"
	sandboxk8s "github.com/ruipengliu/yanshi/internal/extensions/sandbox/k8s"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
)

// SandboxFlags 是 serve 与 eval 共用的沙箱参数。
type SandboxFlags struct {
	kind, image, runtime                  *string
	httpURL                               *string
	k8sNamespace, k8sAPI, k8sToken, k8sCA *string
	runtimeClass                          *string
	workspaceMB                           *int
}

func AddSandboxFlags(fs *flag.FlagSet) *SandboxFlags {
	return &SandboxFlags{
		kind:         fs.String("sandbox", "none", "代码沙箱：none | docker（开发）| k8s（生产）| http（远程沙箱）"),
		image:        fs.String("sandbox-image", "yanshi-sandbox:dev", "沙箱镜像（make sandbox-image 构建）"),
		runtime:      fs.String("sandbox-runtime", "", "sandbox=docker 的容器运行时，如 runsc（gVisor）"),
		httpURL:      PrivateString(fs, "sandbox-http-url", os.Getenv("YANSHI_SANDBOX_HTTP_URL"), "sandbox=http 的远程沙箱服务地址（令牌由 YANSHI_SANDBOX_HTTP_TOKEN 提供）"),
		runtimeClass: fs.String("sandbox-runtime-class", "gvisor", "sandbox=k8s 的 RuntimeClass（默认 gVisor；有 KVM 的部署可用 kata；空为节点默认运行时，只用于开发）"),
		k8sNamespace: fs.String("sandbox-k8s-namespace", "yanshi-sandbox", "sandbox=k8s 的沙箱命名空间（须有拒绝全部网络的 NetworkPolicy）"),
		k8sAPI:       fs.String("sandbox-k8s-api", "", "sandbox=k8s 的 apiserver 地址；为空时用 Pod 内的 ServiceAccount"),
		k8sToken:     fs.String("sandbox-k8s-token-file", "", "sandbox=k8s 的令牌文件（与 -sandbox-k8s-api 一起使用）"),
		k8sCA:        fs.String("sandbox-k8s-ca-file", "", "sandbox=k8s 的 apiserver CA 证书（与 -sandbox-k8s-api 一起使用）"),
		workspaceMB:  fs.Int("sandbox-workspace-limit-mb", 1024, "sandbox=k8s 空闲时可保存的工作区上限（打包后，MB）"),
	}
}

func (f *SandboxFlags) Validate() error {
	switch *f.kind {
	case "none", "docker", "k8s":
		return nil
	case "http":
		u, err := url.Parse(*f.httpURL)
		if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(*f.httpURL, "?#\\") || (u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("-sandbox=http requires a valid http(s) -sandbox-http-url")
		}
		return nil
	}
	return fmt.Errorf("unknown sandbox (none | docker | k8s | http)")
}

// ValidateProduction 允许关闭沙箱。启用时须选择独立的 Kubernetes RuntimeClass 或带令牌的 HTTPS 远程沙箱。
func (f *SandboxFlags) ValidateProduction() error {
	if !f.Enabled() {
		return nil
	}
	if *f.kind == "http" {
		u, err := url.Parse(*f.httpURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(*f.httpURL, "?#\\") {
			return fmt.Errorf("-production with -sandbox=http requires an HTTPS -sandbox-http-url")
		}
		if strings.TrimSpace(os.Getenv("YANSHI_SANDBOX_HTTP_TOKEN")) == "" {
			return fmt.Errorf("-production with -sandbox=http requires YANSHI_SANDBOX_HTTP_TOKEN")
		}
		return nil
	}
	if *f.kind != "k8s" || strings.TrimSpace(*f.runtimeClass) == "" {
		return fmt.Errorf("-production requires -sandbox=k8s with a non-empty -sandbox-runtime-class (or -sandbox=http with HTTPS)")
	}
	return nil
}

func (f *SandboxFlags) Enabled() bool { return *f.kind != "none" }

// provider 构造沙箱 Provider；sandbox=none 时返回 nil。sandbox=k8s 时先确认沙箱命名空间拒绝全部网络，
// 没有这条策略就拒绝启动。
func (f *SandboxFlags) Provider(ctx context.Context, blobs artifact.BlobStore) (sandbox.Provider, error) {
	switch *f.kind {
	case "docker":
		return &sandboxdocker.Provider{Image: *f.image, Runtime: *f.runtime}, nil
	case "http":
		return httpsandbox.New(*f.httpURL, os.Getenv("YANSHI_SANDBOX_HTTP_TOKEN"), nil)
	case "k8s":
		cfg := sandboxk8s.Config{API: *f.k8sAPI, TokenFile: *f.k8sToken, CAFile: *f.k8sCA, Namespace: *f.k8sNamespace}
		if cfg.API == "" {
			var err error
			if cfg, err = sandboxk8s.InCluster(*f.k8sNamespace); err != nil {
				return nil, err
			}
		}
		c, err := sandboxk8s.NewClient(cfg)
		if err != nil {
			return nil, err
		}
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := c.CheckNetworkPolicy(cctx); err != nil {
			return nil, err
		}
		return &sandboxk8s.Provider{Client: c, Image: *f.image, RuntimeClass: *f.runtimeClass,
			WorkspaceLimit: int64(*f.workspaceMB) << 20, Blobs: blobs}, nil
	}
	return nil, nil
}

func (f *SandboxFlags) Describe() []any {
	switch *f.kind {
	case "k8s":
		return []any{"provider", "k8s", "image", *f.image, "runtime_class", *f.runtimeClass, "namespace", *f.k8sNamespace}
	case "http":
		return []any{"provider", "http"}
	}
	return []any{"provider", *f.kind, "image", *f.image, "runtime", *f.runtime}
}
