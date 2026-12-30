package builtins

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/extensions/console"
	sandboxdocker "github.com/ruipengliu/yanshi/internal/extensions/sandbox/docker"
	"github.com/ruipengliu/yanshi/internal/extensions/sandbox/httpsandbox"
	sandboxk8s "github.com/ruipengliu/yanshi/internal/extensions/sandbox/k8s"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/fsblob"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/s3blob"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spiblob "github.com/ruipengliu/yanshi/spi/blob"
	spisandbox "github.com/ruipengliu/yanshi/spi/sandbox"
)

// --- Built-in Blob factories (fs, s3) ---

func fsBlobFactory(_ context.Context, raw spi.RawConfig, _ spiblob.BuildOptions) (spiblob.Store, error) {
	var cfg FSBlobConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		dir = "data/artifacts"
	}
	return kernelBlobToSPI{s: fsblob.Store{Dir: dir}}, nil
}

func s3BlobFactory(ctx context.Context, raw spi.RawConfig, _ spiblob.BuildOptions) (spiblob.Store, error) {
	var cfg S3BlobConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		endpoint = cli.EnvOr("YANSHI_S3_ENDPOINT", "127.0.0.1:58333")
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" {
		bucket = cli.EnvOr("YANSHI_S3_BUCKET", "yanshi-artifacts")
	}
	var ak, sk string
	if !cfg.IAMAuth {
		ak = cli.EnvOr("YANSHI_S3_ACCESS_KEY", "yanshi")
		sk = cli.EnvOr("YANSHI_S3_SECRET_KEY", "yanshi-dev-secret")
	}
	s3, err := s3blob.New(ctx, s3blob.Config{
		Endpoint:  endpoint,
		Bucket:    bucket,
		UseSSL:    cfg.UseSSL,
		AccessKey: ak,
		SecretKey: sk,
	})
	if err != nil {
		return nil, fmt.Errorf("connect s3: %w", err)
	}
	return kernelBlobToSPI{s: s3}, nil
}

type kernelBlobToSPI struct {
	s artifact.BlobStore
}

func (a kernelBlobToSPI) Put(ctx context.Context, key string, r io.Reader) error {
	return a.s.Put(ctx, key, r)
}

func (a kernelBlobToSPI) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := a.s.Get(ctx, key)
	if errors.Is(err, artifact.ErrNotFound) {
		return nil, spiblob.ErrNotFound
	}
	return rc, err
}

func (a kernelBlobToSPI) Copy(ctx context.Context, src, dst string) error {
	err := a.s.Copy(ctx, src, dst)
	if errors.Is(err, artifact.ErrNotFound) {
		return spiblob.ErrNotFound
	}
	return err
}

func (a kernelBlobToSPI) Delete(ctx context.Context, key string) error {
	err := a.s.Delete(ctx, key)
	if errors.Is(err, artifact.ErrNotFound) {
		return spiblob.ErrNotFound
	}
	return err
}

type spiBlobToKernel struct {
	s spiblob.Store
}

func (a spiBlobToKernel) Put(ctx context.Context, key string, r io.Reader) error {
	return a.s.Put(ctx, key, r)
}

func (a spiBlobToKernel) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := a.s.Get(ctx, key)
	if errors.Is(err, spiblob.ErrNotFound) {
		return nil, artifact.ErrNotFound
	}
	return rc, err
}

func (a spiBlobToKernel) Copy(ctx context.Context, src, dst string) error {
	err := a.s.Copy(ctx, src, dst)
	if errors.Is(err, spiblob.ErrNotFound) {
		return artifact.ErrNotFound
	}
	return err
}

func (a spiBlobToKernel) Delete(ctx context.Context, key string) error {
	err := a.s.Delete(ctx, key)
	if errors.Is(err, spiblob.ErrNotFound) {
		return artifact.ErrNotFound
	}
	return err
}

// --- Built-in Sandbox factories (none, docker, k8s, http) ---

func noneSandboxFactory(context.Context, spi.RawConfig, spisandbox.BuildOptions) (spisandbox.Provider, error) {
	return nil, nil
}

func dockerSandboxFactory(_ context.Context, raw spi.RawConfig, _ spisandbox.BuildOptions) (spisandbox.Provider, error) {
	var cfg DockerSandboxConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	img := strings.TrimSpace(cfg.Image)
	if img == "" {
		img = "yanshi-sandbox:dev"
	}
	return kernelSandboxToSPI{p: &sandboxdocker.Provider{Image: img, Runtime: cfg.Runtime}}, nil
}

func k8sSandboxFactory(ctx context.Context, raw spi.RawConfig, opts spisandbox.BuildOptions) (spisandbox.Provider, error) {
	var cfg K8sSandboxConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		ns = "yanshi-sandbox"
	}
	img := strings.TrimSpace(cfg.Image)
	if img == "" {
		img = "yanshi-sandbox:dev"
	}
	wsMB := cfg.WorkspaceLimitMB
	if wsMB <= 0 {
		wsMB = 1024
	}
	kcfg := sandboxk8s.Config{
		API:       cfg.API,
		TokenFile: cfg.TokenFile,
		CAFile:    cfg.CAFile,
		Namespace: ns,
	}
	if kcfg.API == "" {
		var err error
		if kcfg, err = sandboxk8s.InCluster(ns); err != nil {
			return nil, err
		}
	}
	client, err := sandboxk8s.NewClient(kcfg)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.CheckNetworkPolicy(cctx); err != nil {
		return nil, err
	}
	var blobs artifact.BlobStore
	if opts.Blobs != nil {
		blobs = spiBlobToKernel{s: opts.Blobs}
	}
	return kernelSandboxToSPI{p: &sandboxk8s.Provider{
		Client:         client,
		Image:          img,
		RuntimeClass:   cfg.RuntimeClass,
		WorkspaceLimit: int64(wsMB) << 20,
		Blobs:          blobs,
	}}, nil
}

func httpSandboxFactory(_ context.Context, raw spi.RawConfig, _ spisandbox.BuildOptions) (spisandbox.Provider, error) {
	var cfg HTTPSandboxConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	u := strings.TrimSpace(cfg.URL)
	if u == "" {
		u = strings.TrimSpace(os.Getenv("YANSHI_SANDBOX_HTTP_URL"))
	}
	tokEnv := cfg.TokenEnv
	if tokEnv == "" {
		tokEnv = "YANSHI_SANDBOX_HTTP_TOKEN"
	}
	p, err := httpsandbox.New(u, os.Getenv(tokEnv), nil)
	if err != nil {
		return nil, err
	}
	return kernelSandboxToSPI{p: p}, nil
}

type kernelSandboxToSPI struct {
	p sandbox.Provider
}

func (a kernelSandboxToSPI) Ensure(ctx context.Context, id string) error {
	return a.p.Ensure(ctx, id)
}

func (a kernelSandboxToSPI) Exec(ctx context.Context, id string, req spisandbox.ExecRequest) (*spisandbox.ExecResult, error) {
	res, err := a.p.Exec(ctx, id, sandbox.ExecRequest{
		Argv:    req.Argv,
		Stdin:   req.Stdin,
		Timeout: req.Timeout,
	})
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, nil
	}
	return &spisandbox.ExecResult{
		ExitCode:        res.ExitCode,
		Stdout:          res.Stdout,
		Stderr:          res.Stderr,
		StdoutTruncated: res.StdoutTruncated,
		StderrTruncated: res.StderrTruncated,
		TimedOut:        res.TimedOut,
	}, nil
}

func (a kernelSandboxToSPI) CopyIn(ctx context.Context, id, path string, r io.Reader) error {
	return a.p.CopyIn(ctx, id, path, r)
}

func (a kernelSandboxToSPI) CopyOut(ctx context.Context, id, path string, w io.Writer) error {
	return a.p.CopyOut(ctx, id, path, w)
}

func (a kernelSandboxToSPI) ReadFile(ctx context.Context, id, path string, max int) ([]byte, bool, error) {
	return a.p.ReadFile(ctx, id, path, max)
}

func (a kernelSandboxToSPI) Stop(ctx context.Context, id string) error {
	err := a.p.Stop(ctx, id)
	switch {
	case errors.Is(err, sandbox.ErrWorkspaceTooLarge):
		return spisandbox.ErrWorkspaceTooLarge
	case errors.Is(err, sandbox.ErrStopConflict):
		return spisandbox.ErrStopConflict
	default:
		return err
	}
}

func (a kernelSandboxToSPI) Destroy(ctx context.Context, id string) error {
	return a.p.Destroy(ctx, id)
}

// --- Built-in Dev Console HTTP Extension ---

func devConsoleExtension(cfg *server.Config) (map[string]http.Handler, error) {
	if cfg == nil || cfg.Runtime.Debug.Console == nil || !*cfg.Runtime.Debug.Console {
		return nil, nil
	}
	h := console.Handler()
	return map[string]http.Handler{
		"/console":       h,
		"/console/":      h,
		"/call":          h,
		"/sdk/yanshi.js": h,
	}, nil
}
