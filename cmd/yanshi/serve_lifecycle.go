package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

const defaultHTTPShutdownTimeout = 5 * time.Second

func httpShutdownTimeout(drain time.Duration) time.Duration {
	return max(defaultHTTPShutdownTimeout, drain)
}

func shutdownHTTP(srv *http.Server, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), max(defaultHTTPShutdownTimeout, timeout))
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		_ = srv.Close()
	}
}

// 先占齐本进程所有角色的端口，再迁移存储和启用后台任务。
// 任一角色失败时，调用方的 defer close 同时释放已占用的端口。
type roleListeners struct {
	gateway, adapter, peer net.Listener
	peerEndpoint           string
}

func (l *roleListeners) close() {
	for _, ln := range []net.Listener{l.gateway, l.adapter, l.peer} {
		if ln != nil {
			_ = ln.Close()
		}
	}
}

func (l *roleListeners) bind(cfg *serveConfig, adapterAddr, adapterToken string) error {
	var err error
	if cfg.roles["gateway"] {
		l.gateway, err = net.Listen("tcp", cmp.Or(cfg.addr, ":http"))
		if err != nil {
			return fmt.Errorf("gateway listen: %w", err)
		}
	}
	if cfg.a2aConfig != "" {
		adapterAddr = cmp.Or(adapterAddr, defaultAdapterAddr)
	}
	if adapterAddr != "" {
		l.adapter, err = bindAdapter(adapterAddr, adapterToken)
		if err != nil {
			return err
		}
	}
	addr := cfg.peerAddr
	if addr == "" && cfg.storageKind == "postgres" {
		addr = "127.0.0.1:0"
	}
	if addr == "" || addr == "off" {
		return nil
	}
	l.peer, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("peer listen: %w", err)
	}
	l.peerEndpoint = cfg.peerAdvertise
	if l.peerEndpoint == "" {
		host, _, _ := net.SplitHostPort(l.peer.Addr().String())
		if ip := net.ParseIP(host); ip == nil || ip.IsUnspecified() {
			return fmt.Errorf("peer-addr %s listens on all interfaces; set -peer-advertise", addr)
		}
		l.peerEndpoint = "http://" + l.peer.Addr().String()
	}
	return nil
}

type roleServer struct {
	name     string
	listener net.Listener
	server   *http.Server
}

// 任一角色失去监听能力都要撤销就绪并停下同进程的其他角色。
// 等全部在途请求退出后，调用方才能关闭存储与连接器。
func serveRoles(ctx context.Context, stop context.CancelFunc, servers ...roleServer) error {
	return serveRolesWithTimeout(ctx, stop, defaultHTTPShutdownTimeout, servers...)
}

func serveRolesWithTimeout(ctx context.Context, stop context.CancelFunc, timeout time.Duration, servers ...roleServer) error {
	var wg sync.WaitGroup
	errs := make([]error, len(servers))
	for i, role := range servers {
		wg.Go(func() {
			err := role.server.Serve(role.listener)
			stop()
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs[i] = fmt.Errorf("%s serve: %w", role.name, err)
			}
		})
	}
	<-ctx.Done()
	// Serve 在监听器关闭时就会返回，不能代替 Shutdown。并行关闭，避免
	// 一个角色的慢请求阻止其他角色停止接单。
	for _, role := range servers {
		wg.Go(func() { shutdownHTTP(role.server, timeout) })
	}
	wg.Wait()
	return errors.Join(errs...)
}
