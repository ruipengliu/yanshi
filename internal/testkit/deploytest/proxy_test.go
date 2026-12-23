package deploytest

import (
	"context"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type tcpProxy struct {
	listener    net.Listener
	mu          sync.Mutex
	offline     bool
	target      string
	connections map[net.Conn]bool
}

func newTCPProxy(t *testing.T, dsn string) (*tcpProxy, string) {
	cfg, err := pgx.ParseConfig(dsn)
	must(t, err)
	if strings.HasPrefix(cfg.Host, "/") {
		t.Fatal("TCP proxy requires a TCP PostgreSQL address")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	p := &tcpProxy{listener: listener, connections: map[net.Conn]bool{}, target: net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port)))}
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				p.mu.Lock()
				if p.offline {
					p.mu.Unlock()
					_ = in.Close()
					return
				}
				p.connections[in] = true
				target := p.target
				p.mu.Unlock()
				defer func() { _ = in.Close(); p.mu.Lock(); delete(p.connections, in); p.mu.Unlock() }()
				out, err := net.DialTimeout("tcp", target, 2*time.Second)
				if err != nil {
					return
				}
				defer out.Close()
				done := make(chan struct{})
				go func() { _, _ = io.Copy(out, in); _ = out.Close(); close(done) }()
				_, _ = io.Copy(in, out)
				_ = in.Close()
				<-done
			}()
		}
	}()
	t.Cleanup(func() { _ = listener.Close(); p.cut(true) })
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		must(t, err)
		u.Host = listener.Addr().String()
		q := u.Query()
		q.Del("host")
		q.Del("port")
		u.RawQuery = q.Encode()
		return p, u.String()
	}
	host, port, err := net.SplitHostPort(listener.Addr().String())
	must(t, err)
	return p, dsn + " host=" + host + " port=" + port
}
func (p *tcpProxy) cut(offline bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.offline = offline
	if offline {
		for conn := range p.connections {
			_ = conn.Close()
		}
	}
}

func eventually(t *testing.T, label string, fn func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	for !fn() {
		select {
		case <-ctx.Done():
			t.Fatalf("timeout: %s", label)
		case <-time.After(30 * time.Millisecond):
		}
	}
}

// 只在旧主已隔离后改目标；没有健康探测回选旧主的路径。
func (p *tcpProxy) switchTo(t *testing.T, dsn string) {
	cfg, err := pgx.ParseConfig(dsn)
	must(t, err)
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.connections {
		_ = conn.Close()
	}
	p.target = net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port)))
	p.offline = false
}
