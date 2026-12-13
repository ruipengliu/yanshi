package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

// serveHTTP 在 Shutdown 完成后才归还控制权。Serve 在监听器关闭时就会返回，
// 此时已有的 HTTP 请求仍可能读写数据库和对象存储。
func serveHTTP(ctx context.Context, srv *http.Server, ln net.Listener) error {
	drained := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		shutdownHTTP(srv)
		close(drained)
	})
	err := srv.Serve(ln)
	if stop() {
		// 监听器自身出错也须等待在途请求结束。
		shutdownHTTP(srv)
	} else {
		<-drained
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func shutdownHTTP(srv *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		_ = srv.Close()
	}
}
