// deciderproc 是 TestPlugPull20StepMatrix 使用的轻量无 -race 子进程，避免连续 360 次拉起巨型测试二进制。
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/examples/go-claims-workflow"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
)

type config struct {
	SourceRef, SummaryRef string
	ResumeAt              time.Time
	Pipe                  bool
}

func main() {
	raw := os.Getenv("YANSHI_PLUGPULL_L1")
	if raw == "" {
		return
	}
	var cfg config
	must(json.Unmarshal([]byte(raw), &cfg))
	// L1 只有只读 HTTP 通道和每步收到的令牌。工件字节由 L0 按请求返回。
	replies := os.NewFile(3, "artifact-replies")
	requests := os.NewFile(4, "artifact-requests")
	defer replies.Close()
	defer requests.Close()
	reads := &http.Client{Transport: pipeHTTP{in: requests, out: bufio.NewReader(replies)}, Timeout: 5 * time.Second}
	flow := claims20step.New(claims20step.Config{
		Recipient: "customer", ScheduleID: "claim-deadline", SourceRef: cfg.SourceRef,
		SummaryRef: cfg.SummaryRef, ResumeAt: cfg.ResumeAt,
		ReadArtifact: func(ctx context.Context, req *v2.DecideRequest, ref string) ([]byte, error) {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://l0.invalid/artifact?ref="+url.QueryEscape(ref), nil)
			if err != nil {
				return nil, err
			}
			request.Header.Set("Authorization", "Bearer "+req.GetStepToken())
			reply, err := reads.Do(request)
			if err != nil {
				return nil, err
			}
			defer reply.Body.Close()
			if reply.StatusCode != http.StatusOK {
				return nil, fmt.Errorf("受管读取被拒绝 (HTTP %d)", reply.StatusCode)
			}
			return io.ReadAll(reply.Body)
		},
	})
	handler := orchestrator.NewServerMux(flow, "", claims20step.ValidateMandatory)
	if !cfg.Pipe {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		must(err)
		fmt.Fprintln(os.Stdout, "http://"+ln.Addr().String())
		must(http.Serve(ln, handler))
		return
	}
	must(serveHTTP(context.Background(), os.Stdin, os.Stdout, handler))
}

type pipeHTTP struct {
	in  io.Writer
	out *bufio.Reader
}

func (p pipeHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	if err := req.Write(p.in); err != nil {
		return nil, err
	}
	return http.ReadResponse(p.out, req)
}

func serveHTTP(ctx context.Context, input io.Reader, output io.Writer, handler http.Handler) error {
	reader := bufio.NewReader(input)
	for {
		req, err := http.ReadRequest(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req.WithContext(ctx))
		if err := req.Body.Close(); err != nil {
			return err
		}
		reply := w.Result()
		reply.ContentLength = int64(w.Body.Len())
		writeErr := reply.Write(output)
		if err := errors.Join(writeErr, reply.Body.Close()); err != nil {
			return err
		}
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
