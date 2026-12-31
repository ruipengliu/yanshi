package node_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/sdk/go/node"
)

type stopAfterLog struct {
	bytes.Buffer
	stop context.CancelFunc
}

func (w *stopAfterLog) Write(b []byte) (int, error) {
	n, err := w.Buffer.Write(b)
	w.stop()
	return n, err
}

func TestNodeLogsKeepCredentialsPrivate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	out := &stopAfterLog{stop: cancel}
	c := node.NewClient(node.Config{
		URL:    "ws://example.invalid/v1/connect",
		NodeID: "node",
		Logger: slog.New(slog.NewJSONHandler(out, nil)),
		TokenSource: func(context.Context) (string, error) {
			return "", errors.New("secret-marker")
		},
	})
	if err := c.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "secret-marker") || !strings.Contains(out.String(), "node connection lost") {
		t.Fatal("missing diagnostic or leaked token-provider details")
	}
}
