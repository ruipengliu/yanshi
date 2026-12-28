package mcpcap_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/mcp/mcpcap"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
)

func TestConnectorConcurrentToolsAndCalls(t *testing.T) {
	c := &crm{}
	url := c.start(t)
	s := mcpcap.Server{Name: "crm", BusinessLine: "demo", URL: url, Timeout: time.Second}
	s.Tools.Allow = []string{"search_*"}
	conn := &mcpcap.Connector{Servers: []mcpcap.Server{s}, CacheTTL: time.Millisecond}
	defer conn.Close()
	cat := &capability.Catalog{Local: capability.NewRegistry(), MCP: conn}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				list, err := cat.Tools(context.Background(), target, []string{"mcp:crm/*"})
				if err != nil {
					errs <- err
					return
				}
				for _, tool := range list {
					if _, err := tool.Local.Invoke(context.Background(), capability.Invocation{
						BusinessLine: "demo", EndUser: "u1", SessionID: target.SessionID, Arguments: `{"q":"hi"}`,
					}); err != nil {
						errs <- err
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent MCP operation failed: %v", err)
	}
}
