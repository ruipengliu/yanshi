package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	ProtocolVersion = "0.3.0"
	receiptProfile  = "urn:yanshi:a2a:receipts:v1"
	maxBody         = 1 << 20
)

var ErrPeerResponse = errors.New("a2a: missing or invalid peer evidence")

type part struct {
	Kind string `json:"kind"`
	Text string `json:"text"`
}

type message struct {
	Kind      string `json:"kind"`
	Role      string `json:"role"`
	MessageID string `json:"messageId"`
	Parts     []part `json:"parts"`
}

// JSON-RPC 的元数据扩展把接收方证据关联到平台分配的效果键。
type receiptMetadata struct {
	EffectID    string     `json:"effectId"`
	NotAfter    *time.Time `json:"notAfter,omitempty"`
	Accepted    string     `json:"acceptedReceiptId,omitempty"`
	Terminal    string     `json:"terminalReceiptId,omitempty"`
	Cancelled   string     `json:"cancelReceiptId,omitempty"`
	NotExecuted bool       `json:"confirmedNotExecuted,omitempty"`
}

type task struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Status struct {
		State   string   `json:"state"`
		Message *message `json:"message"`
	} `json:"status"`
	Artifacts []struct {
		Parts []part `json:"parts"`
	} `json:"artifacts"`
	Metadata map[string]json.RawMessage `json:"metadata"`
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      string `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

func (p peer) rpc(ctx context.Context, client *http.Client, id, method string, params any) (task, error) {
	raw, err := json.Marshal(rpcRequest{"2.0", id, method, params})
	if err != nil {
		return task{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint, bytes.NewReader(raw))
	if err != nil {
		return task{}, err
	}
	// 仅由 L0 调度重投；HTTP 传输不得自行重放一个发送请求。
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("A2A-Version", p.Protocol)
	req.Header.Set("A2A-Extensions", receiptProfile)
	if p.Token != "" {
		req.Header.Set("Authorization", "Bearer "+p.Token)
	}
	tracing.InjectHTTP(ctx, req.Header)
	resp, err := client.Do(req)
	if err != nil {
		return task{}, ErrPeerResponse
	}
	defer func() { _ = resp.Body.Close() }()
	var reply struct {
		JSONRPC string
		ID      string
		Error   json.RawMessage
		Result  json.RawMessage
	}
	if resp.StatusCode != http.StatusOK || decodeLimited(resp.Body, &reply) != nil ||
		reply.JSONRPC != "2.0" || reply.ID != id || len(reply.Error) != 0 {
		return task{}, ErrPeerResponse
	}
	var result task
	if json.Unmarshal(reply.Result, &result) != nil {
		return task{}, ErrPeerResponse
	}
	return result, nil
}

func decodeLimited(r io.Reader, value any) error {
	b, err := io.ReadAll(io.LimitReader(r, maxBody+1))
	if err != nil || len(b) > maxBody {
		return ErrPeerResponse
	}
	return json.Unmarshal(b, value)
}
