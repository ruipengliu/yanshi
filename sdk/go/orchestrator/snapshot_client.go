package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// MaxSnapshotArtifactBytes is the maximum size allowed for spilled exact snapshot artifacts.
const MaxSnapshotArtifactBytes = 16 << 20

// SnapshotCallOptions configures per-call headers sent to /v1/snapshots.
type SnapshotCallOptions struct {
	Traceparent string
}

// SnapshotError is returned when the gateway rejects a snapshot request.
type SnapshotError struct {
	Status  int
	Code    string
	Message string
}

func (e *SnapshotError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("snapshot gateway error (status=%d, code=%s): %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("snapshot gateway HTTP status %d", e.Status)
}

// SnapshotClient calls Yanshi v1's /v1/snapshots endpoints using a short-lived step_token.
type SnapshotClient struct {
	GatewayURL string
	HTTP       *http.Client
}

func (c SnapshotClient) httpClient() *http.Client {
	base := c.HTTP
	if base == nil {
		base = http.DefaultClient
	}
	if base.CheckRedirect != nil {
		return base
	}
	cp := *base
	cp.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &cp
}

func decodeSnapshotHTTPError(status int, body []byte) error {
	var env struct {
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &env) == nil && env.Error != nil {
		return &SnapshotError{Status: status, Code: env.Error.Code, Message: env.Error.Message}
	}
	return &SnapshotError{Status: status}
}

// SnapshotArtifactStore adapts a SnapshotClient and step_token to ArtifactUploader and ArtifactReader.
type SnapshotArtifactStore struct {
	Client    SnapshotClient
	StepToken string
	Options   SnapshotCallOptions
}

// Upload stores an exact snapshot artifact via POST /v1/snapshots.
func (s SnapshotArtifactStore) Upload(ctx context.Context, _, _ string, data []byte) (string, error) {
	return s.Client.UploadSnapshot(ctx, s.StepToken, data, s.Options)
}

// Read retrieves an exact snapshot artifact via GET /v1/snapshots/{id}.
func (s SnapshotArtifactStore) Read(ctx context.Context, _, ref string) ([]byte, error) {
	return s.Client.DownloadSnapshot(ctx, s.StepToken, ref, s.Options)
}

// SnapshotStore returns an ArtifactUploader and ArtifactReader backed by /v1/snapshots using stepToken.
func (c SnapshotClient) SnapshotStore(stepToken string, opts ...SnapshotCallOptions) SnapshotArtifactStore {
	var callOpts SnapshotCallOptions
	if len(opts) > 0 {
		callOpts = opts[0]
	}
	return SnapshotArtifactStore{Client: c, StepToken: stepToken, Options: callOpts}
}

// UploadSnapshot uploads an exact snapshot payload to POST /v1/snapshots using a short-lived step_token.
func (c SnapshotClient) UploadSnapshot(ctx context.Context, stepToken string, data []byte, opts ...SnapshotCallOptions) (string, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return "", errors.New("orchestrator: gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return "", errors.New("orchestrator: step token is required")
	}
	if len(data) == 0 || len(data) > MaxSnapshotArtifactBytes {
		return "", errors.New("orchestrator: snapshot size out of bounds")
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v1/snapshots"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Content-Type", "application/octet-stream")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+stepToken)
	if len(opts) > 0 && opts[0].Traceparent != "" {
		httpReq.Header.Set("traceparent", opts[0].Traceparent)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil || len(raw) > MaxHTTPBody {
		return "", errors.New("orchestrator: snapshot upload response unreadable")
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", decodeSnapshotHTTPError(resp.StatusCode, raw)
	}
	var out struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("orchestrator: decode snapshot upload response: %w", err)
	}
	if !strings.HasPrefix(out.URI, "artifact://") || out.URI == "artifact://" {
		return "", errors.New("orchestrator: invalid snapshot artifact URI")
	}
	return out.URI, nil
}

// DownloadSnapshot retrieves an exact snapshot artifact from GET /v1/snapshots/{id} using a short-lived step_token.
func (c SnapshotClient) DownloadSnapshot(ctx context.Context, stepToken, ref string, opts ...SnapshotCallOptions) ([]byte, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return nil, errors.New("orchestrator: gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return nil, errors.New("orchestrator: step token is required")
	}
	id, ok := strings.CutPrefix(ref, "artifact://")
	if !ok || id == "" || strings.ContainsAny(id, "/?#\\") {
		return nil, errors.New("orchestrator: invalid snapshot artifact reference")
	}
	endpoint := strings.TrimRight(c.GatewayURL, "/") + "/v1/snapshots/" + url.PathEscape(id)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Accept", "application/octet-stream")
	httpReq.Header.Set("Authorization", "Bearer "+stepToken)
	if len(opts) > 0 && opts[0].Traceparent != "" {
		httpReq.Header.Set("traceparent", opts[0].Traceparent)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxSnapshotArtifactBytes+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, decodeSnapshotHTTPError(resp.StatusCode, raw)
	}
	if len(raw) > MaxSnapshotArtifactBytes {
		return nil, errors.New("orchestrator: snapshot artifact exceeded maximum size")
	}
	return raw, nil
}
