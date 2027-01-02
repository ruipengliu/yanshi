package kernel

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

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// MaxSnapshotArtifactBytes is the maximum size allowed for spilled exact snapshot artifacts.
const MaxSnapshotArtifactBytes = 16 << 20

// SnapshotCallOptions configures per-call headers sent to /v1/snapshots.
type SnapshotCallOptions struct {
	Traceparent string
}

// SnapshotError is returned when the gateway rejects a snapshot request.
// Error() omits raw server message text to preserve zero-PII error logging.
type SnapshotError struct {
	Status int
	Code   string
	Reason string
}

func (e *SnapshotError) Error() string {
	if e.Code != "" && e.Reason != "" {
		return fmt.Sprintf("snapshot gateway error (status=%d, code=%s, reason=%s)", e.Status, e.Code, e.Reason)
	}
	if e.Code != "" {
		return fmt.Sprintf("snapshot gateway error (status=%d, code=%s)", e.Status, e.Code)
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
	var flat struct {
		Code   string `json:"code"`
		Reason string `json:"reason"`
	}
	if json.Unmarshal(body, &flat) == nil && flat.Code != "" {
		return &SnapshotError{Status: status, Code: flat.Code, Reason: flat.Reason}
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
		return "", errors.New("kernel: gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return "", errors.New("kernel: step token is required")
	}
	if len(data) == 0 || len(data) > MaxSnapshotArtifactBytes {
		return "", errors.New("kernel: snapshot size out of bounds")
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
	raw, err := io.ReadAll(io.LimitReader(resp.Body, v1.MaxDecisionBodyBytes+1))
	if err != nil || len(raw) > v1.MaxDecisionBodyBytes {
		return "", errors.New("kernel: snapshot upload response unreadable")
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", decodeSnapshotHTTPError(resp.StatusCode, raw)
	}
	var out v1.UploadSnapshotResponse
	if _, err := jcs.Canonicalize(raw); err != nil {
		return "", errors.New("kernel: invalid snapshot upload response")
	}
	if err := protojson.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("kernel: decode snapshot upload response: %w", err)
	}
	if !strings.HasPrefix(out.GetUri(), "artifact://") || out.GetUri() == "artifact://" {
		return "", errors.New("kernel: invalid snapshot artifact URI")
	}
	return out.GetUri(), nil
}

// DownloadSnapshot retrieves an exact snapshot artifact from GET /v1/snapshots/{id} using a short-lived step_token.
func (c SnapshotClient) DownloadSnapshot(ctx context.Context, stepToken, ref string, opts ...SnapshotCallOptions) ([]byte, error) {
	if strings.TrimSpace(c.GatewayURL) == "" {
		return nil, errors.New("kernel: gateway URL is required")
	}
	if strings.TrimSpace(stepToken) == "" {
		return nil, errors.New("kernel: step token is required")
	}
	id, ok := strings.CutPrefix(ref, "artifact://")
	if !ok || id == "" || strings.ContainsAny(id, "/?#\\") {
		return nil, errors.New("kernel: invalid snapshot artifact reference")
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
		return nil, errors.New("kernel: snapshot artifact exceeded maximum size")
	}
	return raw, nil
}
