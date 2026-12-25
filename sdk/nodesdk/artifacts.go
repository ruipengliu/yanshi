package nodesdk

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

// Artifacts is the device-side HTTP client for uploading and downloading session artifacts.
type Artifacts struct {
	// BaseURL is the yanshi API base URL, e.g. http://127.0.0.1:8080.
	BaseURL string
	Client  *http.Client
	// TokenSource supplies the bearer token on each request; nil omits auth (development mode).
	TokenSource TokenSource
}

// TokenSource returns a currently valid bearer token. Implementations should cache tokens and refresh before expiry.
type TokenSource func(ctx context.Context) (string, error)

func tokenOf(ctx context.Context, src TokenSource, fixed string) (string, error) {
	if src == nil {
		return fixed, nil
	}
	return src(ctx)
}

func (a *Artifacts) do(req *http.Request) (*http.Response, error) {
	token, err := tokenOf(req.Context(), a.TokenSource, "")
	if err != nil {
		return nil, fmt.Errorf("token: %w", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return a.client().Do(req)
}

// APIBaseFromGateway derives the HTTP(S) API base URL from a gateway WebSocket URL (e.g. ws://host/v2/connect).
func APIBaseFromGateway(gateway string) (string, error) {
	u, err := url.Parse(gateway)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	}
	u.Path, u.RawQuery = "", ""
	return strings.TrimRight(u.String(), "/"), nil
}

func (a *Artifacts) client() *http.Client {
	if a.Client != nil {
		return a.Client
	}
	return http.DefaultClient
}

// Upload stores r as an artifact in sessionID and returns a Media ContentBlock suitable for invocation results.
func (a *Artifacts) Upload(ctx context.Context, sessionID, name, mimeType string, r io.Reader) (*v2.ContentBlock, error) {
	u := fmt.Sprintf("%s/v2/sessions/%s/artifacts?name=%s", a.BaseURL, url.PathEscape(sessionID), url.QueryEscape(name))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, r)
	if err != nil {
		return nil, err
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	req.Header.Set("Content-Type", mimeType)
	resp, err := a.do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("upload artifact: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var m struct {
		URI, Name string
		MimeType  string `json:"mime_type"`
		Size      uint64
	}
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	return &v2.ContentBlock{Kind: &v2.ContentBlock_Media{Media: &v2.Media{Uri: m.URI, Name: m.Name, MimeType: m.MimeType, Size: m.Size}}}, nil
}

// Download fetches an artifact by ID ("art_x" or "artifact://art_x") and returns its content, name, and owning sessionID.
// Callers should verify that sessionID matches the current invocation's session.
func (a *Artifacts) Download(ctx context.Context, id string) (body io.ReadCloser, name, sessionID string, err error) {
	id = strings.TrimPrefix(id, "artifact://")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.BaseURL+"/v2/artifacts/"+url.PathEscape(id), nil)
	if err != nil {
		return nil, "", "", err
	}
	resp, err := a.do(req)
	if err != nil {
		return nil, "", "", err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, "", "", fmt.Errorf("download artifact %s: %s", id, resp.Status)
	}
	name, _ = url.QueryUnescape(resp.Header.Get("X-Yanshi-Artifact-Name"))
	return resp.Body, name, resp.Header.Get("X-Yanshi-Session"), nil
}
