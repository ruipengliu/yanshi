package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"net/http"
	"net/url"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

type artifactProof struct {
	size   uint64
	digest string
}

// Produce evidence only after reaching true EOF. The HTTP transport may still be reading
// the upload body after returning a response, so another goroutine must not read the
// in-progress hash or byte count directly.
type artifactReader struct {
	src  io.Reader
	hash hash.Hash
	size uint64
	end  func(artifactProof) error
	err  error
}

func (r *artifactReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.src.Read(p)
	if n > 0 {
		_, _ = r.hash.Write(p[:n])
		r.size += uint64(n)
	}
	if errors.Is(err, io.EOF) {
		if verify := r.end(artifactProof{r.size, hex.EncodeToString(r.hash.Sum(nil))}); verify != nil {
			err = verify
		}
	}
	r.err = err
	return n, err
}

func validSHA256Hex(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, ch := range s {
		if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return false
		}
	}
	return true
}

// UploadArtifact streams an object into sessionID. It accepts a media block
// only after verifying the owner's ID, artifact URI, byte count and SHA-256
// against the bytes actually sent. It does not retry ambiguous uploads.
func (c *Client) UploadArtifact(ctx context.Context, sessionID, name, mimeType string, src io.Reader) (*v1.ContentBlock, error) {
	if sessionID == "" || src == nil {
		return nil, ErrInvalidRequest
	}
	proof := make(chan artifactProof, 1)
	body := &artifactReader{src: src, hash: sha256.New(), end: func(p artifactProof) error { proof <- p; return nil }}
	req, err := c.request(ctx, http.MethodPost, sessionPath(sessionID)+"/artifacts?name="+url.QueryEscape(name), body)
	if err != nil {
		return nil, err
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	req.Header.Set("Content-Type", mimeType)
	resp, err := c.send(req, http.StatusCreated)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var m v1.ArtifactMetaView
	if err := readProtoJSON(resp.Body, &m); err != nil {
		return nil, err
	}
	select {
	case sent := <-proof:
		if m.GetId() == "" || m.GetUri() != "artifact://"+m.GetId() || m.GetSessionId() != sessionID ||
			m.GetName() == "" || m.GetMimeType() == "" ||
			m.Size == nil || *m.Size < 0 || uint64(*m.Size) != sent.size || m.GetSha256() != sent.digest {
			return nil, ErrInvalidResponse
		}
	default:
		return nil, ErrInvalidResponse
	}
	media := &v1.Media{Uri: m.GetUri(), Name: m.GetName(), MimeType: m.GetMimeType(), Size: uint64(*m.Size)}
	return &v1.ContentBlock{Kind: &v1.ContentBlock_Media{Media: media}}, nil
}

// ListArtifacts lists artifact metadata belonging to sessionID via GET /v1/sessions/{id}/artifacts.
// It fails closed if any entry has missing or mismatched identity, URI, session binding, or SHA-256.
func (c *Client) ListArtifacts(ctx context.Context, sessionID string) ([]*v1.ArtifactMetaView, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, ErrInvalidRequest
	}
	var resp v1.ListArtifactsResponse
	if err := c.doProtoJSON(ctx, http.MethodGet, sessionPath(sessionID)+"/artifacts", nil, &resp, http.StatusOK); err != nil {
		return nil, err
	}
	for _, m := range resp.GetArtifacts() {
		if m == nil || m.GetId() == "" || m.GetUri() != "artifact://"+m.GetId() ||
			m.GetSessionId() != sessionID || !validSHA256Hex(m.GetSha256()) {
			return nil, ErrInvalidResponse
		}
	}
	if resp.Artifacts == nil {
		return []*v1.ArtifactMetaView{}, nil
	}
	return resp.Artifacts, nil
}

// GetArtifactMeta fetches metadata for a bare artifact ID or artifact:// URI via GET /v1/artifacts/{id}/meta.
// It fails closed if the returned ID, URI, or SHA-256 does not match the requested artifact.
func (c *Client) GetArtifactMeta(ctx context.Context, artifactID string) (*v1.ArtifactMetaView, error) {
	bareID := strings.TrimPrefix(artifactID, "artifact://")
	if bareID == "" || strings.TrimSpace(bareID) != bareID || strings.ContainsAny(bareID, "/?#\\") {
		return nil, ErrInvalidRequest
	}
	var out v1.ArtifactMetaView
	if err := c.doProtoJSON(ctx, http.MethodGet, "/v1/artifacts/"+url.PathEscape(bareID)+"/meta", nil, &out, http.StatusOK); err != nil {
		return nil, err
	}
	if out.GetId() != bareID || out.GetUri() != "artifact://"+bareID || !validSHA256Hex(out.GetSha256()) {
		return nil, ErrInvalidResponse
	}
	return &out, nil
}

// DownloadArtifact accepts a bare artifact ID or artifact:// URI and verifies
// session ownership before exposing any bytes. Read to EOF to validate the
// length and digest, and always close the body. Treat the name as untrusted
// metadata, never as a local destination path.
func (c *Client) DownloadArtifact(ctx context.Context, sessionID, id string) (io.ReadCloser, string, error) {
	id = strings.TrimPrefix(id, "artifact://")
	if sessionID == "" || id == "" {
		return nil, "", ErrInvalidRequest
	}
	req, err := c.request(ctx, http.MethodGet, "/v1/artifacts/"+url.PathEscape(id), nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("X-Yanshi-Session", sessionID)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.send(req, http.StatusOK)
	if err != nil {
		return nil, "", err
	}
	h := resp.Header
	name, nameErr := url.QueryUnescape(h.Get("X-Yanshi-Artifact-Name"))
	digest := h.Get("X-Yanshi-Artifact-SHA256")
	raw, hashErr := hex.DecodeString(digest)
	if len(h.Values("X-Yanshi-Session")) != 1 || h.Get("X-Yanshi-Session") != sessionID ||
		len(h.Values("X-Yanshi-Artifact-SHA256")) != 1 || hashErr != nil || len(raw) != sha256.Size ||
		nameErr != nil || name == "" || resp.ContentLength < 0 {
		_ = resp.Body.Close()
		return nil, "", ErrInvalidResponse
	}
	contentLen := uint64(resp.ContentLength)
	verified := &artifactReader{src: resp.Body, hash: sha256.New(), end: func(p artifactProof) error {
		if p.digest != digest || p.size != contentLen {
			return ErrInvalidResponse
		}
		return nil
	}}
	return struct {
		io.Reader
		io.Closer
	}{verified, resp.Body}, name, nil
}
