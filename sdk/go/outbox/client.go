// Package outbox provides the HTTP client and resumable consumer for Outbox v1.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

var (
	ErrEpoch     = errors.New("outbox_epoch_changed")
	ErrExpired   = errors.New("outbox_cursor_expired")
	ErrPartition = errors.New("outbox_unknown_partition")
	ErrDeleted   = errors.New("outbox_session_not_found")
)

// Source pins the business line and event-kind filter for a consumer lifetime.
// Discovery responses explicitly list temporarily unavailable partitions.
type Source interface {
	Discover(context.Context) (*v1.DiscoverOutboxResponse, error)
	Read(ctx context.Context, handle, token string, limit int) (*v1.ReadOutboxResponse, error)
	Account(ctx context.Context, handle, head, owner, after string, limit int) (*v1.RecoverOutboxResponse, error)
	Facts(ctx context.Context, handle, head, session string, after, snapshot uint64, limit int) (*v1.RecoverOutboxResponse, error)
}

type Client struct {
	baseURL      string
	businessLine string
	kinds        []string
	bearer       func(context.Context) (string, error)
	http         *http.Client
}

// NewClient constructs a Client invoking bearer on each request so service tokens can rotate.
// An empty filter selects execution completion and failure, approval requests, session closure
// and deletion. An envelope outside the selected kinds invalidates the entire page.
// Callers should configure request timeouts on httpClient. Redirects are never followed.
func NewClient(baseURL, businessLine string, kinds []string, bearer func(context.Context) (string, error), httpClient *http.Client) (*Client, error) {
	base, err := url.Parse(baseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || strings.ContainsAny(baseURL, "?#") || businessLine == "" {
		return nil, errors.New("outbox: invalid endpoint or business line")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if len(kinds) == 0 {
		kinds = []string{"execution_completed", "execution_failed", "approval_requested", "session_closed", "session_deleted"}
	} else {
		// The gateway accepts repeated parameters and comma-separated values; share the same filter for request and response validation.
		kinds = strings.Split(strings.Join(kinds, ","), ",")
	}
	slices.Sort(kinds)
	return &Client{baseURL: strings.TrimRight(base.String(), "/"), businessLine: businessLine,
		kinds: slices.Compact(kinds), bearer: bearer, http: &client}, nil
}

func (c *Client) Discover(ctx context.Context) (*v1.DiscoverOutboxResponse, error) {
	response := &v1.DiscoverOutboxResponse{}
	return response, c.get(ctx, "", "", url.Values{}, response)
}

func (c *Client) Read(ctx context.Context, handle, token string, limit int) (*v1.ReadOutboxResponse, error) {
	response := &v1.ReadOutboxResponse{}
	if err := c.get(ctx, handle, "events", pageQuery(token, limit), response); err != nil {
		return nil, err
	}
	if err := validatePage(response, c.businessLine, c.kinds, limit); err != nil {
		return nil, err
	}
	return response, nil
}

func (c *Client) Account(ctx context.Context, handle, head, owner, after string, limit int) (*v1.RecoverOutboxResponse, error) {
	q := pageQuery(head, limit)
	q.Set("end_user", owner)
	if after != "" {
		q.Set("after_session", after)
	}
	page := &v1.RecoverOutboxResponse{}
	if err := c.get(ctx, handle, "recovery", q, page); err != nil {
		return nil, err
	}
	if err := validateAccount(page, after, limit); err != nil {
		return nil, err
	}
	return page, nil
}

func (c *Client) Facts(ctx context.Context, handle, head, session string, after, snapshot uint64, limit int) (*v1.RecoverOutboxResponse, error) {
	q := pageQuery(head, limit)
	q.Set("session_id", session)
	q.Set("after_seq", strconv.FormatUint(after, 10))
	if snapshot > 0 {
		q.Set("snapshot_seq", strconv.FormatUint(snapshot, 10))
	}
	page := &v1.RecoverOutboxResponse{}
	if err := c.get(ctx, handle, "recovery", q, page); err != nil {
		return nil, err
	}
	if err := validateFacts(page, session, after, snapshot, limit); err != nil {
		return nil, err
	}
	return page, nil
}

func pageQuery(token string, limit int) url.Values {
	q := url.Values{}
	if token != "" {
		q.Set("token", token)
	}
	if limit != 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	return q
}

type httpError struct {
	status int
	cause  error
}

func (e *httpError) Error() string {
	return fmt.Sprintf("outbox: HTTP %d: %v", e.status, e.cause)
}

func (e *httpError) Unwrap() error { return e.cause }

func validHandle(handle string) bool {
	return handle != "" && strings.Trim(handle, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == ""
}

func (c *Client) get(ctx context.Context, handle, operation string, q url.Values, out proto.Message) error {
	path := c.baseURL + "/v1/outbox/partitions"
	if operation != "" {
		if !validHandle(handle) {
			return errors.New("outbox: invalid partition handle")
		}
		path += "/" + handle + "/" + operation
	}
	q.Set("business_line", c.businessLine)
	for _, kind := range c.kinds {
		q.Add("kinds", kind)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path+"?"+q.Encode(), nil)
	if err != nil {
		return errors.New("outbox: invalid request")
	}
	if c.bearer != nil {
		token, err := c.bearer(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errors.New("outbox: credential provider failed")
		}
		if strings.TrimSpace(token) == "" {
			return errors.New("outbox: empty bearer token")
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		// Underlying errors may contain request URLs with embedded credentials.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("outbox: HTTP transport failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return responseError(resp, q.Has("session_id"))
	}
	const maxBody = 64 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil || len(raw) > maxBody {
		return errors.New("outbox: failed to read HTTP response")
	}
	if err := protojson.Unmarshal(raw, out); err != nil {
		proto.Reset(out)
		return errors.New("outbox: invalid HTTP response")
	}
	return nil
}

func responseError(resp *http.Response, pointRead bool) error {
	status := resp.StatusCode
	generic := &httpError{status: status, cause: errors.New(http.StatusText(status))}
	if status != http.StatusGone && status != http.StatusNotFound {
		return generic
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(raw) > 4096 {
		return generic
	}
	// Accept only complete errors without duplicate fields; free-form text and generic 404s must not drive deletions or epoch rotation.
	var body map[string]any
	if _, err := jcs.Canonicalize(raw); err != nil || json.Unmarshal(raw, &body) != nil {
		return generic
	}
	for _, value := range body {
		if _, ok := value.(string); !ok {
			return generic
		}
	}
	code, reason := body["code"], body["reason"]
	switch {
	case status == http.StatusGone && code == "gone" && reason == ErrEpoch.Error():
		generic.cause = ErrEpoch
	case status == http.StatusGone && code == "gone" && reason == ErrExpired.Error():
		generic.cause = ErrExpired
	case status == http.StatusNotFound && code == "not_found" && reason == ErrPartition.Error():
		generic.cause = ErrPartition
	case status == http.StatusNotFound && pointRead && code == "not_found" && reason == ErrDeleted.Error():
		generic.cause = ErrDeleted
	}
	return generic
}
