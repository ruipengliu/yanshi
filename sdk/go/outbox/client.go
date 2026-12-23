// Package outbox provides the HTTP client and resumable consumer for Outbox v2.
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

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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
	Discover(context.Context) (*v2.DiscoverOutboxResponse, error)
	Read(ctx context.Context, handle, token string, limit int) (*v2.ReadOutboxResponse, error)
	Account(ctx context.Context, handle, head, owner, after string, limit int) (*v2.RecoverOutboxResponse, error)
	Facts(ctx context.Context, handle, head, session string, after, snapshot uint64, limit int) (*v2.RecoverOutboxResponse, error)
}

type Client struct {
	baseURL      string
	businessLine string
	kinds        []string
	bearer       func(context.Context) (string, error)
	http         *http.Client
}

// NewClient constructs a Client invoking bearer on each request so service tokens can rotate.
// Callers should configure request timeouts on httpClient.
func NewClient(baseURL, businessLine string, kinds []string, bearer func(context.Context) (string, error), httpClient *http.Client) (*Client, error) {
	base, err := url.Parse(baseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" ||
		base.User != nil || base.RawQuery != "" || base.Fragment != "" || businessLine == "" {
		return nil, errors.New("outbox: invalid endpoint or business line")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{baseURL: strings.TrimRight(base.String(), "/"), businessLine: businessLine,
		kinds: slices.Clone(kinds), bearer: bearer, http: httpClient}, nil
}

func (c *Client) Discover(ctx context.Context) (*v2.DiscoverOutboxResponse, error) {
	response := &v2.DiscoverOutboxResponse{}
	return response, c.get(ctx, "", "", url.Values{}, response)
}

func (c *Client) Read(ctx context.Context, handle, token string, limit int) (*v2.ReadOutboxResponse, error) {
	response := &v2.ReadOutboxResponse{}
	return response, c.get(ctx, handle, "events", pageQuery(token, limit), response)
}

func (c *Client) Account(ctx context.Context, handle, head, owner, after string, limit int) (*v2.RecoverOutboxResponse, error) {
	q := pageQuery(head, limit)
	q.Set("end_user", owner)
	if after != "" {
		q.Set("after_session", after)
	}
	response := &v2.RecoverOutboxResponse{}
	return response, c.get(ctx, handle, "recovery", q, response)
}

func (c *Client) Facts(ctx context.Context, handle, head, session string, after, snapshot uint64, limit int) (*v2.RecoverOutboxResponse, error) {
	q := pageQuery(head, limit)
	q.Set("session_id", session)
	q.Set("after_seq", strconv.FormatUint(after, 10))
	if snapshot > 0 {
		q.Set("snapshot_seq", strconv.FormatUint(snapshot, 10))
	}
	response := &v2.RecoverOutboxResponse{}
	return response, c.get(ctx, handle, "recovery", q, response)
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

func (c *Client) get(ctx context.Context, handle, operation string, q url.Values, out proto.Message) error {
	path := c.baseURL + "/v2/outbox/partitions"
	if operation != "" {
		if handle == "" || strings.Trim(handle, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != "" {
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
		return err
	}
	if c.bearer != nil {
		token, err := c.bearer(ctx)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		// net/url.Error may include URLs containing credentials.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("outbox: HTTP transport failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return responseError(resp, q.Has("session_id"))
	}
	const maxBody = 64 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil || len(raw) > maxBody {
		return errors.New("outbox: failed to read HTTP response")
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, out); err != nil {
		return errors.New("outbox: invalid HTTP response")
	}
	return nil
}

func responseError(resp *http.Response, pointRead bool) error {
	var body struct {
		Code   string `json:"code"`
		Reason string `json:"reason"`
		Error  string `json:"error"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&body)
	status := resp.StatusCode
	cause := errors.New(http.StatusText(status))
	switch {
	case status == http.StatusGone && body.Reason == ErrEpoch.Error():
		cause = ErrEpoch
	case status == http.StatusGone && body.Reason == ErrExpired.Error():
		cause = ErrExpired
	case status == http.StatusNotFound && body.Error == ErrPartition.Error():
		cause = ErrPartition
	case status == http.StatusNotFound && pointRead && body.Code == "not_found":
		cause = ErrDeleted
	}
	return &httpError{status: status, cause: cause}
}
