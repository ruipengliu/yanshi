package decider

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/api/yanshi/v1/negotiation"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	MaxHTTPBody           = v1.MaxDecisionBodyBytes
	ContentTypeNDJSON     = "application/x-ndjson"
	maxNegotiateCacheSize = 1024
	negotiateCacheTTL     = 5 * time.Minute
)

var (
	negotiateNow = time.Now

	defaultHTTPClient = &http.Client{
		Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	negCache = negotiationCache{
		entries: make(map[negotiationCacheKey]negotiationCacheEntry),
	}
)

type negotiationCacheKey struct {
	endpoint [sha256.Size]byte
	client   *http.Client
}

type negotiationCacheEntry struct {
	resp      *v1.NegotiateResponse
	expiresAt time.Time
}

type negotiationCache struct {
	mu      sync.Mutex
	entries map[negotiationCacheKey]negotiationCacheEntry
}

func (n *negotiationCache) get(key negotiationCacheKey, now time.Time) (*v1.NegotiateResponse, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.entries[key]
	if !ok {
		return nil, false
	}
	if !now.Before(entry.expiresAt) {
		delete(n.entries, key)
		return nil, false
	}
	return entry.resp, true
}

func (n *negotiationCache) put(key negotiationCacheKey, resp *v1.NegotiateResponse, now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, exists := n.entries[key]; !exists && len(n.entries) >= maxNegotiateCacheSize {
		for k, v := range n.entries {
			if !now.Before(v.expiresAt) {
				delete(n.entries, k)
			}
		}
		if len(n.entries) >= maxNegotiateCacheSize {
			var oldestKey negotiationCacheKey
			var oldestExp time.Time
			first := true
			for k, v := range n.entries {
				if first || v.expiresAt.Before(oldestExp) {
					oldestKey, oldestExp, first = k, v.expiresAt, false
				}
			}
			delete(n.entries, oldestKey)
		}
	}
	n.entries[key] = negotiationCacheEntry{
		resp:      proto.CloneOf(resp),
		expiresAt: now.Add(negotiateCacheTTL),
	}
}

func (n *negotiationCache) delete(key negotiationCacheKey) {
	n.mu.Lock()
	delete(n.entries, key)
	n.mu.Unlock()
}

func sortedCopy(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	return out
}

// DraftDelta 表示远端决策器在 application/x-ndjson 流式响应中发出的草稿增量。
// 流代次、chunk_seq、披露裁决与 StreamCancelled 仍统一由 Worker 掌控。
type DraftDelta struct {
	Text      string `json:"text,omitempty"`
	Reasoning string `json:"reasoning,omitempty"`
}

type StatusError struct{ Status int }

func (e *StatusError) Error() string { return fmt.Sprintf("http status %d", e.Status) }

func (e *StatusError) SafeErrorCode() string {
	if e == nil {
		return "decider_http_error"
	}
	if e.Status == http.StatusTooManyRequests {
		return "decider_rate_limited"
	}
	if e.Status >= 500 {
		return "decider_http_5xx"
	}
	if e.Status >= 400 {
		return "decider_http_4xx"
	}
	return "decider_http_error"
}

type Audit struct {
	SessionID, ExecID, GuaranteeTier string
	UnmanagedSideEffectsPossible     bool
}

type Client struct {
	URL           string
	NegotiatePath string
	DecidePath    string
	Headers       map[string]string
	HTTP          *http.Client
	Profile       Profile
	Mandatory     v1.MandatoryValidator
	Clock         clock.Clock
	Audit         func(context.Context, Audit)
}

// ErrRequestTooLarge 表示编码后的请求超过 Go 和 Python 决策端共同的接收上限。
var (
	ErrRequestTooLarge = tracing.NewError("decider_request_too_large", "execution request exceeds HTTP size limit")
	ErrInvalidProposal = tracing.NewError("decider_invalid_proposal", "execution loop returned invalid proposal")
	ErrRequestFailed   = tracing.NewError("decider_request_failed", "execution endpoint request failed")
	ErrResponseSize    = tracing.NewError("decider_response_size", "invalid execution response size")
)

func (c Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return defaultHTTPClient
}

func (c Client) now() time.Time {
	if c.Clock != nil {
		return c.Clock.Now()
	}
	return negotiateNow()
}

func (c Client) negotiatePath() string {
	if c.NegotiatePath != "" {
		return c.NegotiatePath
	}
	return "/negotiate"
}

func (c Client) decidePath() string {
	if c.DecidePath != "" {
		return c.DecidePath
	}
	return "/decide"
}

func writeHashString(h io.Writer, s string) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = io.WriteString(h, s)
}

func writeHashSlice(h io.Writer, items []string) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(items)))
	_, _ = h.Write(lenBuf[:])
	for _, s := range sortedCopy(items) {
		writeHashString(h, s)
	}
}

func (c Client) negotiateKey() negotiationCacheKey {
	// 同一网关可按路径和认证头选择不同的决策端。缓存键不保留明文凭据。
	h := sha256.New()
	writeHashString(h, strings.TrimRight(c.URL, "/"))
	writeHashString(h, c.negotiatePath())
	writeHashString(h, c.decidePath())
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(c.Headers)))
	_, _ = h.Write(lenBuf[:])
	if len(c.Headers) > 0 {
		keys := make([]string, 0, len(c.Headers))
		for k := range c.Headers {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			writeHashString(h, k)
			writeHashString(h, c.Headers[k])
		}
	}
	p := c.Profile
	writeHashString(h, p.Tier)
	writeHashSlice(h, p.Mandatory)
	writeHashSlice(h, p.Semantics)
	writeHashSlice(h, p.Required)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return negotiationCacheKey{endpoint: sum, client: c.httpClient()}
}

func (c Client) negotiateCached(ctx context.Context) (*v1.NegotiateResponse, negotiationCacheKey, error) {
	// Cookie 随请求改变且由传输层管理，无法预先确定有效身份。
	if c.httpClient().Jar != nil {
		resp, err := c.Negotiate(ctx)
		return resp, negotiationCacheKey{}, err
	}
	key := c.negotiateKey()
	now := c.now()
	if cached, ok := negCache.get(key, now); ok {
		return cached, key, nil
	}
	resp, err := c.Negotiate(ctx)
	if err != nil {
		return nil, key, err
	}
	negCache.put(key, resp, now)
	return resp, key, nil
}

func (c Client) Negotiate(ctx context.Context) (*v1.NegotiateResponse, error) {
	req := &v1.NegotiateRequest{
		ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: c.Profile.Tier,
		RequiredSemantics: c.Profile.Required, SupportedMandatoryKinds: c.Profile.Mandatory,
	}
	body, status, err := c.postNegotiation(ctx, req)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, &StatusError{Status: status}
	}
	resp := &v1.NegotiateResponse{}
	if err := protojson.Unmarshal(body, resp); err != nil {
		return nil, errors.New("invalid negotiation response")
	}
	if err := c.Profile.CheckResponse(req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

func (c Client) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return c.HandleDecideStream(ctx, req, nil)
}

// HandleDecideStream 调用远端决策端点。响应为 application/x-ndjson 时按行透传 DraftDelta 并在终行解码 Proposal；
// 响应为 application/json 时直接解码单条 Proposal。
func (c Client) HandleDecideStream(ctx context.Context, req *v1.DecideRequest, onDelta func(DraftDelta)) (*v1.Proposal, error) {
	if err := v1.ValidateDecide(req); err != nil {
		return nil, err
	}
	if len(c.Profile.Mandatory) > 0 && c.Mandatory == nil {
		return nil, errors.New("mandatory validator required")
	}
	c.Mandatory = c.Profile.Validator(c.Mandatory)
	binding := v1.BindingFor(req)
	if err := v1.ValidateFactConstraints(req, c.Mandatory); err != nil {
		return nil, err
	}
	protocol, cacheKey, err := c.negotiateCached(ctx)
	if err != nil {
		return nil, err
	}
	unmanaged := protocol.GetGuaranteeTier() == TierStepCheckpoint
	if c.Audit != nil {
		c.Audit(ctx, Audit{req.GetSessionId(), req.GetExecId(), protocol.GetGuaranteeTier(), unmanaged})
	}
	accept := "application/json"
	if onDelta != nil {
		accept = ContentTypeNDJSON + ", application/json"
	}
	resp, err := c.doPost(ctx, c.decidePath(), req, accept, MaxHTTPBody)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxHTTPBody))
		if shouldInvalidateNegotiation(resp.StatusCode) {
			negCache.delete(cacheKey)
		}
		return nil, &StatusError{Status: resp.StatusCode}
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	var out *v1.Proposal
	if mediaType == ContentTypeNDJSON {
		out, err = decodeNDJSONProposal(resp.Body, c.Mandatory, onDelta)
	} else {
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
		if readErr != nil || len(raw) > MaxHTTPBody {
			return nil, fmt.Errorf("invalid execution response size")
		}
		out, err = v1.DecodeProposalJSON(raw, c.Mandatory)
	}
	if err != nil {
		negCache.delete(cacheKey)
		return nil, fmt.Errorf("%w: %w", ErrInvalidProposal, err)
	}
	if err := binding.Check(out); err != nil {
		negCache.delete(cacheKey)
		return nil, err
	}
	if unmanaged {
		if out.OptionalMeta == nil {
			out.OptionalMeta = make(map[string]string)
		}
		out.OptionalMeta[UnmanagedEffects] = "true"
	}
	return out, nil
}

func shouldInvalidateNegotiation(status int) bool {
	switch status {
	case http.StatusUnprocessableEntity, http.StatusUpgradeRequired, http.StatusNotFound, http.StatusMethodNotAllowed:
		return true
	default:
		return false
	}
}

func decodeNDJSONProposal(r io.Reader, mandatory v1.MandatoryValidator, onDelta func(DraftDelta)) (*v1.Proposal, error) {
	limited := &io.LimitedReader{R: r, N: MaxHTTPBody + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), MaxHTTPBody)
	var proposal *v1.Proposal
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if proposal != nil {
			return nil, errors.New("unexpected trailing line after proposal")
		}
		frame, err := v1.DecodeDecideStreamLineJSON(line, mandatory)
		if err != nil {
			return nil, err
		}
		if delta := frame.GetDelta(); delta != nil {
			if onDelta != nil && (delta.GetText() != "" || delta.GetReasoning() != "") {
				onDelta(DraftDelta{Text: delta.GetText(), Reasoning: delta.GetReasoning()})
			}
			continue
		}
		proposal = frame.GetProposal()
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if limited.N == 0 {
		return nil, errors.New("ndjson stream exceeds maximum size")
	}
	if proposal == nil {
		return nil, errors.New("ndjson stream ended without proposal")
	}
	return proposal, nil
}

func (c Client) postNegotiation(ctx context.Context, payload *v1.NegotiateRequest) ([]byte, int, error) {
	resp, err := c.doPost(ctx, c.negotiatePath(), payload, "application/json", negotiation.MaxBodyBytes)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, negotiation.MaxBodyBytes+1))
	if err != nil || len(raw) > negotiation.MaxBodyBytes {
		return nil, 0, ErrResponseSize
	}
	return raw, resp.StatusCode, nil
}

func (c Client) doPost(ctx context.Context, path string, payload proto.Message, accept string, limit int) (*http.Response, error) {
	body, err := protojson.Marshal(payload)
	if err != nil {
		return nil, err
	}
	// 按实际 JSON 字节数判定，避免低估二进制字段与转义字符。不能截断事实窗口。
	if len(body) > limit {
		return nil, ErrRequestTooLarge
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for key, value := range c.Headers {
		req.Header.Set(key, value)
	}
	req.Header.Set("Content-Type", "application/json")
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	tracing.InjectHTTP(ctx, req.Header)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, ErrRequestFailed
	}
	return resp, nil
}
