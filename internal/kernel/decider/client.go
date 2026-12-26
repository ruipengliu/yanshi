package decider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	MaxHTTPBody           = 8 << 20
	MaxExactSnapshotBytes = 64 << 10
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
	baseURL       string
	negotiatePath string
	profileKey    string
	client        *http.Client
}

type negotiationCacheEntry struct {
	resp      *v2.NegotiateResponse
	expiresAt time.Time
}

type negotiationCache struct {
	mu      sync.Mutex
	entries map[negotiationCacheKey]negotiationCacheEntry
}

func (n *negotiationCache) get(key negotiationCacheKey, now time.Time) (*v2.NegotiateResponse, bool) {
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

func (n *negotiationCache) put(key negotiationCacheKey, resp *v2.NegotiateResponse, now time.Time) {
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

func buildProfileKey(p Profile) string {
	b, _ := json.Marshal(struct {
		Major     uint32
		Minor     uint32
		Tier      string
		Required  []string
		Mandatory []string
		Semantics []string
	}{
		Major:     ProtocolMajor,
		Minor:     ProtocolMinor,
		Tier:      p.Tier,
		Required:  sortedCopy(p.Required),
		Mandatory: sortedCopy(p.Mandatory),
		Semantics: sortedCopy(p.Semantics),
	})
	return string(b)
}

// DraftDelta 表示远端 v2 决策器在 application/x-ndjson 流式响应中发出的草稿增量。
// 流代次、chunk_seq、披露裁决与 StreamCancelled 仍统一由 Worker 掌控。
type DraftDelta struct {
	Text      string `json:"text,omitempty"`
	Reasoning string `json:"reasoning,omitempty"`
}

type StatusError struct{ Status int }

func (e *StatusError) Error() string { return fmt.Sprintf("http status %d", e.Status) }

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
	Mandatory     v2.MandatoryValidator
	Audit         func(context.Context, Audit)
}

// ErrRequestTooLarge 表示编码后的请求超过 Go 和 Python 决策端共同的接收上限。
var ErrRequestTooLarge = errors.New("execution request exceeds HTTP size limit")

var ErrInvalidProposal = errors.New("execution loop returned invalid proposal")

// ValidateDecide 验证修订绑定以及事实窗口。强制约束由适配入口逐条校验。
func ValidateDecide(req *v2.DecideRequest) error {
	if req.GetSessionId() == "" || req.GetExecId() == "" || req.GetBizVersion() == "" || req.GetExecEpoch() == 0 ||
		req.GetConsumedSeq() > req.GetFactsThrough() ||
		(req.GetExactSnapshotArtifactRef() != "" && len(req.GetExactSnapshot()) != 0) ||
		len(req.GetExactSnapshot()) > MaxExactSnapshotBytes {
		return errors.New("invalid decide envelope")
	}
	seq, through := req.GetConsumedSeq(), req.GetFactsThrough()
	facts, hidden := req.GetNewFacts(), req.GetSupersededFacts()
	for len(facts) > 0 || len(hidden) > 0 {
		if seq >= through {
			return errors.New("decide facts exceed upper bound")
		}
		if len(hidden) > 0 && hidden[0].GetFromSeq() == seq+1 {
			end := hidden[0].GetThroughSeq()
			if end <= seq || end > through {
				return errors.New("invalid superseded fact range")
			}
			seq, hidden = end, hidden[1:]
			continue
		}
		if len(facts) == 0 || facts[0].GetSeq() != seq+1 || facts[0].GetSessionId() != req.GetSessionId() {
			return errors.New("invalid decide fact sequence")
		}
		seq, facts = seq+1, facts[1:]
	}
	if seq != through {
		return errors.New("incomplete decide fact sequence")
	}
	return nil
}

func CheckMandatory(req *v2.DecideRequest, validate v2.MandatoryValidator) error {
	for _, fact := range req.GetNewFacts() {
		for _, c := range fact.GetEnvelope().GetMandatory() {
			if c.GetKind() == "" || c.GetVersion() == 0 || validate == nil || !validate(c) {
				return errors.New("unsupported mandatory fact constraint")
			}
		}
	}
	return nil
}

func CheckBinding(req *v2.DecideRequest, proposal *v2.Proposal) error {
	if proposal.GetExecId() != req.GetExecId() || proposal.GetExecEpoch() != req.GetExecEpoch() ||
		proposal.GetExpectedStateRev() != req.GetStateRev() || proposal.GetConsumedSeq() < req.GetConsumedSeq() ||
		proposal.GetConsumedSeq() > req.GetFactsThrough() {
		return errors.New("proposal does not match the decision request")
	}
	return nil
}

func (c Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return defaultHTTPClient
}

func (c Client) negotiatePath() string {
	if c.NegotiatePath != "" {
		return c.NegotiatePath
	}
	return "/negotiate"
}

func (c Client) negotiateKey() negotiationCacheKey {
	return negotiationCacheKey{
		baseURL:       strings.TrimRight(c.URL, "/"),
		negotiatePath: c.negotiatePath(),
		profileKey:    buildProfileKey(c.Profile),
		client:        c.httpClient(),
	}
}

func (c Client) negotiateCached(ctx context.Context) (*v2.NegotiateResponse, negotiationCacheKey, error) {
	key := c.negotiateKey()
	now := negotiateNow()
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

func (c Client) Negotiate(ctx context.Context) (*v2.NegotiateResponse, error) {
	req := &v2.NegotiateRequest{
		ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: c.Profile.Tier,
		RequiredSemantics: c.Profile.Required, SupportedMandatoryKinds: c.Profile.Mandatory,
	}
	body, status, err := c.Post(ctx, c.negotiatePath(), req)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, &StatusError{Status: status}
	}
	resp := &v2.NegotiateResponse{}
	if err := protojson.Unmarshal(body, resp); err != nil {
		return nil, errors.New("invalid negotiation response")
	}
	if err := CheckNegotiation(c.Profile, req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

func (c Client) HandleDecide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	return c.HandleDecideStream(ctx, req, nil)
}

// HandleDecideStream 调用远端决策端点。响应为 application/x-ndjson 时按行透传 DraftDelta 并在终行解码 Proposal；
// 响应为 application/json 时直接解码单条 Proposal。
func (c Client) HandleDecideStream(ctx context.Context, req *v2.DecideRequest, onDelta func(DraftDelta)) (*v2.Proposal, error) {
	if err := ValidateDecide(req); err != nil {
		return nil, err
	}
	if err := CheckMandatory(req, c.Mandatory); err != nil {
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
	path := c.DecidePath
	if path == "" {
		path = "/decide"
	}
	accept := "application/json"
	if onDelta != nil {
		accept = ContentTypeNDJSON + ", application/json"
	}
	resp, err := c.doPost(ctx, path, req, accept)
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
	var out *v2.Proposal
	if mediaType == ContentTypeNDJSON {
		out, err = decodeNDJSONProposal(resp.Body, c.Mandatory, onDelta)
	} else {
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
		if readErr != nil || len(raw) > MaxHTTPBody {
			return nil, fmt.Errorf("invalid execution response size")
		}
		out, err = v2.DecodeProposalJSON(raw, c.Mandatory)
	}
	if err != nil {
		negCache.delete(cacheKey)
		return nil, fmt.Errorf("%w: %w", ErrInvalidProposal, err)
	}
	if err := CheckBinding(req, out); err != nil {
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

func decodeNDJSONProposal(r io.Reader, mandatory v2.MandatoryValidator, onDelta func(DraftDelta)) (*v2.Proposal, error) {
	limited := &io.LimitedReader{R: r, N: MaxHTTPBody + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), MaxHTTPBody)
	var proposal *v2.Proposal
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if proposal != nil {
			return nil, errors.New("unexpected trailing line after proposal")
		}
		frame, err := v2.DecodeDecideStreamLineJSON(line, mandatory)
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

func (c Client) Post(ctx context.Context, path string, payload proto.Message) ([]byte, int, error) {
	resp, err := c.doPost(ctx, path, payload, "application/json")
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxHTTPBody+1))
	if err != nil || len(raw) > MaxHTTPBody {
		return nil, 0, fmt.Errorf("invalid execution response size")
	}
	return raw, resp.StatusCode, nil
}

func (c Client) doPost(ctx context.Context, path string, payload proto.Message, accept string) (*http.Response, error) {
	body, err := protojson.Marshal(payload)
	if err != nil {
		return nil, err
	}
	// 按实际 JSON 字节数判定，避免低估二进制字段与转义字符。不能截断事实窗口。
	if len(body) > MaxHTTPBody {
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
		return nil, errors.New("execution endpoint request failed")
	}
	return resp, nil
}
