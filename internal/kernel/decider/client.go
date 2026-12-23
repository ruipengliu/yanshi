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
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	MaxHTTPBody           = 8 << 20
	MaxExactSnapshotBytes = 64 << 10
	ContentTypeNDJSON     = "application/x-ndjson"
)

// DraftDelta 表示远端 v2 决策器在 application/x-ndjson 流式响应中发出的草稿增量。
// 流代次、chunk_seq、披露裁决与 StreamCancelled 仍统一由 Worker 掌控（ADR-0013、0076）。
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

func (c Client) Negotiate(ctx context.Context) (*v2.NegotiateResponse, error) {
	req := &v2.NegotiateRequest{
		ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: c.Profile.Tier,
		RequiredSemantics: c.Profile.Required, SupportedMandatoryKinds: c.Profile.Mandatory,
	}
	path := c.NegotiatePath
	if path == "" {
		path = "/negotiate"
	}
	body, status, err := c.Post(ctx, path, req)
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
	protocol, err := c.Negotiate(ctx)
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
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxHTTPBody))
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
		return nil, fmt.Errorf("%w: %w", ErrInvalidProposal, err)
	}
	if err := CheckBinding(req, out); err != nil {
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
		var env map[string]json.RawMessage
		if err := json.Unmarshal(line, &env); err != nil || len(env) != 1 {
			return nil, errors.New("ndjson line must be an object with exactly one field")
		}
		if rawDelta, ok := env["delta"]; ok {
			var d DraftDelta
			dec := json.NewDecoder(bytes.NewReader(rawDelta))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&d); err != nil {
				return nil, fmt.Errorf("invalid delta frame: %w", err)
			}
			if dec.More() {
				return nil, errors.New("trailing data in delta frame")
			}
			if onDelta != nil && (d.Text != "" || d.Reasoning != "") {
				onDelta(d)
			}
			continue
		}
		if rawProposal, ok := env["proposal"]; ok {
			p, err := v2.DecodeProposalJSON(rawProposal, mandatory)
			if err != nil {
				return nil, err
			}
			proposal = p
			continue
		}
		return nil, errors.New("unknown ndjson stream line kind")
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
	defer resp.Body.Close()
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
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	resp, err := hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, errors.New("execution endpoint request failed")
	}
	return resp, nil
}
