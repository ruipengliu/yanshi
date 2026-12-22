package bridge

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/sdk/go/orchestrator"
	"yanshi/internal/decider"
	"yanshi/internal/model"
)

// LegacyDecider 由登记端点的客户端注入，复用 v1 传输、大小限制与流式解析。
type LegacyDecider func(context.Context, *v1.LoopStepRequest, func(model.Delta)) (*v1.LoopStepResponse, error)

type Audit = decider.Audit

type Client struct {
	URL           string
	NegotiatePath string
	DecidePath    string
	Headers       map[string]string
	HTTP          *http.Client
	Profile       Profile
	Mandatory     v1.MandatoryValidator
	Legacy        LegacyDecider
	Audit         func(context.Context, Audit)
}

func (c Client) base() decider.Client {
	return decider.Client{
		URL: c.URL, NegotiatePath: c.NegotiatePath, DecidePath: c.DecidePath,
		Headers: c.Headers, HTTP: c.HTTP, Profile: c.Profile, Mandatory: c.Mandatory, Audit: c.Audit,
	}
}

func (c Client) Negotiate(ctx context.Context) (*v1.NegotiateResponse, error) {
	req := &v1.NegotiateRequest{
		ProtocolMajor: ProtocolMajor, ProtocolMinor: ProtocolMinor, GuaranteeTier: c.Profile.Tier,
		RequiredSemantics: c.Profile.Required, SupportedMandatoryKinds: c.Profile.Mandatory,
	}
	path := c.NegotiatePath
	if path == "" {
		path = "/negotiate"
	}
	body, status, err := c.post(ctx, path, req)
	if err != nil {
		return nil, err
	}
	if (status == http.StatusNotFound || status == http.StatusMethodNotAllowed) && c.Legacy != nil &&
		(req.GetGuaranteeTier() == "" || req.GetGuaranteeTier() == TierStepCheckpoint) &&
		len(req.GetRequiredSemantics()) == 0 && len(req.GetSupportedMandatoryKinds()) == 0 {
		return &v1.NegotiateResponse{ProtocolMajor: 1, GuaranteeTier: TierStepCheckpoint}, nil
	}
	if status != http.StatusOK {
		return nil, &orchestrator.StatusError{Status: status}
	}
	resp := &v1.NegotiateResponse{}
	if err := protojson.Unmarshal(body, resp); err != nil {
		return nil, errors.New("invalid negotiation response")
	}
	if err := decider.CheckNegotiation(c.Profile, req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

func (c Client) HandleDecide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return c.Decide(ctx, req, nil)
}

var ErrInvalidProposal = decider.ErrInvalidProposal

func (c Client) Decide(ctx context.Context, req *v1.DecideRequest, onDelta func(model.Delta)) (*v1.Proposal, error) {
	if err := orchestrator.ValidateDecide(req); err != nil {
		return nil, err
	}
	if err := orchestrator.CheckMandatory(req, c.Mandatory); err != nil {
		return nil, err
	}
	protocol, err := c.Negotiate(ctx)
	if err != nil {
		return nil, err
	}
	unmanaged := protocol.GetGuaranteeTier() == TierStepCheckpoint
	if c.Audit != nil {
		c.Audit(ctx, Audit{
			SessionID:                    req.GetSessionId(),
			ExecID:                       req.GetExecId(),
			GuaranteeTier:                protocol.GetGuaranteeTier(),
			UnmanagedSideEffectsPossible: unmanaged,
		})
	}
	var out *v1.Proposal
	if protocol.GetProtocolMajor() == 1 {
		if err := orchestrator.CheckMandatory(req, nil); err != nil {
			return nil, err
		}
		out, err = c.translateV1(ctx, req, onDelta)
	} else {
		path := c.DecidePath
		if path == "" {
			path = "/decide"
		}
		var raw []byte
		var status int
		raw, status, err = c.post(ctx, path, req)
		if err == nil {
			if status != http.StatusOK {
				return nil, &orchestrator.StatusError{Status: status}
			}
			out, err = v1.DecodeProposalJSON(raw, c.Mandatory)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrInvalidProposal, err)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if err := orchestrator.CheckBinding(req, out); err != nil {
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

func (c Client) post(ctx context.Context, path string, payload proto.Message) ([]byte, int, error) {
	return c.base().Post(ctx, path, payload)
}
