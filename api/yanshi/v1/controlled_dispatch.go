package yanshiv1

import (
	"errors"

	"google.golang.org/protobuf/encoding/protojson"
)

// DecodeControlledDispatchProto strictly decodes a binary controlled dispatch.
func DecodeControlledDispatchProto(raw []byte) (*ControlledDispatch, error) {
	return decodeContract(raw, &ControlledDispatch{}, unmarshalContractProto, ValidateControlledDispatch)
}

// DecodeControlledDispatchJSON strictly decodes a ProtoJSON controlled dispatch.
func DecodeControlledDispatchJSON(raw []byte) (*ControlledDispatch, error) {
	return decodeContract(raw, &ControlledDispatch{}, protojson.Unmarshal, ValidateControlledDispatch)
}

// ValidateControlledDispatch checks the v1 envelope structure. Receivers must
// separately verify proofs, command digests, deadlines and online authorization.
func ValidateControlledDispatch(d *ControlledDispatch) error {
	if d == nil {
		return errors.New("controlled dispatch is nil")
	}
	if err := checkContractMessage(d.ProtoReflect()); err != nil {
		return err
	}
	if d.GetProtocolVersion() != 1 {
		return errors.New("expected controlled dispatch protocol version 1")
	}
	r := d.GetRequest()
	if r.GetEffectId() == "" || r.GetDeliveryNo() == 0 || r.GetDispatchEpoch() == 0 ||
		r.GetCapabilityId() == "" || r.GetCapabilityVersion() == "" {
		return errors.New("missing dispatch effect, delivery, epoch or capability binding")
	}
	if !validSHA256(r.ParamsSha256) || r.Deadline.CheckValid() != nil {
		return errors.New("invalid dispatch params_sha256 or deadline")
	}
	if err := validateBoundCommand(d.Command); err != nil {
		return err
	}
	a := d.Authorization
	if a.GetExecutionProof() == "" {
		return errors.New("missing execution_proof")
	}
	switch x := a.Approval.(type) {
	case *Authorization_Approved:
		if x == nil || x.Approved.GetApprovalProof() == "" || x.Approved.GetApprover() == "" {
			return errors.New("approval requires proof and approver")
		}
	case *Authorization_Exempt:
		if x == nil || x.Exempt == nil {
			return errors.New("missing exemption")
		}
	default:
		return errors.New("expected approval or explicit exemption")
	}
	return nil
}

func validSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func validateBoundCommand(c *BoundCommand) error {
	if c == nil || c.SessionId == "" || c.ExecId == "" || c.BusinessLine == "" || c.EndUser == "" {
		return errors.New("missing command session, execution or principal")
	}
	if c.AdapterId == "" || c.ReceiverId == "" || c.Recipient == "" || c.Resource == "" || c.Operation == "" {
		return errors.New("missing command destination, resource or operation")
	}
	if c.CanonicalizerVersion == "" || c.PolicyVersion == "" || !validSHA256(c.ProjectionSha256) {
		return errors.New("invalid command canonicalizer, policy or projection_sha256")
	}
	for i, label := range c.DataLabels {
		if label == "" || (i > 0 && c.DataLabels[i-1] >= label) {
			return errors.New("data_labels must be nonempty strings in strictly increasing order")
		}
	}
	switch x := c.Payload.(type) {
	case *BoundCommand_Json:
		if x == nil || len(x.Json.GetParamsJson()) == 0 || x.Json.GetSafetyProjection() == nil {
			return errors.New("JSON command requires parameters and safety projection")
		}
	case *BoundCommand_Prepared:
		if x == nil || x.Prepared == nil {
			return errors.New("missing prepared command")
		}
		p := x.Prepared
		if len(p.ImmutableCommand) == 0 || len(p.DisplayManifestJcs) == 0 ||
			p.ResourceVersion == "" || p.SafetyProjection == nil || p.RejectionCode != "" {
			return errors.New("incomplete or rejected prepared command")
		}
	default:
		return errors.New("expected JSON or prepared command")
	}
	return nil
}

// DecodeInboxItemProto strictly decodes a dispatch invocation or forget_session in an inbox envelope.
func DecodeInboxItemProto(raw []byte) (*InboxItem, error) {
	return decodeContract(raw, &InboxItem{}, unmarshalContractProto, func(item *InboxItem) error {
		switch x := item.Item.(type) {
		case *InboxItem_Invoke:
			if x.Invoke == nil || x.Invoke.GetCallId() == "" {
				return errors.New("invoke requires call_id")
			}
			if ts := x.Invoke.GetDeadline(); ts != nil {
				if err := ts.CheckValid(); err != nil {
					return err
				}
			}
			if x.Invoke.GetDispatch() != nil {
				return ValidateControlledDispatch(x.Invoke.GetDispatch())
			}
			return nil
		case *InboxItem_ForgetSession:
			if x.ForgetSession.GetCallId() == "" || x.ForgetSession.GetSessionId() == "" {
				return errors.New("forget_session requires call_id and session_id")
			}
			return nil
		default:
			return errors.New("expected invoke or forget_session")
		}
	})
}

// DecodeExecutionCheckRequestProto strictly decodes a binary execution check request.
func DecodeExecutionCheckRequestProto(raw []byte) (*ExecutionCheckRequest, error) {
	return decodeContract(raw, &ExecutionCheckRequest{}, unmarshalContractProto, validateExecutionCheckRequest)
}

// DecodeExecutionCheckRequestJSON strictly decodes a ProtoJSON execution check request.
func DecodeExecutionCheckRequestJSON(raw []byte) (*ExecutionCheckRequest, error) {
	return decodeContract(raw, &ExecutionCheckRequest{}, protojson.Unmarshal, validateExecutionCheckRequest)
}

func validateExecutionCheckRequest(r *ExecutionCheckRequest) error {
	if r.SessionId == "" || r.EffectId == "" || r.ExecutionProof == "" || r.DispatchEpoch == 0 || r.DeliveryNo == 0 {
		return errors.New("execution check requires session, effect, proof, dispatch epoch and delivery number")
	}
	return nil
}

// DecodeExecutionCheckResponseProto strictly decodes a binary execution check response.
func DecodeExecutionCheckResponseProto(raw []byte) (*ExecutionCheckResponse, error) {
	return decodeContract(raw, &ExecutionCheckResponse{}, unmarshalContractProto, validateExecutionCheckResponse)
}

// DecodeExecutionCheckResponseJSON strictly decodes a ProtoJSON execution check response.
func DecodeExecutionCheckResponseJSON(raw []byte) (*ExecutionCheckResponse, error) {
	return decodeContract(raw, &ExecutionCheckResponse{}, protojson.Unmarshal, validateExecutionCheckResponse)
}

func validateExecutionCheckResponse(r *ExecutionCheckResponse) error {
	if r.Authorized {
		if r.RejectionCode != "" {
			return errors.New("authorized response cannot include rejection_code")
		}
		return r.ValidUntil.CheckValid()
	}
	if r.RejectionCode == "" {
		return errors.New("denied response requires rejection_code")
	}
	if r.ValidUntil != nil {
		return r.ValidUntil.CheckValid()
	}
	return nil
}
