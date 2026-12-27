package yanshiv2

import "errors"

// MaxDecisionBodyBytes is the byte limit for a decision request or response.
// A streaming response includes all frames, wrappers and newlines.
const MaxDecisionBodyBytes = 8 << 20

// MaxExactSnapshotBytes is the maximum inline execution snapshot size.
const MaxExactSnapshotBytes = 64 << 10

// ValidateDecide checks execution identity and the complete, ordered fact window.
// Superseded ranges can span the full uint64 space and are never expanded.
func ValidateDecide(req *DecideRequest) error {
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

// ValidateFactConstraints rejects every mandatory constraint without a positive validation.
func ValidateFactConstraints(req *DecideRequest, validate MandatoryValidator) error {
	for _, fact := range req.GetNewFacts() {
		if err := validateMandatory(fact.GetEnvelope().GetMandatory(), validate); err != nil {
			return err
		}
	}
	return nil
}

// DecisionBinding retains the original proposal bounds across a mutable callback.
type DecisionBinding struct {
	execID                             string
	epoch, revision, consumed, through uint64
}

// BindingFor captures the execution identity, revision and fact window of a validated request.
func BindingFor(req *DecideRequest) DecisionBinding {
	return DecisionBinding{req.GetExecId(), req.GetExecEpoch(), req.GetStateRev(), req.GetConsumedSeq(), req.GetFactsThrough()}
}

// Check rejects responses that do not belong to the original request.
func (b DecisionBinding) Check(p *Proposal) error {
	if b.execID == "" || b.epoch == 0 || p.GetExecId() != b.execID || p.GetExecEpoch() != b.epoch ||
		p.GetExpectedStateRev() != b.revision || p.GetConsumedSeq() < b.consumed || p.GetConsumedSeq() > b.through {
		return errors.New("proposal does not match the decision request")
	}
	return nil
}
