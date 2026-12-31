// Package controljson defines the HTTP v1 JSON conventions for control.proto.
// Nested messages from other files retain their standard ProtoJSON encoding.
package controljson

import (
	"errors"
	"strconv"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// MaxSafeInteger is the largest consecutive integer representable in JavaScript.
const MaxSafeInteger = 1<<53 - 1

// Rule describes exceptions to required response fields, decimal-string
// uint64s and base64 bytes. Request fields are optional at the codec level.
type Rule struct {
	OmitEmpty bool
	Nullable  bool
	FoundOnly bool
	RawJSON   bool
	// SafeNumber preserves legacy JSON numbers through MaxSafeInteger.
	SafeNumber  bool
	Description string
}

var rules = map[protoreflect.FullName]Rule{
	"yanshi.v1.ErrorResponse.reason":                 {OmitEmpty: true},
	"yanshi.v1.WaitingView.effect_id":                {OmitEmpty: true},
	"yanshi.v1.WaitingView.summary":                  {OmitEmpty: true},
	"yanshi.v1.ExecutionView.waiting":                {OmitEmpty: true, Description: "First pending approval by effect_id for compatibility. Use waiting_all for the complete set of pending approvals."},
	"yanshi.v1.ExecutionView.waiting_all":            {OmitEmpty: true},
	"yanshi.v1.ExecutionView.failure_code":           {OmitEmpty: true},
	"yanshi.v1.ExecutionStatusResponse.park_until":   {OmitEmpty: true},
	"yanshi.v1.ExecutionStatusResponse.failure_code": {OmitEmpty: true},
	"yanshi.v1.GetSessionResponse.seq":               {SafeNumber: true},
	"yanshi.v1.GetSessionResponse.parent":            {Nullable: true},
	"yanshi.v1.SessionSummary.closed_at":             {OmitEmpty: true},
	"yanshi.v1.SubmitInputResponse.duplicate":        {OmitEmpty: true},
	"yanshi.v1.InputStatusResponse.since_acceptance": {OmitEmpty: true},
	"yanshi.v1.ListEventsResponse.next_after":        {SafeNumber: true, OmitEmpty: true},
	"yanshi.v1.ListEventsResponse.audit_through":     {SafeNumber: true, OmitEmpty: true, Description: "Fixed audit high-water mark, returned only for audit.v1."},
	"yanshi.v1.ListEventsResponse.superseded_execs":  {OmitEmpty: true, Description: "Sorted superseded execution IDs. Omitted when empty or auditing."},
	"yanshi.v1.RespondInteractionRequest.response":   {RawJSON: true, OmitEmpty: true, Description: "Arbitrary inline JSON payload, without base64 encoding."},
	"yanshi.v1.ScheduleView.next_due":                {OmitEmpty: true, Description: "Pending one-shot wake time, omitted after firing or cancellation. Does not imply recurrence or guarantee delivery."},
	"yanshi.v1.TargetView.default":                   {OmitEmpty: true},
	"yanshi.v1.TargetView.capabilities":              {OmitEmpty: true},
	"yanshi.v1.TargetView.max_revisions":             {OmitEmpty: true, SafeNumber: true},
	"yanshi.v1.SessionDeletionResponse.completed_at": {OmitEmpty: true},
}

// IsControl reports whether the descriptor uses the control-plane JSON dialect.
func IsControl(d protoreflect.Descriptor) bool {
	return d.ParentFile() == v1.File_yanshi_v1_control_proto
}

// IsRequest reports whether m describes a control-plane request.
func IsRequest(m protoreflect.MessageDescriptor) bool {
	return IsControl(m) && strings.HasSuffix(string(m.Name()), "Request")
}

// OptionalBody reports whether a request may omit its body or use JSON null.
func OptionalBody(m protoreflect.MessageDescriptor) bool {
	return m.FullName() == "yanshi.v1.CloseSessionRequest"
}

// Field returns a copy of the wire rules for f.
func Field(f protoreflect.FieldDescriptor) Rule {
	r := rules[f.FullName()]
	if f.ContainingMessage().FullName() == "yanshi.v1.InputStatusResponse" {
		r.FoundOnly = f.Name() != "found" && f.Name() != "as_of_seq"
	}
	return r
}

// Uint64 accepts exact unsigned integers from both legacy numeric and
// decimal-string JSON fields without passing through floating point.
type Uint64 uint64

// UnmarshalJSON rejects signs, fractions, exponents, null and overflow.
func (n *Uint64) UnmarshalJSON(raw []byte) error {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		raw = raw[1 : len(raw)-1]
	}
	v, err := strconv.ParseUint(string(raw), 10, 64)
	if err != nil {
		return errors.New("invalid control uint64")
	}
	*n = Uint64(v)
	return nil
}
