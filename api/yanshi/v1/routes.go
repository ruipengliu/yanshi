package yanshiv1

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"
)

// Public client route-group labels used by business-line access policies.
const (
	RouteGroupSessionsCreate     = "sessions.create"
	RouteGroupSessionsRead       = "sessions.read"
	RouteGroupSessionsInput      = "sessions.input"
	RouteGroupSessionsRedo       = "sessions.redo"
	RouteGroupSessionsStream     = "sessions.stream"
	RouteGroupSessionsInterrupt  = "sessions.interrupt"
	RouteGroupSessionsClose      = "sessions.close"
	RouteGroupSessionsDelete     = "sessions.delete"
	RouteGroupSessionsApprovals  = "sessions.approvals"
	RouteGroupSessionsAnswers    = "sessions.answers"
	RouteGroupSessionsBackground = "sessions.background"
	RouteGroupSchedules          = "schedules"
	RouteGroupArtifacts          = "artifacts"
	RouteGroupNodes              = "nodes"
)

var validClientRouteGroups = map[string]bool{
	RouteGroupSessionsCreate:     true,
	RouteGroupSessionsRead:       true,
	RouteGroupSessionsInput:      true,
	RouteGroupSessionsRedo:       true,
	RouteGroupSessionsStream:     true,
	RouteGroupSessionsInterrupt:  true,
	RouteGroupSessionsClose:      true,
	RouteGroupSessionsDelete:     true,
	RouteGroupSessionsApprovals:  true,
	RouteGroupSessionsAnswers:    true,
	RouteGroupSessionsBackground: true,
	RouteGroupSchedules:          true,
	RouteGroupArtifacts:          true,
	RouteGroupNodes:              true,
}

// ValidClientRouteGroup reports whether group is a recognized client route-group label.
func ValidClientRouteGroup(group string) bool {
	return validClientRouteGroups[group]
}

// ControlAuthKind identifies the authentication boundary for a control-plane HTTP route.
type ControlAuthKind uint8

const (
	// ControlAuthBusinessJWT authenticates requests with a business-line JWT (or dev Insecure mode).
	ControlAuthBusinessJWT ControlAuthKind = iota
	// ControlAuthStepToken authenticates snapshot spillover requests with a scoped step_token.
	ControlAuthStepToken
	// ControlAuthPublic exposes unauthenticated public metadata and health probes.
	ControlAuthPublic
)

// ControlParamSpec describes a path, query, or header parameter in the control-plane HTTP contract.
type ControlParamSpec struct {
	Name        string
	In          string
	Required    bool
	SchemaType  string
	Description string
}

// ControlHeaderSpec describes a response header in the control-plane HTTP contract.
type ControlHeaderSpec struct {
	Name        string
	Description string
	SchemaType  string
}

// ControlExtraResponseSpec describes a non-primary response status code for a route.
type ControlExtraResponseSpec struct {
	Code        string
	Description string
	Response    proto.Message
	Mime        string
}

// ControlRouteSpec is the single source of truth for a Yanshi v1 control-plane HTTP route,
// driving both OpenAPI 3.1 generation and runtime authorization classification.
type ControlRouteSpec struct {
	Method           string
	Path             string
	OperationID      string
	Tag              string
	Summary          string
	Auth             ControlAuthKind
	ClientRouteGroup string
	ServiceOnly      bool
	Params           []ControlParamSpec
	Request          proto.Message
	RequestMime      string
	ResponseCode     string
	Response         proto.Message
	ResponseMime     string
	ResponseHeaders  []ControlHeaderSpec
	ExtraResponses   []ControlExtraResponseSpec
}

// Pattern returns the net/http ServeMux pattern ("METHOD /path") for this route.
func (r ControlRouteSpec) Pattern() string {
	return r.Method + " " + r.Path
}

var controlRouteList = []ControlRouteSpec{
	// Sessions
	{
		Method: "POST", Path: "/v1/sessions", OperationID: "createSession", Tag: "Sessions",
		Summary: "Create a new session (idempotent when idempotency_key is provided)",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsCreate,
		Request: &CreateSessionRequest{}, ResponseCode: "201", Response: &CreateSessionResponse{},
		ExtraResponses: []ControlExtraResponseSpec{
			{Code: "200", Description: "Idempotent replay of existing session", Response: &CreateSessionResponse{}},
		},
	},
	{
		Method: "GET", Path: "/v1/sessions", OperationID: "listSessions", Tag: "Sessions",
		Summary: "List sessions for the authenticated scope",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsRead,
		Params: []ControlParamSpec{
			{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode only)"},
			{Name: "end_user", In: "query", SchemaType: "string", Description: "Filter by end user"},
			{Name: "cursor", In: "query", SchemaType: "string", Description: "Pagination cursor"},
			{Name: "limit", In: "query", SchemaType: "integer", Description: "Page size (1..200, default 50)"},
			{Name: "order", In: "query", SchemaType: "string", Description: "Ordering: recent or session_id"},
		},
		ResponseCode: "200", Response: &ListSessionsResponse{},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}", OperationID: "getSession", Tag: "Sessions",
		Summary:          "Get session state and execution summary",
		Auth:             ControlAuthBusinessJWT,
		ClientRouteGroup: RouteGroupSessionsRead,
		Params:           []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		ResponseCode:     "200", Response: &GetSessionResponse{},
	},
	{
		Method: "POST", Path: "/v1/sessions/{id}/close", OperationID: "closeSession", Tag: "Sessions",
		Summary: "Close a session",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsClose,
		Params:  []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		Request: &CloseSessionRequest{}, ResponseCode: "204",
	},
	{
		Method: "DELETE", Path: "/v1/sessions/{id}", OperationID: "deleteSession", Tag: "Lifecycle",
		Summary: "Request asynchronous session deletion or erasure",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsDelete,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "reason", In: "query", SchemaType: "string", Description: "Optional explicit reason (erasure requires service token)"},
		},
		ResponseCode: "202",
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/deletion", OperationID: "getSessionDeletion", Tag: "Lifecycle",
		Summary:      "Inspect session deletion tombstone progress (service token only)",
		Auth:         ControlAuthBusinessJWT,
		ServiceOnly:  true,
		Params:       []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		ResponseCode: "200", Response: &SessionDeletionResponse{},
	},
	{
		Method: "DELETE", Path: "/v1/end_users/{id}", OperationID: "deleteEndUser", Tag: "Lifecycle",
		Summary:      "Request asynchronous end-user deletion across all sessions (service token only)",
		Auth:         ControlAuthBusinessJWT,
		ServiceOnly:  true,
		Params:       []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "End-user ID"}},
		ResponseCode: "202", Response: &DeleteEndUserResponse{},
	},
	{
		Method: "GET", Path: "/v1/deletions/{id}", OperationID: "getDeletionRequest", Tag: "Lifecycle",
		Summary:      "Get batch end-user deletion request status (service token only)",
		Auth:         ControlAuthBusinessJWT,
		ServiceOnly:  true,
		Params:       []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Deletion request ID"}},
		ResponseCode: "200", Response: &DeletionRequestResponse{},
	},

	// Inputs, Events & Stream
	{
		Method: "POST", Path: "/v1/sessions/{id}/inputs", OperationID: "submitInput", Tag: "Inputs",
		Summary: "Submit user input, steer an active execution, or redo the last execution",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsInput,
		Params:  []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		Request: &SubmitInputRequest{}, ResponseCode: "202", Response: &SubmitInputResponse{},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/inputs", OperationID: "getInputStatus", Tag: "Inputs",
		Summary: "Query idempotent acceptance status and effect evidence for an input_id",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsRead,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "input_id", In: "query", Required: true, SchemaType: "string", Description: "Client-generated input ID"},
		},
		ResponseCode: "200", Response: &InputStatusResponse{},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/events", OperationID: "listEvents", Tag: "Events",
		Summary: "Read paginated public events or a service-only audit projection",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsRead,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "after", In: "query", SchemaType: "integer", Description: "Return events with seq > after"},
			{Name: "limit", In: "query", SchemaType: "integer", Description: "Page size (1..256)"},
			{Name: "event_view", In: "query", SchemaType: "string", Description: "Use audit.v1 with a service token for redacted audit events"},
			{Name: "audit_through", In: "query", SchemaType: "integer", Description: "Pin the audit view to the first page high-water mark"},
			{Name: "exclude_superseded", In: "query", SchemaType: "boolean", Description: "Exclude events from superseded redo branches"},
		},
		ResponseCode: "200", Response: &ListEventsResponse{},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/stream", OperationID: "streamSession", Tag: "Events",
		Summary: "Stream committed session events and ephemeral live deltas over Server-Sent Events",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsStream,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "after", In: "query", SchemaType: "integer", Description: "Resume after sequence number"},
			{Name: "event_view", In: "query", SchemaType: "string", Description: "Optional view filter (interactions.v1)"},
			{Name: "Last-Event-ID", In: "header", SchemaType: "string", Description: "SSE resume cursor overriding after"},
		},
		ResponseCode: "200", ResponseMime: "text/event-stream",
	},

	// Execution control, approvals, effects, interactions
	{
		Method: "POST", Path: "/v1/sessions/{id}/executions/{exec_id}/interrupt", OperationID: "interruptExecution", Tag: "Executions",
		Summary: "Request cooperative interruption of an active execution",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsInterrupt,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
		},
		ResponseCode: "204",
	},
	{
		Method: "POST", Path: "/v1/sessions/{id}/approvals/{effect_id}", OperationID: "decideApproval", Tag: "Effects",
		Summary: "Approve or reject a pending high-risk effect",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsApprovals,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "effect_id", In: "path", Required: true, SchemaType: "string", Description: "Effect ID"},
		},
		Request: &DecideApprovalRequest{}, ResponseCode: "204",
	},
	{
		Method: "POST", Path: "/v1/sessions/{id}/effects/{effect_id}/cancel", OperationID: "cancelEffect", Tag: "Effects",
		Summary: "Request cancellation of a pending or running background effect",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsBackground,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "effect_id", In: "path", Required: true, SchemaType: "string", Description: "Effect ID"},
		},
		ResponseCode: "204",
	},
	{
		Method: "POST", Path: "/v1/sessions/{id}/interactions/{interaction_id}/responses", OperationID: "respondInteraction", Tag: "Effects",
		Summary: "Submit a response to a pending human/external interaction effect",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSessionsAnswers,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "interaction_id", In: "path", Required: true, SchemaType: "string", Description: "Interaction effect ID"},
		},
		Request: &RespondInteractionRequest{}, ResponseCode: "200", Response: &RespondInteractionResponse{},
	},

	// Schedules
	{
		Method: "POST", Path: "/v1/sessions/{id}/schedules", OperationID: "createSchedule", Tag: "Schedules",
		Summary: "Create a scheduled wake-up input for a session",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSchedules,
		Params:  []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		Request: &CreateScheduleRequest{}, ResponseCode: "201", Response: &ScheduleView{},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/schedules", OperationID: "listSchedules", Tag: "Schedules",
		Summary:          "List active schedules for a session",
		Auth:             ControlAuthBusinessJWT,
		ClientRouteGroup: RouteGroupSchedules,
		Params:           []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		ResponseCode:     "200", Response: &ListSchedulesResponse{},
	},
	{
		Method: "DELETE", Path: "/v1/sessions/{id}/schedules/{schedule_id}", OperationID: "cancelSchedule", Tag: "Schedules",
		Summary: "Cancel an active schedule",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupSchedules,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "schedule_id", In: "path", Required: true, SchemaType: "string", Description: "Schedule ID"},
		},
		ResponseCode: "204",
	},

	// Nodes & Targets
	{
		Method: "GET", Path: "/v1/nodes", OperationID: "listNodes", Tag: "Nodes",
		Summary: "List registered device nodes and their advertised capabilities",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupNodes,
		Params: []ControlParamSpec{
			{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted mode)"},
			{Name: "end_user", In: "query", SchemaType: "string", Description: "End user (service token)"},
		},
		ResponseCode: "200", Response: &ListNodesResponse{},
	},
	{
		Method: "GET", Path: "/v1/targets", OperationID: "listTargets", Tag: "Targets",
		Summary:      "List available execution targets for the business line (service token only)",
		Auth:         ControlAuthBusinessJWT,
		ServiceOnly:  true,
		Params:       []ControlParamSpec{{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted mode)"}},
		ResponseCode: "200", Response: &ListTargetsResponse{},
	},

	// Artifacts
	{
		Method: "POST", Path: "/v1/sessions/{id}/artifacts", OperationID: "uploadArtifact", Tag: "Artifacts",
		Summary: "Upload a binary artifact bound to a session",
		Auth:    ControlAuthBusinessJWT, ClientRouteGroup: RouteGroupArtifacts,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "name", In: "query", SchemaType: "string", Description: "Artifact filename"},
		},
		RequestMime: "application/octet-stream", ResponseCode: "201", Response: &ArtifactMetaView{},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/artifacts", OperationID: "listArtifacts", Tag: "Artifacts",
		Summary:          "List artifacts belonging to a session",
		Auth:             ControlAuthBusinessJWT,
		ClientRouteGroup: RouteGroupArtifacts,
		Params:           []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
		ResponseCode:     "200", Response: &ListArtifactsResponse{},
	},
	{
		Method: "GET", Path: "/v1/artifacts/{id}", OperationID: "downloadArtifact", Tag: "Artifacts",
		Summary:          "Download artifact binary content",
		Auth:             ControlAuthBusinessJWT,
		ClientRouteGroup: RouteGroupArtifacts,
		Params:           []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Artifact ID"}},
		ResponseCode:     "200", ResponseMime: "application/octet-stream",
		ResponseHeaders: []ControlHeaderSpec{
			{Name: "X-Yanshi-Session", SchemaType: "string", Description: "Owning session ID"},
			{Name: "X-Yanshi-Artifact-SHA256", SchemaType: "string", Description: "Lowercase hex SHA-256 of artifact bytes"},
			{Name: "X-Yanshi-Artifact-Name", SchemaType: "string", Description: "URL-escaped untrusted artifact filename"},
		},
	},
	{
		Method: "GET", Path: "/v1/artifacts/{id}/meta", OperationID: "getArtifactMeta", Tag: "Artifacts",
		Summary:          "Get artifact metadata without downloading content",
		Auth:             ControlAuthBusinessJWT,
		ClientRouteGroup: RouteGroupArtifacts,
		Params:           []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Artifact ID"}},
		ResponseCode:     "200", Response: &ArtifactMetaView{},
	},

	// Outbox
	{
		Method: "GET", Path: "/v1/outbox/partitions", OperationID: "discoverOutbox", Tag: "Outbox",
		Summary: "Discover outbox partitions and safe recovery handles (service token only)",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Params: []ControlParamSpec{
			{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode)"},
			{Name: "kinds", In: "query", SchemaType: "string", Description: "Filter event kinds (comma-separated or repeatable)"},
		},
		ResponseCode: "200", Response: &DiscoverOutboxResponse{},
	},
	{
		Method: "GET", Path: "/v1/outbox/partitions/{handle}/events", OperationID: "readOutbox", Tag: "Outbox",
		Summary: "Read outbox envelopes from a partition (service token only)",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Params: []ControlParamSpec{
			{Name: "handle", In: "path", Required: true, SchemaType: "string", Description: "Partition handle"},
			{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode)"},
			{Name: "token", In: "query", SchemaType: "string", Description: "Opaque outbox cursor token (omit to start from partition origin)"},
			{Name: "kinds", In: "query", SchemaType: "string", Description: "Filter event kinds (comma-separated or repeatable)"},
			{Name: "limit", In: "query", SchemaType: "integer", Description: "Maximum envelopes per page"},
			{Name: "wait_ms", In: "query", SchemaType: "integer", Description: "Optional long-poll wait duration in milliseconds"},
		},
		ResponseCode: "200", Response: &ReadOutboxResponse{},
	},
	{
		Method: "GET", Path: "/v1/outbox/partitions/{handle}/recovery", OperationID: "recoverOutbox", Tag: "Outbox",
		Summary: "Recover missed facts for an account or session after cursor expiry (service token only)",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Params: []ControlParamSpec{
			{Name: "handle", In: "path", Required: true, SchemaType: "string", Description: "Partition handle"},
			{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode)"},
			{Name: "token", In: "query", Required: true, SchemaType: "string", Description: "Recovery token H"},
			{Name: "kinds", In: "query", SchemaType: "string", Description: "Filter event kinds (comma-separated or repeatable)"},
			{Name: "end_user", In: "query", SchemaType: "string", Description: "Account recovery end user"},
			{Name: "after_session", In: "query", SchemaType: "string", Description: "Account recovery session pagination cursor"},
			{Name: "session_id", In: "query", SchemaType: "string", Description: "Session recovery ID"},
			{Name: "after_seq", In: "query", SchemaType: "integer", Description: "Session recovery cursor"},
			{Name: "snapshot_seq", In: "query", SchemaType: "integer", Description: "Pinned session recovery snapshot sequence"},
			{Name: "limit", In: "query", SchemaType: "integer", Description: "Maximum entries per recovery page"},
		},
		ResponseCode: "200", Response: &RecoverOutboxResponse{},
	},

	// Execution Engine Protocol (service token only)
	{
		Method: "POST", Path: "/v1/executions/negotiate", OperationID: "negotiateExecution", Tag: "ExecutionProtocol",
		Summary: "Negotiate execution protocol capabilities and mandatory extensions",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Request: &NegotiateRequest{}, ResponseCode: "200", Response: &NegotiateResponse{},
		ExtraResponses: []ControlExtraResponseSpec{
			{Code: "422", Description: "Incompatible execution protocol negotiation", Response: &NegotiateResponse{}},
		},
	},
	{
		Method: "GET", Path: "/v1/sessions/{id}/executions/{exec_id}", OperationID: "getExecutionStatus", Tag: "ExecutionProtocol",
		Summary: "Inspect execution state for a business-line service",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
		},
		ResponseCode: "200", Response: &ExecutionStatusResponse{},
	},
	{
		Method: "POST", Path: "/v1/sessions/{id}/executions/{exec_id}/decide", OperationID: "decideExecution", Tag: "ExecutionProtocol",
		Summary: "Fetch the current execution decision request",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
		},
		ResponseCode: "200", Response: &DecideRequest{},
	},
	{
		Method: "POST", Path: "/v1/sessions/{id}/executions/{exec_id}/proposals", OperationID: "submitExecutionProposal", Tag: "ExecutionProtocol",
		Summary: "Submit an atomic execution proposal",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Params: []ControlParamSpec{
			{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
			{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
		},
		Request: &Proposal{}, ResponseCode: "200", Response: &SubmitProposalResponse{},
		ExtraResponses: []ControlExtraResponseSpec{
			{Code: "409", Description: "Proposal state_rev or barrier conflict with fresh facts", Response: &SubmitProposalResponse{}},
		},
	},
	{
		Method: "POST", Path: "/v1/internal/effects/check-execution", OperationID: "checkControlledExecution", Tag: "ExecutionProtocol",
		Summary: "Online single-shot execution proof verification and consumption for controlled adapters",
		Auth:    ControlAuthBusinessJWT, ServiceOnly: true,
		Request: &ExecutionCheckRequest{}, ResponseCode: "200", Response: &ExecutionCheckResponse{},
	},
	{
		Method: "POST", Path: "/v1/snapshots", OperationID: "uploadExactSnapshot", Tag: "ExecutionProtocol",
		Summary:     "Upload an exact snapshot spillover blob authenticated by a step_token",
		Auth:        ControlAuthStepToken,
		RequestMime: "application/octet-stream", ResponseCode: "201", ResponseMime: "application/json",
	},
	{
		Method: "GET", Path: "/v1/snapshots/{id}", OperationID: "downloadExactSnapshot", Tag: "ExecutionProtocol",
		Summary:      "Download an exact snapshot spillover blob authenticated by a step_token",
		Auth:         ControlAuthStepToken,
		Params:       []ControlParamSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Snapshot artifact ID"}},
		ResponseCode: "200", ResponseMime: "application/octet-stream",
	},

	// Infrastructure / Auth endpoints
	{
		Method: "GET", Path: "/.well-known/yanshi-jwks.json", OperationID: "getKernelJWKS", Tag: "Infrastructure",
		Summary:      "Fetch kernel public JWKS for verifying controlled dispatch proofs",
		Auth:         ControlAuthPublic,
		ResponseCode: "200", ResponseMime: "application/jwk-set+json",
	},
	{
		Method: "GET", Path: "/healthz", OperationID: "healthz", Tag: "Infrastructure",
		Summary:      "Liveness probe",
		Auth:         ControlAuthPublic,
		ResponseCode: "200",
	},
	{
		Method: "GET", Path: "/livez", OperationID: "livez", Tag: "Infrastructure",
		Summary:      "Gateway liveness probe",
		Auth:         ControlAuthPublic,
		ResponseCode: "200",
	},
	{
		Method: "GET", Path: "/readyz", OperationID: "readyz", Tag: "Infrastructure",
		Summary:      "Gateway readiness probe",
		Auth:         ControlAuthPublic,
		ResponseCode: "200",
	},
}

var controlRouteIndex = buildControlRouteIndex()

func buildControlRouteIndex() map[string]ControlRouteSpec {
	idx := make(map[string]ControlRouteSpec, len(controlRouteList))
	for _, r := range controlRouteList {
		pat := r.Pattern()
		if _, dup := idx[pat]; dup {
			panic(fmt.Sprintf("yanshi/v1: duplicate control route %q", pat))
		}
		if r.ClientRouteGroup != "" && !ValidClientRouteGroup(r.ClientRouteGroup) {
			panic(fmt.Sprintf("yanshi/v1: invalid client route group %q on %q", r.ClientRouteGroup, pat))
		}
		idx[pat] = r
	}
	return idx
}

// ControlRoutes returns a shallow copy of the canonical Yanshi v1 control-plane HTTP route table.
func ControlRoutes() []ControlRouteSpec {
	return slices.Clone(controlRouteList)
}

// LookupControlRoute returns the canonical specification for a net/http pattern ("METHOD /path").
func LookupControlRoute(pattern string) (ControlRouteSpec, bool) {
	r, ok := controlRouteIndex[pattern]
	return r, ok
}
