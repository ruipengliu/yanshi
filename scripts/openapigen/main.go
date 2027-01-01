// Command openapigen 从 proto/yanshi/v1 的 Go 描述符与控制面路由表生成 OpenAPI 3.1 规范。
package main

import (
	"bytes"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/ruipengliu/yanshi/api/controljson"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const target = "api/openapi/yanshi.v1.yaml"

type paramSpec struct {
	Name        string
	In          string // "path" or "query"
	Required    bool
	SchemaType  string
	Description string
}

type extraRespSpec struct {
	Code        string
	Description string
	Response    proto.Message
	Mime        string
}

type headerSpec struct {
	Name        string
	Description string
	SchemaType  string
}

type opSpec struct {
	Method          string
	Path            string
	OperationID     string
	Tag             string
	Summary         string
	Params          []paramSpec
	Request         proto.Message
	RequestMime     string // 默认 application/json
	ResponseCode    string
	Response        proto.Message
	ResponseMime    string // 默认 application/json
	ResponseHeaders []headerSpec
	ExtraResponses  []extraRespSpec
	SecurityOff     bool
}

func operations() []opSpec {
	return []opSpec{
		// Sessions
		{
			Method: "POST", Path: "/v1/sessions", OperationID: "createSession", Tag: "Sessions",
			Summary: "Create a new session (idempotent when idempotency_key is provided)",
			Request: &v1.CreateSessionRequest{}, ResponseCode: "201", Response: &v1.CreateSessionResponse{},
			ExtraResponses: []extraRespSpec{
				{Code: "200", Description: "Idempotent replay of existing session", Response: &v1.CreateSessionResponse{}},
			},
		},
		{
			Method: "GET", Path: "/v1/sessions", OperationID: "listSessions", Tag: "Sessions",
			Summary: "List sessions for the authenticated scope",
			Params: []paramSpec{
				{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode only)"},
				{Name: "end_user", In: "query", SchemaType: "string", Description: "Filter by end user"},
				{Name: "cursor", In: "query", SchemaType: "string", Description: "Pagination cursor"},
				{Name: "limit", In: "query", SchemaType: "integer", Description: "Page size (1..200, default 50)"},
				{Name: "order", In: "query", SchemaType: "string", Description: "Ordering: recent or session_id"},
			},
			ResponseCode: "200", Response: &v1.ListSessionsResponse{},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}", OperationID: "getSession", Tag: "Sessions",
			Summary:      "Get session state and execution summary",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			ResponseCode: "200", Response: &v1.GetSessionResponse{},
		},
		{
			Method: "POST", Path: "/v1/sessions/{id}/close", OperationID: "closeSession", Tag: "Sessions",
			Summary: "Close a session",
			Params:  []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			Request: &v1.CloseSessionRequest{}, ResponseCode: "204",
		},
		{
			Method: "DELETE", Path: "/v1/sessions/{id}", OperationID: "deleteSession", Tag: "Lifecycle",
			Summary: "Request asynchronous session deletion or erasure",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "reason", In: "query", SchemaType: "string", Description: "Optional explicit reason (erasure requires service token)"},
			},
			ResponseCode: "202",
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/deletion", OperationID: "getSessionDeletion", Tag: "Lifecycle",
			Summary:      "Inspect session deletion tombstone progress (service token only)",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			ResponseCode: "200", Response: &v1.SessionDeletionResponse{},
		},
		{
			Method: "DELETE", Path: "/v1/end_users/{id}", OperationID: "deleteEndUser", Tag: "Lifecycle",
			Summary:      "Request asynchronous end-user deletion across all sessions (service token only)",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "End-user ID"}},
			ResponseCode: "202", Response: &v1.DeleteEndUserResponse{},
		},
		{
			Method: "GET", Path: "/v1/deletions/{id}", OperationID: "getDeletionRequest", Tag: "Lifecycle",
			Summary:      "Get batch end-user deletion request status (service token only)",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Deletion request ID"}},
			ResponseCode: "200", Response: &v1.DeletionRequestResponse{},
		},

		// Inputs, Events & Stream
		{
			Method: "POST", Path: "/v1/sessions/{id}/inputs", OperationID: "submitInput", Tag: "Inputs",
			Summary: "Submit user input, steer an active execution, or redo the last execution",
			Params:  []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			Request: &v1.SubmitInputRequest{}, ResponseCode: "202", Response: &v1.SubmitInputResponse{},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/inputs", OperationID: "getInputStatus", Tag: "Inputs",
			Summary: "Query idempotent acceptance status and effect evidence for an input_id",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "input_id", In: "query", Required: true, SchemaType: "string", Description: "Client-generated input ID"},
			},
			ResponseCode: "200", Response: &v1.InputStatusResponse{},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/events", OperationID: "listEvents", Tag: "Events",
			Summary: "Read paginated public events or a service-only audit projection",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "after", In: "query", SchemaType: "integer", Description: "Return events with seq > after"},
				{Name: "limit", In: "query", SchemaType: "integer", Description: "Page size (1..256)"},
				{Name: "event_view", In: "query", SchemaType: "string", Description: "Use audit.v1 with a service token for redacted audit events"},
				{Name: "audit_through", In: "query", SchemaType: "integer", Description: "Pin the audit view to the first page high-water mark"},
				{Name: "exclude_superseded", In: "query", SchemaType: "boolean", Description: "Exclude events from superseded redo branches"},
			},
			ResponseCode: "200", Response: &v1.ListEventsResponse{},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/stream", OperationID: "streamSession", Tag: "Events",
			Summary: "Stream committed session events and ephemeral live deltas over Server-Sent Events",
			Params: []paramSpec{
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
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
			},
			ResponseCode: "204",
		},
		{
			Method: "POST", Path: "/v1/sessions/{id}/approvals/{effect_id}", OperationID: "decideApproval", Tag: "Effects",
			Summary: "Approve or reject a pending high-risk effect",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "effect_id", In: "path", Required: true, SchemaType: "string", Description: "Effect ID"},
			},
			Request: &v1.DecideApprovalRequest{}, ResponseCode: "204",
		},
		{
			Method: "POST", Path: "/v1/sessions/{id}/effects/{effect_id}/cancel", OperationID: "cancelEffect", Tag: "Effects",
			Summary: "Request cancellation of a pending or running background effect",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "effect_id", In: "path", Required: true, SchemaType: "string", Description: "Effect ID"},
			},
			ResponseCode: "204",
		},
		{
			Method: "POST", Path: "/v1/sessions/{id}/interactions/{interaction_id}/responses", OperationID: "respondInteraction", Tag: "Effects",
			Summary: "Submit a response to a pending human/external interaction effect",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "interaction_id", In: "path", Required: true, SchemaType: "string", Description: "Interaction effect ID"},
			},
			Request: &v1.RespondInteractionRequest{}, ResponseCode: "200", Response: &v1.RespondInteractionResponse{},
		},

		// Schedules
		{
			Method: "POST", Path: "/v1/sessions/{id}/schedules", OperationID: "createSchedule", Tag: "Schedules",
			Summary: "Create a scheduled wake-up input for a session",
			Params:  []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			Request: &v1.CreateScheduleRequest{}, ResponseCode: "201", Response: &v1.ScheduleView{},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/schedules", OperationID: "listSchedules", Tag: "Schedules",
			Summary:      "List active schedules for a session",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			ResponseCode: "200", Response: &v1.ListSchedulesResponse{},
		},
		{
			Method: "DELETE", Path: "/v1/sessions/{id}/schedules/{schedule_id}", OperationID: "cancelSchedule", Tag: "Schedules",
			Summary: "Cancel an active schedule",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "schedule_id", In: "path", Required: true, SchemaType: "string", Description: "Schedule ID"},
			},
			ResponseCode: "204",
		},

		// Nodes & Targets
		{
			Method: "GET", Path: "/v1/nodes", OperationID: "listNodes", Tag: "Nodes",
			Summary: "List registered device nodes and their advertised capabilities",
			Params: []paramSpec{
				{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted mode)"},
				{Name: "end_user", In: "query", SchemaType: "string", Description: "End user (service token)"},
			},
			ResponseCode: "200", Response: &v1.ListNodesResponse{},
		},
		{
			Method: "GET", Path: "/v1/targets", OperationID: "listTargets", Tag: "Targets",
			Summary:      "List available execution targets for the business line (service token only)",
			Params:       []paramSpec{{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted mode)"}},
			ResponseCode: "200", Response: &v1.ListTargetsResponse{},
		},

		// Artifacts
		{
			Method: "POST", Path: "/v1/sessions/{id}/artifacts", OperationID: "uploadArtifact", Tag: "Artifacts",
			Summary: "Upload a binary artifact bound to a session",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "name", In: "query", SchemaType: "string", Description: "Artifact filename"},
			},
			RequestMime: "application/octet-stream", ResponseCode: "201", Response: &v1.ArtifactMetaView{},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/artifacts", OperationID: "listArtifacts", Tag: "Artifacts",
			Summary:      "List artifacts belonging to a session",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"}},
			ResponseCode: "200", Response: &v1.ListArtifactsResponse{},
		},
		{
			Method: "GET", Path: "/v1/artifacts/{id}", OperationID: "downloadArtifact", Tag: "Artifacts",
			Summary:      "Download artifact binary content",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Artifact ID"}},
			ResponseCode: "200", ResponseMime: "application/octet-stream",
			ResponseHeaders: []headerSpec{
				{Name: "X-Yanshi-Session", SchemaType: "string", Description: "Owning session ID"},
				{Name: "X-Yanshi-Artifact-SHA256", SchemaType: "string", Description: "Lowercase hex SHA-256 of artifact bytes"},
				{Name: "X-Yanshi-Artifact-Name", SchemaType: "string", Description: "URL-escaped untrusted artifact filename"},
			},
		},
		{
			Method: "GET", Path: "/v1/artifacts/{id}/meta", OperationID: "getArtifactMeta", Tag: "Artifacts",
			Summary:      "Get artifact metadata without downloading content",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Artifact ID"}},
			ResponseCode: "200", Response: &v1.ArtifactMetaView{},
		},

		// Outbox
		{
			Method: "GET", Path: "/v1/outbox/partitions", OperationID: "discoverOutbox", Tag: "Outbox",
			Summary: "Discover outbox partitions and safe recovery handles (service token only)",
			Params: []paramSpec{
				{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode)"},
				{Name: "kinds", In: "query", SchemaType: "string", Description: "Filter event kinds (comma-separated or repeatable)"},
			},
			ResponseCode: "200", Response: &v1.DiscoverOutboxResponse{},
		},
		{
			Method: "GET", Path: "/v1/outbox/partitions/{handle}/events", OperationID: "readOutbox", Tag: "Outbox",
			Summary: "Read outbox envelopes from a partition (service token only)",
			Params: []paramSpec{
				{Name: "handle", In: "path", Required: true, SchemaType: "string", Description: "Partition handle"},
				{Name: "business_line", In: "query", SchemaType: "string", Description: "Business line (unrestricted dev mode)"},
				{Name: "token", In: "query", SchemaType: "string", Description: "Opaque outbox cursor token (omit to start from partition origin)"},
				{Name: "kinds", In: "query", SchemaType: "string", Description: "Filter event kinds (comma-separated or repeatable)"},
				{Name: "limit", In: "query", SchemaType: "integer", Description: "Maximum envelopes per page"},
				{Name: "wait_ms", In: "query", SchemaType: "integer", Description: "Optional long-poll wait duration in milliseconds"},
			},
			ResponseCode: "200", Response: &v1.ReadOutboxResponse{},
		},
		{
			Method: "GET", Path: "/v1/outbox/partitions/{handle}/recovery", OperationID: "recoverOutbox", Tag: "Outbox",
			Summary: "Recover missed facts for an account or session after cursor expiry (service token only)",
			Params: []paramSpec{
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
			ResponseCode: "200", Response: &v1.RecoverOutboxResponse{},
		},

		// Execution Engine Protocol (service token only)
		{
			Method: "POST", Path: "/v1/executions/negotiate", OperationID: "negotiateExecution", Tag: "ExecutionProtocol",
			Summary: "Negotiate execution protocol capabilities and mandatory extensions",
			Request: &v1.NegotiateRequest{}, ResponseCode: "200", Response: &v1.NegotiateResponse{},
			ExtraResponses: []extraRespSpec{
				{Code: "422", Description: "Incompatible execution protocol negotiation", Response: &v1.NegotiateResponse{}},
			},
		},
		{
			Method: "GET", Path: "/v1/sessions/{id}/executions/{exec_id}", OperationID: "getExecutionStatus", Tag: "ExecutionProtocol",
			Summary: "Inspect execution state for a business-line service",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
			},
			ResponseCode: "200", Response: &v1.ExecutionStatusResponse{},
		},
		{
			Method: "POST", Path: "/v1/sessions/{id}/executions/{exec_id}/decide", OperationID: "decideExecution", Tag: "ExecutionProtocol",
			Summary: "Fetch the current execution decision request",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
			},
			ResponseCode: "200", Response: &v1.DecideRequest{},
		},
		{
			Method: "POST", Path: "/v1/sessions/{id}/executions/{exec_id}/proposals", OperationID: "submitExecutionProposal", Tag: "ExecutionProtocol",
			Summary: "Submit an atomic execution proposal",
			Params: []paramSpec{
				{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Session ID"},
				{Name: "exec_id", In: "path", Required: true, SchemaType: "string", Description: "Execution ID"},
			},
			Request: &v1.Proposal{}, ResponseCode: "200", Response: &v1.SubmitProposalResponse{},
			ExtraResponses: []extraRespSpec{
				{Code: "409", Description: "Proposal state_rev or barrier conflict with fresh facts", Response: &v1.SubmitProposalResponse{}},
			},
		},
		{
			Method: "POST", Path: "/v1/internal/effects/check-execution", OperationID: "checkControlledExecution", Tag: "ExecutionProtocol",
			Summary: "Online single-shot execution proof verification and consumption for controlled adapters",
			Request: &v1.ExecutionCheckRequest{}, ResponseCode: "200", Response: &v1.ExecutionCheckResponse{},
		},
		{
			Method: "POST", Path: "/v1/snapshots", OperationID: "uploadExactSnapshot", Tag: "ExecutionProtocol",
			Summary:     "Upload an exact snapshot spillover blob authenticated by a step_token",
			RequestMime: "application/octet-stream", ResponseCode: "201", ResponseMime: "application/json",
		},
		{
			Method: "GET", Path: "/v1/snapshots/{id}", OperationID: "downloadExactSnapshot", Tag: "ExecutionProtocol",
			Summary:      "Download an exact snapshot spillover blob authenticated by a step_token",
			Params:       []paramSpec{{Name: "id", In: "path", Required: true, SchemaType: "string", Description: "Snapshot artifact ID"}},
			ResponseCode: "200", ResponseMime: "application/octet-stream",
		},

		// Infrastructure / Auth endpoints
		{
			Method: "GET", Path: "/.well-known/yanshi-jwks.json", OperationID: "getKernelJWKS", Tag: "Infrastructure",
			Summary:      "Fetch kernel public JWKS for verifying controlled dispatch proofs",
			ResponseCode: "200", ResponseMime: "application/jwk-set+json", SecurityOff: true,
		},
		{
			Method: "GET", Path: "/healthz", OperationID: "healthz", Tag: "Infrastructure",
			Summary:      "Liveness probe",
			ResponseCode: "200", SecurityOff: true,
		},
		{
			Method: "GET", Path: "/livez", OperationID: "livez", Tag: "Infrastructure",
			Summary:      "Gateway liveness probe",
			ResponseCode: "200", SecurityOff: true,
		},
		{
			Method: "GET", Path: "/readyz", OperationID: "readyz", Tag: "Infrastructure",
			Summary:      "Gateway readiness probe",
			ResponseCode: "200", SecurityOff: true,
		},
	}
}

type schemaCollector struct {
	schemas map[string]string
}

func (c *schemaCollector) collectMessage(m protoreflect.MessageDescriptor) string {
	name := shortName(m)
	if _, ok := c.schemas[name]; ok {
		return name
	}
	c.schemas[name] = "" // 防止自递归死循环
	control := controljson.IsControl(m)
	request := controljson.IsRequest(m)
	var required, foundOnly []string
	var b bytes.Buffer
	b.WriteString("      type: object\n")
	if request {
		b.WriteString("      additionalProperties: false\n")
	}
	fields := m.Fields()
	if fields.Len() > 0 {
		b.WriteString("      properties:\n")
		for i := 0; i < fields.Len(); i++ {
			f := fields.Get(i)
			propName := f.JSONName()
			if control {
				propName = string(f.Name())
				rule := controljson.Field(f)
				if !request && !rule.OmitEmpty {
					if rule.FoundOnly {
						foundOnly = append(foundOnly, propName)
					} else {
						required = append(required, propName)
					}
				}
			}
			fmt.Fprintf(&b, "        %s:\n", yamlKey(propName))
			c.writeFieldSchema(&b, f, "          ")
		}
	}
	if len(required) > 0 {
		fmt.Fprintf(&b, "      required: [%s]\n", strings.Join(required, ", "))
	}
	if len(foundOnly) > 0 {
		b.WriteString("      if:\n        properties:\n          found: {const: true}\n")
		fmt.Fprintf(&b, "      then:\n        required: [%s]\n", strings.Join(foundOnly, ", "))
		fmt.Fprintf(&b, "      else:\n        maxProperties: %d\n", len(required))
	}
	c.schemas[name] = b.String()
	return name
}

func (c *schemaCollector) writeFieldSchema(b *bytes.Buffer, f protoreflect.FieldDescriptor, indent string) {
	rule := controljson.Field(f)
	description := rule.Description
	if rule.SafeNumber {
		description = strings.TrimSpace(fmt.Sprintf("%s Values above %d are decimal strings.", description, controljson.MaxSafeInteger))
	}
	if description != "" {
		fmt.Fprintf(b, "%sdescription: %s\n", indent, yamlStr(description))
	}
	if rule.RawJSON {
		return
	}
	if rule.Nullable {
		fmt.Fprintf(b, "%soneOf:\n%s  - type: 'null'\n%s  -\n", indent, indent, indent)
		indent += "    "
	}
	if f.IsMap() {
		fmt.Fprintf(b, "%stype: object\n", indent)
		fmt.Fprintf(b, "%sadditionalProperties:\n", indent)
		c.writeSingularSchema(b, f.MapValue(), indent+"  ")
		return
	}
	if f.IsList() {
		fmt.Fprintf(b, "%stype: array\n", indent)
		fmt.Fprintf(b, "%sitems:\n", indent)
		c.writeSingularSchema(b, f, indent+"  ")
		return
	}
	c.writeSingularSchema(b, f, indent)
}

func (c *schemaCollector) writeSingularSchema(b *bytes.Buffer, f protoreflect.FieldDescriptor, indent string) {
	switch f.Kind() {
	case protoreflect.BoolKind:
		fmt.Fprintf(b, "%stype: boolean\n", indent)
	case protoreflect.StringKind:
		fmt.Fprintf(b, "%stype: string\n", indent)
	case protoreflect.BytesKind:
		fmt.Fprintf(b, "%stype: string\n%sformat: byte\n", indent, indent)
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		fmt.Fprintf(b, "%stype: number\n", indent)
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		fmt.Fprintf(b, "%stype: integer\n%sformat: int32\n", indent, indent)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		fmt.Fprintf(b, "%stype: integer\n%sminimum: 0\n%smaximum: 4294967295\n", indent, indent, indent)
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		if controljson.IsControl(f) {
			fmt.Fprintf(b, "%stype: integer\n%sformat: int64\n", indent, indent)
		} else {
			fmt.Fprintf(b, "%stype: string\n%sformat: int64\n", indent, indent)
		}
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if controljson.IsControl(f) {
			switch {
			case controljson.Field(f).SafeNumber:
				fmt.Fprintf(b, "%soneOf:\n%s  - {type: integer, format: uint64, minimum: 0, maximum: %d}\n%s  - {type: string, format: uint64, pattern: '^[0-9]{16,20}$'}\n", indent, indent, controljson.MaxSafeInteger, indent)
			case controljson.IsRequest(f.ContainingMessage()):
				fmt.Fprintf(b, "%soneOf:\n%s  - {type: integer, format: uint64, minimum: 0, maximum: 18446744073709551615}\n%s  - {type: string, format: uint64, pattern: '^[0-9]+$'}\n", indent, indent, indent)
			default:
				fmt.Fprintf(b, "%stype: string\n%sformat: uint64\n%spattern: '^[0-9]{1,20}$'\n", indent, indent, indent)
			}
		} else {
			fmt.Fprintf(b, "%stype: string\n%sformat: uint64\n", indent, indent)
		}
	case protoreflect.EnumKind:
		e := f.Enum()
		fmt.Fprintf(b, "%stype: string\n%senum:\n", indent, indent)
		for i := 0; i < e.Values().Len(); i++ {
			fmt.Fprintf(b, "%s  - %s\n", indent, e.Values().Get(i).Name())
		}
	case protoreflect.MessageKind:
		md := f.Message()
		if md.FullName() == "google.protobuf.Timestamp" {
			fmt.Fprintf(b, "%stype: string\n%sformat: date-time\n", indent, indent)
			return
		}
		if md.FullName() == "google.protobuf.Struct" || md.FullName() == "google.protobuf.Value" {
			fmt.Fprintf(b, "%stype: object\n", indent)
			return
		}
		ref := c.collectMessage(md)
		fmt.Fprintf(b, "%s$ref: '#/components/schemas/%s'\n", indent, ref)
	}
}

func shortName(d protoreflect.Descriptor) string {
	return strings.TrimPrefix(string(d.FullName()), "yanshi.v1.")
}

func yamlKey(s string) string {
	if s == "" || strings.ContainsAny(s, ": {}[]#&*!|>'\"%@`") {
		return strconv.Quote(s)
	}
	return s
}

func yamlStr(s string) string {
	if s == "" || strings.ContainsAny(s, ":#{}[]&*!|>'\"%@`\n") {
		return strconv.Quote(s)
	}
	return s
}

func generate() []byte {
	ops := operations()
	col := &schemaCollector{schemas: map[string]string{}}
	col.collectMessage((&v1.ErrorResponse{}).ProtoReflect().Descriptor())

	byPath := map[string][]opSpec{}
	for _, op := range ops {
		if op.Request != nil {
			col.collectMessage(op.Request.ProtoReflect().Descriptor())
		}
		if op.Response != nil {
			col.collectMessage(op.Response.ProtoReflect().Descriptor())
		}
		for _, er := range op.ExtraResponses {
			if er.Response != nil {
				col.collectMessage(er.Response.ProtoReflect().Descriptor())
			}
		}
		byPath[op.Path] = append(byPath[op.Path], op)
	}

	var buf bytes.Buffer
	buf.WriteString("# Generated by `make gen` from proto/yanshi/v1/ and api/controljson. Do not edit manually.\n")
	buf.WriteString("openapi: 3.1.0\n")
	buf.WriteString("info:\n")
	buf.WriteString("  title: Yanshi Control Plane API\n")
	buf.WriteString("  version: 1.0.0\n")
	buf.WriteString("  description: >-\n")
	buf.WriteString("    Canonical HTTP/JSON and SSE control-plane contract generated directly from\n")
	buf.WriteString("    proto/yanshi/v1/*.proto and api/controljson.\n")
	buf.WriteString("  license:\n")
	buf.WriteString("    name: Apache-2.0\n")
	buf.WriteString("security:\n")
	buf.WriteString("  - bearerAuth: []\n")
	buf.WriteString("paths:\n")

	for _, p := range slices.Sorted(maps.Keys(byPath)) {
		fmt.Fprintf(&buf, "  %s:\n", p)
		pathOps := byPath[p]
		slices.SortFunc(pathOps, func(a, b opSpec) int {
			return strings.Compare(a.Method, b.Method)
		})
		for _, op := range pathOps {
			fmt.Fprintf(&buf, "    %s:\n", strings.ToLower(op.Method))
			fmt.Fprintf(&buf, "      operationId: %s\n", op.OperationID)
			fmt.Fprintf(&buf, "      tags:\n        - %s\n", op.Tag)
			fmt.Fprintf(&buf, "      summary: %s\n", yamlStr(op.Summary))
			if op.SecurityOff {
				buf.WriteString("      security: []\n")
			}
			if len(op.Params) > 0 {
				buf.WriteString("      parameters:\n")
				for _, param := range op.Params {
					fmt.Fprintf(&buf, "        - name: %s\n", param.Name)
					fmt.Fprintf(&buf, "          in: %s\n", param.In)
					if param.Required {
						buf.WriteString("          required: true\n")
					}
					if param.Description != "" {
						fmt.Fprintf(&buf, "          description: %s\n", yamlStr(param.Description))
					}
					fmt.Fprintf(&buf, "          schema:\n            type: %s\n", param.SchemaType)
				}
			}
			if op.Request != nil || op.RequestMime != "" {
				mime := op.RequestMime
				if mime == "" {
					mime = "application/json"
				}
				buf.WriteString("      requestBody:\n")
				optional := op.Request != nil && controljson.OptionalBody(op.Request.ProtoReflect().Descriptor())
				fmt.Fprintf(&buf, "        required: %t\n", !optional)
				buf.WriteString("        content:\n")
				fmt.Fprintf(&buf, "          %s:\n", mime)
				if op.Request != nil {
					ref := shortName(op.Request.ProtoReflect().Descriptor())
					if optional {
						fmt.Fprintf(&buf, "            schema:\n              oneOf:\n                - type: 'null'\n                - $ref: '#/components/schemas/%s'\n", ref)
					} else {
						fmt.Fprintf(&buf, "            schema:\n              $ref: '#/components/schemas/%s'\n", ref)
					}
				} else {
					buf.WriteString("            schema:\n              type: string\n              format: binary\n")
				}
			}
			buf.WriteString("      responses:\n")
			fmt.Fprintf(&buf, "        '%s':\n", op.ResponseCode)
			buf.WriteString("          description: Success\n")
			if len(op.ResponseHeaders) > 0 {
				buf.WriteString("          headers:\n")
				for _, hdr := range op.ResponseHeaders {
					fmt.Fprintf(&buf, "            %s:\n", hdr.Name)
					fmt.Fprintf(&buf, "              description: %s\n", yamlStr(hdr.Description))
					fmt.Fprintf(&buf, "              schema:\n                type: %s\n", hdr.SchemaType)
				}
			}
			if op.Response != nil || op.ResponseMime != "" {
				mime := op.ResponseMime
				if mime == "" {
					mime = "application/json"
				}
				buf.WriteString("          content:\n")
				fmt.Fprintf(&buf, "            %s:\n", mime)
				if op.Response != nil {
					ref := shortName(op.Response.ProtoReflect().Descriptor())
					fmt.Fprintf(&buf, "              schema:\n                $ref: '#/components/schemas/%s'\n", ref)
				} else if mime == "application/octet-stream" {
					buf.WriteString("              schema:\n                type: string\n                format: binary\n")
				} else if mime == "application/jwk-set+json" || mime == "application/json" {
					buf.WriteString("              schema:\n                type: object\n")
				} else {
					buf.WriteString("              schema:\n                type: string\n")
				}
			}
			for _, er := range op.ExtraResponses {
				fmt.Fprintf(&buf, "        '%s':\n", er.Code)
				fmt.Fprintf(&buf, "          description: %s\n", yamlStr(er.Description))
				if er.Response != nil || er.Mime != "" {
					mime := er.Mime
					if mime == "" {
						mime = "application/json"
					}
					buf.WriteString("          content:\n")
					fmt.Fprintf(&buf, "            %s:\n", mime)
					if er.Response != nil {
						ref := shortName(er.Response.ProtoReflect().Descriptor())
						fmt.Fprintf(&buf, "              schema:\n                $ref: '#/components/schemas/%s'\n", ref)
					} else {
						buf.WriteString("              schema:\n                type: object\n")
					}
				}
			}
			if !op.SecurityOff {
				buf.WriteString("        default:\n")
				buf.WriteString("          description: Error response\n")
				buf.WriteString("          content:\n")
				buf.WriteString("            application/json:\n")
				buf.WriteString("              schema:\n")
				buf.WriteString("                $ref: '#/components/schemas/ErrorResponse'\n")
			}
		}
	}

	buf.WriteString("components:\n")
	buf.WriteString("  securitySchemes:\n")
	buf.WriteString("    bearerAuth:\n")
	buf.WriteString("      type: http\n")
	buf.WriteString("      scheme: bearer\n")
	buf.WriteString("      bearerFormat: JWT\n")
	buf.WriteString("  schemas:\n")
	for _, name := range slices.Sorted(maps.Keys(col.schemas)) {
		fmt.Fprintf(&buf, "    %s:\n%s", name, col.schemas[name])
	}
	return buf.Bytes()
}

func main() {
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(target, generate(), 0o600); err != nil {
		log.Fatal(err)
	}
}
