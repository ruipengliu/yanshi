package yanshiv1

import (
	"fmt"
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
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
// It is derived from the file options in proto/yanshi/v1/control_routes.proto.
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

var (
	controlRouteOnce  sync.Once
	controlRouteList  []ControlRouteSpec
	controlRouteIndex map[string]ControlRouteSpec
)

func loadControlRoutes() {
	controlRouteOnce.Do(func() {
		opts := File_yanshi_v1_control_routes_proto.Options()
		ext, ok := proto.GetExtension(opts, E_ControlRoutes).([]*ControlRouteOption)
		if !ok || len(ext) == 0 {
			panic("yanshi/v1: missing control_routes file options in control_routes.proto")
		}
		list := make([]ControlRouteSpec, 0, len(ext))
		idx := make(map[string]ControlRouteSpec, len(ext))
		for _, opt := range ext {
			spec := ControlRouteSpec{
				Method:           opt.GetMethod(),
				Path:             opt.GetPath(),
				OperationID:      opt.GetOperationId(),
				Tag:              opt.GetTag(),
				Summary:          opt.GetSummary(),
				Auth:             convertControlAuth(opt.GetAuth(), opt.GetMethod()+" "+opt.GetPath()),
				ClientRouteGroup: opt.GetClientRouteGroup(),
				ServiceOnly:      opt.GetServiceOnly(),
				Request:          resolveRouteMessage(opt.GetRequestMessage()),
				RequestMime:      opt.GetRequestMime(),
				ResponseCode:     opt.GetResponseCode(),
				Response:         resolveRouteMessage(opt.GetResponseMessage()),
				ResponseMime:     opt.GetResponseMime(),
			}
			if len(opt.GetParams()) > 0 {
				spec.Params = make([]ControlParamSpec, len(opt.GetParams()))
				for i, p := range opt.GetParams() {
					spec.Params[i] = ControlParamSpec{
						Name:        p.GetName(),
						In:          p.GetIn(),
						Required:    p.GetRequired(),
						SchemaType:  p.GetSchemaType(),
						Description: p.GetDescription(),
					}
				}
			}
			if len(opt.GetResponseHeaders()) > 0 {
				spec.ResponseHeaders = make([]ControlHeaderSpec, len(opt.GetResponseHeaders()))
				for i, h := range opt.GetResponseHeaders() {
					spec.ResponseHeaders[i] = ControlHeaderSpec{
						Name:        h.GetName(),
						Description: h.GetDescription(),
						SchemaType:  h.GetSchemaType(),
					}
				}
			}
			if len(opt.GetExtraResponses()) > 0 {
				spec.ExtraResponses = make([]ControlExtraResponseSpec, len(opt.GetExtraResponses()))
				for i, er := range opt.GetExtraResponses() {
					spec.ExtraResponses[i] = ControlExtraResponseSpec{
						Code:        er.GetCode(),
						Description: er.GetDescription(),
						Response:    resolveRouteMessage(er.GetResponseMessage()),
						Mime:        er.GetMime(),
					}
				}
			}
			pat := spec.Pattern()
			if _, dup := idx[pat]; dup {
				panic(fmt.Sprintf("yanshi/v1: duplicate control route %q", pat))
			}
			if spec.ClientRouteGroup != "" && !ValidClientRouteGroup(spec.ClientRouteGroup) {
				panic(fmt.Sprintf("yanshi/v1: invalid client route group %q on %q", spec.ClientRouteGroup, pat))
			}
			list = append(list, spec)
			idx[pat] = spec
		}
		controlRouteList = list
		controlRouteIndex = idx
	})
}

func convertControlAuth(auth ControlRouteAuth, pattern string) ControlAuthKind {
	switch auth {
	case ControlRouteAuth_CONTROL_ROUTE_AUTH_BUSINESS_JWT:
		return ControlAuthBusinessJWT
	case ControlRouteAuth_CONTROL_ROUTE_AUTH_STEP_TOKEN:
		return ControlAuthStepToken
	case ControlRouteAuth_CONTROL_ROUTE_AUTH_PUBLIC:
		return ControlAuthPublic
	default:
		panic(fmt.Sprintf("yanshi/v1: unspecified auth kind %v on %q", auth, pattern))
	}
}

func resolveRouteMessage(shortName string) proto.Message {
	if shortName == "" {
		return nil
	}
	fullName := protoreflect.FullName("yanshi.v1." + shortName)
	mt, err := protoregistry.GlobalTypes.FindMessageByName(fullName)
	if err != nil {
		panic(fmt.Sprintf("yanshi/v1: unresolved route message %q: %v", fullName, err))
	}
	return mt.New().Interface()
}

// ControlRoutes returns a shallow copy of the canonical Yanshi v1 control-plane HTTP route table.
func ControlRoutes() []ControlRouteSpec {
	loadControlRoutes()
	return slices.Clone(controlRouteList)
}

// LookupControlRoute returns the canonical specification for a net/http pattern ("METHOD /path").
func LookupControlRoute(pattern string) (ControlRouteSpec, bool) {
	loadControlRoutes()
	r, ok := controlRouteIndex[pattern]
	return r, ok
}
