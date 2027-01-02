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

	"google.golang.org/protobuf/reflect/protoreflect"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const target = "api/openapi/yanshi.v1.yaml"

type schemaCollector struct {
	schemas map[string]string
}

func isControlDescriptor(d protoreflect.Descriptor) bool {
	return d.ParentFile() == v1.File_yanshi_v1_control_proto
}

func isControlRequest(m protoreflect.MessageDescriptor) bool {
	return isControlDescriptor(m) && strings.HasSuffix(string(m.Name()), "Request")
}

func isOptionalBody(m protoreflect.MessageDescriptor) bool {
	return m.FullName() == "yanshi.v1.CloseSessionRequest"
}

var fieldDescriptions = map[protoreflect.FullName]string{
	"yanshi.v1.ListEventsResponse.audit_through":    "Fixed audit high-water mark, returned only for audit.v1.",
	"yanshi.v1.ListEventsResponse.superseded_execs": "Sorted superseded execution IDs. Omitted when empty or auditing.",
}

func (c *schemaCollector) collectMessage(m protoreflect.MessageDescriptor) string {
	name := shortName(m)
	if _, ok := c.schemas[name]; ok {
		return name
	}
	c.schemas[name] = "" // 防止自递归死循环
	request := isControlRequest(m)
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
			switch m.FullName() {
			case "yanshi.v1.InputStatusResponse":
				if f.Name() == "found" || f.Name() == "as_of_seq" {
					required = append(required, propName)
				} else if f.Name() != "since_acceptance" {
					foundOnly = append(foundOnly, propName)
				}
			case "yanshi.v1.InputEffectEvidence", "yanshi.v1.InputAcceptanceEvidence":
				required = append(required, propName)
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
	if description := fieldDescriptions[f.FullName()]; description != "" {
		fmt.Fprintf(b, "%sdescription: %s\n", indent, yamlStr(description))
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
		fmt.Fprintf(b, "%stype: string\n%sformat: int64\n", indent, indent)
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		fmt.Fprintf(b, "%stype: string\n%sformat: uint64\n%spattern: '^[0-9]{1,20}$'\n", indent, indent, indent)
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

func writeSSEStreamSchema(buf *bytes.Buffer) {
	buf.WriteString("              schema:\n")
	buf.WriteString("                description: >-\n")
	buf.WriteString("                  Server-Sent Events stream emitting typed JSON data payloads for\n")
	buf.WriteString("                  event (Event), delta (LiveDelta), stream_cancelled (StreamCancelled),\n")
	buf.WriteString("                  token_expired, and session_deleted frames.\n")
	buf.WriteString("                oneOf:\n")
	buf.WriteString("                  - title: event\n")
	buf.WriteString("                    type: object\n")
	buf.WriteString("                    required: [event, id, data]\n")
	buf.WriteString("                    properties:\n")
	buf.WriteString("                      event: {const: event}\n")
	buf.WriteString("                      id: {type: string, format: uint64, pattern: '^[0-9]{1,20}$'}\n")
	buf.WriteString("                      data: {$ref: '#/components/schemas/Event'}\n")
	buf.WriteString("                  - title: delta\n")
	buf.WriteString("                    type: object\n")
	buf.WriteString("                    required: [event, data]\n")
	buf.WriteString("                    properties:\n")
	buf.WriteString("                      event: {const: delta}\n")
	buf.WriteString("                      data: {$ref: '#/components/schemas/LiveDelta'}\n")
	buf.WriteString("                  - title: stream_cancelled\n")
	buf.WriteString("                    type: object\n")
	buf.WriteString("                    required: [event, data]\n")
	buf.WriteString("                    properties:\n")
	buf.WriteString("                      event: {const: stream_cancelled}\n")
	buf.WriteString("                      data: {$ref: '#/components/schemas/StreamCancelled'}\n")
	buf.WriteString("                  - title: control\n")
	buf.WriteString("                    type: object\n")
	buf.WriteString("                    required: [event, data]\n")
	buf.WriteString("                    properties:\n")
	buf.WriteString("                      event:\n")
	buf.WriteString("                        type: string\n")
	buf.WriteString("                        enum: [token_expired, session_deleted]\n")
	buf.WriteString("                      data:\n")
	buf.WriteString("                        type: object\n")
	buf.WriteString("                        maxProperties: 0\n")
}

func generate() []byte {
	ops := v1.ControlRoutes()
	col := &schemaCollector{schemas: map[string]string{}}
	col.collectMessage((&v1.ErrorResponse{}).ProtoReflect().Descriptor())
	col.collectMessage((&v1.Event{}).ProtoReflect().Descriptor())
	col.collectMessage((&v1.LiveDelta{}).ProtoReflect().Descriptor())
	col.collectMessage((&v1.StreamCancelled{}).ProtoReflect().Descriptor())

	byPath := map[string][]v1.ControlRouteSpec{}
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
	buf.WriteString("# Generated by `make gen` from proto/yanshi/v1/. Do not edit manually.\n")
	buf.WriteString("openapi: 3.1.0\n")
	buf.WriteString("info:\n")
	buf.WriteString("  title: Yanshi Control Plane API\n")
	buf.WriteString("  version: 1.0.0\n")
	buf.WriteString("  description: >-\n")
	buf.WriteString("    Canonical HTTP/JSON and SSE control-plane contract generated directly from\n")
	buf.WriteString("    proto/yanshi/v1/*.proto using canonical ProtoJSON.\n")
	buf.WriteString("  license:\n")
	buf.WriteString("    name: Apache-2.0\n")
	buf.WriteString("security:\n")
	buf.WriteString("  - bearerAuth: []\n")
	buf.WriteString("paths:\n")

	for _, p := range slices.Sorted(maps.Keys(byPath)) {
		fmt.Fprintf(&buf, "  %s:\n", p)
		pathOps := byPath[p]
		slices.SortFunc(pathOps, func(a, b v1.ControlRouteSpec) int {
			return strings.Compare(a.Method, b.Method)
		})
		for _, op := range pathOps {
			fmt.Fprintf(&buf, "    %s:\n", strings.ToLower(op.Method))
			fmt.Fprintf(&buf, "      operationId: %s\n", op.OperationID)
			fmt.Fprintf(&buf, "      tags:\n        - %s\n", op.Tag)
			fmt.Fprintf(&buf, "      summary: %s\n", yamlStr(op.Summary))
			if op.Auth == v1.ControlAuthPublic {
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
				optional := op.Request != nil && isOptionalBody(op.Request.ProtoReflect().Descriptor())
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
				switch {
				case op.Response != nil:
					ref := shortName(op.Response.ProtoReflect().Descriptor())
					fmt.Fprintf(&buf, "              schema:\n                $ref: '#/components/schemas/%s'\n", ref)
				case mime == "application/octet-stream":
					buf.WriteString("              schema:\n                type: string\n                format: binary\n")
				case mime == "text/event-stream":
					writeSSEStreamSchema(&buf)
				default:
					panic(fmt.Sprintf("openapigen: route %s has untyped response mime %q without response_message", op.Pattern(), mime))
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
					if er.Response == nil {
						panic(fmt.Sprintf("openapigen: route %s extra response %s has mime %q without response_message", op.Pattern(), er.Code, mime))
					}
					buf.WriteString("          content:\n")
					fmt.Fprintf(&buf, "            %s:\n", mime)
					ref := shortName(er.Response.ProtoReflect().Descriptor())
					fmt.Fprintf(&buf, "              schema:\n                $ref: '#/components/schemas/%s'\n", ref)
				}
			}
			if op.Auth != v1.ControlAuthPublic {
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
