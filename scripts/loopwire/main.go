// Command loopwire 从生成的 Go 描述符导出 Python 适配器严格解码所需的两个请求及其依赖。
package main

import (
	"bytes"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

const target = "sdk/python/src/yanshi_loop/wire_schema.py"

func main() {
	if err := os.WriteFile(target, generate(), 0644); err != nil {
		log.Fatal(err)
	}
}

type schema struct {
	messages map[string]string
	enums    map[string]string
}

func generate() []byte {
	s := schema{make(map[string]string), make(map[string]string)}
	s.message((&v1.NegotiateRequest{}).ProtoReflect().Descriptor())
	s.message((&v1.DecideRequest{}).ProtoReflect().Descriptor())
	var buf bytes.Buffer
	buf.WriteString("# 由 make gen 从 proto/yanshi/v1/ 生成，请勿手改。\nMESSAGES = {\n")
	for _, name := range slices.Sorted(maps.Keys(s.messages)) {
		fmt.Fprintf(&buf, "    %q: {\n%s    },\n", name, s.messages[name])
	}
	buf.WriteString("}\n\nENUMS = {\n")
	for _, name := range slices.Sorted(maps.Keys(s.enums)) {
		fmt.Fprintf(&buf, "    %q: {%s},\n", name, s.enums[name])
	}
	buf.WriteString("}\n")
	return buf.Bytes()
}

func typeName(d protoreflect.Descriptor) string {
	return strings.TrimPrefix(string(d.FullName()), "yanshi.v1.")
}

func (s schema) message(m protoreflect.MessageDescriptor) {
	if _, seen := s.messages[typeName(m)]; seen {
		return
	}
	s.messages[typeName(m)] = ""
	var fields strings.Builder
	for i := 0; i < m.Fields().Len(); i++ {
		f := m.Fields().Get(i)
		kind := s.kind(f)
		if f.IsList() {
			kind = "[]" + kind
		}
		var group protoreflect.Name
		if one := f.ContainingOneof(); one != nil && !one.IsSynthetic() {
			group = one.Name()
		}
		fmt.Fprintf(&fields, "        %q: (%q, %q),\n", f.JSONName(), kind, group)
	}
	s.messages[typeName(m)] = fields.String()
}

// 新类型必须先在 v2._value 中明确支持，不能生成会悄悄跳过的字段。
func (s schema) kind(f protoreflect.FieldDescriptor) string {
	switch {
	case f.IsMap():
		if f.MapKey().Kind() == protoreflect.StringKind && f.MapValue().Kind() == protoreflect.StringKind {
			return "map"
		}
	case f.Kind() == protoreflect.MessageKind:
		m := f.Message()
		if m.FullName() == "google.protobuf.Timestamp" {
			return "Timestamp"
		}
		if m.ParentFile().Package() == "yanshi.v1" {
			s.message(m)
			return typeName(m)
		}
	case f.Kind() == protoreflect.EnumKind:
		e := f.Enum()
		if e.ParentFile().Package() == "yanshi.v1" {
			var values []string
			for i := 0; i < e.Values().Len(); i++ {
				v := e.Values().Get(i)
				values = append(values, fmt.Sprintf("%q: %d", v.Name(), v.Number()))
			}
			s.enums[typeName(e)] = strings.Join(values, ", ")
			return typeName(e)
		}
	default:
		switch f.Kind() {
		case protoreflect.StringKind, protoreflect.BytesKind, protoreflect.BoolKind, protoreflect.FloatKind,
			protoreflect.Uint32Kind, protoreflect.Uint64Kind, protoreflect.Int64Kind:
			return f.Kind().String()
		}
	}
	panic(fmt.Sprintf("Python 适配器尚不支持字段 %s (%s)", f.FullName(), f.Kind()))
}
