package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/controljson"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func clampUint32(n int) uint32 {
	if n <= 0 {
		return 0
	}
	if uint64(n) > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(n)
}

// marshalControlJSON 将 control.proto 生成的消息按控制面 HTTP v1 兼容线格式编码为 JSON。
func marshalControlJSON(msg proto.Message) ([]byte, error) {
	if !msg.ProtoReflect().IsValid() || !controljson.IsControl(msg.ProtoReflect().Descriptor()) {
		return nil, errors.New("invalid control message")
	}
	var buf bytes.Buffer
	if err := writeControlMessage(&buf, msg.ProtoReflect()); err != nil {
		return nil, err
	}
	buf.WriteByte('\n')
	return buf.Bytes(), nil
}

func writeControlMessage(buf *bytes.Buffer, m protoreflect.Message) error {
	if !controljson.IsControl(m.Descriptor()) && m.Descriptor().FullName() != "google.protobuf.Timestamp" {
		raw, err := pj.Marshal(m.Interface())
		if err != nil {
			return err
		}
		buf.Write(raw)
		return nil
	}
	if m.Descriptor().FullName() == "google.protobuf.Timestamp" {
		var t time.Time
		if ts, ok := m.Interface().(*timestamppb.Timestamp); ok && ts != nil {
			if err := ts.CheckValid(); err != nil {
				return err
			}
			t = ts.AsTime()
		}
		raw, err := json.Marshal(t)
		if err != nil {
			return err
		}
		buf.Write(raw)
		return nil
	}

	isInputStatusMiss := false
	if isr, ok := m.Interface().(*v1.InputStatusResponse); ok && !isr.GetFound() {
		isInputStatusMiss = true
	}

	buf.WriteByte('{')
	fields := m.Descriptor().Fields()
	first := true
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		rule := controljson.Field(f)
		if (isInputStatusMiss && rule.FoundOnly) || (rule.OmitEmpty && !m.Has(f)) {
			continue
		}
		writeJSONKey(buf, &first, string(f.Name()))
		if rule.Nullable && !m.Has(f) {
			buf.WriteString("null")
			continue
		}
		if f.IsList() {
			list := m.Get(f).List()
			buf.WriteByte('[')
			for j := 0; j < list.Len(); j++ {
				if j > 0 {
					buf.WriteByte(',')
				}
				if err := writeControlScalarOrMsg(buf, f, list.Get(j), rule); err != nil {
					return err
				}
			}
			buf.WriteByte(']')
			continue
		}
		if err := writeControlScalarOrMsg(buf, f, m.Get(f), rule); err != nil {
			return err
		}
	}
	buf.WriteByte('}')
	return nil
}

func writeJSONKey(buf *bytes.Buffer, first *bool, name string) {
	if !*first {
		buf.WriteByte(',')
	}
	*first = false
	buf.WriteByte('"')
	buf.WriteString(name)
	buf.WriteString(`":`)
}

func writeControlScalarOrMsg(buf *bytes.Buffer, f protoreflect.FieldDescriptor, v protoreflect.Value, rule controljson.Rule) error {
	switch f.Kind() {
	case protoreflect.MessageKind:
		return writeControlMessage(buf, v.Message())
	case protoreflect.StringKind:
		if !utf8.ValidString(v.String()) {
			return errors.New("invalid control string")
		}
		raw, err := json.Marshal(v.String())
		if err != nil {
			return err
		}
		buf.Write(raw)
		return nil
	case protoreflect.BoolKind:
		if v.Bool() {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if !rule.SafeNumber || v.Uint() > controljson.MaxSafeInteger {
			buf.WriteByte('"')
			buf.WriteString(strconv.FormatUint(v.Uint(), 10))
			buf.WriteByte('"')
			return nil
		}
		buf.WriteString(strconv.FormatUint(v.Uint(), 10))
		return nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		buf.WriteString(strconv.FormatUint(v.Uint(), 10))
		return nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind,
		protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		buf.WriteString(strconv.FormatInt(v.Int(), 10))
		return nil
	case protoreflect.BytesKind:
		if rule.RawJSON {
			if !json.Valid(v.Bytes()) {
				return errors.New("invalid inline JSON")
			}
			buf.Write(v.Bytes())
			return nil
		}
		raw, err := json.Marshal(v.Bytes())
		if err != nil {
			return err
		}
		buf.Write(raw)
		return nil
	default:
		return fmt.Errorf("unsupported control json field %s (%s)", f.FullName(), f.Kind())
	}
}
