package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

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

// 控制面 HTTP v1 的 JSON 线格式规则（与 api/openapi/yanshi.v1.yaml 同源对齐）。
// 仅对历史上按字符串编码的 64 位序号/版本、可选省略字段与显式 null 字段做声明式标注，
// 其余字段全部直接按 proto 字段名（snake_case）序列化。
var (
	controlUint64StringFields = map[protoreflect.FullName]bool{
		"yanshi.v1.ExecutionView.state_rev":          true,
		"yanshi.v1.ExecutionView.exec_epoch":         true,
		"yanshi.v1.InputStatusResponse.as_of_seq":    true,
		"yanshi.v1.InputStatusResponse.accepted_seq": true,
	}
	controlOmitEmptyFields = map[protoreflect.FullName]bool{
		"yanshi.v1.ErrorResponse.reason":                 true,
		"yanshi.v1.WaitingView.effect_id":                true,
		"yanshi.v1.WaitingView.summary":                  true,
		"yanshi.v1.ExecutionView.waiting":                true,
		"yanshi.v1.ExecutionView.waiting_all":            true,
		"yanshi.v1.ExecutionView.failure_code":           true,
		"yanshi.v1.SessionSummary.closed_at":             true,
		"yanshi.v1.SubmitInputResponse.duplicate":        true,
		"yanshi.v1.InputStatusResponse.since_acceptance": true,
		"yanshi.v1.ScheduleView.next_due":                true,
		"yanshi.v1.TargetView.default":                   true,
		"yanshi.v1.TargetView.capabilities":              true,
		"yanshi.v1.TargetView.max_revisions":             true,
		"yanshi.v1.SessionDeletionResponse.completed_at": true,
	}
	controlNullableFields = map[protoreflect.FullName]bool{
		"yanshi.v1.GetSessionResponse.parent": true,
	}
)

// marshalControlJSON 将 control.proto 生成的消息按控制面 HTTP v1 兼容线格式编码为 JSON。
func marshalControlJSON(msg proto.Message) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeControlMessage(&buf, msg.ProtoReflect()); err != nil {
		return nil, err
	}
	buf.WriteByte('\n')
	return buf.Bytes(), nil
}

func writeControlMessage(buf *bytes.Buffer, m protoreflect.Message) error {
	if m.Descriptor().FullName() == "yanshi.v1.Event" {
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
		fullName := f.FullName()
		if isInputStatusMiss && f.Name() != "found" && f.Name() != "as_of_seq" {
			continue
		}
		omit := controlOmitEmptyFields[fullName]
		nullable := controlNullableFields[fullName]

		if f.IsList() {
			list := m.Get(f).List()
			if omit && list.Len() == 0 {
				continue
			}
			writeJSONKey(buf, &first, string(f.Name()))
			buf.WriteByte('[')
			for j := 0; j < list.Len(); j++ {
				if j > 0 {
					buf.WriteByte(',')
				}
				if err := writeControlScalarOrMsg(buf, f, list.Get(j)); err != nil {
					return err
				}
			}
			buf.WriteByte(']')
			continue
		}

		if f.Kind() == protoreflect.MessageKind {
			has := m.Has(f)
			if !has {
				if nullable {
					writeJSONKey(buf, &first, string(f.Name()))
					buf.WriteString("null")
					continue
				}
				if omit {
					continue
				}
				if f.Message().FullName() == "google.protobuf.Timestamp" {
					writeJSONKey(buf, &first, string(f.Name()))
					raw, _ := json.Marshal(time.Time{})
					buf.Write(raw)
					continue
				}
			}
			writeJSONKey(buf, &first, string(f.Name()))
			if err := writeControlMessage(buf, m.Get(f).Message()); err != nil {
				return err
			}
			continue
		}

		val := m.Get(f)
		if omit && isZeroScalar(f.Kind(), val) {
			continue
		}
		writeJSONKey(buf, &first, string(f.Name()))
		if err := writeControlScalarOrMsg(buf, f, val); err != nil {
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

func isZeroScalar(kind protoreflect.Kind, v protoreflect.Value) bool {
	switch kind {
	case protoreflect.BoolKind:
		return !v.Bool()
	case protoreflect.StringKind:
		return v.String() == ""
	case protoreflect.BytesKind:
		return len(v.Bytes()) == 0
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return v.Int() == 0
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return v.Uint() == 0
	default:
		return false
	}
}

func writeControlScalarOrMsg(buf *bytes.Buffer, f protoreflect.FieldDescriptor, v protoreflect.Value) error {
	switch f.Kind() {
	case protoreflect.MessageKind:
		return writeControlMessage(buf, v.Message())
	case protoreflect.StringKind:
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
		if controlUint64StringFields[f.FullName()] {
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
