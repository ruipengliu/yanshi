package yanshiv2

import (
	"math"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func testNumericDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("numeric_test.proto"),
		Package: proto.String("test"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Numbers"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("f"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_FLOAT.Enum()},
				{Name: proto.String("d"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_DOUBLE.Enum()},
				{Name: proto.String("fs"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_FLOAT.Enum()},
				{Name: proto.String("ds"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_DOUBLE.Enum()},
				{Name: proto.String("fx32"), Number: proto.Int32(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_FIXED32.Enum()},
				{Name: proto.String("fx64"), Number: proto.Int32(6), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_FIXED64.Enum()},
				{Name: proto.String("s32"), Number: proto.Int32(7), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_SINT32.Enum()},
			},
		}},
	}
	fd, err := protodesc.NewFile(fdp, nil)
	if err != nil {
		t.Fatal(err)
	}
	return fd.Messages().ByName("Numbers")
}

func TestStrictDecodeFloatDoubleAndFixedWire(t *testing.T) {
	desc := testNumericDescriptor(t)
	msg := dynamicpb.NewMessage(desc)
	msg.Set(desc.Fields().ByName("f"), protoreflect.ValueOfFloat32(1.5))
	msg.Set(desc.Fields().ByName("d"), protoreflect.ValueOfFloat64(-3.25))
	fs := msg.Mutable(desc.Fields().ByName("fs")).List()
	fs.Append(protoreflect.ValueOfFloat32(0.5))
	fs.Append(protoreflect.ValueOfFloat32(2.5))
	ds := msg.Mutable(desc.Fields().ByName("ds")).List()
	ds.Append(protoreflect.ValueOfFloat64(4.5))
	ds.Append(protoreflect.ValueOfFloat64(6.5))
	msg.Set(desc.Fields().ByName("fx32"), protoreflect.ValueOfUint32(42))
	msg.Set(desc.Fields().ByName("fx64"), protoreflect.ValueOfUint64(99))
	msg.Set(desc.Fields().ByName("s32"), protoreflect.ValueOfInt32(-7))

	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkContractWire(raw, desc); err != nil {
		t.Fatalf("valid numeric wire rejected: %v", err)
	}
	if err := checkContractMessage(msg.ProtoReflect()); err != nil {
		t.Fatalf("valid numeric message rejected: %v", err)
	}

	// 验证内存 NaN/Inf 也被 checkContractMessage 拒绝。
	nanMsg := dynamicpb.NewMessage(desc)
	nanMsg.Set(desc.Fields().ByName("d"), protoreflect.ValueOfFloat64(math.NaN()))
	if err := checkContractMessage(nanMsg.ProtoReflect()); err == nil {
		t.Fatal("expected error for NaN double message field")
	}

	// 非有限浮点数、截断 packed 与错误线型必须被拒绝。
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"float_nan", protowire.AppendFixed32(protowire.AppendTag(nil, 1, protowire.Fixed32Type), math.Float32bits(float32(math.NaN())))},
		{"double_pos_inf", protowire.AppendFixed64(protowire.AppendTag(nil, 2, protowire.Fixed64Type), math.Float64bits(math.Inf(1)))},
		{"double_neg_inf", protowire.AppendFixed64(protowire.AppendTag(nil, 2, protowire.Fixed64Type), math.Float64bits(math.Inf(-1)))},
		{"packed_float_truncated", protowire.AppendBytes(protowire.AppendTag(nil, 3, protowire.BytesType), []byte{1, 2, 3})},
		{"wrong_wire_type_float", protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 1)},
		{"packed_double_nan", protowire.AppendBytes(protowire.AppendTag(nil, 4, protowire.BytesType), protowire.AppendFixed64(nil, math.Float64bits(math.NaN())))},
		{"sint32_overflow", protowire.AppendVarint(protowire.AppendTag(nil, 7, protowire.VarintType), uint64(math.MaxUint32)+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkContractWire(tc.raw, desc); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
