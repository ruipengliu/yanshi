package yanshiv1

import (
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ContractDecodeError 表示输入不能进入 L0 提交流程。
type ContractDecodeError struct{ Err error }

func (e *ContractDecodeError) Error() string { return "invalid execution contract: " + e.Err.Error() }
func (e *ContractDecodeError) Unwrap() error { return e.Err }

// MandatoryValidator 由 L0 的注册表提供，须识别约束的类型、版本和值。缺省时拒绝所有强制约束。
type MandatoryValidator func(*MandatoryConstraint) bool

// Accepts checks the constraint header and passes an independent copy to the validator.
// A nil validator cannot accept any mandatory constraint.
func (v MandatoryValidator) Accepts(c *MandatoryConstraint) bool {
	return v != nil && c.GetKind() != "" && c.GetVersion() != 0 && v(proto.CloneOf(c))
}

type contractUnmarshal func([]byte, proto.Message) error

func decodeContract[T proto.Message](raw []byte, msg T, unmarshal contractUnmarshal, validate func(T) error) (T, error) {
	err := unmarshal(raw, msg)
	if err == nil {
		err = validate(msg)
	}
	if err != nil {
		var zero T
		return zero, &ContractDecodeError{Err: err}
	}
	return msg, nil
}

// DecodeProposalJSON 严格解码 L1 的 JSON 提案。
func DecodeProposalJSON(raw []byte, mandatory MandatoryValidator) (*Proposal, error) {
	return decodeProposal(raw, protojson.Unmarshal, mandatory)
}

// DecodeProposalProto 严格解码 L1 的二进制提案。
func DecodeProposalProto(raw []byte, mandatory MandatoryValidator) (*Proposal, error) {
	return decodeProposal(raw, unmarshalContractProto, mandatory)
}

// ValidateProposal 直接在内存严格核验已构造的 Proposal（拒绝未知字段、未知枚举与非法 UTF-8）并返回独立副本，
// 与 DecodeProposalProto 保持等价校验语义，避免无意义的 Marshal + Unmarshal 往返开销。
func ValidateProposal(p *Proposal, mandatory MandatoryValidator) (*Proposal, error) {
	if p == nil {
		return nil, &ContractDecodeError{Err: errors.New("proposal requires proposal_id, exec_id and exec_epoch")}
	}
	cloned := proto.CloneOf(p)
	if err := checkContractMessage(cloned.ProtoReflect()); err != nil {
		return nil, &ContractDecodeError{Err: err}
	}
	if err := validateProposal(cloned, mandatory); err != nil {
		return nil, &ContractDecodeError{Err: err}
	}
	return cloned, nil
}

func checkContractMessage(m protoreflect.Message) error {
	if !m.IsValid() {
		return nil
	}
	if len(m.GetUnknown()) > 0 {
		return fmt.Errorf("unknown fields in %s", m.Descriptor().FullName())
	}
	var rangeErr error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				if err := checkContractValue(fd, list.Get(i)); err != nil {
					rangeErr = err
					return false
				}
			}
		case fd.IsMap():
			kv := fd.MapKey()
			vv := fd.MapValue()
			v.Map().Range(func(mk protoreflect.MapKey, mv protoreflect.Value) bool {
				if kv.Kind() == protoreflect.StringKind && !utf8.ValidString(mk.String()) {
					rangeErr = fmt.Errorf("invalid UTF-8 in %s", fd.FullName())
					return false
				}
				if err := checkContractValue(vv, mv); err != nil {
					rangeErr = err
					return false
				}
				return true
			})
			if rangeErr != nil {
				return false
			}
		default:
			if err := checkContractValue(fd, v); err != nil {
				rangeErr = err
				return false
			}
		}
		return true
	})
	return rangeErr
}

func checkContractValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) error {
	switch fd.Kind() {
	case protoreflect.MessageKind:
		return checkContractMessage(v.Message())
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			return fmt.Errorf("unknown enum value for %s", fd.FullName())
		}
	case protoreflect.StringKind:
		if !utf8.ValidString(v.String()) {
			return fmt.Errorf("invalid UTF-8 in %s", fd.FullName())
		}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		if math.IsNaN(v.Float()) || math.IsInf(v.Float(), 0) {
			return fmt.Errorf("non-finite float in %s", fd.FullName())
		}
	case protoreflect.BoolKind, protoreflect.BytesKind, protoreflect.Uint32Kind, protoreflect.Uint64Kind,
		protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.Sint32Kind, protoreflect.Sint64Kind,
		protoreflect.Fixed32Kind, protoreflect.Fixed64Kind, protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
	default:
		return fmt.Errorf("unsupported field type for %s", fd.FullName())
	}
	return nil
}

// DecodeDecideStreamLineJSON 严格解码 POST /v1/decide 的单行 NDJSON 帧（DraftDelta 或 Proposal）。
func DecodeDecideStreamLineJSON(raw []byte, mandatory MandatoryValidator) (*DecideStreamLine, error) {
	return decodeContract(raw, &DecideStreamLine{}, protojson.Unmarshal, func(line *DecideStreamLine) error {
		switch x := line.Line.(type) {
		case *DecideStreamLine_Delta:
			if x.Delta == nil {
				return errors.New("empty delta frame")
			}
			return nil
		case *DecideStreamLine_Proposal:
			if x.Proposal == nil {
				return errors.New("empty proposal frame")
			}
			return validateProposal(x.Proposal, mandatory)
		default:
			return errors.New("decide stream line must contain delta or proposal")
		}
	})
}

func decodeProposal(raw []byte, unmarshal contractUnmarshal, mandatory MandatoryValidator) (*Proposal, error) {
	return decodeContract(raw, &Proposal{}, unmarshal, func(p *Proposal) error {
		return validateProposal(p, mandatory)
	})
}

func validateProposal(p *Proposal, mandatory MandatoryValidator) error {
	if p.GetProposalId() == "" || p.GetExecId() == "" || p.GetExecEpoch() == 0 {
		return errors.New("proposal requires proposal_id, exec_id and exec_epoch")
	}
	if len(p.GetNewExactSnapshot()) > MaxExactSnapshotBytes ||
		(len(p.GetNewExactSnapshot()) > 0 && p.GetNewExactSnapshotArtifactRef() != "") {
		return errors.New("invalid proposal snapshot")
	}
	if !knownEnum(p.GetBarrier()) || !knownEnum(p.GetControl().GetKind()) {
		return errors.New("proposal requires a known barrier and control kind")
	}
	for _, intent := range p.GetIntents() {
		if err := validateIntent(intent, mandatory); err != nil {
			return err
		}
	}
	return validateMandatory(p.GetMandatory(), mandatory)
}

// DecodeEffectIntentJSON 严格解码独立的 JSON 效果意图。
func DecodeEffectIntentJSON(raw []byte, mandatory MandatoryValidator) (*EffectIntent, error) {
	return decodeIntent(raw, protojson.Unmarshal, mandatory)
}

// DecodeEffectIntentProto 严格解码独立的二进制效果意图。
func DecodeEffectIntentProto(raw []byte, mandatory MandatoryValidator) (*EffectIntent, error) {
	return decodeIntent(raw, unmarshalContractProto, mandatory)
}

func decodeIntent(raw []byte, unmarshal contractUnmarshal, mandatory MandatoryValidator) (*EffectIntent, error) {
	return decodeContract(raw, &EffectIntent{}, unmarshal, func(intent *EffectIntent) error {
		return validateIntent(intent, mandatory)
	})
}

func validateIntent(intent *EffectIntent, mandatory MandatoryValidator) error {
	if intent.GetIntentId() == "" || !knownEnum(intent.GetKind()) {
		return errors.New("intent requires an intent_id and known kind")
	}
	switch intent.GetKind() {
	case EffectKind_EFFECT_KIND_CAPABILITY:
		if intent.GetCapabilityId() == "" || intent.GetCapabilityVersion() == "" {
			return errors.New("capability intent requires capability_id and capability_version")
		}
	case EffectKind_EFFECT_KIND_CANCEL:
		if intent.GetTargetEffectId() == "" {
			return errors.New("cancel intent requires target_effect_id")
		}
	}
	return validateMandatory(intent.GetMandatory(), mandatory)
}

func validateMandatory(constraints []*MandatoryConstraint, validate MandatoryValidator) error {
	for _, constraint := range constraints {
		if !validate.Accepts(constraint) {
			return errors.New("unrecognized or invalid mandatory constraint")
		}
	}
	return nil
}

// DecodeAdapterCapabilitySpecJSON 严格解码适配器的 JSON 能力声明。
func DecodeAdapterCapabilitySpecJSON(raw []byte) (*AdapterCapabilitySpec, error) {
	return decodeContract(raw, &AdapterCapabilitySpec{}, protojson.Unmarshal, validateCapabilitySpec)
}

// DecodeAdapterCapabilitySpecProto 严格解码适配器的二进制能力声明。
func DecodeAdapterCapabilitySpecProto(raw []byte) (*AdapterCapabilitySpec, error) {
	return decodeContract(raw, &AdapterCapabilitySpec{}, unmarshalContractProto, validateCapabilitySpec)
}

func validateCapabilitySpec(spec *AdapterCapabilitySpec) error {
	if spec.GetCapabilityId() == "" || spec.GetCapabilityVersion() == "" || spec.GetCanonicalizerVersion() == "" {
		return errors.New("capability spec requires capability_id, capability_version and canonicalizer_version")
	}
	if spec.IdempotencyMode == IdempotencyMode_IDEMPOTENCY_MODE_UNSPECIFIED {
		spec.IdempotencyMode = IdempotencyMode_IDEMPOTENCY_MODE_NONE
	}
	if spec.ReconcileMode == ReconcileMode_RECONCILE_MODE_UNSPECIFIED {
		spec.ReconcileMode = ReconcileMode_RECONCILE_MODE_NONE
	}
	if spec.CancelMode == CancelMode_CANCEL_MODE_UNSPECIFIED {
		spec.CancelMode = CancelMode_CANCEL_MODE_NONE
	}
	if !knownEnum(spec.IdempotencyMode) || !knownEnum(spec.ReconcileMode) || !knownEnum(spec.CancelMode) {
		return errors.New("unknown adapter capability mode")
	}
	if spec.IdempotencyMode == IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY && spec.IdempotencyWindowSeconds == 0 {
		return errors.New("keyed retry requires a deduplication window")
	}
	return nil
}

func knownEnum(value protoreflect.Enum) bool {
	return value.Number() != 0 && value.Descriptor().Values().ByNumber(value.Number()) != nil
}

func unmarshalContractProto(raw []byte, msg proto.Message) error {
	if err := checkContractWire(raw, msg.ProtoReflect().Descriptor()); err != nil {
		return err
	}
	return proto.Unmarshal(raw, msg)
}

// 严格模式在反序列化前拒绝未知字段、重复标量、冲突 oneof 以及越界 int32/bool。
func checkContractWire(raw []byte, schema protoreflect.MessageDescriptor) error {
	seen := make(map[protoreflect.Descriptor]bool)
	seenMapKeys := make(map[protoreflect.FieldNumber]map[string]bool)
	for len(raw) > 0 {
		number, wireType, n := protowire.ConsumeField(raw)
		if n < 0 {
			return protowire.ParseError(n)
		}
		field := schema.Fields().ByNumber(number)
		if field == nil {
			return fmt.Errorf("unknown field %d in %s", number, schema.FullName())
		}
		if field.Cardinality() != protoreflect.Repeated {
			// 同组 oneof 共用一个位置。每个 map entry 递归检查自己的 key 和 value。
			var slot protoreflect.Descriptor = field
			if group := field.ContainingOneof(); group != nil {
				slot = group
			}
			if seen[slot] {
				return fmt.Errorf("duplicate field or conflicting oneof in %s", slot.FullName())
			}
			seen[slot] = true
		}
		_, _, tagSize := protowire.ConsumeTag(raw)
		value := raw[tagSize:n]
		if err := checkContractField(field, wireType, value); err != nil {
			return err
		}
		if field.IsMap() {
			body, _ := protowire.ConsumeBytes(value)
			mapKey, err := extractMapEntryKeyBytes(body)
			if err != nil {
				return err
			}
			keys := seenMapKeys[number]
			if keys == nil {
				keys = make(map[string]bool)
				seenMapKeys[number] = keys
			}
			if keys[mapKey] {
				return fmt.Errorf("duplicate map key in %s", field.FullName())
			}
			keys[mapKey] = true
		}
		raw = raw[n:]
	}
	return nil
}

// extractMapEntryKeyBytes 提取 map entry 中 field #1（key）的原始线字节作为去重键（缺省零值键归一化为空串）。
func extractMapEntryKeyBytes(entry []byte) (string, error) {
	var keyBytes []byte
	for len(entry) > 0 {
		num, wt, n := protowire.ConsumeField(entry)
		if n < 0 {
			return "", protowire.ParseError(n)
		}
		if num == 1 {
			_, _, tagSize := protowire.ConsumeTag(entry)
			val := entry[tagSize:n]
			if wt == protowire.BytesType {
				b, m := protowire.ConsumeBytes(val)
				if m < 0 {
					return "", protowire.ParseError(m)
				}
				keyBytes = b
			} else {
				keyBytes = val
			}
		}
		entry = entry[n:]
	}
	return string(keyBytes), nil
}

func checkContractField(field protoreflect.FieldDescriptor, wireType protowire.Type, value []byte) error {
	switch field.Kind() {
	case protoreflect.MessageKind, protoreflect.StringKind, protoreflect.BytesKind:
		if wireType != protowire.BytesType {
			return fmt.Errorf("invalid wire type for %s", field.FullName())
		}
		if field.Kind() == protoreflect.MessageKind {
			body, _ := protowire.ConsumeBytes(value)
			return checkContractWire(body, field.Message())
		}
		return nil
	case protoreflect.FloatKind, protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind:
		if field.IsList() && wireType == protowire.BytesType {
			var n int
			value, n = protowire.ConsumeBytes(value)
			if n < 0 {
				return protowire.ParseError(n)
			}
		} else if wireType != protowire.Fixed32Type {
			return fmt.Errorf("invalid wire type for %s", field.FullName())
		}
		if len(value)%4 != 0 {
			return fmt.Errorf("truncated fixed32 value for %s", field.FullName())
		}
		for len(value) > 0 {
			v, n := protowire.ConsumeFixed32(value)
			if n < 0 {
				return protowire.ParseError(n)
			}
			if field.Kind() == protoreflect.FloatKind {
				f := float64(math.Float32frombits(v))
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("non-finite float in %s", field.FullName())
				}
			}
			value = value[n:]
		}
		return nil
	case protoreflect.DoubleKind, protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind:
		if field.IsList() && wireType == protowire.BytesType {
			var n int
			value, n = protowire.ConsumeBytes(value)
			if n < 0 {
				return protowire.ParseError(n)
			}
		} else if wireType != protowire.Fixed64Type {
			return fmt.Errorf("invalid wire type for %s", field.FullName())
		}
		if len(value)%8 != 0 {
			return fmt.Errorf("truncated fixed64 value for %s", field.FullName())
		}
		for len(value) > 0 {
			v, n := protowire.ConsumeFixed64(value)
			if n < 0 {
				return protowire.ParseError(n)
			}
			if field.Kind() == protoreflect.DoubleKind {
				f := math.Float64frombits(v)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("non-finite float in %s", field.FullName())
				}
			}
			value = value[n:]
		}
		return nil
	case protoreflect.BoolKind, protoreflect.EnumKind, protoreflect.Uint32Kind, protoreflect.Uint64Kind,
		protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.Sint32Kind, protoreflect.Sint64Kind:
		// repeated 标量允许 packed 与逐个编码混用，逐项检查以免解码时截断。
		if field.IsList() && wireType == protowire.BytesType {
			var n int
			value, n = protowire.ConsumeBytes(value)
			if n < 0 {
				return protowire.ParseError(n)
			}
		} else if wireType != protowire.VarintType {
			return fmt.Errorf("invalid wire type for %s", field.FullName())
		}
	default:
		return fmt.Errorf("unsupported field type for %s", field.FullName())
	}
	for len(value) > 0 {
		v, n := protowire.ConsumeVarint(value)
		if n < 0 {
			return protowire.ParseError(n)
		}
		switch field.Kind() {
		case protoreflect.EnumKind:
			iv, ok := int32FromVarint(v)
			if !ok || field.Enum().Values().ByNumber(protoreflect.EnumNumber(iv)) == nil {
				return fmt.Errorf("unknown enum value for %s", field.FullName())
			}
		case protoreflect.Uint32Kind, protoreflect.Sint32Kind:
			if v > math.MaxUint32 {
				return fmt.Errorf("integer out of range for %s", field.FullName())
			}
		case protoreflect.Int32Kind:
			if _, ok := int32FromVarint(v); !ok {
				return fmt.Errorf("integer out of range for %s", field.FullName())
			}
		case protoreflect.BoolKind:
			if v > 1 {
				return fmt.Errorf("invalid boolean for %s", field.FullName())
			}
		}
		value = value[n:]
	}
	return nil
}

func int32FromVarint(v uint64) (int32, bool) {
	if v <= math.MaxInt32 {
		return int32(v), true
	}
	if diff := math.MaxUint64 - v; diff <= math.MaxInt32 {
		return -int32(diff) - 1, true
	}
	return 0, false
}
