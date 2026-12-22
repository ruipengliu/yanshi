package session

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/artifact"

	"yanshi/internal/capability/capname"
	"yanshi/internal/policy"
)

// Provenance 是一段内容的来源（ADR-0052，ADR-0062）：由谁产生、是不是对 Agent 说的。
// 它由平台从事件推导（Pieces），不由写入方填写：存储的来源字段可以被自报，推导只认平台写入的事件。唯一推导不出的
// 旁听说话人是结构化字段，只由 attested 的结果写入（Apply 拒绝其他结果中的旁听片段）。Memory 写入闸门与注入判断都只看它。
type Provenance uint8

const (
	// FromUser 表示本人来源，包括佩戴者的旁听片段与通话输入。免审写入另须验证直接输入绑定（ADR-0075）。
	FromUser Provenance = iota + 1
	// FromOther 是旁听中他人的话（ADR-0052）：外部内容，需要注入判断。
	FromOther
	// FromExternal 是设备、沙箱、MCP、委托的调用结果，后台调用迟到的结果，以及可能含第三方内容的界面上下文。
	FromExternal
	// FromRelay 是别的模型写成、作为输入进入的内容：通话中语音模型的转述（ADR-0023）、委托的任务
	// （ADR-0031）。不是用户的原话，可能转述了外部内容。
	FromRelay
	// FromSchedule 是平台定时：不是用户依据，也不是供注入判断的外部内容。
	FromSchedule
)

// Piece 是上下文中一段带来源的内容。平台写的说明与 Agent 自己的输出不在其中；定时输入保留来源，
// 使写入闸门不会把创建方的文字当作用户在到点时亲口说的。
type Piece struct {
	From Provenance
	// Text 是分段文字。旁听结果中他人的话合并成一段，供注入判断使用。
	Text string
	// Result 非空表示这段内容来自一个调用结果（含后台调用迟到的结果，合成为 ToolResult）；注入判断只判断调用结果。
	Result *v1.ToolResult
	// 定时输入的 ID 用于当前 Run 的注入判断去重。
	ScheduleInputID string
}

// Pieces 按 History 的顺序给出上下文中带来源的内容，定时输入由事件标记推导为平台定时。
func (s *State) Pieces() []Piece {
	var out []Piece
	s.visitPieces(func(piece Piece) { out = append(out, piece) })
	return out
}

func (s *State) visitPieces(emit func(Piece)) {
	external, questions := map[string]bool{}, map[string]bool{}
	mark := func(tc *v1.ToolCall) {
		if capname.IsRouted(tc.GetCapability()) {
			external[tc.GetCallId()] = true
		}
		if tc.GetCapability() == capname.AskUserCapability {
			questions[tc.GetCallId()] = true
		}
	}
	for _, r := range s.Runs {
		for _, c := range r.Calls {
			mark(c.Call)
		}
	}
	delegated := ""
	if p := s.Created.GetParent(); p != nil {
		delegated = DelegatedInputID(p.GetCallId())
	}
	input := func(e *v1.Event, runID string, blocks []*v1.ContentBlock, relay bool) {
		if text := blockText(blocks); text != "" {
			from := FromUser
			if relay {
				from = FromRelay
			}
			switch e.GetEnvelope().GetProvenance() {
			case v1.Provenance_PROVENANCE_OTHER_SPEAKER:
				from = FromOther
			case v1.Provenance_PROVENANCE_MODEL_RELAY:
				from = FromRelay
			default:
				if TaintFromEnvelope(e.GetEnvelope()).Untrusted() {
					from = FromExternal
				}
			}
			emit(Piece{From: from, Text: text})
		}
		for _, piece := range uiPieces(blocks) {
			emit(piece)
		}
		// 后台调用迟到的结果带着设备返回的内容（ADR-0035），与设备调用的结果一样是外部内容；到期没有内容。
		if b := BackgroundInput(blocks); b.GetReason() == BackgroundReasonResult {
			emit(Piece{From: FromExternal, Text: blockText(b.GetContent()), Result: &v1.ToolResult{
				RunId: runID, CallId: b.GetCallId(), Content: b.GetContent(), IsError: b.GetIsError()}})
		}
	}
	for _, e := range s.History {
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunRequested:
			m := p.RunRequested
			if m.GetSchedule() != nil {
				t := TaintFromEnvelope(e.GetEnvelope())
				if item := s.Schedules[m.GetSchedule().GetScheduleId()]; item != nil {
					t = policy.Merge(t, TaintFromEnvelope(item.Envelope))
				}
				piece := Piece{From: FromSchedule, Text: blockText(m.GetInput()), ScheduleInputID: m.GetInputId()}
				if t.Untrusted() || TaintFromEnvelope(s.CreatedEnvelope).Untrusted() {
					piece.Result = &v1.ToolResult{RunId: m.GetRunId(), CallId: m.GetInputId(), Content: m.GetInput()}
				}
				emit(piece)
			} else {
				input(e, m.GetRunId(), m.GetInput(), m.GetFromCall() != "" || (delegated != "" && m.GetInputId() == delegated))
			}
		case *v1.Event_Steered:
			m := p.Steered
			input(e, m.GetRunId(), m.GetInput(), m.GetFromCall() != "")
		case *v1.Event_CallTranscript:
			if p.CallTranscript.GetRole() == "user" {
				emit(Piece{From: FromUser, Text: p.CallTranscript.GetText()})
			}
		case *v1.Event_AssistantMessage:
			for _, tc := range p.AssistantMessage.GetToolCalls() {
				mark(tc)
			}
		case *v1.Event_ToolResult:
			for _, piece := range resultPieces(p.ToolResult, external[p.ToolResult.GetCallId()] || TaintFromEnvelope(e.GetEnvelope()).Untrusted(),
				questions[p.ToolResult.GetCallId()]) {
				emit(piece)
			}
		}
	}
}

func resultPieces(m *v1.ToolResult, external, question bool) []Piece {
	var out []Piece
	switch {
	case m.GetBackgrounded() != nil:
		// 转入后台的占位结果由平台写成，不含设备的内容（ADR-0035）。
	case m.GetFromCall() != "":
		// 语音模型转述的回答（经通话工具提交）。
		out = append(out, Piece{From: FromRelay, Text: blockText(m.GetContent()), Result: m})
	case external && !m.GetAttested():
		out = append(out, Piece{From: FromExternal, Text: blockText(m.GetContent()), Result: m})
	case question && !m.GetIsError():
		if t := blockText(m.GetContent()); t != "" {
			out = append(out, Piece{From: FromUser, Text: t})
		}
	}
	// Apply 只接受 attested 结果中的旁听片段，来源按结构化说话人推导。
	// 文本中的前缀不能改变来源；拦截的片段没有内容。
	var others []string
	for _, c := range m.GetContent() {
		g := c.GetCapture()
		if g == nil || g.GetRedacted() {
			continue
		}
		switch g.GetSpeaker() {
		case v1.Speaker_SPEAKER_WEARER:
			out = append(out, Piece{From: FromUser, Text: g.GetText()})
		case v1.Speaker_SPEAKER_OTHER:
			others = append(others, g.GetText())
		}
	}
	if len(others) > 0 {
		out = append(out, Piece{From: FromOther, Text: strings.Join(others, "\n"), Result: m})
	}
	return append(out, uiPieces(m.GetContent())...)
}

// uiPieces 是输入或回答附带的界面上下文（可能含第三方内容，ADR-0024）。只注明了用户所在设备的
// 界面上下文由平台填写，不算外部内容。
func uiPieces(blocks []*v1.ContentBlock) []Piece {
	var out []Piece
	for _, b := range blocks {
		if u := b.GetUiContext(); u != nil && (u.GetScreen() != "" || u.GetRef() != "" || u.GetSelection() != "" || u.GetContent() != "") {
			out = append(out, Piece{From: FromExternal, Text: u.GetScreen() + "\n" + u.GetSelection() + "\n" + u.GetContent()})
		}
	}
	return out
}

// blockText 是内容块中文本块的拼接（与 model.Text 相同；session 不依赖 model）。
func blockText(blocks []*v1.ContentBlock) string {
	if len(blocks) == 1 {
		return blocks[0].GetText().GetText()
	}
	var b strings.Builder
	for _, c := range blocks {
		b.WriteString(c.GetText().GetText())
	}
	return b.String()
}

// 信封的强制元数据使旧读者无法忽略继承的空权限上界、目的端和撤回依赖。
// InheritedDisclosureConstraint 保存 L0 内部序列化后的会话披露继承状态，供日志重放使用。
const InheritedDisclosureConstraint = "kernel.inherited_disclosure"
const inheritedDisclosureConstraint = InheritedDisclosureConstraint
const EffectDisclosuresConstraint = "kernel.effect_disclosures"

type inheritedDisclosure struct {
	RestrictCapabilities bool                   `json:"restrict_capabilities,omitempty"`
	RestrictDestinations bool                   `json:"restrict_destinations,omitempty"`
	Destinations         []string               `json:"destinations,omitempty"`
	Sources              []policy.SourceRef     `json:"sources,omitempty"`
	HealthOrigins        []string               `json:"health_origins,omitempty"`
	ConsentOrigins       []policy.ConsentOrigin `json:"consent_origins,omitempty"`
	UnboundOrigins       []string               `json:"unbound_origins,omitempty"`
}

func TaintFromEnvelope(e *v1.EventEnvelope) policy.TaintContext {
	return taintFromEnvelope(e, "")
}

func taintFromEnvelope(e *v1.EventEnvelope, legacyResponseLine string) policy.TaintContext {
	t := policy.TaintContext{Provenance: e.GetProvenance(), Labels: e.GetDataLabels(), ExpiresAt: fromTS(e.GetRetention()),
		CapabilityScope: e.GetCapabilityScope(), RestrictCapabilities: len(e.GetCapabilityScope()) > 0}
	if e.GetRetention() != nil && e.GetRetention().CheckValid() != nil {
		t.Mandatory = append(t.Mandatory, &v1.MandatoryConstraint{})
	}
	seen, versioned := false, false
	for _, c := range e.GetMandatory() {
		var meta inheritedDisclosure
		raw := c.GetValue()
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		isDisclosure := c.GetKind() == inheritedDisclosureConstraint
		if isDisclosure && c.GetVersion() >= 2 {
			versioned = true
		}
		if isDisclosure && !seen && len(raw) != 0 && raw[0] == '{' && json.Valid(raw) && decoder.Decode(&meta) == nil &&
			(c.GetVersion() == 1 && meta.ConsentOrigins == nil ||
				c.GetVersion() == 2 && meta.HealthOrigins == nil && policy.ValidConsentOrigins(t.Labels, meta.ConsentOrigins)) {
			seen = true
			t.RestrictCapabilities = t.RestrictCapabilities || meta.RestrictCapabilities
			t.RestrictDestinations, t.Destinations = meta.RestrictDestinations, meta.Destinations
			t.Sources = append(t.Sources, meta.Sources...)
			t.ConsentOrigins, t.UnboundOrigins = meta.ConsentOrigins, meta.UnboundOrigins
			t.HealthOrigins = meta.HealthOrigins
		} else if isDisclosure && c.GetVersion() >= 2 {
			t.Mandatory = append(t.Mandatory, &v1.MandatoryConstraint{})
		} else {
			t.Mandatory = append(t.Mandatory, c)
		}
	}
	for _, ref := range e.GetArtifactRefs() {
		id, ok := artifact.ParseURI(ref)
		if !ok {
			t.Mandatory = append(t.Mandatory, &v1.MandatoryConstraint{})
		} else {
			t.Sources = append(t.Sources, policy.SourceRef{Kind: "artifact", ID: id, VersionRef: ref})
		}
	}
	if versioned {
		// 损坏的 v2 元数据留在 Mandatory 中，由权威裁决拒绝，且不会回落到历史来源推导。
		return t
	}
	if legacyResponseLine != "" {
		// 旧交互响应的标签由已验证的会话主体提交，业务线标签可由响应方自报。
		t.ConsentOrigins = policy.DeclareConsentLabels(t.Labels, legacyResponseLine).ConsentOrigins
		t.HealthOrigins = nil
		return t
	}
	return t.BindLegacyConsentOrigins(e.GetBusinessLine())
}

func TaintEnvelope(st *State, t policy.TaintContext) *v1.EventEnvelope {
	t = policy.Merge(t, policy.TaintContext{}).BindConsentOrigins(st.Created.GetBusinessLine())
	e := &v1.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
		Provenance: t.Provenance, DataLabels: t.Labels, Retention: ts(t.ExpiresAt), CapabilityScope: t.CapabilityScope,
		Mandatory: slices.Clone(t.Mandatory)}
	if t.RestrictDestinations || t.RestrictCapabilities || len(t.Sources) > 0 || len(t.ConsentOrigins) > 0 || len(t.UnboundOrigins) > 0 {
		version := uint32(1)
		if len(t.ConsentOrigins) != 0 {
			version = 2
		}
		value, _ := json.Marshal(inheritedDisclosure{RestrictCapabilities: t.RestrictCapabilities, RestrictDestinations: t.RestrictDestinations,
			Destinations: t.Destinations, Sources: t.Sources, ConsentOrigins: t.ConsentOrigins, UnboundOrigins: t.UnboundOrigins})
		e.Mandatory = append(e.Mandatory, &v1.MandatoryConstraint{Kind: inheritedDisclosureConstraint, Version: version, Value: value})
	}
	return e
}

// SessionTaintContext 合并模型可见事实以及创建时固化的边界。
func (s *State) SessionTaintContext() policy.TaintContext {
	base := TaintFromEnvelope(s.CreatedEnvelope)
	base = policy.Merge(base, policy.TaintContext{ExpiresAt: fromTS(s.Created.GetDeleteAt())})
	if s.Created.GetParent() != nil {
		base = policy.Merge(base, policy.TaintContext{Provenance: v1.Provenance_PROVENANCE_MODEL_RELAY})
	}
	base = policy.Merge(base, TaintFromEnvelope(s.compactedDisclosure))
	base = policy.Merge(base, TaintFromEnvelope(s.recalledDisclosure))
	return policy.Merge(base, s.historyTaint())
}

// CreatedDisclosureBounds 是写入只能继承、不能用单条来源替换的会话边界。
func (s *State) CreatedDisclosureBounds() policy.TaintContext {
	t := TaintFromEnvelope(s.CreatedEnvelope)
	return policy.Merge(policy.TaintContext{
		ExpiresAt: t.ExpiresAt, Mandatory: t.Mandatory,
		CapabilityScope: t.CapabilityScope, RestrictCapabilities: t.RestrictCapabilities,
		Destinations: t.Destinations, RestrictDestinations: t.RestrictDestinations,
	}, policy.TaintContext{ExpiresAt: fromTS(s.Created.GetDeleteAt())})
}

// MemoryWriteTainted 覆盖旧装配，以及压缩、委托和定时尚不能限定到某个来源的上下文。
func (s *State) MemoryWriteTainted() bool {
	if s.Compaction != nil || s.Created.GetParent() != nil || s.SessionTaintContext().Untrusted() {
		return true
	}
	return slices.ContainsFunc(s.Pieces(), func(p Piece) bool { return p.From != FromUser })
}

func (s *State) historyTaint() policy.TaintContext {
	var parts policy.TaintAccumulator
	for _, e := range s.History {
		part := historyEventTaint(e)
		var id string
		switch {
		case e.GetRunRequested() != nil:
			m := e.GetRunRequested()
			id = m.GetInputId()
			if mark := m.GetSchedule(); mark != nil {
				part = policy.Merge(part, policy.TaintContext{Provenance: v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE})
				if item := s.Schedules[mark.GetScheduleId()]; item != nil {
					part = policy.Merge(part, TaintFromEnvelope(item.Envelope))
				}
			}
		case e.GetSteered() != nil:
			id = e.GetSteered().GetInputId()
		}

		if id != "" && !capname.IsScheduleInput(id) && (e.GetEnvelope() != nil || part.Untrusted()) {
			part.Sources = append(part.Sources, policy.SourceRef{Kind: "input", ID: id})
		}
		parts.Add(part)
	}
	t := parts.Take()
	s.visitPieces(func(p Piece) {
		var from v1.Provenance
		switch p.From {
		case FromUser:
			from = v1.Provenance_PROVENANCE_USER_DIRECT
		case FromExternal:
			from = v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
		case FromOther:
			from = v1.Provenance_PROVENANCE_OTHER_SPEAKER
		case FromRelay:
			from = v1.Provenance_PROVENANCE_MODEL_RELAY
		case FromSchedule:
			from = v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE
		}
		if t.Provenance != from {
			t.Provenance = policy.Merge(policy.TaintContext{Provenance: t.Provenance}, policy.TaintContext{Provenance: from}).Provenance
		}
	})
	return policy.Merge(t, policy.TaintContext{})
}

// legacyRecalledTaint 回放尚未带来源信封的 MemoryRecalled 事件。
func (s *State) legacyRecalledTaint(items []*v1.RecalledMemory) policy.TaintContext {
	var out policy.TaintAccumulator
	for _, m := range items {
		var item policy.TaintContext
		line := m.GetBusinessLine()
		if line != "" && line != s.Created.GetBusinessLine() {
			item.Labels = append(item.Labels, "origin:bl:"+line)
		}
		if m.GetCategory() == "health" {
			declared := policy.DeclareConsentLabels([]string{"sensitivity:health", "consent:health"}, line)
			item.Labels = append(item.Labels, declared.Labels...)
			item.ConsentOrigins = declared.ConsentOrigins
		}
		if m.GetId() != "" && (m.GetCategory() == "health" || (line != "" && line != s.Created.GetBusinessLine())) {
			item.Sources = []policy.SourceRef{{BusinessLine: line, Kind: "memory", ID: m.GetId(), VersionRef: s.Created.GetBusinessLine()}}
		}
		out.Add(item)
	}
	return out.Take()
}

// recallEvidencePresent 拦截有信封却丢失兼容召回来源的持久事实。
func recallEvidencePresent(required, actual policy.TaintContext) bool {
	return !slices.ContainsFunc(required.Labels, func(label string) bool { return !slices.Contains(actual.Labels, label) }) &&
		!slices.ContainsFunc(required.ConsentOrigins, func(origin policy.ConsentOrigin) bool { return !slices.Contains(actual.ConsentOrigins, origin) }) &&
		!slices.ContainsFunc(required.Sources, func(source policy.SourceRef) bool { return !slices.Contains(actual.Sources, source) })
}

func (s *State) DisclosureRequest(exit policy.ExitKind, destination string) policy.DisclosureRequest {
	return policy.DisclosureRequest{Exit: exit, TaintContext: s.SessionTaintContext(), SessionID: s.SessionID,
		BusinessLine: s.Created.GetBusinessLine(), EndUser: s.Created.GetEndUser(), Destination: destination}
}

// ArtifactRefs 只提取受管工件，媒体的其他形式由既有入口校验。
func ArtifactRefs(blocks []*v1.ContentBlock) []string {
	var refs []string
	for _, b := range blocks {
		if ref := b.GetMedia().GetUri(); strings.HasPrefix(ref, artifact.Scheme) {
			refs = append(refs, ref)
		}
	}
	return refs
}

func EventArtifactRefs(e *v1.Event) []string {
	refs := slices.Clone(e.GetEnvelope().GetArtifactRefs())
	switch {
	case e.GetRunRequested() != nil:
		return append(refs, ArtifactRefs(e.GetRunRequested().GetInput())...)
	case e.GetSteered() != nil:
		return append(refs, ArtifactRefs(e.GetSteered().GetInput())...)
	case e.GetToolResult() != nil:
		return append(refs, ArtifactRefs(e.GetToolResult().GetContent())...)
	case e.GetAssistantMessage() != nil:
		return append(refs, ArtifactRefs(e.GetAssistantMessage().GetContent())...)
	}
	return refs
}

func historyEventTaint(e *v1.Event) policy.TaintContext {
	t := TaintFromEnvelope(e.GetEnvelope())
	// 从受信的旁听结果推导独立标签。旧事件没有信封标签，重放也须保留禁发边界。
	if result := e.GetToolResult(); result.GetAttested() && slices.ContainsFunc(result.GetContent(), func(block *v1.ContentBlock) bool {
		capture := block.GetCapture()
		return capture != nil && !capture.GetRedacted() && capture.GetText() != ""
	}) {
		t = policy.Merge(t, policy.TaintContext{Labels: []string{policy.NoThirdPartyA2A}})
	}
	if fact := e.GetStreamToolRequested(); fact != nil {
		t = policy.Merge(t, policy.TaintContext{Provenance: fact.GetProvenance()})
	}
	return t
}

// HasDisclosureConstraints 区分已携带披露约束的事件与未染色的旧日志。
func (s *State) HasDisclosureConstraints() bool {
	if TaintFromEnvelope(s.CreatedEnvelope).Restricted() || TaintFromEnvelope(s.compactedDisclosure).Restricted() ||
		TaintFromEnvelope(s.recalledDisclosure).Restricted() {
		return true
	}
	for _, event := range s.History {
		if historyEventTaint(event).Restricted() {
			return true
		}
		if mark := event.GetRunRequested().GetSchedule(); mark != nil {
			if item := s.Schedules[mark.GetScheduleId()]; item != nil && TaintFromEnvelope(item.Envelope).Restricted() {
				return true
			}
		}
	}
	return false
}
