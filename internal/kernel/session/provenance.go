package session

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

// Provenance 是一段内容的来源分类（ADR-0052、ADR-0073）。
type Provenance uint8

const (
	FromUser Provenance = iota + 1
	FromOther
	FromExternal
	FromRelay
	FromSchedule
)

// Piece 是上下文中一段带来源的内容。
type Piece struct {
	From            Provenance
	Text            string
	ScheduleInputID string
}

// Pieces 按 History 顺序返回带来源的内容片段。
func (s *State) Pieces() []Piece {
	var out []Piece
	s.visitPieces(func(piece Piece) { out = append(out, piece) })
	return out
}

func (s *State) visitPieces(emit func(Piece)) {
	delegated := ""
	if p := s.Created.GetParent(); p != nil {
		delegated = DelegatedInputID(p.GetEffectId())
	}
	for _, e := range s.History {
		switch p := e.GetPayload().(type) {
		case *v2.Event_InputAccepted:
			m := p.InputAccepted
			if m.GetSchedule() != nil {
				emit(Piece{From: FromSchedule, Text: blockText(m.GetInput()), ScheduleInputID: m.GetInputId()})
				continue
			}
			blocks := m.GetInput()
			if text := blockText(blocks); text != "" {
				from := FromUser
				if m.GetFromCall() != "" || (delegated != "" && m.GetInputId() == delegated) {
					from = FromRelay
				}
				switch e.GetEnvelope().GetProvenance() {
				case v2.Provenance_PROVENANCE_OTHER_PARTY:
					from = FromOther
				case v2.Provenance_PROVENANCE_MODEL_RELAY:
					from = FromRelay
				default:
					if TaintFromEnvelope(e.GetEnvelope()).Untrusted() {
						from = FromExternal
					}
				}
				emit(Piece{From: from, Text: text})
			}
			var others []string
			for _, c := range blocks {
				g := c.GetAttested()
				if g == nil || g.GetRedacted() {
					continue
				}
				switch g.GetRole() {
				case v2.ParticipantRole_PARTICIPANT_ROLE_END_USER:
					emit(Piece{From: FromUser, Text: g.GetText()})
				case v2.ParticipantRole_PARTICIPANT_ROLE_OTHER:
					others = append(others, g.GetText())
				}
			}
			if len(others) > 0 {
				emit(Piece{From: FromOther, Text: strings.Join(others, "\n")})
			}
			for _, piece := range uiPieces(blocks) {
				emit(piece)
			}
		case *v2.Event_CallTranscript:
			if p.CallTranscript.GetRole() == "user" {
				emit(Piece{From: FromUser, Text: p.CallTranscript.GetText()})
			}
		}
	}
}

func uiPieces(blocks []*v2.ContentBlock) []Piece {
	var out []Piece
	for _, b := range blocks {
		if u := b.GetUiContext(); u != nil && (u.GetScreen() != "" || u.GetRef() != "" || u.GetSelection() != "" || u.GetContent() != "") {
			out = append(out, Piece{From: FromExternal, Text: u.GetScreen() + "\n" + u.GetSelection() + "\n" + u.GetContent()})
		}
	}
	return out
}

func blockText(blocks []*v2.ContentBlock) string {
	if len(blocks) == 1 {
		return blocks[0].GetText().GetText()
	}
	var b strings.Builder
	for _, c := range blocks {
		b.WriteString(c.GetText().GetText())
	}
	return b.String()
}

const (
	InheritedDisclosureConstraint = "kernel.inherited_disclosure"
	inheritedDisclosureConstraint = InheritedDisclosureConstraint
	EffectDisclosuresConstraint   = "kernel.effect_disclosures"
)

type inheritedDisclosure struct {
	RestrictCapabilities bool                   `json:"restrict_capabilities,omitempty"`
	RestrictDestinations bool                   `json:"restrict_destinations,omitempty"`
	Destinations         []string               `json:"destinations,omitempty"`
	Sources              []policy.SourceRef     `json:"sources,omitempty"`
	HealthOrigins        []string               `json:"health_origins,omitempty"`
	ConsentOrigins       []policy.ConsentOrigin `json:"consent_origins,omitempty"`
	UnboundOrigins       []string               `json:"unbound_origins,omitempty"`
}

func TaintFromEnvelope(e *v2.EventEnvelope) policy.TaintContext {
	return taintFromEnvelope(e, "")
}

func taintFromEnvelope(e *v2.EventEnvelope, legacyResponseLine string) policy.TaintContext {
	t := policy.TaintContext{
		Provenance:           e.GetProvenance(),
		Labels:               e.GetDataLabels(),
		ExpiresAt:            fromTS(e.GetRetention()),
		CapabilityScope:      e.GetCapabilityScope(),
		RestrictCapabilities: len(e.GetCapabilityScope()) > 0,
	}
	if e.GetRetention() != nil && e.GetRetention().CheckValid() != nil {
		t.Mandatory = append(t.Mandatory, &v2.MandatoryConstraint{})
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
			t.Mandatory = append(t.Mandatory, &v2.MandatoryConstraint{})
		} else {
			t.Mandatory = append(t.Mandatory, c)
		}
	}
	for _, ref := range e.GetArtifactRefs() {
		id, ok := artifact.ParseURI(ref)
		if !ok {
			t.Mandatory = append(t.Mandatory, &v2.MandatoryConstraint{})
		} else {
			t.Sources = append(t.Sources, policy.SourceRef{Kind: "artifact", ID: id, VersionRef: ref})
		}
	}
	if versioned {
		return t
	}
	if legacyResponseLine != "" {
		t.ConsentOrigins = policy.DeclareConsentLabels(t.Labels, legacyResponseLine).ConsentOrigins
		t.HealthOrigins = nil
		return t
	}
	return t.BindLegacyConsentOrigins(e.GetBusinessLine())
}

func TaintEnvelope(st *State, t policy.TaintContext) *v2.EventEnvelope {
	t = policy.Merge(t, policy.TaintContext{}).BindConsentOrigins(st.Created.GetBusinessLine())
	e := &v2.EventEnvelope{
		BusinessLine:    st.Created.GetBusinessLine(),
		EndUser:         st.Created.GetEndUser(),
		Provenance:      t.Provenance,
		DataLabels:      t.Labels,
		Retention:       ts(t.ExpiresAt),
		CapabilityScope: t.CapabilityScope,
		Mandatory:       slices.Clone(t.Mandatory),
	}
	if t.RestrictDestinations || t.RestrictCapabilities || len(t.Sources) > 0 || len(t.ConsentOrigins) > 0 || len(t.UnboundOrigins) > 0 {
		version := uint32(1)
		if len(t.ConsentOrigins) != 0 {
			version = 2
		}
		value, _ := json.Marshal(inheritedDisclosure{
			RestrictCapabilities: t.RestrictCapabilities,
			RestrictDestinations: t.RestrictDestinations,
			Destinations:         t.Destinations,
			Sources:              t.Sources,
			ConsentOrigins:       t.ConsentOrigins,
			UnboundOrigins:       t.UnboundOrigins,
		})
		e.Mandatory = append(e.Mandatory, &v2.MandatoryConstraint{Kind: inheritedDisclosureConstraint, Version: version, Value: value})
	}
	return e
}

// SessionTaintContext 合并模型可见事实以及创建时固化的边界。
func (s *State) SessionTaintContext() policy.TaintContext {
	base := TaintFromEnvelope(s.CreatedEnvelope)
	base = policy.Merge(base, policy.TaintContext{ExpiresAt: fromTS(s.Created.GetDeleteAt())})
	if s.Created.GetParent() != nil {
		base = policy.Merge(base, policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY})
	}
	base = policy.Merge(base, TaintFromEnvelope(s.compactedDisclosure))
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

func (s *State) historyTaint() policy.TaintContext {
	var parts policy.TaintAccumulator
	for _, e := range s.History {
		part := historyEventTaint(e)
		if m := e.GetInputAccepted(); m != nil {
			if mark := m.GetSchedule(); mark != nil {
				part = policy.Merge(part, policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE})
				if item := s.Schedules[mark.GetScheduleId()]; item != nil {
					part = policy.Merge(part, TaintFromEnvelope(item.Envelope))
				}
			}
			if id := m.GetInputId(); id != "" && !capname.IsScheduleInput(id) && (e.GetEnvelope() != nil || part.Untrusted()) {
				part.Sources = append(part.Sources, policy.SourceRef{Kind: "input", ID: id})
			}
		}
		parts.Add(part)
	}
	t := parts.Take()
	s.visitPieces(func(p Piece) {
		var from v2.Provenance
		switch p.From {
		case FromUser:
			from = v2.Provenance_PROVENANCE_USER_DIRECT
		case FromExternal:
			from = v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
		case FromOther:
			from = v2.Provenance_PROVENANCE_OTHER_PARTY
		case FromRelay:
			from = v2.Provenance_PROVENANCE_MODEL_RELAY
		case FromSchedule:
			from = v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE
		}
		if t.Provenance != from {
			t.Provenance = policy.Merge(policy.TaintContext{Provenance: t.Provenance}, policy.TaintContext{Provenance: from}).Provenance
		}
	})
	return policy.Merge(t, policy.TaintContext{})
}

func (s *State) DisclosureRequest(exit policy.ExitKind, destination string) policy.DisclosureRequest {
	return policy.DisclosureRequest{
		Exit: exit, TaintContext: s.SessionTaintContext(), SessionID: s.SessionID,
		BusinessLine: s.Created.GetBusinessLine(), EndUser: s.Created.GetEndUser(), Destination: destination,
	}
}

// ArtifactRefs 只提取受管工件 URI。
func ArtifactRefs(blocks []*v2.ContentBlock) []string {
	var refs []string
	for _, b := range blocks {
		if ref := b.GetMedia().GetUri(); strings.HasPrefix(ref, artifact.Scheme) {
			refs = append(refs, ref)
		}
	}
	return refs
}

func EventArtifactRefs(e *v2.Event) []string {
	refs := slices.Clone(e.GetEnvelope().GetArtifactRefs())
	switch {
	case e.GetInputAccepted() != nil:
		return append(refs, ArtifactRefs(e.GetInputAccepted().GetInput())...)
	case e.GetOutputDelivered() != nil:
		return append(refs, e.GetOutputDelivered().GetSafetyProjection().GetArtifactRefs()...)
	}
	return refs
}

func historyEventTaint(e *v2.Event) policy.TaintContext {
	t := TaintFromEnvelope(e.GetEnvelope())
	if in := e.GetInputAccepted(); in != nil && slices.ContainsFunc(in.GetInput(), func(b *v2.ContentBlock) bool {
		a := b.GetAttested()
		return a != nil && !a.GetRedacted() && a.GetText() != ""
	}) {
		t = policy.Merge(t, policy.TaintContext{Labels: []string{policy.NoThirdPartyA2A}})
	}
	if fact := e.GetStreamToolRequested(); fact != nil {
		t = policy.Merge(t, policy.TaintContext{Provenance: fact.GetProvenance()})
	}
	return t
}

func hasDisclosureConstraint(t policy.TaintContext) bool {
	return t.Restricted() || slices.Contains(t.Labels, policy.NoThirdPartyA2A)
}

func (s *State) mergeCompactedDisclosure(env *v2.EventEnvelope) {
	if env == nil {
		return
	}
	t := policy.Merge(TaintFromEnvelope(s.compactedDisclosure), taintFromEnvelope(env, s.Created.GetBusinessLine()))
	if hasDisclosureConstraint(t) {
		s.compactedDisclosure = TaintEnvelope(s, t)
	}
}

// HasDisclosureConstraints 区分已携带披露约束的事件与未染色的日志。
func (s *State) HasDisclosureConstraints() bool {
	if hasDisclosureConstraint(TaintFromEnvelope(s.CreatedEnvelope)) || hasDisclosureConstraint(TaintFromEnvelope(s.compactedDisclosure)) {
		return true
	}
	for _, event := range s.History {
		if hasDisclosureConstraint(historyEventTaint(event)) {
			return true
		}
		if mark := event.GetInputAccepted().GetSchedule(); mark != nil {
			if item := s.Schedules[mark.GetScheduleId()]; item != nil && hasDisclosureConstraint(TaintFromEnvelope(item.Envelope)) {
				return true
			}
		}
	}
	return false
}
