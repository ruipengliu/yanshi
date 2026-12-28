package session

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

// Provenance 是一段内容的来源分类。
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

// Pieces 按 ContextFacts 顺序返回带来源的内容片段。
func (s *State) Pieces() []Piece {
	var out []Piece
	s.visitPieces(func(piece Piece) { out = append(out, piece) })
	return out
}

func delegatedInputID(s *State) string {
	if p := s.Created.GetParent(); p != nil {
		return DelegatedInputID(p.GetEffectId())
	}
	return ""
}

func (s *State) visitPieces(emit func(Piece)) {
	delegated := delegatedInputID(s)
	for _, e := range s.ContextFacts {
		visitEventPieces(e, delegated, emit)
	}
}

func visitEventPieces(e *v2.Event, delegated string, emit func(Piece)) {
	switch p := e.GetPayload().(type) {
	case *v2.Event_InputAccepted:
		m := p.InputAccepted
		if m.GetSchedule() != nil {
			emit(Piece{From: FromSchedule, Text: blockText(m.GetInput()), ScheduleInputID: m.GetInputId()})
			return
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
	ConsentOrigins       []policy.ConsentOrigin `json:"consent_origins,omitempty"`
	UnboundOrigins       []string               `json:"unbound_origins,omitempty"`
}

func TaintFromEnvelope(e *v2.EventEnvelope) policy.TaintContext {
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
		isDisclosure := c.GetKind() == inheritedDisclosureConstraint
		if !isDisclosure {
			t.Mandatory = append(t.Mandatory, c)
			continue
		}
		if c.GetVersion() >= 2 {
			versioned = true
		}
		raw := c.GetValue()
		var meta inheritedDisclosure
		decoded := false
		if !seen && len(raw) != 0 && raw[0] == '{' && json.Valid(raw) {
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			decoded = decoder.Decode(&meta) == nil
		}
		if decoded &&
			(c.GetVersion() == 1 && meta.ConsentOrigins == nil ||
				c.GetVersion() == 2 && policy.ValidConsentOrigins(t.Labels, meta.ConsentOrigins)) {
			seen = true
			t.RestrictCapabilities = t.RestrictCapabilities || meta.RestrictCapabilities
			t.RestrictDestinations, t.Destinations = meta.RestrictDestinations, meta.Destinations
			t.Sources = append(t.Sources, meta.Sources...)
			t.ConsentOrigins, t.UnboundOrigins = meta.ConsentOrigins, meta.UnboundOrigins
		} else if c.GetVersion() >= 2 {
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
	return t.BindConsentOrigins(e.GetBusinessLine())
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

// taintCache 保存某次投影快照处的不可变污点结果；更新时只整项替换指针，不原地修改。
type taintCache struct {
	created         *v2.SessionCreated
	createdEnv      *v2.EventEnvelope
	compactedEnv    *v2.EventEnvelope
	schedulesLen    int
	schedulesRev    uint64
	historyLen      int
	firstEvent      *v2.Event
	lastEvent       *v2.Event
	base            policy.TaintContext
	rawHistory      policy.TaintContext
	pieceProvenance v2.Provenance
	session         policy.TaintContext
}

func (c *taintCache) baseMatches(s *State) bool {
	return c.created == s.Created && c.createdEnv == s.CreatedEnvelope && c.compactedEnv == s.compactedDisclosure
}

func (c *taintCache) historyPrefixMatches(s *State) bool {
	if c.schedulesLen != len(s.Schedules) || c.schedulesRev != s.schedulesRev || len(s.ContextFacts) < c.historyLen {
		return false
	}
	if c.historyLen == 0 {
		return true
	}
	return s.ContextFacts[0] == c.firstEvent && s.ContextFacts[c.historyLen-1] == c.lastEvent
}

func clipTaint(t policy.TaintContext) policy.TaintContext {
	t.Labels = slices.Clip(t.Labels)
	t.ConsentOrigins = slices.Clip(t.ConsentOrigins)
	t.UnboundOrigins = slices.Clip(t.UnboundOrigins)
	t.Destinations = slices.Clip(t.Destinations)
	t.CapabilityScope = slices.Clip(t.CapabilityScope)
	t.Sources = slices.Clip(t.Sources)
	t.Mandatory = slices.Clip(t.Mandatory)
	return t
}

func isEmptyTaint(t policy.TaintContext) bool {
	return t.Provenance == v2.Provenance_PROVENANCE_UNSPECIFIED &&
		len(t.Labels) == 0 && len(t.ConsentOrigins) == 0 && len(t.UnboundOrigins) == 0 &&
		len(t.Destinations) == 0 && !t.RestrictDestinations &&
		t.ExpiresAt.IsZero() && len(t.CapabilityScope) == 0 && !t.RestrictCapabilities &&
		len(t.Sources) == 0 && t.ApprovalExpiresAt.IsZero() && !t.ExplicitApproved &&
		len(t.Mandatory) == 0
}

func mergePieceProvenance(cur v2.Provenance, p Provenance) v2.Provenance {
	var from v2.Provenance
	switch p {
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
	if cur == from {
		return cur
	}
	return policy.Merge(policy.TaintContext{Provenance: cur}, policy.TaintContext{Provenance: from}).Provenance
}

func computeSessionBase(s *State) policy.TaintContext {
	base := TaintFromEnvelope(s.CreatedEnvelope)
	base = policy.Merge(base, policy.TaintContext{ExpiresAt: fromTS(s.Created.GetDeleteAt())})
	if s.Created.GetParent() != nil {
		base = policy.Merge(base, policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY})
	}
	return clipTaint(policy.Merge(base, TaintFromEnvelope(s.compactedDisclosure)))
}

func inputSourceID(e *v2.Event, untrusted bool) string {
	id := e.GetInputAccepted().GetInputId()
	if id == "" || capname.IsScheduleInput(id) || (e.GetEnvelope() == nil && !untrusted) {
		return ""
	}
	return id
}

// InputSourcesThrough 只引用可由已持久化信封直接还原的普通输入，按日志顺序排列。
// 没有信封、依赖上下文才能判定的来源由效果单独保存。Inputs 仅含近期窗口，不能用来追溯。
func (s *State) InputSourcesThrough(through uint64) []string {
	var ids []string
	for _, e := range s.ContextFacts {
		if e.GetSeq() == 0 || e.GetSeq() > through {
			continue
		}
		if id := inputSourceID(e, false); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

func historyEventTaintWithSchedule(e *v2.Event, schedules map[string]*Schedule) policy.TaintContext {
	part := historyEventTaint(e)
	if m := e.GetInputAccepted(); m != nil {
		if mark := m.GetSchedule(); mark != nil {
			part = policy.Merge(part, policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE})
			if item := schedules[mark.GetScheduleId()]; item != nil {
				part = policy.Merge(part, TaintFromEnvelope(item.Envelope))
			}
		}
		if id := inputSourceID(e, part.Untrusted()); id != "" {
			part.Sources = append(part.Sources, policy.SourceRef{Kind: "input", ID: id})
		}
	}
	return part
}

func computeSessionTaint(base, rawHistory policy.TaintContext, pieceProv v2.Provenance) policy.TaintContext {
	t := rawHistory
	if t.Provenance != pieceProv {
		t.Provenance = policy.Merge(policy.TaintContext{Provenance: t.Provenance}, policy.TaintContext{Provenance: pieceProv}).Provenance
	}
	t = policy.Merge(t, policy.TaintContext{})
	return clipTaint(policy.Merge(base, t))
}

func buildTaintCache(s *State, prev *taintCache) *taintCache {
	delegated := delegatedInputID(s)
	start := 0
	var base, rawHistory policy.TaintContext
	var pieceProv v2.Provenance
	if prev != nil {
		start = prev.historyLen
		base = prev.base
		rawHistory = prev.rawHistory
		pieceProv = prev.pieceProvenance
	} else {
		base = computeSessionBase(s)
	}
	var parts policy.TaintAccumulator
	hasDelta := false
	for _, e := range s.ContextFacts[start:] {
		part := historyEventTaintWithSchedule(e, s.Schedules)
		if !isEmptyTaint(part) {
			if !hasDelta {
				if start > 0 {
					parts.Add(rawHistory)
				}
				hasDelta = true
			}
			parts.Add(part)
		}
		visitEventPieces(e, delegated, func(p Piece) {
			pieceProv = mergePieceProvenance(pieceProv, p.From)
		})
	}
	var session policy.TaintContext
	if prev != nil && !hasDelta && pieceProv == prev.pieceProvenance {
		session = prev.session
	} else {
		if hasDelta {
			rawHistory = clipTaint(parts.Take())
		}
		session = computeSessionTaint(base, rawHistory, pieceProv)
	}
	var first, last *v2.Event
	if n := len(s.ContextFacts); n > 0 {
		first, last = s.ContextFacts[0], s.ContextFacts[n-1]
	}
	return &taintCache{
		created:         s.Created,
		createdEnv:      s.CreatedEnvelope,
		compactedEnv:    s.compactedDisclosure,
		schedulesLen:    len(s.Schedules),
		schedulesRev:    s.schedulesRev,
		historyLen:      len(s.ContextFacts),
		firstEvent:      first,
		lastEvent:       last,
		base:            base,
		rawHistory:      rawHistory,
		pieceProvenance: pieceProv,
		session:         session,
	}
}

// SessionTaintContext 合并模型可见事实以及创建时固化的边界。
func (s *State) SessionTaintContext() policy.TaintContext {
	if s.cachedTaint == nil {
		return buildTaintCache(s, nil).session
	}
	cur := s.cachedTaint.Load()
	if cur != nil && cur.baseMatches(s) && cur.historyPrefixMatches(s) {
		if len(s.ContextFacts) == cur.historyLen {
			return cur.session
		}
		next := buildTaintCache(s, cur)
		s.cachedTaint.Store(next)
		return next.session
	}
	next := buildTaintCache(s, nil)
	s.cachedTaint.Store(next)
	return next.session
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

func (s *State) DisclosureRequest(exit policy.ExitKind, destination string) policy.DisclosureRequest {
	return policy.DisclosureRequest{
		Exit: exit, TaintContext: s.SessionTaintContext(), SessionID: s.SessionID,
		BusinessLine: s.Created.GetBusinessLine(), EndUser: s.Created.GetEndUser(), Destination: destination,
	}
}

// ExternalDisclosure 同时绑定会话的来源与历史中的工件。模型入口和决策入口使用不同目的端。
func (s *State) ExternalDisclosure(destination string) policy.DisclosureRequest {
	req := s.DisclosureRequest(policy.ExitExternalLoop, destination)
	for _, fact := range s.ContextFacts {
		req.ArtifactRefs = append(req.ArtifactRefs, EventArtifactRefs(fact)...)
	}
	return req
}

// DecisionDisclosure 让初次决策和冲突补读使用同一目的端与中继策略。
func (s *State) DecisionDisclosure(ctx context.Context, acceptRelay policy.RelayPolicy) (policy.DisclosureRequest, error) {
	return s.RelayDisclosure(ctx, s.Target.GetTargetId(), acceptRelay)
}

// RelayDisclosure 将转发许可限制到本次接收方。许可不放行敏感标签。
func (s *State) RelayDisclosure(ctx context.Context, recipient string, acceptRelay policy.RelayPolicy) (policy.DisclosureRequest, error) {
	bl := s.Created.GetBusinessLine()
	dest := bl + "/" + recipient
	req := s.ExternalDisclosure(dest)
	if acceptRelay != nil {
		allowed, err := acceptRelay(ctx, bl, dest)
		if err != nil {
			return policy.DisclosureRequest{}, &policy.DisclosureFailure{Cause: err}
		}
		if allowed {
			req.AllowUntrusted = true
			req.AllowedLabels = []string{policy.UntrustedExternal}
		}
	}
	return req, nil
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
	t := policy.Merge(TaintFromEnvelope(s.compactedDisclosure), TaintFromEnvelope(env).BindConsentOrigins(s.Created.GetBusinessLine()))
	if hasDisclosureConstraint(t) {
		s.compactedDisclosure = TaintEnvelope(s, t)
	}
}

// HasDisclosureConstraints 区分已携带披露约束的事件与未染色的日志。
func (s *State) HasDisclosureConstraints() bool {
	if hasDisclosureConstraint(TaintFromEnvelope(s.CreatedEnvelope)) || hasDisclosureConstraint(TaintFromEnvelope(s.compactedDisclosure)) {
		return true
	}
	for _, event := range s.ContextFacts {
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
