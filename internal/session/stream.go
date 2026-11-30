package session

import (
	"errors"
	"maps"

	v1 "yanshi/gen/yanshi/v1"
)

func checkStreamEvidence(m *v1.StreamEvidenceRecorded) error {
	if m.GetStreamId() == "" || m.GetTerminalId() == "" {
		return errors.New("StreamEvidenceRecorded missing stream_id or terminal_id")
	}
	switch m.GetEvidenceVersion() {
	case 0:
		return nil
	case 1:
	default:
		return errors.New("StreamEvidenceRecorded has unknown evidence_version")
	}
	if m.GetGeneration() == 0 && (!m.GetUpperUnknown() || m.GetEndReason() == "") {
		return errors.New("StreamEvidenceRecorded has zero generation outside conservative recovery")
	}
	if m.GetConfirmedContentRef() != "" {
		return errors.New("StreamEvidenceRecorded v1 forbids confirmed_content_ref")
	}
	switch m.GetPlaybackCapability() {
	case v1.PlaybackCapability_PLAYBACK_CAPABILITY_UNSPECIFIED,
		v1.PlaybackCapability_PLAYBACK_CAPABILITY_NEGOTIATED_NO_ACK:
		if m.PlayedThrough != nil {
			return errors.New("StreamEvidenceRecorded has played_through without confirmed playback capability")
		}
	case v1.PlaybackCapability_PLAYBACK_CAPABILITY_CONFIRMED:
		if m.PlayedThrough == nil {
			return errors.New("StreamEvidenceRecorded requires played_through with confirmed playback capability")
		}
	default:
		return errors.New("StreamEvidenceRecorded has unknown playback capability")
	}
	if m.GetUpperUnknown() && m.PossiblyPlayedThrough != nil {
		return errors.New("StreamEvidenceRecorded has possibly_played_through with unknown upper bound")
	}
	// 缺省不等于零；有中间水位缺省时，仍比较两侧的已知水位。
	if !orderedWatermarks(m.PlayedThrough, m.PossiblyPlayedThrough, m.SentThrough, m.GeneratedThrough) ||
		!orderedWatermarks(m.PlayedThrough, m.ReceivedThrough, m.SentThrough, m.GeneratedThrough) {
		return errors.New("StreamEvidenceRecorded has unordered sample watermarks")
	}
	for _, gap := range m.GetMissingChunks() {
		if gap.GetFromSeq() == 0 || gap.GetFromSeq() > gap.GetThroughSeq() {
			return errors.New("StreamEvidenceRecorded has invalid missing chunk range")
		}
	}
	if len(m.GetConfirmedSegments()) != 0 && !m.GetHasReliableAlignment() {
		return errors.New("StreamEvidenceRecorded has confirmed segments without reliable alignment")
	}
	for _, segment := range m.GetConfirmedSegments() {
		if segment.GetStartSample() >= segment.GetEndSample() || m.PlayedThrough == nil || segment.GetEndSample() > m.GetPlayedThrough() {
			return errors.New("StreamEvidenceRecorded has confirmed segment outside the confirmed playback prefix")
		}
	}
	return nil
}

func orderedWatermarks(points ...*uint64) bool {
	var last uint64
	for _, point := range points {
		if point == nil {
			continue
		}
		if *point < last {
			return false
		}
		last = *point
	}
	return true
}

type streamToolRequestKey struct {
	streamID           string
	generation         uint64
	providerToolCallID string
}

func (s *State) recordStreamToolRequest(m *v1.StreamToolRequested) error {
	key := streamToolRequestKey{m.GetStreamId(), m.GetGeneration(), m.GetProviderToolCallId()}
	if key.streamID == "" || key.generation == 0 || key.providerToolCallID == "" || m.GetToolName() == "" || len(m.GetParams()) == 0 {
		return errors.New("StreamToolRequested missing stream_id, generation, provider_tool_call_id, tool_name or params")
	}
	if m.GetProvenance() != v1.Provenance_PROVENANCE_MODEL_RELAY {
		return errors.New("StreamToolRequested must have MODEL_RELAY provenance")
	}
	if _, exists := s.streamToolRequests[key]; exists {
		// 同参重试与异参复用均拒绝追加，日志中每键只留一条事实。
		return errors.New("duplicate StreamToolRequested key")
	}
	if s.streamToolRequests == nil {
		s.streamToolRequests = make(map[streamToolRequestKey]struct{})
	} else {
		s.streamToolRequests = maps.Clone(s.streamToolRequests)
	}
	s.streamToolRequests[key] = struct{}{}
	return nil
}
