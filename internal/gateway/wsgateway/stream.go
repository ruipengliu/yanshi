package wsgateway

import (
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
)

const streamVersion = 1

func negotiateStreamFeatures(offer *v2.StreamFeatures) *v2.StreamFeatures {
	if offer.GetVersion() == 0 {
		return nil
	}
	// v1 支持两类 ACK，分别按对端声明取交集。
	return &v2.StreamFeatures{Version: min(offer.GetVersion(), streamVersion),
		ReceivedAck: offer.GetReceivedAck(), RenderedSampleAck: offer.GetRenderedSampleAck()}
}

// legacyMessage 投影旧端的线格式。已在订阅者之间共享的消息不能原地修改。
func legacyMessage(m *v2.GatewayMessage) *v2.GatewayMessage {
	switch p := m.GetMsg().(type) {
	case *v2.GatewayMessage_Welcome:
		if p.Welcome.GetStreamFeatures() != nil {
			m = proto.CloneOf(m)
			m.GetWelcome().StreamFeatures = nil
		}
	case *v2.GatewayMessage_Delta:
		d := p.Delta
		if d.GetGeneration() != 0 || d.GetChunkSeq() != 0 || d.GetStreamId() != "" {
			m = proto.CloneOf(m)
			d = m.GetDelta()
			d.Generation, d.ChunkSeq, d.StreamId = 0, 0, ""
		}
	case *v2.GatewayMessage_CallEvent:
		if event := legacyCallEvent(p.CallEvent); event != p.CallEvent {
			m = &v2.GatewayMessage{Msg: &v2.GatewayMessage_CallEvent{CallEvent: event}}
		}
	case *v2.GatewayMessage_StreamCancelled:
		// 旧端的降级信号由掌握当前输出代次的发送方选定。
		return nil
	case *v2.GatewayMessage_Event:
		switch p.Event.GetPayload().(type) {
		case *v2.Event_StreamEvidenceRecorded, *v2.Event_StreamToolRequested:
			return nil
		}
	}
	return m
}

func legacyCallEvent(e *v2.CallEvent) *v2.CallEvent {
	switch p := e.GetKind().(type) {
	case *v2.CallEvent_Ready:
		if p.Ready.GetStreamId() != "" || p.Ready.GetEffectiveFeatures() != nil {
			e = proto.CloneOf(e)
			e.GetReady().StreamId, e.GetReady().EffectiveFeatures = "", nil
		}
	case *v2.CallEvent_Audio:
		a := p.Audio
		if a.GetGeneration() != 0 || a.GetChunkSeq() != 0 || a.GetStartSample() != 0 || a.GetEndSample() != 0 {
			// 保留不可变的 PCM，避免为旧端编码时再复制一次音频。
			e = &v2.CallEvent{CallId: e.GetCallId(), Kind: &v2.CallEvent_Audio{Audio: &v2.CallOutputAudio{
				Pcm: a.GetPcm(), ResponseId: a.GetResponseId(),
			}}}
		}
	case *v2.CallEvent_Text:
		t := p.Text
		if t != nil && (t.Generation != 0 || t.ChunkSeq != 0 || t.AlignStartSample != nil || t.AlignEndSample != nil) {
			e = proto.CloneOf(e)
			t = e.GetText()
			t.Generation, t.ChunkSeq, t.AlignStartSample, t.AlignEndSample = 0, 0, nil, nil
		}
	case *v2.CallEvent_ResponseDone:
		d := p.ResponseDone
		if d.GetGeneration() != 0 || d.GetTotalChunks() != 0 || d.GetTotalSamples() != 0 {
			e = proto.CloneOf(e)
			d = e.GetResponseDone()
			d.Generation, d.TotalChunks, d.TotalSamples = 0, 0, 0
		}
	}
	return e
}
