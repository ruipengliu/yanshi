package wsgateway

import v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"

const streamVersion = 1

func negotiateStreamFeatures(offer *v2.StreamFeatures) *v2.StreamFeatures {
	if offer.GetVersion() == 0 {
		return nil
	}
	// v1 支持两类 ACK，分别按对端声明取交集。
	return &v2.StreamFeatures{Version: min(offer.GetVersion(), streamVersion),
		ReceivedAck: offer.GetReceivedAck(), RenderedSampleAck: offer.GetRenderedSampleAck()}
}
