package server

import (
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	spirealtime "github.com/ruipengliu/yanshi/spi/realtime"
)

// AdaptSPIRealtimeForTest exposes adaptSPIRealtimeProvider to external server_test tests.
func AdaptSPIRealtimeForTest(p spirealtime.Provider) realtime.Opener {
	return adaptSPIRealtimeProvider(p)
}
