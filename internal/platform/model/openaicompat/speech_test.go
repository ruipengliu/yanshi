package openaicompat

import (
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func testWAV(pcm []byte, rate int) []byte {
	b := make([]byte, 44+len(pcm))
	copy(b[0:], "RIFF")
	binary.LittleEndian.PutUint32(b[4:], uint32(36+len(pcm)))
	copy(b[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(b[16:], 16)
	binary.LittleEndian.PutUint16(b[20:], 1)
	binary.LittleEndian.PutUint16(b[22:], 1)
	binary.LittleEndian.PutUint32(b[24:], uint32(rate))
	binary.LittleEndian.PutUint32(b[28:], uint32(rate*2))
	binary.LittleEndian.PutUint16(b[32:], 2)
	binary.LittleEndian.PutUint16(b[34:], 16)
	copy(b[36:], "data")
	binary.LittleEndian.PutUint32(b[40:], uint32(len(pcm)))
	copy(b[44:], pcm)
	return b
}

func TestSpeechProviderRecognizeAndSynthesize(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/audio/transcriptions":
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				http.Error(w, "bad multipart", http.StatusBadRequest)
				return
			}
			if r.FormValue("model") != "whisper-1" {
				http.Error(w, "bad model", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"text": " hello world ", "duration": 1.5})
		case "/v1/audio/speech":
			var req map[string]string
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["model"] != "tts-1" || req["voice"] != "nova" {
				http.Error(w, "bad tts req", http.StatusBadRequest)
				return
			}
			_, _ = w.Write(testWAV([]byte{1, 2, 3, 4}, 16000))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	sp := &SpeechProvider{
		ASRBaseURL: srv.URL + "/v1", ASRAPIKey: "sk-test", ASRModel: "whisper-1",
		TTSBaseURL: srv.URL + "/v1", TTSAPIKey: "sk-test", TTSModel: "tts-1", TTSVoice: "nova",
		Client: srv.Client(),
	}
	text, dur, err := sp.Recognize(t.Context(), testWAV(make([]byte, 32000), 16000))
	if err != nil || text != "hello world" || dur != 1500*time.Millisecond {
		t.Fatalf("Recognize = (%q, %v, %v)", text, dur, err)
	}
	pcm, rate, err := sp.Synthesize(t.Context(), "hi")
	if err != nil || rate != 16000 || len(pcm) != 4 {
		t.Fatalf("Synthesize = (%x, %d, %v)", pcm, rate, err)
	}
}
