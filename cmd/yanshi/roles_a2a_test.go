package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestStandaloneA2AOnlyReadsRoleConfiguration(t *testing.T) {
	t.Setenv("YANSHI_ADAPTER_TOKEN", "")
	dir := t.TempDir()
	err := serve([]string{"-roles", "adapter", "-mcp", dir, "-a2a-config", filepath.Join(dir, "registration.json"),
		"-providers", filepath.Join(dir, "unavailable.yaml"), "-model-concurrency", "-1"})
	if err == nil || err.Error() != "A2A requires YANSHI_ADAPTER_TOKEN" {
		t.Fatalf("独立适配器不应依赖模型或内核配置，err=%v", err)
	}
}

func TestInvalidA2ARegistrationsRejectedBeforeOpeningStores(t *testing.T) {
	for name, body := range map[string]string{
		"duplicate-destination": `[{"endpoint":"one","Endpoint":"two"}]`,
		"duplicate-capability":  `[{"spec":{"capability_id":"a","capability_id":"b"}}]`,
		"misnamed":              `[{"callbacktoken":"private"}]`,
		"trailing":              `[]{}`,
		"oversize":              "[]" + strings.Repeat(" ", (1<<20)-2) + "{}",
		"null":                  "null",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := readA2ARegistrations(strings.NewReader(body))
			if err == nil || err.Error() != "invalid A2A registrations" {
				t.Fatalf("登记文件未被拒绝，err=%v", err)
			}
		})
	}
}

func TestReadA2ARegistrationAtLimit(t *testing.T) {
	const one = `[{"Endpoint":"https://example.invalid","callback_token":"private","spec":{"capability_id":"demo","idempotency_mode":1,"allowed_data_labels":["public"]}}]`
	entries, err := readA2ARegistrations(strings.NewReader(one + strings.Repeat(" ", (1<<20)-len(one))))
	if err != nil || len(entries) != 1 || entries[0].Spec.GetCapabilityId() != "demo" || entries[0].CallbackToken != "private" || entries[0].Endpoint == "" {
		t.Fatalf("合法登记未能完整读取，err=%v", err)
	}
}
