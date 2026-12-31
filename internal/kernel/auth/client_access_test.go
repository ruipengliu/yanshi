package auth

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadDirStrictKnownFieldsAndClientRoutes(t *testing.T) {
	dir := t.TempDir()
	k, err := GenerateDevKey("demo", "demo-1")
	if err != nil {
		t.Fatal(err)
	}
	pub, err := k.Public()
	if err != nil {
		t.Fatal(err)
	}
	validYAML := "name: demo\nsession_creation_service_only: true\nclient_routes:\n  allow:\n    - sessions.read\n    - sessions.input\nkeys:\n  - kid: " + pub.Keys[0].KID + "\n    alg: EdDSA\n    public_key: |\n"
	for _, line := range strings.Split(strings.TrimSpace(pub.Keys[0].PublicKey), "\n") {
		validYAML += "      " + line + "\n"
	}
	if err := os.WriteFile(filepath.Join(dir, "demo.yaml"), []byte(validYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	lines, err := LoadDir(dir)
	if err != nil || len(lines) != 1 || !lines[0].SessionCreationServiceOnly || len(lines[0].ClientRoutes.Allow) != 2 {
		t.Fatalf("LoadDir valid = %+v, err=%v", lines, err)
	}

	// 未知字段必须报错，防止拼写错误在滚动升级或配置变更时静默降级放行。
	badUnknown := validYAML + "unknown_security_flag: true\n"
	if err := os.WriteFile(filepath.Join(dir, "bad.yaml"), []byte(badUnknown), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDir(dir); err == nil {
		t.Fatal("LoadDir accepted unknown YAML field")
	}
	_ = os.Remove(filepath.Join(dir, "bad.yaml"))

	// 未知路由组名必须报错。
	badRoute := "name: badroute\nclient_routes:\n  allow:\n    - sessions.unknown_group\n"
	if err := os.WriteFile(filepath.Join(dir, "badroute.yaml"), []byte(badRoute), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDir(dir); err == nil {
		t.Fatal("LoadDir accepted unknown client_routes group")
	}
}

func TestClientAccessPolicy(t *testing.T) {
	access, err := NewClientAccess([]BusinessLine{
		{
			Name:                       "restricted",
			SessionCreationServiceOnly: true,
			ClientRoutes:               ClientRouteSettings{Allow: []string{RouteSessionsRead, RouteSessionsCreate}},
		},
		{
			Name:         "deny_all",
			ClientRoutes: ClientRouteSettings{Allow: []string{}},
		},
		{
			Name: "legacy",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	userRestricted := Principal{BusinessLine: "restricted", EndUser: "u1"}
	if access.AllowsSessionCreation(userRestricted) {
		t.Fatal("SessionCreationServiceOnly must override sessions.create in client_routes.allow")
	}
	if !access.AllowsRoute(userRestricted, RouteSessionsRead) || access.AllowsRoute(userRestricted, RouteSessionsInput) {
		t.Fatal("unexpected route decision for restricted line")
	}

	svcRestricted := Principal{BusinessLine: "restricted"}
	if !access.AllowsSessionCreation(svcRestricted) || !access.AllowsRoute(svcRestricted, RouteSessionsInput) {
		t.Fatal("service token must bypass client route restrictions")
	}

	userDenyAll := Principal{BusinessLine: "deny_all", EndUser: "u1"}
	if access.AllowsSessionCreation(userDenyAll) || access.AllowsRoute(userDenyAll, RouteSessionsRead) {
		t.Fatal("empty allow list must deny all client routes")
	}

	userLegacy := Principal{BusinessLine: "legacy", EndUser: "u1"}
	if !access.AllowsSessionCreation(userLegacy) || !access.AllowsRoute(userLegacy, RouteSessionsInput) {
		t.Fatal("nil allow list must remain backward compatible")
	}

	userGhost := Principal{BusinessLine: "ghost", EndUser: "u1"}
	if access.AllowsSessionCreation(userGhost) || access.AllowsRoute(userGhost, RouteSessionsRead) {
		t.Fatal("unknown business line must fail-closed")
	}

	unrestricted := Principal{Unrestricted: true}
	if !access.AllowsSessionCreation(unrestricted) || !access.AllowsRoute(unrestricted, RouteSessionsInput) {
		t.Fatal("unrestricted mode must be allowed")
	}
}
