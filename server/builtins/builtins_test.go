package builtins

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spikms "github.com/ruipengliu/yanshi/spi/kms"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	spisecrets "github.com/ruipengliu/yanshi/spi/secrets"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestFileEnvSecretStoreUnifiedResolution(t *testing.T) {
	dir := t.TempDir()
	secret32 := "01234567890123456789012345678901"
	if err := os.WriteFile(filepath.Join(dir, "api_token"), []byte("tok-from-dir\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fileSecretPath := filepath.Join(dir, "explicit.secret")
	if err := os.WriteFile(fileSecretPath, []byte(secret32), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("YANSHI_TEST_ENV_SECRET", "env-val")

	raw := server.RawYAMLFromValue(FileEnvSecretsConfig{
		Dir:        dir,
		SessionKey: "file:" + fileSecretPath,
	}).AsRawConfig()
	store, err := fileEnvSecretsFactory(t.Context(), raw, spisecrets.BuildOptions{})
	if err != nil {
		t.Fatalf("fileEnvSecretsFactory: %v", err)
	}

	gotEnv, err := server.ResolveCredential(t.Context(), store, "env:YANSHI_TEST_ENV_SECRET", "")
	if err != nil || gotEnv != "env-val" {
		t.Fatalf("env ref = (%q, %v), want (env-val, nil)", gotEnv, err)
	}
	gotFile, err := server.ResolveCredential(t.Context(), store, "file:"+fileSecretPath, "")
	if err != nil || gotFile != secret32 {
		t.Fatalf("file ref = (%q, %v)", gotFile, err)
	}
	gotDir, err := server.ResolveCredential(t.Context(), store, "secret:api_token", "")
	if err != nil || gotDir != "tok-from-dir" {
		t.Fatalf("secret ref = (%q, %v), want (tok-from-dir, nil)", gotDir, err)
	}
	gotBare, err := store.Resolve(t.Context(), "api_token")
	if err != nil || string(gotBare) != "tok-from-dir" {
		t.Fatalf("bare name = (%q, %v), want (tok-from-dir, nil)", string(gotBare), err)
	}
	gotSess, err := store.SessionKeySecret(t.Context())
	if err != nil || string(gotSess) != secret32 {
		t.Fatalf("SessionKeySecret = (%q, %v)", string(gotSess), err)
	}
}

func TestFileEnvSessionKeySecretTrimsTrailingNewline(t *testing.T) {
	dir := t.TempDir()
	const secret32 = "01234567890123456789012345678901"
	fileWithLF := filepath.Join(dir, "session_key_lf")
	if err := os.WriteFile(fileWithLF, []byte(secret32+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "session_key"), []byte(secret32+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("YANSHI_SESSION_KEY_SECRET", secret32)

	envStore, err := fileEnvSecretsFactory(t.Context(), spi.EmptyRawConfig(), spisecrets.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fromEnv, err := envStore.SessionKeySecret(t.Context())
	if err != nil {
		t.Fatalf("env SessionKeySecret: %v", err)
	}

	fileStore, err := fileEnvSecretsFactory(t.Context(), server.RawYAMLFromValue(FileEnvSecretsConfig{
		SessionKey: "file:" + fileWithLF,
	}).AsRawConfig(), spisecrets.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fromFile, err := fileStore.SessionKeySecret(t.Context())
	if err != nil {
		t.Fatalf("file SessionKeySecret: %v", err)
	}

	dirStore, err := fileEnvSecretsFactory(t.Context(), server.RawYAMLFromValue(FileEnvSecretsConfig{
		Dir:        dir,
		SessionKey: "secret:session_key",
	}).AsRawConfig(), spisecrets.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fromDir, err := dirStore.SessionKeySecret(t.Context())
	if err != nil {
		t.Fatalf("dir SessionKeySecret: %v", err)
	}

	if !bytes.Equal(fromEnv, fromFile) || !bytes.Equal(fromEnv, fromDir) {
		t.Fatalf("SessionKeySecret mismatch: env=%q file=%q dir=%q", fromEnv, fromFile, fromDir)
	}
}

func TestPEMFilesKMSUnifiedDirRoleIsolation(t *testing.T) {
	root := t.TempDir()
	approvalDir := filepath.Join(root, "approval")
	if err := os.MkdirAll(approvalDir, 0o750); err != nil {
		t.Fatal(err)
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(approvalDir, "acme.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}

	raw := server.RawYAMLFromValue(PEMKMSConfig{Dir: root}).AsRawConfig()
	km, err := pemFilesKMSFactory(t.Context(), raw, spikms.BuildOptions{
		Roles: map[spi.Role]bool{spi.RoleGateway: true},
	})
	if err != nil {
		t.Fatalf("pemFilesKMSFactory gateway: %v", err)
	}
	if !km.CanSign(spikms.PurposeApprovalProof, "acme") {
		t.Fatal("expected gateway to sign approval proofs from {dir}/approval")
	}
	if km.HasKeys(spikms.PurposeExecutionProof) {
		t.Fatal("missing {dir}/execution must result in no execution keys")
	}
}

func TestQueueAdmissionFactoryImplementsQueueLimiter(t *testing.T) {
	ctrl, err := queueAdmissionFactory(t.Context(), server.RawYAMLFromValue(QueueAdmissionConfig{
		MaxReady:         server.IntPtr(100),
		MaxActivePerUser: server.IntPtr(5),
		MaxWait:          "10s",
	}).AsRawConfig(), spipolicy.BuildOptions{
		Production: true,
		Roles:      map[spi.Role]bool{spi.RoleGateway: true},
		QueueDepths: func(context.Context) ([]storage.WorkDepth, error) {
			return []storage.WorkDepth{{
				Class:      storage.WorkClass{BusinessLine: "bl", Priority: storage.PriorityInteractive},
				Ready:      1,
				OldestWait: 20 * time.Second,
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("queueAdmissionFactory: %v", err)
	}
	ql, ok := ctrl.(spipolicy.QueueLimiter)
	if !ok {
		t.Fatal("queue admission controller must implement spi/policy.QueueLimiter")
	}
	if mr, ma := ql.QueueLimits(); mr != 100 || ma != 5 {
		t.Fatalf("QueueLimits() = (%d, %d), want (100, 5)", mr, ma)
	}
	if err := ctrl.Admit(t.Context(), spipolicy.AdmissionRequest{
		Tenant: spi.TenantContext{BusinessLine: "bl", EndUser: "u1"},
	}); err == nil {
		t.Fatal("expected overloaded admission rejection when OldestWait > MaxWait")
	}
}
