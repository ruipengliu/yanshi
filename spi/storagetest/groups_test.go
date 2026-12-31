package storagetest_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/spi"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestCoreStoresRoleRequirements(t *testing.T) {
	backend, err := storagetest.NewFakeProvider().Open(t.Context(), spi.EmptyRawConfig(), storage.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = backend.Close() }()
	full := backend.CoreStores()
	janitor := map[spi.Role]bool{spi.RoleJanitor: true}
	worker := map[spi.Role]bool{spi.RoleWorker: true}
	if err := full.ValidateForRoles(true, janitor); err != nil {
		t.Fatal(err)
	}
	for name, omit := range map[string]func(*storage.CoreStores){
		"Log":          func(c *storage.CoreStores) { c.Log = nil },
		"Waking":       func(c *storage.CoreStores) { c.Waking = nil },
		"SessionTx":    func(c *storage.CoreStores) { c.SessionTx = nil },
		"Effects":      func(c *storage.CoreStores) { c.Effects = nil },
		"Proposals":    func(c *storage.CoreStores) { c.Proposals = nil },
		"Deletions":    func(c *storage.CoreStores) { c.Deletions = nil },
		"Queue":        func(c *storage.CoreStores) { c.Queue = nil },
		"Index":        func(c *storage.CoreStores) { c.Index = nil },
		"ArtifactMeta": func(c *storage.CoreStores) { c.ArtifactMeta = nil },
		"Outbox":       func(c *storage.CoreStores) { c.Outbox = nil },
		"Nodes":        func(c *storage.CoreStores) { c.Nodes = nil },
		"Inbox":        func(c *storage.CoreStores) { c.Inbox = nil },
		"InputIndex":   func(c *storage.CoreStores) { c.InputIndex = nil },
		"Interactions": func(c *storage.CoreStores) { c.Interactions = nil },
		"JanitorQueue": func(c *storage.CoreStores) { c.JanitorQueue = nil },
	} {
		t.Run(name, func(t *testing.T) {
			c := full
			omit(&c)
			err := c.ValidateForRoles(true, janitor)
			if !errors.Is(err, storage.ErrInvalid) || !strings.Contains(err.Error(), "CoreStores."+name) {
				t.Fatalf("missing %s: %v", name, err)
			}
			optional := name == "InputIndex" || name == "Interactions" || name == "JanitorQueue"
			if err := c.ValidateForRoles(false, janitor); (err == nil) != optional {
				t.Fatalf("development janitor: %v", err)
			}
			if err := c.ValidateForRoles(true, worker); (err == nil) != (name == "JanitorQueue") {
				t.Fatalf("production worker: %v", err)
			}
		})
	}
	c := full
	c.Nodes, c.Inbox, c.Snapshots, c.Archives = nil, nil, nil, nil
	if err := c.ValidateForRoles(true, janitor); err != nil {
		t.Fatal(err)
	}
	c.Log = (*storagetest.FakeBackend)(nil)
	if err := c.ValidateForRoles(false, nil); !errors.Is(err, storage.ErrInvalid) {
		t.Fatalf("typed nil log: %v", err)
	}
}
