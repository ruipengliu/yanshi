package yanshiv1

import (
	"errors"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
)

// MandatoryRule validates a single cloned MandatoryConstraint for a registered (kind, version).
type MandatoryRule func(*MandatoryConstraint) bool

type mandatoryKey struct {
	kind    string
	version uint32
}

// MandatoryRegistry maps typed (kind, version) pairs to validation rules for MandatoryConstraint.
// It is safe for concurrent use and fails closed on nil receivers, missing fields, or unregistered pairs.
type MandatoryRegistry struct {
	mu    sync.RWMutex
	rules map[mandatoryKey]MandatoryRule
}

// NewMandatoryRegistry returns an empty MandatoryRegistry.
func NewMandatoryRegistry() *MandatoryRegistry {
	return &MandatoryRegistry{rules: make(map[mandatoryKey]MandatoryRule)}
}

// Register binds a validation rule to (kind, version). It rejects empty or whitespace-padded kinds,
// version 0, nil rules, and duplicate (kind, version) registrations.
func (r *MandatoryRegistry) Register(kind string, version uint32, rule MandatoryRule) error {
	if r == nil {
		return errors.New("mandatory registry: nil receiver")
	}
	if kind == "" || strings.TrimSpace(kind) != kind {
		return errors.New("mandatory registry: kind must be nonempty without surrounding whitespace")
	}
	if version == 0 {
		return errors.New("mandatory registry: version must be nonzero")
	}
	if rule == nil {
		return errors.New("mandatory registry: rule must be non-nil")
	}
	key := mandatoryKey{kind: kind, version: version}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rules == nil {
		r.rules = make(map[mandatoryKey]MandatoryRule)
	}
	if _, exists := r.rules[key]; exists {
		return errors.New("mandatory registry: duplicate kind and version")
	}
	r.rules[key] = rule
	return nil
}

// RegisterBytes is a convenience wrapper around Register that validates constraint raw value bytes.
func (r *MandatoryRegistry) RegisterBytes(kind string, version uint32, check func([]byte) bool) error {
	if check == nil {
		return errors.New("mandatory registry: rule must be non-nil")
	}
	return r.Register(kind, version, func(c *MandatoryConstraint) bool {
		return check(c.GetValue())
	})
}

// Accepts reports whether c matches a registered (kind, version) rule.
// An independent clone of c is passed to the registered rule.
func (r *MandatoryRegistry) Accepts(c *MandatoryConstraint) bool {
	if r == nil || c == nil || c.GetKind() == "" || c.GetVersion() == 0 {
		return false
	}
	key := mandatoryKey{kind: c.GetKind(), version: c.GetVersion()}
	r.mu.RLock()
	rule := r.rules[key]
	r.mu.RUnlock()
	if rule == nil {
		return false
	}
	return rule(proto.CloneOf(c))
}

// Validator adapts the registry to MandatoryValidator.
func (r *MandatoryRegistry) Validator() MandatoryValidator {
	return r.Accepts
}

// ComposeMandatory returns a MandatoryValidator that accepts a constraint if any non-nil validator
// in validators accepts it. An empty or all-nil list fails closed.
func ComposeMandatory(validators ...MandatoryValidator) MandatoryValidator {
	copied := make([]MandatoryValidator, 0, len(validators))
	for _, v := range validators {
		if v != nil {
			copied = append(copied, v)
		}
	}
	if len(copied) == 0 {
		return nil
	}
	return func(c *MandatoryConstraint) bool {
		for _, v := range copied {
			if v.Accepts(c) {
				return true
			}
		}
		return false
	}
}
