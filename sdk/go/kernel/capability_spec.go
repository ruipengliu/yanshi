package kernel

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

// CapabilityBinding describes the recipient, resource, safety projection fields,
// and optional data labels derived from typed capability parameters.
type CapabilityBinding struct {
	Recipient    string
	Resource     string
	Texts        []string
	ArtifactRefs []string
	ExternalURLs []string
	DataLabels   []string
}

// CapabilitySpec binds a capability identifier, optional default version, and a
// pure projection-derivation function to typed parameter struct P so callers
// never hand-craft SafetyProjection separately from capability parameters.
type CapabilitySpec[P any] struct {
	capabilityID   string
	defaultVersion string
	bind           func(P) (CapabilityBinding, error)
}

// DefineCapability constructs a typed CapabilitySpec that automatically derives
// canonical RFC 8785 JCS params_json, payload_sha256, and SafetyProjection.
// Passing an empty defaultVersion requires callers to resolve the advertised
// version from DecideRequest via IntentFor or pass it explicitly to IntentWithVersion.
func DefineCapability[P any](capabilityID, defaultVersion string, bind func(P) (CapabilityBinding, error)) CapabilitySpec[P] {
	return CapabilitySpec[P]{
		capabilityID:   capabilityID,
		defaultVersion: defaultVersion,
		bind:           bind,
	}
}

// CapabilityID returns the configured capability identifier.
func (s CapabilitySpec[P]) CapabilityID() string { return s.capabilityID }

// DefaultVersion returns the configured default capability version, if any.
func (s CapabilitySpec[P]) DefaultVersion() string { return s.defaultVersion }

// Intent builds an EFFECT_KIND_CAPABILITY intent using the spec's default version.
func (s CapabilitySpec[P]) Intent(intentID string, params P) (*v1.EffectIntent, error) {
	return s.IntentWithVersion(intentID, s.defaultVersion, params)
}

// IntentFor builds an EFFECT_KIND_CAPABILITY intent using the version advertised
// in req (or the spec's default version when req omits the capability).
// If both are non-empty and disagree, IntentFor fails closed.
func (s CapabilitySpec[P]) IntentFor(req *v1.DecideRequest, intentID string, params P) (*v1.EffectIntent, error) {
	advertised := CapabilityVersion(req, s.capabilityID)
	version := s.defaultVersion
	if advertised != "" {
		if version != "" && advertised != version {
			return nil, fmt.Errorf("sdk/go/kernel: capability %q version mismatch: advertised %q != default %q", s.capabilityID, advertised, version)
		}
		version = advertised
	}
	return s.IntentWithVersion(intentID, version, params)
}

// IntentWithVersion builds an EFFECT_KIND_CAPABILITY intent with an explicit version,
// failing closed if identifiers, recipient, or JSON-object params are missing or invalid.
func (s CapabilitySpec[P]) IntentWithVersion(intentID, version string, params P) (*v1.EffectIntent, error) {
	if intentID == "" || s.capabilityID == "" || version == "" || s.bind == nil {
		return nil, errors.New("sdk/go/kernel: CapabilitySpec requires intentID, capabilityID, version, and bind function")
	}
	binding, err := s.bind(params)
	if err != nil {
		return nil, err
	}
	if binding.Recipient == "" {
		return nil, fmt.Errorf("sdk/go/kernel: capability %q binding requires recipient", s.capabilityID)
	}
	raw, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return nil, fmt.Errorf("sdk/go/kernel: capability %q params must encode as a JSON object", s.capabilityID)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(canonical)
	intent := &v1.EffectIntent{
		IntentId:          intentID,
		Kind:              v1.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId:      s.capabilityID,
		CapabilityVersion: version,
		Recipient:         binding.Recipient,
		Resource:          binding.Resource,
		ParamsJson:        canonical,
		SafetyProjection: &v1.SafetyProjection{
			Recipient:     binding.Recipient,
			PayloadSha256: hex.EncodeToString(sum[:]),
			Texts:         slices.Clone(binding.Texts),
			ArtifactRefs:  slices.Clone(binding.ArtifactRefs),
			ExternalUrls:  slices.Clone(binding.ExternalURLs),
		},
		ArtifactRefs: slices.Clone(binding.ArtifactRefs),
		DataLabels:   slices.Clone(binding.DataLabels),
	}
	return intent, nil
}
