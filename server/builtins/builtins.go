// Package builtins registers Yanshi's open-source default Profiles, local file
// ConfigSource, and built-in infrastructure/governance strategy descriptors.
package builtins

import "github.com/ruipengliu/yanshi/server"

// RegisterAll registers all built-in Profiles ("local", "selfhost"), the "file"
// config source, and all built-in strategy descriptors into reg.
func RegisterAll(reg *server.Registry) {
	reg.MustRegisterProfile(LocalProfile())
	reg.MustRegisterProfile(SelfHostProfile())
	reg.MustRegisterConfigSource("file", FileSourceFactory)
	reg.MustRegisterHTTPExtension("console", devConsoleExtension)
	registerBuiltinStrategies(reg)
}
