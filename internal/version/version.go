package version

import (
	"fmt"
	"runtime/debug"
	"strings"
)

var (
	// Version is the semantic version injected at build time via -ldflags.
	Version = "dev"
	// Commit is the short git commit hash injected at build time via -ldflags.
	Commit = ""
)

// ShortCommit returns the embedded short commit hash, falling back to Go VCS
// build info or "unknown" when unavailable.
func ShortCommit() string {
	c := strings.TrimSpace(Commit)
	if c != "" {
		if len(c) > 12 {
			return c[:7]
		}
		return c
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" && s.Value != "" {
				if len(s.Value) > 7 {
					return s.Value[:7]
				}
				return s.Value
			}
		}
	}
	return "unknown"
}

// String returns the formatted version and short commit hash.
func String() string {
	return fmt.Sprintf("%s (%s)", Version, ShortCommit())
}
