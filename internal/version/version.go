// Package version gives the version of this build, and the level of the
// features that clients can use.
//
// A release binary receives its version either at link time through -ldflags
// or from the Go module build metadata stamped when "go install" builds a
// released module version (such as v0.1.0 or v1.2.0) from a module zip. Any
// other build, including local VCS builds and pseudo-version builds, reports
// "0.0.0".
//
// # Names for errors and logs
//
// Version implements dberr.Named. Its string field is unexported and Current
// reads only link-time or module build metadata, so no external package can
// construct a Version holding user data.
package version

import (
	"runtime"
	"runtime/debug"
	"strings"
	"unicode"
)

// version is the version of a release build set at link time with
//
//	-ldflags "-X github.com/osmiadb/osmia/internal/version.version=<version>"
//
// Builds without that linker flag leave it empty.
var version string

// unreleased is the version of a build that is not a release build.
const unreleased = "0.0.0"

// String returns the SemVer version of this build without a leading "v" (for
// example "1.2.0"), or "0.0.0" when the binary is not a release build.
func String() string {
	return resolveVersion(version, debug.ReadBuildInfo)
}

// Version is the version of this build for errors and logs.
type Version struct {
	s string
}

// Current returns the Version of this build.
func Current() Version { return Version{s: String()} }

// String returns the version text.
func (v Version) String() string { return v.s }

// IdentName returns the version text for errors and logs.
func (v Version) IdentName() string { return v.s }

func resolveVersion(linked string, readInfo func() (*debug.BuildInfo, bool)) string {
	if linked != "" {
		return linked
	}
	info, ok := readInfo()
	if !ok || info == nil || info.Main.Sum == "" {
		return unreleased
	}
	if v, ok := parseReleaseTag(info.Main.Version); ok {
		return v
	}
	return unreleased
}

// parseReleaseTag parses a canonical release module tag of the form
// v0.MINOR.PATCH or v1.MINOR.PATCH (excluding v0.0.0) and returns the version
// without its leading "v". Pseudo-versions, pre-release suffixes, and +dirty
// or +incompatible metadata return false.
func parseReleaseTag(tag string) (string, bool) {
	v, ok := strings.CutPrefix(tag, "v")
	if !ok || v == unreleased {
		return "", false
	}
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return "", false
	}
	for _, p := range parts {
		if p == "" || (len(p) > 1 && p[0] == '0') {
			return "", false
		}
		for i := range len(p) {
			if p[i] < '0' || p[i] > '9' {
				return "", false
			}
		}
	}
	if parts[0] != "0" && parts[0] != "1" {
		return "", false
	}
	return v, true
}

// FeatureLevel returns the level of the finalized features. It returns 0,
// because this build has no finalized features.
func FeatureLevel() uint32 { return 0 }

// FormatVersion returns the version of the disk format of this build. The
// disk format is the encoding of the WAL, the snapshot, and the KV. A change
// that only adds fields to the encoding keeps the version, because a build
// without the fields skips them.
func FormatVersion() uint64 { return 1 }

// unknownCommit is the commit of a build that has no information of the
// version control system.
const unknownCommit = "unknown"

// Commit returns the commit from which the binary was built, as the Go
// toolchain records it at build time. It returns "unknown" when the build
// has no record of the commit, as in a build outside a Git repository.
func Commit() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return unknownCommit
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return s.Value
		}
	}
	return unknownCommit
}

// GoVersion returns the version of Go that built the binary, such as
// "go1.26.1". The version of Go decides the version of the Unicode data.
func GoVersion() string { return runtime.Version() }

// UnicodeVersion returns the version of the Unicode data that the binary
// carries, such as "17.0.0". The functions of SQL that use Unicode data,
// such as lower and upper, use the tables of the package unicode, so the
// version of Go decides it.
func UnicodeVersion() string { return unicode.Version }
