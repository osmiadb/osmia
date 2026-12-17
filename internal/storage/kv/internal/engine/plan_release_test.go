//go:build !osmiatest

package engine

import "testing"

// quickChecks does nothing in the release build, whose checks after each
// step read no key of the state. In the test-only build, it turns off the
// checks that read each key of the state.
func quickChecks(*testing.T) {}
