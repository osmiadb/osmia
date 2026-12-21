//go:build !osmiatest

package refkv

// faultHooks carries no state in release builds.
type faultHooks struct{}

func (h *faultHooks) onBeforePublish(Root) {}
