//go:build !osmiatest

package colbuild

import "github.com/osmiadb/osmia/internal/format/ids"

// faultHooks carries no state in release builds.
type faultHooks struct{}

func (h *faultHooks) onAfterBuild(ids.ShardID) {}
func (h *faultHooks) onBeforeView(ids.ShardID) {}
