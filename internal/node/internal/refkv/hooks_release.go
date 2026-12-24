//go:build !osmiatest

package refkv

import "github.com/osmiadb/osmia/internal/format/logentry"

// faultHooks carries no state in release builds.
type faultHooks struct{}

func (h *faultHooks) onBeforePublish(Root) {}

func (h *faultHooks) onBeforeHistoryAdd(logentry.LSN) {}
