//go:build !osmiatest

package checkpointer

import "context"

type faultHooks struct{}

func (faultHooks) waitIfHeld(context.Context) error { return nil }
func (faultHooks) onAfterCut()                      {}
