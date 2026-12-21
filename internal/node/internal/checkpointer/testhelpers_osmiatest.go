//go:build osmiatest

package checkpointer

import "time"

// Due returns the time at which the next time-driven checkpoint is due, or the
// zero time while no uncheckpointed entry waits.
func (c *Checkpointer) Due() time.Time { return c.due() }
