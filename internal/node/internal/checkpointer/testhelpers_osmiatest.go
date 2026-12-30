//go:build osmiatest

package checkpointer

import (
	"time"

	"github.com/osmiadb/osmia/internal/opt"
)

// Due returns the executor elapsed reading at which the next time-driven
// checkpoint is due, or None while no uncheckpointed entry waits.
func (c *Checkpointer) Due() opt.Val[time.Duration] { return c.due() }
