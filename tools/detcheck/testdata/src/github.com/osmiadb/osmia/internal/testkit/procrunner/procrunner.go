package procrunner

import (
	"context"
	"time"
)

func Wait(ctx context.Context) {
	t := time.NewTimer(time.Millisecond)
	t.Stop()
	_, cancel := context.WithTimeout(ctx, time.Millisecond)
	cancel()
	//detcheck:allow the goroutine waits for the process
	go func() {}()
	for range map[string]int{} { // want `a test helper ranges over a map`
	}
}
