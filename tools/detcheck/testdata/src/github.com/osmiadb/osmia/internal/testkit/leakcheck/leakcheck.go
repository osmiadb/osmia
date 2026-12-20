package leakcheck

import "time"

func Wait() {
	start := time.Now()
	time.Sleep(time.Millisecond)
	_ = time.Since(start)
}
