package engine

import "sync"

// stepGate serializes background steps and Close for one Engine, coordinates
// concurrent value-file liveness scans that run without holding mu, and owns
// the byte/file summary of the last completed step.
//
// Lock order: Engine.writeMu -> owner lock around Insert -> stepGate.mu ->
// spillGate.mu -> versionState.mu -> pinPool.mu / memPool.mu.
// stepGate runs no caller closure while holding mu.
type stepGate struct {
	mu sync.Mutex
	// valueScan is non-nil while the rewrite of a value file checks the
	// liveness of its values without mu. The rewrite closes it, and sets it
	// to nil, when it holds mu again. Another rewrite of a value file and
	// Close wait for it.
	valueScan chan struct{}
	// done is what the last step read and wrote.
	done stepBytes
}

func (g *stepGate) lock()         { g.mu.Lock() }
func (g *stepGate) tryLock() bool { return g.mu.TryLock() }
func (g *stepGate) unlock()       { g.mu.Unlock() }

// valueScanActive reports whether a value-file liveness scan currently runs
// without holding mu. The caller holds mu.
func (g *stepGate) valueScanActive() bool { return g.valueScan != nil }

// waitValueScan waits until the active value-file liveness scan retakes mu
// and ends. The caller holds mu, and holds it again when waitValueScan
// returns.
func (g *stepGate) waitValueScan() {
	ch := g.valueScan
	g.mu.Unlock()
	<-ch
	g.mu.Lock()
}

// beginValueScan marks a value-file liveness scan active and releases mu so
// other steps may run during the scan. The caller holds mu.
func (g *stepGate) beginValueScan() {
	g.valueScan = make(chan struct{})
	stepRuns(StepNone)
	g.mu.Unlock()
}

// endValueScan retakes mu, closes the active value-file liveness scan channel,
// and clears it. The caller holds mu when endValueScan returns.
func (g *stepGate) endValueScan() {
	g.mu.Lock()
	stepRuns(StepRewriteValue)
	close(g.valueScan)
	g.valueScan = nil
}

// resetDone clears the last step's read/written counts. The caller holds mu.
func (g *stepGate) resetDone() { g.done = stepBytes{} }

// setDone records the last step's read/written counts. The caller holds mu.
func (g *stepGate) setDone(d stepBytes) { g.done = d }

// lastDone returns the last step's read/written counts. The caller holds mu.
func (g *stepGate) lastDone() stepBytes { return g.done }
