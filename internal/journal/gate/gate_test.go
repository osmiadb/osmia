package gate_test

import (
	"math"
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

type opKind uint8

const (
	opTake opKind = iota
	opApply
	opFree
	opPress
	opClose
)

func (k opKind) String() string {
	switch k {
	case opTake:
		return "take"
	case opApply:
		return "apply"
	case opFree:
		return "free"
	case opPress:
		return "press"
	case opClose:
		return "close"
	default:
		return "unknown"
	}
}

func allPermutations(ops []opKind) [][]opKind {
	if len(ops) == 1 {
		return [][]opKind{{ops[0]}}
	}
	var out [][]opKind
	for i, op := range ops {
		rest := make([]opKind, 0, len(ops)-1)
		rest = append(rest, ops[:i]...)
		rest = append(rest, ops[i+1:]...)
		for _, tail := range allPermutations(rest) {
			perm := make([]opKind, 0, len(ops))
			perm = append(perm, op)
			perm = append(perm, tail...)
			out = append(out, perm)
		}
	}
	return out
}

func TestEntryBytes(t *testing.T) {
	for _, n := range []int{0, 1, 15, 16, 17, 1024} {
		got := gate.EntryBytes(make([]byte, n))
		want := int64(16 + n)
		if got != want {
			t.Errorf("EntryBytes(len=%d) = %d, want %d", n, got, want)
		}
	}
}

func TestGateExhaustiveOrders(t *testing.T) {
	const (
		limit    = int64(100)
		entryLen = int64(60)
	)
	baseOps := []opKind{opTake, opApply, opFree, opPress, opClose}
	perms := allPermutations(baseOps)

	for _, tc := range []struct {
		name      string
		walLimit  opt.Val[int64]
		memLimit  opt.Val[int64]
		seed      int64
		preTake   int64
		applyAmt  int64
		freeAmt   int64
		preReject bool
	}{
		{
			name:     "unlimited",
			walLimit: opt.None[int64](),
			memLimit: opt.None[int64](),
			preTake:  limit,
			applyAmt: limit,
			freeAmt:  limit,
		},
		{
			name:      "wal_full",
			walLimit:  opt.Some(limit),
			memLimit:  opt.None[int64](),
			preTake:   limit,
			applyAmt:  limit,
			freeAmt:   limit,
			preReject: true,
		},
		{
			name:      "mem_full",
			walLimit:  opt.None[int64](),
			memLimit:  opt.Some(limit),
			preTake:   limit,
			applyAmt:  limit,
			freeAmt:   limit,
			preReject: true,
		},
		{
			name:      "both_full",
			walLimit:  opt.Some(limit),
			memLimit:  opt.Some(limit),
			preTake:   limit,
			applyAmt:  limit,
			freeAmt:   limit,
			preReject: true,
		},
		{
			name:      "seeded_wal_full",
			walLimit:  opt.Some(limit),
			memLimit:  opt.Some(limit),
			seed:      limit,
			applyAmt:  0,
			freeAmt:   limit,
			preReject: true,
		},
		{
			name:      "seeded_plus_take_both_full",
			walLimit:  opt.Some(limit),
			memLimit:  opt.Some(entryLen),
			seed:      limit - entryLen,
			preTake:   entryLen,
			applyAmt:  entryLen,
			freeAmt:   limit,
			preReject: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, perm := range perms {
				presses := 0
				var g *gate.Gate
				g = gate.New(gate.Config{
					WALLimit: tc.walLimit,
					MemLimit: tc.memLimit,
					OnPress: func() {
						// Must not hold Gate.mu when invoking OnPress.
						_ = g.WALBytes()
						presses++
					},
				})
				if tc.seed > 0 {
					g.Seed(tc.seed)
				}
				wantWAL := tc.seed
				wantUnapplied := int64(0)
				wantClosed := false
				wantPresses := 0
				var openCh <-chan struct{}

				if tc.preTake > 0 {
					if full, ok := g.Take(tc.preTake).Get(); ok {
						t.Fatalf("perm %v: preTake(%d) unexpectedly rejected: %+v", perm, tc.preTake, full)
					}
					wantWAL += tc.preTake
					wantUnapplied += tc.preTake
				}
				if tc.preReject {
					full, ok := g.Take(entryLen).Get()
					if !ok || full.Opened == nil {
						t.Fatalf("perm %v: preReject Take unexpectedly accepted", perm)
					}
					if isClosed(full.Opened) {
						t.Fatalf("perm %v: preReject channel already closed", perm)
					}
					openCh = full.Opened
				}

				modelFull := func() bool {
					if lim, ok := tc.walLimit.Get(); ok && wantWAL >= lim {
						return true
					}
					if lim, ok := tc.memLimit.Get(); ok && wantUnapplied >= lim {
						return true
					}
					return false
				}

				for step, op := range perm {
					switch op {
					case opTake:
						res := g.Take(entryLen)
						switch {
						case wantClosed:
							full, ok := res.Get()
							if !ok || !isClosed(full.Opened) {
								t.Fatalf("perm %v step %d (take after close): got %+v, want closed Full", perm, step, res)
							}
						case modelFull():
							full, ok := res.Get()
							if !ok || isClosed(full.Opened) {
								t.Fatalf("perm %v step %d (take while full): got %+v, want open Full", perm, step, res)
							}
							if openCh != nil && full.Opened != openCh {
								t.Fatalf("perm %v step %d: expected reuse of open channel", perm, step)
							}
							openCh = full.Opened
						default:
							if res.IsSome() {
								t.Fatalf("perm %v step %d (take with room): got %+v, want None", perm, step, res)
							}
							wantWAL += entryLen
							wantUnapplied += entryLen
						}
					case opApply:
						g.Applied(tc.applyAmt)
						wantUnapplied -= tc.applyAmt
						if openCh != nil && !modelFull() {
							if !isClosed(openCh) {
								t.Fatalf("perm %v step %d (apply): expected Opened to close", perm, step)
							}
							openCh = nil
						}
					case opFree:
						g.Free(tc.freeAmt)
						wantWAL -= tc.freeAmt
						if openCh != nil && !modelFull() {
							if !isClosed(openCh) {
								t.Fatalf("perm %v step %d (free): expected Opened to close", perm, step)
							}
							openCh = nil
						}
					case opPress:
						g.Press()
						if !wantClosed {
							wantPresses++
						}
					case opClose:
						g.Close()
						wantClosed = true
						if openCh != nil {
							if !isClosed(openCh) {
								t.Fatalf("perm %v step %d (close): expected Opened to close", perm, step)
							}
							openCh = nil
						}
					}

					if got := g.WALBytes(); got != wantWAL {
						t.Fatalf("perm %v step %d (%s): WALBytes = %d, want %d", perm, step, op, got, wantWAL)
					}
					if got := g.UnappliedBytes(); got != wantUnapplied {
						t.Fatalf("perm %v step %d (%s): UnappliedBytes = %d, want %d", perm, step, op, got, wantUnapplied)
					}
					if presses != wantPresses {
						t.Fatalf("perm %v step %d (%s): presses = %d, want %d", perm, step, op, presses, wantPresses)
					}
					if openCh != nil && isClosed(openCh) {
						t.Fatalf("perm %v step %d (%s): Opened closed while still full and open", perm, step, op)
					}
				}
				// Idempotent Close after every sequence.
				g.Close()
			}
		})
	}
}

func TestGateChannelLifecycleAndSingleEntryOverLimit(t *testing.T) {
	g := gate.New(gate.Config{WALLimit: opt.Some[int64](100)})
	if g.Take(60).IsSome() {
		t.Fatal("first take rejected")
	}
	// Still below limit (60 < 100), so a single entry crossing the limit passes.
	if g.Take(50).IsSome() {
		t.Fatal("entry crossing limit from below rejected")
	}
	f1, ok := g.Take(1).Get()
	if !ok || isClosed(f1.Opened) {
		t.Fatalf("take at 110 got %+v, want open Full", f1)
	}
	f2, ok := g.Take(1).Get()
	if !ok || f2.Opened != f1.Opened {
		t.Fatalf("second rejected take did not share Opened channel")
	}
	// Freeing to exactly the limit keeps Opened open.
	g.Free(10)
	if isClosed(f1.Opened) {
		t.Fatal("Opened closed at wal == limit")
	}
	// Freeing one more byte drops below limit and closes Opened.
	g.Free(1)
	if !isClosed(f1.Opened) {
		t.Fatal("Opened remained open at wal < limit")
	}
	// Next Take succeeds and pushes wal back to 100, then rejection returns a fresh channel.
	if g.Take(1).IsSome() {
		t.Fatal("take at 99 rejected")
	}
	f3, ok := g.Take(1).Get()
	if !ok || isClosed(f3.Opened) || f3.Opened == f1.Opened {
		t.Fatalf("re-rejected take returned stale or closed channel: %+v", f3)
	}
	g.Close()
	if !isClosed(f3.Opened) {
		t.Fatal("Close did not close Opened")
	}
	res := g.Take(1)
	if f4, ok := res.Get(); !ok || !isClosed(f4.Opened) {
		t.Fatalf("Take after Close got %+v, want closed Full", res)
	}
	if g.WALBytes() != 100 || g.UnappliedBytes() != 111 {
		t.Fatalf("Take after Close mutated counts: wal=%d unapplied=%d", g.WALBytes(), g.UnappliedBytes())
	}
}

func TestGateInvariantPanics(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func()
	}{
		{
			name: "non_positive_wal_limit",
			run:  func() { gate.New(gate.Config{WALLimit: opt.Some[int64](0)}) },
		},
		{
			name: "non_positive_mem_limit",
			run:  func() { gate.New(gate.Config{MemLimit: opt.Some[int64](-1)}) },
		},
		{
			name: "negative_seed",
			run:  func() { gate.New(gate.Config{}).Seed(-1) },
		},
		{
			name: "negative_take",
			run:  func() { gate.New(gate.Config{}).Take(-1) },
		},
		{
			name: "negative_applied",
			run:  func() { gate.New(gate.Config{}).Applied(-1) },
		},
		{
			name: "applied_exceeds_unapplied",
			run:  func() { gate.New(gate.Config{}).Applied(1) },
		},
		{
			name: "negative_free",
			run:  func() { gate.New(gate.Config{}).Free(-1) },
		},
		{
			name: "free_exceeds_wal",
			run:  func() { gate.New(gate.Config{}).Free(1) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("%s did not panic", tc.name)
				}
			}()
			tc.run()
		})
	}
}

func TestWALCapFromStartAndSetOnPress(t *testing.T) {
	if got, want := gate.WALCapFromStart(64<<20), int64(192<<20); got != want {
		t.Fatalf("WALCapFromStart(64 MiB) = %d, want %d", got, want)
	}
	for _, bad := range []int64{0, -1, math.MaxInt64/gate.WALCapFactor + 1} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("WALCapFromStart(%d) did not panic", bad)
				}
			}()
			gate.WALCapFromStart(bad)
		}()
	}
	var calls int
	g := gate.New(gate.Config{WALLimit: opt.Some(gate.WALCapFromStart(10))})
	g.Press()
	g.SetOnPress(func() { calls++ })
	g.Press()
	if calls != 1 {
		t.Fatalf("SetOnPress calls = %d, want 1", calls)
	}
	g.Close()
	g.Press()
	if calls != 1 {
		t.Fatalf("Press after Close invoked callback: calls = %d, want 1", calls)
	}
}
