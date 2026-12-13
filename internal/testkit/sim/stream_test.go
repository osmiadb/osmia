package sim_test

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/sim"
)

func TestStreamIDSetsBit63(t *testing.T) {
	seen := map[uint64]string{}
	for i := range 10_000 {
		label := fmt.Sprintf("label/%d", i)
		id := sim.StreamID(label)
		if id < 1<<63 {
			t.Fatalf("StreamID(%q) = %#x; want bit 63 set", label, id)
		}
		h := sha256.Sum256([]byte("osmia-sim:" + label))
		if want := binary.BigEndian.Uint64(h[:8]) | 1<<63; id != want {
			t.Fatalf("StreamID(%q) = %#x; want %#x", label, id, want)
		}
		if other, ok := seen[id]; ok {
			t.Fatalf("StreamID(%q) = StreamID(%q) = %#x", label, other, id)
		}
		seen[id] = label
	}
}

// TestStreamIsFixed pins one draw, so that a change of the derivation, or a
// machine that draws differently, fails.
func TestStreamIsFixed(t *testing.T) {
	if got, want := sim.StreamID("net/1->2"), uint64(0xe47b8d7a86ef61fa); got != want {
		t.Errorf("StreamID = %#x; want %#x", got, want)
	}
	if got, want := sim.Stream(7, "net/1->2").Uint64(), uint64(0xe5f427e71964facd); got != want {
		t.Errorf("first draw = %#x; want %#x", got, want)
	}
}

func TestStreamReplaysAndDiffers(t *testing.T) {
	draw := func(r *rand.Rand) [8]uint64 {
		var out [8]uint64
		for i := range out {
			out[i] = r.Uint64()
		}
		return out
	}
	a := draw(sim.Stream(42, "a"))
	if b := draw(sim.Stream(42, "a")); a != b {
		t.Fatalf("two streams of one seed and label differ: %x and %x", a, b)
	}
	for _, other := range [][8]uint64{
		draw(sim.Stream(42, "b")),
		draw(sim.Stream(43, "a")),
		draw(rand.New(rand.NewPCG(42, 0))),
		draw(rand.New(rand.NewPCG(42, 1<<53-1))),
	} {
		if other == a {
			t.Fatalf("stream %x repeats another stream", a)
		}
	}
}
