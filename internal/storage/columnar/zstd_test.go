package columnar

import (
	"runtime"
	"testing"
	"weak"

	"github.com/klauspost/compress/zstd"
)

// usedCodecs makes codecs, uses an encoder and a decoder of them, returns
// both to the codecs, and keeps no reference to any of them.
//
//go:noinline
func usedCodecs() (weak.Pointer[zstd.Encoder], weak.Pointer[zstd.Decoder]) {
	c := newCodecs()
	e, d := c.encoder(), c.decoder()
	c.releaseEncoder(e)
	c.releaseDecoder(d)
	return weak.Make(e), weak.Make(d)
}

func TestTheCodecsOfAPoolThatNobodyHoldsGoAtTheNextCollection(t *testing.T) {
	e, d := usedCodecs()
	runtime.GC()
	if e.Value() != nil {
		t.Error("an idle encoder of codecs that nobody holds is alive after a collection")
	}
	if d.Value() != nil {
		t.Error("an idle decoder of codecs that nobody holds is alive after a collection")
	}
}

func TestTheCodecsKeepAtMostTheirBoundOfIdleItems(t *testing.T) {
	c := newCodecs()
	n := codecsIdleMax + 1
	encoders := make([]*zstd.Encoder, n)
	decoders := make([]*zstd.Decoder, n)
	for i := range n {
		encoders[i], decoders[i] = c.encoder(), c.decoder()
	}
	for i := range n {
		c.releaseEncoder(encoders[i])
		c.releaseDecoder(decoders[i])
	}
	if len(c.encoders) != codecsIdleMax || len(c.decoders) != codecsIdleMax {
		t.Errorf("after %d encoders and decoders came back, the codecs keep %d encoders and %d decoders, want %d of each", n, len(c.encoders), len(c.decoders), codecsIdleMax)
	}
	if got := c.encoder(); got != encoders[codecsIdleMax-1] {
		t.Error("an encoder call made a new encoder while an idle one waited")
	}
}
