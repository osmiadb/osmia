package columnar

import (
	"fmt"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// The column chunks are compressed with zstd at a fixed level. An encoder
// and a decoder each take a concurrency of 1, and the package uses only
// EncodeAll and DecodeAll, so they start no goroutine.

// codecs keeps the encoders and the decoders between the calls, so that each
// call has one of its own. Each Pool has its own codecs, which the
// goroutines of its node share. An encoder and a decoder hold channels of
// their own, so the codecs of one node stay apart from those of another,
// also in a test that runs each node in a bubble of testing/synctest.
type codecs struct {
	encoders, decoders sync.Pool
}

// newCodecs returns empty codecs.
func newCodecs() *codecs {
	c := &codecs{}
	c.encoders.New = func() any {
		e, err := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
			zstd.WithZeroFrames(true),
			zstd.WithLowerEncoderMem(true))
		if err != nil {
			panic(fmt.Sprintf("columnar: make a zstd encoder: %v", err))
		}
		return e
	}
	c.decoders.New = func() any {
		d, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(chunkRawMax),
			zstd.WithDecodeAllCapLimit(true),
			zstd.WithDecoderLowmem(true))
		if err != nil {
			panic(fmt.Sprintf("columnar: make a zstd decoder: %v", err))
		}
		return d
	}
	return c
}

// compress appends the zstd frame of raw to b.
func (c *codecs) compress(b, raw []byte) []byte {
	e := c.encoders.Get().(*zstd.Encoder)
	defer c.encoders.Put(e)
	return e.EncodeAll(raw, b)
}

// decompress returns the n bytes of the zstd frame src. It allocates the n
// bytes before it reads, and fails when the frame holds another number of
// bytes. The caller checks n against the bounds of the format first.
func (c *codecs) decompress(src []byte, n int) ([]byte, error) {
	d := c.decoders.Get().(*zstd.Decoder)
	defer c.decoders.Put(d)
	out, err := d.DecodeAll(src, make([]byte, 0, n))
	if err != nil {
		return nil, fmt.Errorf("decompress a column chunk of %d bytes: %w", n, err)
	}
	if len(out) != n {
		return nil, fmt.Errorf("a column chunk holds %d bytes after its decompression, and its directory gives %d", len(out), n)
	}
	return out, nil
}
