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
//
// The codecs keep the idle encoders and decoders in lists of their own, not
// in a sync.Pool. The runtime keeps the items of a sync.Pool for two
// collections after the last reference to the Pool goes, so a process that
// opens many short-lived Pools, such as a test that opens a node for each
// point of a crash, holds their encoders long after the nodes closed. Each
// list holds at most codecsIdleMax items. A call that finds its list empty
// makes a new item, and an item returned to a full list is left to the
// garbage collector.
type codecs struct {
	mu       sync.Mutex
	encoders []*zstd.Encoder
	decoders []*zstd.Decoder
}

// newCodecs returns empty codecs.
func newCodecs() *codecs {
	return &codecs{}
}

// codecsIdleMax is the most idle encoders, and the most idle decoders, that
// codecs keep. An idle encoder takes tens of KiB.
const codecsIdleMax = 16

// encoder returns an idle encoder, or a new one.
func (c *codecs) encoder() *zstd.Encoder {
	c.mu.Lock()
	if n := len(c.encoders); n > 0 {
		e := c.encoders[n-1]
		c.encoders[n-1] = nil
		c.encoders = c.encoders[:n-1]
		c.mu.Unlock()
		return e
	}
	c.mu.Unlock()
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

// releaseEncoder keeps e for a later call, while the list has room.
func (c *codecs) releaseEncoder(e *zstd.Encoder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.encoders) < codecsIdleMax {
		c.encoders = append(c.encoders, e)
	}
}

// decoder returns an idle decoder, or a new one.
func (c *codecs) decoder() *zstd.Decoder {
	c.mu.Lock()
	if n := len(c.decoders); n > 0 {
		d := c.decoders[n-1]
		c.decoders[n-1] = nil
		c.decoders = c.decoders[:n-1]
		c.mu.Unlock()
		return d
	}
	c.mu.Unlock()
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

// releaseDecoder keeps d for a later call, while the list has room.
func (c *codecs) releaseDecoder(d *zstd.Decoder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.decoders) < codecsIdleMax {
		c.decoders = append(c.decoders, d)
	}
}

// compress appends the zstd frame of raw to b.
func (c *codecs) compress(b, raw []byte) []byte {
	e := c.encoder()
	defer c.releaseEncoder(e)
	return e.EncodeAll(raw, b)
}

// zstdBlockMax is the largest decompressed size of a zstd block.
const zstdBlockMax = 1 << 17

// decompress returns the n bytes of the zstd frame src. It checks the frame
// header and block structure before it allocates the n bytes, and fails when
// the frame holds another number of bytes. The caller checks n against the
// bounds of the format first.
func (c *codecs) decompress(src []byte, n int) ([]byte, error) {
	if n < 0 || n > chunkRawMax {
		return nil, fmt.Errorf("a column chunk has %d raw bytes, outside 0 to %d", n, chunkRawMax)
	}
	var h zstd.Header
	rem, err := h.DecodeAndStrip(src)
	if err != nil {
		return nil, fmt.Errorf("decompress a column chunk of %d bytes: %w", n, err)
	}
	if h.Skippable || h.DictionaryID != 0 || (h.HasFCS && h.FrameContentSize != uint64(n)) {
		return nil, fmt.Errorf("a column chunk header does not declare %d raw bytes", n)
	}
	var maxOut uint64
	for {
		if len(rem) < 3 {
			return nil, fmt.Errorf("a column chunk of %d bytes ends before a block", n)
		}
		bh := uint32(rem[0]) | uint32(rem[1])<<8 | uint32(rem[2])<<16
		rem = rem[3:]
		last := bh&1 != 0
		btype := (bh >> 1) & 3
		bsize := int(bh >> 3)
		var need int
		var blockMax uint64
		switch btype {
		case 0:
			need, blockMax = bsize, uint64(bsize)
		case 1:
			need, blockMax = 1, uint64(bsize)
		case 2:
			need, blockMax = bsize, zstdBlockMax
		default:
			return nil, fmt.Errorf("a column chunk of %d bytes has a reserved block type", n)
		}
		if bsize > zstdBlockMax || need > len(rem) {
			return nil, fmt.Errorf("a column chunk of %d bytes ends before its block data", n)
		}
		rem = rem[need:]
		maxOut += blockMax
		if last {
			break
		}
	}
	wantTrail := 0
	if h.HasCheckSum {
		wantTrail = 4
	}
	if len(rem) != wantTrail || maxOut < uint64(n) {
		return nil, fmt.Errorf("a column chunk of %d bytes does not hold %d raw bytes", n, n)
	}
	d := c.decoder()
	defer c.releaseDecoder(d)
	out, err := d.DecodeAll(src, make([]byte, 0, n))
	if err != nil {
		return nil, fmt.Errorf("decompress a column chunk of %d bytes: %w", n, err)
	}
	if len(out) != n {
		return nil, fmt.Errorf("a column chunk holds %d bytes after its decompression, and its directory gives %d", len(out), n)
	}
	return out, nil
}
