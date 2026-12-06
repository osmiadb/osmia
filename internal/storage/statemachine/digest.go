package statemachine

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
)

// Digest is the state digest: a SHA-256 hash of all state of a Machine. Two
// Machines with the same state have the same digest, whatever entries built
// the state and however the layers split it into files: also with other
// sizes of the segments of the Stream layer, and whether or not the Stream
// layer removed its retired segments yet. A change to any part of the state
// changes the digest.
type Digest [sha256.Size]byte

// String returns the digest in lowercase hexadecimal.
func (d Digest) String() string { return hex.EncodeToString(d[:]) }

// Digest returns the state digest of m. It reads the two layers, and hashes
// the applied LSN, the leader time, each key and value of the Table / State
// layer in the order of the keys, which holds the end and the deleted
// positions of each stream, and then, for each stream in the order of the
// streams, the position and the bytes of each event that is not deleted, in
// the order of the positions. Every byte string has its length before it,
// and each item of a list has a mark before it, so that two different states
// never hash the same bytes. Digest fails when a layer cannot be read, and
// after a failed write.
func (m *Machine) Digest() (Digest, error) {
	if m.failed != nil {
		return Digest{}, fmt.Errorf("compute the state digest: the state machine stopped, because a write of the entry at LSN %d failed: %w", m.applied+1, m.failed)
	}
	w := digestWriter{h: sha256.New()}
	w.uint(uint64(m.applied))
	w.uint(uint64(m.leaderTime.Unix()))
	w.uint(uint64(m.leaderTime.Nanosecond()))
	err := m.tables.Scan(nil, nil, func(key, value []byte) error {
		w.uint(itemMark)
		w.bytes(key)
		w.bytes(value)
		return nil
	})
	if err != nil {
		return Digest{}, fmt.Errorf("compute the state digest: %w", err)
	}
	w.uint(endMark)
	streams := m.streams.Load()
	for _, id := range streams.Streams() {
		w.uint(itemMark)
		w.uint(id)
		if err := streams.Scan(id, func(pos uint64, event []byte) error {
			w.uint(itemMark)
			w.uint(pos)
			w.bytes(event)
			return nil
		}); err != nil {
			return Digest{}, fmt.Errorf("compute the state digest: %w", err)
		}
		w.uint(endMark)
	}
	w.uint(endMark)
	var d Digest
	w.h.Sum(d[:0])
	return d, nil
}

// The marks in a list of the digest: itemMark comes before each item, and
// endMark after the last one.
const (
	endMark  = 0
	itemMark = 1
)

// digestWriter writes the parts of the state to a hash.
type digestWriter struct {
	h   hash.Hash
	buf [8]byte
}

// uint writes v as 8 bytes, big endian. A hash.Hash never fails to write.
func (w *digestWriter) uint(v uint64) {
	binary.BigEndian.PutUint64(w.buf[:], v)
	w.h.Write(w.buf[:])
}

// bytes writes the length of b, and then b.
func (w *digestWriter) bytes(b []byte) {
	w.uint(uint64(len(b)))
	w.h.Write(b)
}
