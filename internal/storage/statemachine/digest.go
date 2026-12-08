package statemachine

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// Digest is the state digest: a SHA-256 hash of the logical state of a
// Machine across all four domains (header metadata, Table / State keys, live
// Stream events, and live Columnar rows). Two states with identical logical
// state have the same digest regardless of how the layers split files, when
// flushes or checkpoints ran, whether retired or compacted stream segments
// have been removed, or which background steps ran on the Columnar Store. A
// change to any part of the logical state changes the digest.
type Digest [sha256.Size]byte

// String returns the digest in lowercase hexadecimal.
func (d Digest) String() string { return hex.EncodeToString(d[:]) }

// Domain tags separate the four logical state domains inside Digest.
const (
	domainHeader   = 1
	domainKV       = 2
	domainStream   = 3
	domainColumnar = 4
)

// Digest returns the state digest of m. It hashes four domain-separated
// sections:
//  1. Header: applied LSN, leader time, and catalog version.
//  2. KV: every key and value of the Table / State layer in key order,
//     excluding columnar_part and columnar_tombstone bookkeeping keys.
//  3. Stream: for each live stream in ID order, the position and payload of
//     each non-deleted event in position order.
//  4. Columnar: each live row of each table in table and part order (tenant,
//     time index value, sequence number, LSN, and value).
//
// Digest fails when a layer cannot be read, after a failed write, and while
// the Machine replays entries up to the LSN of the Table / State layer at open
// into the Columnar Store.
func (m *Machine) Digest() (Digest, error) {
	if m.failed != nil {
		return Digest{}, fmt.Errorf("compute the state digest: the state machine stopped, because a write of the entry at LSN %d failed: %w", m.applied+1, m.failed)
	}
	if m.replaying() {
		return Digest{}, fmt.Errorf("compute the state digest: the state machine applies the entries up to LSN %d to the columnar store", m.kvLSN)
	}
	streams := m.streams.Load()
	return computeDigest(
		m.applied,
		m.leaderTime,
		m.catalog,
		func(fn func(key, value []byte) error) error {
			return m.tables.Scan(nil, nil, fn)
		},
		func(fn func(id uint64, scanEvents func(func(pos uint64, event []byte) error) error) error) error {
			for _, id := range streams.Streams() {
				if err := fn(id, func(emit func(pos uint64, event []byte) error) error {
					return streams.Scan(id, emit)
				}); err != nil {
					return err
				}
			}
			return nil
		},
		m.ScanColumnar,
	)
}

// Digest returns the state digest of the pinned state that v reads, bit-for-bit
// identical to Machine.Digest at v.LSN(). It is safe to call concurrently while
// the Machine applies later entries, flushes, and compacts, and does not block
// Apply.
func (v *View) Digest() (Digest, error) {
	type streamEntry struct {
		id   uint64
		root stream.StreamRoot
	}
	var streams []streamEntry
	return computeDigest(
		v.record.lsn,
		v.record.leaderTime,
		v.record.catalog,
		func(fn func(key, value []byte) error) error {
			return v.tables.Scan(nil, nil, func(key, value []byte) error {
				if bytes.HasPrefix(key, keys.StreamEnd.Tag()) {
					id, sr, err := decodeStreamEnd(key, value)
					if err != nil {
						return err
					}
					if sr.End > 0 {
						streams = append(streams, streamEntry{id: id, root: sr})
					}
				}
				return fn(key, value)
			})
		},
		func(fn func(id uint64, scanEvents func(func(pos uint64, event []byte) error) error) error) error {
			for _, st := range streams {
				if err := fn(st.id, func(emit func(pos uint64, event []byte) error) error {
					return v.scanLiveStreamEvents(st.id, &st.root, emit)
				}); err != nil {
					return err
				}
			}
			return nil
		},
		func(fn func(table uint64, r columnar.Row) error) error {
			return scanColumnarSnapshot(v.cols, fn)
		},
	)
}

// scanLiveStreamEvents reads every non-deleted event of stream id in v's pinned
// state in position order, skipping deleted runs via root.Deleted.Ranges().
func (v *View) scanLiveStreamEvents(id uint64, root *stream.StreamRoot, emit func(pos uint64, event []byte) error) error {
	var pos uint64
	readRange := func(lo, hi uint64) error {
		for p := lo; p < hi; p++ {
			ev, err := v.streams.ReadPosition(id, v.record.lsn, p)
			if err != nil {
				return err
			}
			if err := emit(p, ev); err != nil {
				return err
			}
		}
		return nil
	}
	for delStart, delEnd := range root.Deleted.Ranges() {
		if delStart > root.End {
			delStart = root.End
		}
		if pos < delStart {
			if err := readRange(pos, delStart); err != nil {
				return err
			}
		}
		if delEnd == 0 || delEnd >= root.End {
			return nil
		}
		if delEnd > pos {
			pos = delEnd
		}
	}
	return readRange(pos, root.End)
}

func computeDigest(
	lsn logentry.LSN,
	leaderTime time.Time,
	catalog logentry.LSN,
	scanKV func(func(key, value []byte) error) error,
	scanStreams func(func(id uint64, scanEvents func(func(pos uint64, event []byte) error) error) error) error,
	scanColumnar func(func(table uint64, r columnar.Row) error) error,
) (Digest, error) {
	w := digestWriter{h: sha256.New()}

	w.uint(domainHeader)
	w.uint(uint64(lsn))
	w.uint(uint64(leaderTime.Unix()))
	w.uint(uint64(leaderTime.Nanosecond()))
	w.uint(uint64(catalog))

	w.uint(domainKV)
	if err := scanKV(func(key, value []byte) error {
		if ownKey(key) {
			return nil
		}
		w.uint(itemMark)
		w.bytes(key)
		w.bytes(value)
		return nil
	}); err != nil {
		return Digest{}, fmt.Errorf("compute the state digest: %w", err)
	}
	w.uint(endMark)

	w.uint(domainStream)
	if err := scanStreams(func(id uint64, scanEvents func(func(pos uint64, event []byte) error) error) error {
		w.uint(itemMark)
		w.uint(id)
		if err := scanEvents(func(pos uint64, event []byte) error {
			w.uint(itemMark)
			w.uint(pos)
			w.bytes(event)
			return nil
		}); err != nil {
			return err
		}
		w.uint(endMark)
		return nil
	}); err != nil {
		return Digest{}, fmt.Errorf("compute the state digest: %w", err)
	}
	w.uint(endMark)

	w.uint(domainColumnar)
	if err := scanColumnar(func(table uint64, r columnar.Row) error {
		w.uint(itemMark)
		w.uint(table)
		w.bytes([]byte(r.Tenant))
		w.uint(uint64(r.Time))
		w.uint(r.Seq)
		w.uint(r.LSN)
		w.bytes(r.Value)
		return nil
	}); err != nil {
		return Digest{}, fmt.Errorf("compute the state digest: %w", err)
	}
	w.uint(endMark)

	var d Digest
	w.h.Sum(d[:0])
	return d, nil
}

// ScanColumnar calls fn with each row of each table of the Columnar Store
// in the state of m, in the order of the tables and of a part. It reads the
// state that m applied, so it runs on the goroutine that calls Apply.
func (m *Machine) ScanColumnar(fn func(table uint64, r columnar.Row) error) error {
	sn, err := m.cols.Load().Snapshot(m.tables, uint64(m.applied))
	if err != nil {
		return err
	}
	defer sn.Close()
	return scanColumnarSnapshot(sn, fn)
}

func scanColumnarSnapshot(sn *columnar.Snapshot, fn func(table uint64, r columnar.Row) error) error {
	tables, err := sn.Tables()
	if err != nil {
		return err
	}
	for _, table := range tables {
		if err := sn.Scan(table, columnar.ScanOptions{}, func(r columnar.Row) error { return fn(table, r) }); err != nil {
			return err
		}
	}
	return nil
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
