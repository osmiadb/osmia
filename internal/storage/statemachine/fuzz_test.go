package statemachine

import (
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeRootRecord decodes arbitrary bytes as an AppliedRecord root. Every
// decode stays within a bounded allocation, rejects invalid records with
// ErrDataCorrupted, and produces a record that re-encodes deterministically.
func FuzzDecodeRootRecord(f *testing.F) {
	t0 := time.Date(2026, 11, 30, 9, 0, 0, 123456789, time.UTC)
	addRec := func(r record) {
		b, err := r.encode()
		if err != nil {
			f.Fatalf("encode seed: %v", err)
		}
		f.Add(b)
	}
	addRec(record{lsn: 1, leaderTime: t0, catalog: 1, colFlushed: 1})
	addRec(record{lsn: 10, leaderTime: t0, catalog: 3, colFlushed: 7})
	addRec(record{lsn: 5, leaderTime: t0, catalog: 0, colFlushed: 0})

	// Forward-compatible record carrying unknown fields.
	withUnknown := &internalv1.AppliedRecord{
		Lsn:                4,
		LeaderTime:         timestamppb.New(t0),
		CatalogVersion:     2,
		ColumnarFlushedLsn: 4,
	}
	var extra []byte
	extra = protowire.AppendTag(extra, 2047, protowire.VarintType)
	extra = protowire.AppendVarint(extra, 99)
	withUnknown.ProtoReflect().SetUnknown(extra)
	if raw, err := proto.Marshal(withUnknown); err == nil {
		f.Add(raw)
	}

	f.Add([]byte(nil))
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var r record
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			r, err = decodeRecord(data)
		})
		if err != nil {
			if !errors.Is(err, ErrDataCorrupted) {
				t.Fatalf("decodeRecord error %v lacks ErrDataCorrupted", err)
			}
			return
		}
		if data == nil {
			return
		}
		if r.colFlushed > r.lsn {
			t.Fatalf("decoded colFlushed %d > lsn %d", r.colFlushed, r.lsn)
		}
		enc, err := r.encode()
		if err != nil {
			t.Fatalf("encode decoded record: %v", err)
		}
		enc2, err := r.encode()
		if err != nil {
			t.Fatalf("second encode decoded record: %v", err)
		}
		fuzzcheck.SameBytes(t, "applied record", enc, enc2)
		rt, err := decodeRecord(enc)
		if err != nil {
			t.Fatalf("round-trip decodeRecord: %v", err)
		}
		if rt.lsn != r.lsn || !rt.leaderTime.Equal(r.leaderTime) || rt.catalog != r.catalog || rt.colFlushed != r.colFlushed {
			t.Fatalf("round-trip record mismatch: got %+v, want %+v", rt, r)
		}
	})
}

// FuzzDecodeStreamEnd decodes arbitrary key and value bytes as stream_end root
// entries, verifying bounded allocation, ErrDataCorrupted on rejection, and
// strict canonical byte round-trip.
func FuzzDecodeStreamEnd(f *testing.F) {
	var del bitmap.RoaringBitmap
	del.AddRange(0, 5)
	del.Add(10)
	f.Add(streamEndKey(1), streamEndValue(stream.StreamRoot{End: 0}))
	f.Add(streamEndKey(7), streamEndValue(stream.StreamRoot{End: 20, Deleted: del}))
	f.Add(streamEndKey(1), []byte{0, 0, 0, 0})
	f.Add([]byte{0xff}, []byte{0xff})

	f.Fuzz(func(t *testing.T, key, value []byte) {
		var sr stream.StreamRoot
		var verr error
		fuzzcheck.AllocPerByte(t, len(value), 24, func() {
			sr, verr = decodeStreamEndValue(value)
		})
		if verr == nil {
			fuzzcheck.SameBytes(t, "stream_end value", value, streamEndValue(sr))
		}

		var id uint64
		var root stream.StreamRoot
		var err error
		fuzzcheck.AllocPerByte(t, len(key)+len(value), 24, func() {
			id, root, err = decodeStreamEnd(key, value)
		})
		if err != nil {
			if !errors.Is(err, ErrDataCorrupted) {
				t.Fatalf("decodeStreamEnd error %v lacks ErrDataCorrupted", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "stream_end key", key, streamEndKey(logentry.StreamID(id)))
		fuzzcheck.SameBytes(t, "stream_end value", value, streamEndValue(root))
	})
}

// FuzzApplyAndDigest drives a State Machine through random table and stream
// mutations, checkpoints, and invalid entries, checking reference-model
// agreement and replay Digest determinism across different segment sizes.
func FuzzApplyAndDigest(f *testing.F) {
	f.Add([]byte{0, 1, 2, 1, 1, 3, 2, 0, 3, 3, 1, 4, 4, 1, 0, 5, 6})
	f.Add([]byte{3, 0, 2, 4, 0, 1, 5, 3, 0, 1, 2, 0, 4})
	f.Add([]byte{0, 0, 1, 2, 0, 3, 6, 5})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) == 0 || len(ops) > 96 {
			return
		}
		fsA := vfs.NewMem()
		mA, err := Open(fsA, "sm", Options{Tables: kv.Options{Clock: clock.Real{}}, StreamSegmentSize: 128})
		if err != nil {
			t.Fatalf("Open mA: %v", err)
		}
		defer func() {
			if err := mA.Close(); err != nil {
				t.Errorf("close mA: %v", err)
			}
		}()

		tables := map[string]string{}
		streamLen := map[uint64]uint64{}
		streamDel := map[uint64]map[uint64]bool{}
		var log [][]byte
		curTime := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
		var lsn logentry.LSN

		// Use printable keys starting with 'a'..'h' to avoid State Machine ownKinds tags.
		keyOf := func(b byte) []byte { return []byte{'k', 'a' + (b & 7)} }

		for i := 0; i < len(ops); {
			op := ops[i] % 7
			i++
			var b1, b2 byte
			if i < len(ops) {
				b1 = ops[i]
				i++
			}
			if i < len(ops) {
				b2 = ops[i]
				i++
			}

			switch op {
			case 0: // TablePut
				k := keyOf(b1)
				v := []byte{'v', '0' + (b2 & 7)}
				lsn++
				curTime = curTime.Add(time.Microsecond)
				raw, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: curTime,
					Mutations:  []logentry.Mutation{logentry.TablePut{Key: k, Value: v}},
				})
				if err != nil {
					t.Fatalf("EncodeEntry put: %v", err)
				}
				if err := mA.Apply(lsn, raw); err != nil {
					t.Fatalf("Apply put LSN %d: %v", lsn, err)
				}
				log = append(log, raw)
				tables[string(k)] = string(v)

			case 1: // TableDelete
				k := keyOf(b1)
				lsn++
				raw, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: curTime,
					Mutations:  []logentry.Mutation{logentry.TableDelete{Key: k}},
				})
				if err != nil {
					t.Fatalf("EncodeEntry del: %v", err)
				}
				if err := mA.Apply(lsn, raw); err != nil {
					t.Fatalf("Apply del LSN %d: %v", lsn, err)
				}
				log = append(log, raw)
				delete(tables, string(k))

			case 2: // TableDeleteRange
				lo, hi := keyOf(b1), keyOf(b2)
				if string(lo) >= string(hi) {
					hi = append(slices.Clone(lo), 0x00)
				}
				lsn++
				raw, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: curTime,
					Mutations:  []logentry.Mutation{logentry.TableDeleteRange{Lower: lo, Upper: hi}},
				})
				if err != nil {
					t.Fatalf("EncodeEntry range: %v", err)
				}
				if err := mA.Apply(lsn, raw); err != nil {
					t.Fatalf("Apply range LSN %d: %v", lsn, err)
				}
				log = append(log, raw)
				for _, k := range slices.Sorted(maps.Keys(tables)) {
					if k >= string(lo) && k < string(hi) {
						delete(tables, k)
					}
				}

			case 3: // StreamAppend
				sid := uint64(b1&3) + 1
				count := int(b2&3) + 1
				pos := streamLen[sid]
				evs := make([][]byte, count)
				for j := range count {
					evs[j] = []byte{'e', byte(sid), byte(pos + uint64(j))}
				}
				lsn++
				raw, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: curTime,
					Mutations:  []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: pos, Events: evs}},
				})
				if err != nil {
					t.Fatalf("EncodeEntry stream append: %v", err)
				}
				if err := mA.Apply(lsn, raw); err != nil {
					t.Fatalf("Apply stream append LSN %d: %v", lsn, err)
				}
				log = append(log, raw)
				streamLen[sid] = pos + uint64(count)

			case 4: // StreamDelete (range or drop)
				sid := uint64(b1&3) + 1
				end := streamLen[sid]
				drop := b2&1 != 0 || end == 0
				mut := logentry.StreamDelete{Stream: logentry.StreamID(sid), Drop: drop}
				if !drop {
					p := uint64(b2>>1) % end
					mut.Ranges = []logentry.StreamPosRange{{Start: p, End: p + 1}}
				}
				lsn++
				raw, err := logentry.EncodeEntry(logentry.Entry{
					LeaderTime: curTime,
					Mutations:  []logentry.Mutation{mut},
				})
				if err != nil {
					t.Fatalf("EncodeEntry stream delete: %v", err)
				}
				if err := mA.Apply(lsn, raw); err != nil {
					t.Fatalf("Apply stream delete LSN %d: %v", lsn, err)
				}
				log = append(log, raw)
				if drop {
					delete(streamLen, sid)
					delete(streamDel, sid)
				} else {
					if streamDel[sid] == nil {
						streamDel[sid] = map[uint64]bool{}
					}
					streamDel[sid][mut.Ranges[0].Start] = true
				}

			case 5: // Checkpoint
				if err := mA.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint at LSN %d: %v", lsn, err)
				}

			case 6: // Rejected invalid entry leaves Digest unchanged
				before, err := mA.Digest()
				if err != nil {
					t.Fatalf("Digest before invalid: %v", err)
				}
				var bad []byte
				badLSN := lsn + 1
				switch b1 % 3 {
				case 0:
					bad = []byte{0xff, b2}
				case 1:
					if lsn == 0 {
						badLSN = 2
						bad, _ = logentry.EncodeEntry(logentry.Entry{LeaderTime: curTime})
					} else {
						bad, _ = logentry.EncodeEntry(logentry.Entry{
							LeaderTime: curTime.Add(-time.Second),
						})
					}
				case 2:
					bad, _ = logentry.EncodeEntry(logentry.Entry{
						LeaderTime: curTime,
						Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.StreamEndKey(1), Value: binary.BigEndian.AppendUint64(nil, 1)}},
					})
				}
				if err := mA.Apply(badLSN, bad); err == nil {
					t.Fatalf("Apply accepted invalid entry case %d at LSN %d", b1%3, badLSN)
				}
				after, err := mA.Digest()
				if err != nil {
					t.Fatalf("Digest after invalid: %v", err)
				}
				if after != before {
					t.Fatalf("rejected Apply changed Digest from %s to %s", before, after)
				}
			}
		}

		// Verify live table keys match model.
		gotTables := map[string]string{}
		if err := mA.tables.Scan(nil, nil, func(k, v []byte) error {
			if len(k) > 0 && k[0] == 'k' {
				gotTables[string(k)] = string(v)
			}
			return nil
		}); err != nil {
			t.Fatalf("Scan tables: %v", err)
		}
		if !maps.Equal(gotTables, tables) {
			t.Fatalf("table state mismatch: got %v, want %v", gotTables, tables)
		}

		digA, err := mA.Digest()
		if err != nil {
			t.Fatalf("Digest mA: %v", err)
		}

		// Replay all committed entries into a fresh Machine with a different segment size.
		mB, err := Open(vfs.NewMem(), "sm-replay", Options{Tables: kv.Options{Clock: clock.Real{}}, StreamSegmentSize: 1024})
		if err != nil {
			t.Fatalf("Open mB: %v", err)
		}
		defer func() {
			if err := mB.Close(); err != nil {
				t.Errorf("close mB: %v", err)
			}
		}()
		for i, raw := range log {
			if err := mB.Apply(logentry.LSN(i+1), raw); err != nil {
				t.Fatalf("replay Apply LSN %d: %v", i+1, err)
			}
		}
		digB, err := mB.Digest()
		if err != nil {
			t.Fatalf("Digest mB: %v", err)
		}
		if digB != digA {
			t.Fatalf("replay Digest mismatch: %s != %s", digB, digA)
		}
	})
}
