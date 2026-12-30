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
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeRootRecord decodes arbitrary bytes as an AppliedRecord root. Every
// decode stays within a bounded allocation, rejects invalid records with
// ErrDataCorrupted, and produces a record that re-encodes deterministically.
func FuzzDecodeRootRecord(f *testing.F) {
	t0 := ids.StampOf(time.Date(2026, 11, 30, 9, 0, 0, 123456000, time.UTC))
	addRec := func(r record) {
		b, err := r.encode()
		if err != nil {
			f.Fatalf("encode seed: %v", err)
		}
		f.Add(b)
	}
	addRec(record{lsn: 1, leaderTime: opt.Some(t0), catalog: 1})
	addRec(record{lsn: 10, leaderTime: opt.Some(t0), catalog: 3})
	addRec(record{lsn: 5, leaderTime: opt.Some(t0), catalog: 0})

	// Forward-compatible record carrying unknown fields.
	withUnknown := &internalv1.AppliedRecord{
		Lsn:            4,
		LeaderTime:     timestamppb.New(t0.Time()),
		CatalogVersion: 2,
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
		if rt.lsn != r.lsn || rt.leaderTime != r.leaderTime || rt.catalog != r.catalog {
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

		var id logentry.StreamID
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
		fuzzcheck.SameBytes(t, "stream_end key", key, streamEndKey(id))
		fuzzcheck.SameBytes(t, "stream_end value", value, streamEndValue(root))
	})
}

// FuzzApplyAndDigest drives a State Machine through random table and stream
// mutations, checkpoints, restarts, pinned Views, and invalid entries,
// checking reference-model agreement, pinned View Digest invariance, the
// replay of a restart after the durable LSN, and empty-replay Digest
// determinism.
func FuzzApplyAndDigest(f *testing.F) {
	f.Add([]byte{0, 1, 2, 1, 1, 3, 2, 0, 3, 3, 1, 4, 4, 1, 0, 6, 0, 0, 5, 1, 0, 3, 0, 1, 5, 0, 0, 7, 0, 0})
	f.Add([]byte{3, 0, 1, 3, 1, 2, 6, 0, 0, 5, 1, 0, 0, 0, 1, 7, 3, 0, 5, 1, 0})
	f.Add([]byte{3, 0, 2, 6, 0, 0, 4, 0, 1, 3, 0, 3, 5, 1, 0, 4, 1, 0, 7, 2, 0})

	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) == 0 || len(ops) > 120 {
			return
		}
		fsA := vfs.NewMem()
		mA, err := Open(fsA, "sm", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: 128})
		if err != nil {
			t.Fatalf("Open mA: %v", err)
		}
		type pinned struct {
			v    *View
			want Digest
		}
		var pinnedViews []pinned
		closePinned := func() {
			for _, pv := range pinnedViews {
				if err := pv.v.Close(); err != nil {
					t.Errorf("close pinned view: %v", err)
				}
			}
			pinnedViews = nil
		}
		defer func() {
			closePinned()
			if err := mA.Close(); err != nil {
				t.Errorf("close mA: %v", err)
			}
		}()

		tables := map[string]string{}
		streamLen := map[uint64]uint64{}
		var log [][]byte
		curTime := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
		var lsn logentry.LSN

		// Use printable keys starting with 'k' to avoid the tag of stream_end.
		keyOf := func(b byte) []byte { return []byte{'k', 'a' + (b & 7)} }

		applyValid := func(muts ...logentry.Mutation) {
			lsn++
			curTime = curTime.Add(time.Microsecond)
			raw, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: ids.StampOf(curTime),
				Mutations:  muts,
			})
			if err != nil {
				t.Fatalf("EncodeEntry LSN %d: %v", lsn, err)
			}
			if err := mA.Apply(lsn, raw); err != nil {
				t.Fatalf("Apply LSN %d: %v", lsn, err)
			}
			log = append(log, raw)
		}

		for i := 0; i < len(ops); {
			op := ops[i] % 8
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
				applyValid(logentry.TablePut{Key: k, Value: v})
				tables[string(k)] = string(v)

			case 1: // TableDelete
				k := keyOf(b1)
				applyValid(logentry.TableDelete{Key: k})
				delete(tables, string(k))

			case 2: // TableDeleteRange
				lo, hi := keyOf(b1), keyOf(b2)
				if string(lo) >= string(hi) {
					hi = append(slices.Clone(lo), 0x00)
				}
				applyValid(logentry.TableDeleteRange{Lower: lo, Upper: hi})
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
				applyValid(logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: logentry.StreamPos(pos), Events: evs})
				streamLen[sid] = pos + uint64(count)

			case 4: // StreamDelete (range or drop)
				sid := uint64(b1&3) + 1
				end := streamLen[sid]
				drop := b2&1 != 0 || end == 0
				mut := logentry.StreamDelete{Stream: logentry.StreamID(sid), Drop: drop}
				if !drop {
					p := uint64(b2>>1) % end
					mut.Ranges = []logentry.StreamPosRange{{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)}}
				}
				applyValid(mut)
				if drop {
					delete(streamLen, sid)
				}

			case 5: // Checkpoint, and a restart that replays the entries after it
				if b1&1 == 0 {
					if err := mA.Checkpoint(); err != nil {
						t.Fatalf("Checkpoint at LSN %d: %v", lsn, err)
					}
				}
				// A restart on a copy of the disk starts at the durable LSN,
				// and the entries after it rebuild the exact state.
				wantDig, err := mA.Digest()
				if err != nil {
					t.Fatalf("Digest before the restart: %v", err)
				}
				durable, err := mA.CheckpointLSN()
				if err != nil {
					t.Fatalf("CheckpointLSN at LSN %d: %v", lsn, err)
				}
				recM, err := Open(fsA.Clone(), "sm", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: 128})
				if err != nil {
					t.Fatalf("Open a copy at LSN %d: %v", lsn, err)
				}
				if recM.AppliedLSN() < durable {
					_ = recM.Close()
					t.Fatalf("the restart starts at LSN %d, before the durable LSN %d", recM.AppliedLSN(), durable)
				}
				for recM.AppliedLSN() < lsn {
					next := recM.AppliedLSN() + 1
					if err := recM.Apply(next, log[next-1]); err != nil {
						_ = recM.Close()
						t.Fatalf("replay LSN %d after the restart: %v", next, err)
					}
				}
				gotDig, err := recM.Digest()
				if err != nil {
					_ = recM.Close()
					t.Fatalf("Digest after the restart: %v", err)
				}
				if err := recM.Close(); err != nil {
					t.Fatalf("Close after the restart: %v", err)
				}
				if gotDig != wantDig {
					t.Fatalf("the restart replays to Digest %s, want %s at LSN %d", gotDig, wantDig, lsn)
				}

			case 6: // Pin View and verify Digest invariance across later mutations
				wantDig, err := mA.Digest()
				if err != nil {
					t.Fatalf("Digest before View pin: %v", err)
				}
				v, err := mA.Views().View()
				if err != nil {
					t.Fatalf("Views.View: %v", err)
				}
				if len(pinnedViews) >= 3 {
					old := pinnedViews[0]
					pinnedViews = pinnedViews[1:]
					d, err := old.v.Digest()
					err = errors.Join(err, old.v.Close())
					if err != nil {
						t.Fatalf("pinned View.Digest/Close: %v", err)
					}
					if d != old.want {
						t.Fatalf("pinned View Digest drifted from %s to %s", old.want, d)
					}
				}
				pinnedViews = append(pinnedViews, pinned{v: v, want: wantDig})

			case 7: // Rejected invalid entry leaves Digest and pinned Views unchanged
				before, err := mA.Digest()
				if err != nil {
					t.Fatalf("Digest before invalid: %v", err)
				}
				var bad []byte
				badLSN := lsn + 1
				switch b1 % 4 {
				case 0:
					bad = []byte{0xff, b2}
				case 1:
					if lsn == 0 {
						badLSN = 2
						bad, _ = logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(curTime)})
					} else {
						bad, _ = logentry.EncodeEntry(logentry.Entry{
							LeaderTime: ids.StampOf(curTime.Add(-time.Second)),
						})
					}
				case 2:
					bad, _ = logentry.EncodeEntry(logentry.Entry{
						LeaderTime: ids.StampOf(curTime).Next(),
						Mutations:  []logentry.Mutation{logentry.TablePut{Key: streamkey.StreamEndKey(1), Value: binary.BigEndian.AppendUint64(nil, 1)}},
					})
				case 3:
					// A mutation of the kind of the field number 5 of
					// Effect, which the build reserves after it removed
					// the kind.
					eff := &internalv1.Effect{}
					eff.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 5, protowire.BytesType), nil))
					bad, _ = proto.Marshal(&internalv1.Entry{LeaderTime: timestamppb.New(curTime), Effects: []*internalv1.Effect{eff}})
				}
				if err := mA.Apply(badLSN, bad); err == nil {
					t.Fatalf("Apply accepted invalid entry case %d at LSN %d", b1%4, badLSN)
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

		// Verify all remaining pinned Views match their captured Digests.
		for _, pv := range pinnedViews {
			d, err := pv.v.Digest()
			if err != nil {
				t.Fatalf("final pinned View.Digest: %v", err)
			}
			if d != pv.want {
				t.Fatalf("final pinned View Digest drifted from %s to %s", pv.want, d)
			}
		}
		closePinned()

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
		mB, err := Open(vfs.NewMem(), "sm-replay", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: 1024})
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
		vB, err := mB.Views().View()
		if err != nil {
			t.Fatalf("mB.Views().View(): %v", err)
		}
		vBDig, err := vB.Digest()
		err = errors.Join(err, vB.Close())
		if err != nil {
			t.Fatalf("mB View.Digest/Close: %v", err)
		}
		if vBDig != digA {
			t.Fatalf("replay View.Digest mismatch: %s != %s", vBDig, digA)
		}
	})
}
