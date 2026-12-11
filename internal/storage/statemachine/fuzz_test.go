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
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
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

// FuzzApplyAndDigest drives a State Machine through random table, stream, and
// columnar mutations, checkpoints, split KV flushes, pinned Views, and invalid
// entries, checking reference-model agreement, pinned View Digest invariance,
// split-recovery replay, and empty-replay Digest determinism.
func FuzzApplyAndDigest(f *testing.F) {
	f.Add([]byte{0, 1, 2, 1, 1, 3, 2, 0, 3, 3, 1, 4, 4, 1, 0, 5, 0, 1, 10, 0, 0, 9, 1, 0, 6, 0, 1, 8, 0, 0, 11, 0, 0})
	f.Add([]byte{5, 0, 1, 5, 1, 2, 10, 0, 0, 9, 1, 0, 7, 0, 1, 8, 1, 0, 8, 2, 0, 9, 0, 0})
	f.Add([]byte{3, 0, 2, 10, 0, 0, 4, 0, 1, 5, 0, 3, 9, 1, 0, 6, 1, 0, 11, 2, 0})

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
		day0 := logentry.PartitionDayOf(curTime.UnixMicro())
		var lsn logentry.LSN

		// Track active schema and sequence per columnar table (7 = tenanted, 8 = untenanted).
		type colSchema struct {
			hasTenant bool
			cols      []logentry.ColumnarAlterColumn
			nextCol   uint32
			nextSeq   uint64
		}
		kindTS := uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)
		kindStr := uint8(internalv1.TypeKind_TYPE_KIND_STRING)
		kindI64 := uint8(internalv1.TypeKind_TYPE_KIND_INT64)
		schemas := map[uint64]*colSchema{
			7: {hasTenant: true, cols: []logentry.ColumnarAlterColumn{{ColumnID: 1, Kind: kindTS}, {ColumnID: 2, Kind: kindStr}}, nextCol: 3, nextSeq: 1},
			8: {hasTenant: false, cols: []logentry.ColumnarAlterColumn{{ColumnID: 1, Kind: kindTS}, {ColumnID: 2, Kind: kindStr}}, nextCol: 3, nextSeq: 1},
		}
		appendField := func(b []byte, id uint64, payload []byte) []byte {
			b = binary.AppendUvarint(b, id)
			b = binary.AppendUvarint(b, uint64(len(payload))+1)
			return append(b, payload...)
		}
		buildColAppend := func(tid uint64, b1, b2 byte) logentry.ColumnarAppend {
			sc := schemas[tid]
			day := day0 + int32(b1&1)
			ts := int64(day)*logentry.MicrosPerDay + int64(b2)*1_000_000 + int64(sc.nextSeq)
			tenant := ""
			if sc.hasTenant {
				tenant = []string{"a", "b"}[(b1>>1)&1]
			}
			a := logentry.ColumnarAppend{
				TableID:           tid,
				PartitionDay:      day,
				HasTenant:         sc.hasTenant,
				Tenant:            tenant,
				TimeIndexColumnID: 1,
				FirstSeq:          sc.nextSeq,
				Timestamps:        []int64{ts},
			}
			sc.nextSeq++
			var row []byte
			for _, c := range sc.cols {
				a.Columns = append(a.Columns, logentry.ColumnarColumnSpec{
					ColumnID: c.ColumnID, Kind: c.Kind, Nullable: c.ColumnID != 1,
				})
				switch c.ColumnID {
				case 1:
					row = appendField(row, 1, binary.AppendVarint(nil, ts))
				case 2:
					if b2&1 == 0 {
						row = appendField(row, 2, []byte{'s', '0' + (b2 & 7)})
					}
				default:
					if c.Kind == kindStr {
						row = appendField(row, uint64(c.ColumnID), []byte{'x', '0' + (b2 & 3)})
					} else {
						row = appendField(row, uint64(c.ColumnID), binary.AppendVarint(nil, int64(b2)))
					}
				}
			}
			a.Rows = [][]byte{row}
			return a
		}

		// Use printable keys starting with 'k' to avoid State Machine ownKinds tags.
		keyOf := func(b byte) []byte { return []byte{'k', 'a' + (b & 7)} }

		applyValid := func(muts ...logentry.Mutation) {
			lsn++
			curTime = curTime.Add(time.Microsecond)
			raw, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: curTime,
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
			op := ops[i] % 12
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
				applyValid(logentry.StreamAppend{Stream: logentry.StreamID(sid), Position: pos, Events: evs})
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
				applyValid(mut)
				if drop {
					delete(streamLen, sid)
				}

			case 5: // ColumnarAppend
				tid := uint64(7 + (b1 & 1))
				applyValid(buildColAppend(tid, b1, b2))

			case 6: // ColumnarDelete (tenant or whole-table)
				tid := uint64(7 + (b1 & 1))
				if tid == 7 && b2&1 == 0 {
					tenant := []string{"a", "b"}[(b2>>1)&1]
					applyValid(logentry.ColumnarDelete{TableID: tid, HasTenant: true, Tenant: tenant})
				} else {
					applyValid(logentry.ColumnarDelete{TableID: tid})
					schemas[tid] = &colSchema{
						hasTenant: tid == 7,
						cols:      []logentry.ColumnarAlterColumn{{ColumnID: 1, Kind: kindTS}, {ColumnID: 2, Kind: kindStr}},
						nextCol:   3,
						nextSeq:   schemas[tid].nextSeq,
					}
				}

			case 7: // ExpireColumnarParts
				tid := uint64(7 + (b1 & 1))
				day := day0 + int32(b2&1)
				maxTS := int64(day)*logentry.MicrosPerDay + int64(b2)*1_000_000
				applyValid(logentry.ExpireColumnarParts{
					TableID:    tid,
					Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: maxTS}},
				})

			case 8: // ColumnarAlterTable + optional background step
				tid := uint64(7 + (b1 & 1))
				sc := schemas[tid]
				alt := logentry.ColumnarAlterTable{TableID: tid}
				switch b2 % 3 {
				case 0: // Add column with empty []byte{} or non-empty default
					c := logentry.ColumnarAlterColumn{ColumnID: sc.nextCol, Kind: kindStr, HasOriginDefault: true}
					if b1&2 == 0 {
						c.OriginDefault = []byte{}
					} else {
						c.OriginDefault = []byte("d")
					}
					sc.nextCol++
					sc.cols = append(sc.cols, c)
				case 1: // Add nullable column with no origin default (NULL)
					c := logentry.ColumnarAlterColumn{ColumnID: sc.nextCol, Kind: kindI64}
					sc.nextCol++
					sc.cols = append(sc.cols, c)
				default: // Drop a column if more than 2 exist
					if len(sc.cols) > 2 {
						idx := len(sc.cols) - 1
						alt.DroppedColumnIDs = []uint32{sc.cols[idx].ColumnID}
						sc.cols = slices.Delete(sc.cols, idx, idx+1)
					} else {
						c := logentry.ColumnarAlterColumn{ColumnID: sc.nextCol, Kind: kindI64, HasOriginDefault: true, OriginDefault: binary.AppendVarint(nil, 7)}
						sc.nextCol++
						sc.cols = append(sc.cols, c)
					}
				}
				alt.Columns = slices.Clone(sc.cols)
				applyValid(alt)
				if st, err := mA.PlanColumnarStep(); err == nil && st != nil {
					if rerr := st.Run(); rerr == nil {
						if cerr := mA.CommitColumnarStep(st); cerr != nil {
							st.Release()
							t.Fatalf("CommitColumnarStep: %v", cerr)
						}
					}
					st.Release()
				}

			case 9: // Checkpoint or Split Flush recovery check
				if b1&1 == 0 {
					if err := mA.Checkpoint(); err != nil {
						t.Fatalf("Checkpoint at LSN %d: %v", lsn, err)
					}
				} else {
					// Split Flush: flush KV alone without flushing Columnar MemParts,
					// then verify reopening on a CoW Clone replays C+1..K to the exact Digest.
					if err := mA.tables.Flush(); err != nil {
						t.Fatalf("Split Flush at LSN %d: %v", lsn, err)
					}
					wantDig, err := mA.Digest()
					if err != nil {
						t.Fatalf("Digest after Split Flush: %v", err)
					}
					snap := fsA.Clone()
					recM, err := Open(snap, "sm", Options{Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})}, StreamSegmentSize: 128})
					if err != nil {
						t.Fatalf("Open split-flush clone at LSN %d: %v", lsn, err)
					}
					if recM.AppliedLSN() < recM.StateLSN() {
						if v, verr := recM.Views().View(); verr == nil {
							_ = v.Close()
							_ = recM.Close()
							t.Fatalf("View succeeded during split replay at %d/%d", recM.AppliedLSN(), recM.StateLSN())
						}
						if _, derr := recM.Digest(); derr == nil {
							_ = recM.Close()
							t.Fatalf("Digest succeeded during split replay at %d/%d", recM.AppliedLSN(), recM.StateLSN())
						}
					}
					for recM.AppliedLSN() < lsn {
						next := recM.AppliedLSN() + 1
						if err := recM.Apply(next, log[next-1]); err != nil {
							_ = recM.Close()
							t.Fatalf("split-flush replay LSN %d: %v", next, err)
						}
					}
					gotDig, err := recM.Digest()
					if err != nil {
						_ = recM.Close()
						t.Fatalf("Digest of split-flush recovery: %v", err)
					}
					if err := recM.Close(); err != nil {
						t.Fatalf("Close split-flush recovery: %v", err)
					}
					if gotDig != wantDig {
						t.Fatalf("split-flush recovery Digest %s != %s at LSN %d", gotDig, wantDig, lsn)
					}
				}

			case 10: // Pin View and verify Digest invariance across later mutations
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
					if cerr := old.v.Close(); err == nil {
						err = cerr
					}
					if err != nil {
						t.Fatalf("pinned View.Digest/Close: %v", err)
					}
					if d != old.want {
						t.Fatalf("pinned View Digest drifted from %s to %s", old.want, d)
					}
				}
				pinnedViews = append(pinnedViews, pinned{v: v, want: wantDig})

			case 11: // Rejected invalid entry leaves Digest and pinned Views unchanged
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
				case 3:
					bad, _ = logentry.EncodeEntry(logentry.Entry{
						LeaderTime: curTime,
						Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.ColumnarTableKey(7), Value: []byte{1, 0}}},
					})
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
		if cerr := vB.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			t.Fatalf("mB View.Digest/Close: %v", err)
		}
		if vBDig != digA {
			t.Fatalf("replay View.Digest mismatch: %s != %s", vBDig, digA)
		}
	})
}
