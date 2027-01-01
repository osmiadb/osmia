package access

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type chunkScanTxn struct {
	*pageMemTxn
	remainingReadRecord int64
	lookupEntries       uint64
	getCalls            uint64
	lookupCalls         uint64
	deleteBeforeGet     map[string]bool
	failGetKey          map[string]error
	corruptGetKey       map[string][]byte
	failLookupAt        int
	failLookupErr       error
}

func newChunkScanTxn() *chunkScanTxn {
	return &chunkScanTxn{
		pageMemTxn:          newPageMemTxn(),
		remainingReadRecord: math.MaxInt64,
	}
}

func (c *chunkScanTxn) RemainingReadRecord() int64 { return c.remainingReadRecord }

func (c *chunkScanTxn) resetCounts() {
	c.lookupEntries = 0
	c.getCalls = 0
	c.lookupCalls = 0
}

func (c *chunkScanTxn) kvReads() uint64 { return c.lookupEntries + c.getCalls }

func (c *chunkScanTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	c.lookupCalls++
	if c.failLookupAt > 0 && int(c.lookupCalls) == c.failLookupAt {
		return c.failLookupErr
	}
	return c.pageMemTxn.LookupRange(lower, upper, func(key, value []byte) error {
		c.lookupEntries++
		return fn(key, value)
	})
}

func (c *chunkScanTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	c.getCalls++
	if err := c.failGetKey[string(key)]; err != nil {
		return nil, false, err
	}
	if c.deleteBeforeGet[string(key)] {
		delete(c.deleteBeforeGet, string(key))
		if err := c.Delete(key); err != nil {
			return nil, false, err
		}
	}
	if raw, ok := c.corruptGetKey[string(key)]; ok {
		return raw, true, nil
	}
	return c.pageMemTxn.Get(src, key)
}

func seedChunkRows(t *testing.T, tx *chunkScanTxn, acct *account.Statement, tbl codec.Table, ids []int64, pad string) {
	t.Helper()
	for _, id := range ids {
		vals := []types.Value{types.Int64Value(id), types.Int64Value(id), types.StringValue(pad)}
		row, err := codec.Encode(tbl, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &tbl, "seed", rowwrite.Change{New: checkedRow(t, tbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
}

func mustRowKey(t *testing.T, tbl codec.Table, id int64) []byte {
	t.Helper()
	k, err := tbl.RowKey([]types.Value{types.Int64Value(id)})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mustPKBytes(t *testing.T, tbl codec.Table, id int64) []byte {
	t.Helper()
	k := mustRowKey(t, tbl, id)
	_, _, pk, err := tablekey.DecodeTableRowPrefix(k, tbl.Def.TenantTypeID())
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(pk)
}

func mustResumeKeySet(t *testing.T, tbl codec.Table, ks scanplan.KeySet, afterPK opt.Val[[]byte]) scanplan.KeySet {
	t.Helper()
	pk, ok := afterPK.Get()
	if !ok {
		return ks
	}
	kt, err := codec.KeyTenant(tbl.Def, tbl.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	lastKey, err := codec.TableRowKeyFromPK(tbl.Def.ID, kt, pk)
	if err != nil {
		t.Fatal(err)
	}
	return ks.ResumeAfter(codec.KeyAfter(lastKey))
}

func baseChunkConfig(tx *chunkScanTxn, acct *account.Statement, tbl codec.Table, ks scanplan.KeySet) ScanChunkConfig {
	return ScanChunkConfig{
		Source:             source.TransactionalScan(tx, tx),
		LookupRange:        tx.LookupRange,
		Get:                tx.Get,
		Account:            acct,
		Table:              tbl,
		KeySet:             ks,
		Need:               codec.Every(),
		MaxRows:            opt.None[int](),
		SubBatchCap:        opt.None[int](),
		MaxReadBytes:       64 << 20,
		MaxWriteBytes:      64 << 20,
		MaxHeldBytes:       opt.Some[int64](account.MemoryMax / 2),
		MinStatementMemory: opt.None[int64](),
		ReadRecordReserve:  opt.None[int64](),
		CountScanBytes:     true,
	}
}

func makeRowKeySet(t *testing.T, tbl codec.Table, disjointIDs opt.Val[[]int64]) scanplan.KeySet {
	t.Helper()
	rowSpace, err := tablekey.TableRowSpan(tbl.Def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	ids, hasDisjoint := disjointIDs.Get()
	if !hasDisjoint {
		ks, err := scanplan.KeySetOf(rowSpace, rowSpace)
		if err != nil {
			t.Fatal(err)
		}
		return ks
	}
	spans := make([]keyspace.Span, 0, len(ids))
	for _, id := range ids {
		k := mustRowKey(t, tbl, id)
		spans = append(spans, keyspace.Span{Start: k, End: codec.KeyAfter(k)})
	}
	ks, err := scanplan.KeySetOf(rowSpace, spans...)
	if err != nil {
		t.Fatal(err)
	}
	return ks
}

func TestScanChunkKeySetResumeParity(t *testing.T) {
	tbl := pageTestTable(t)
	tx := newChunkScanTxn()
	acct := statementAccount(t)
	const total = 130
	allIDs := make([]int64, total)
	evenIDs := make([]int64, 0, total/2)
	for i := range total {
		id := int64(i + 1)
		allIDs[i] = id
		if id%2 == 0 {
			evenIDs = append(evenIDs, id)
		}
	}
	seedChunkRows(t, tx, acct, tbl, allIDs, "p")

	rowSpace, err := tablekey.TableRowSpan(tbl.Def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	emptyRes, err := ScanChunk(baseChunkConfig(tx, acct, tbl, scanplan.EmptyKeySet(rowSpace)), func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
		t.Fatal("visit called for empty KeySet")
		return nil, nil
	})
	if err != nil || !emptyRes.ReachedEnd || emptyRes.VisitedRows != 0 || emptyRes.LastPK.IsSome() {
		t.Fatalf("empty KeySet result = (%+v, %v), want ReachedEnd=true VisitedRows=0 LastPK=None", emptyRes, err)
	}

	modes := []struct {
		name string
		ks   scanplan.KeySet
		want []int64
	}{
		{name: "single_span", ks: makeRowKeySet(t, tbl, opt.None[[]int64]()), want: allIDs},
		{name: "multi_span", ks: makeRowKeySet(t, tbl, opt.Some(evenIDs)), want: evenIDs},
	}
	maxRowsList := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 64, 1025}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			var fullSeq []int64
			cfg := baseChunkConfig(tx, acct, tbl, mode.ks)
			cfg.SubBatchCap = opt.Some(7)
			res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
				fullSeq = append(fullSeq, old.Values()[0].AsInt64())
				return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
			})
			if err != nil || !res.ReachedEnd || res.VisitedRows != len(mode.want) {
				t.Fatalf("full scan = (%+v, %v), want %d rows ReachedEnd=true", res, err, len(mode.want))
			}
			if !slices.Equal(fullSeq, mode.want) {
				t.Fatalf("full scan seq = %v, want %v", fullSeq, mode.want)
			}

			for _, maxRows := range maxRowsList {
				var (
					got     []int64
					afterPK opt.Val[[]byte]
					prevPK  []byte
				)
				for {
					ccfg := baseChunkConfig(tx, acct, tbl, mustResumeKeySet(t, tbl, mode.ks, afterPK))
					ccfg.MaxRows = opt.Some(maxRows)
					ccfg.SubBatchCap = opt.Some(3)
					chunkRes, cerr := ScanChunk(ccfg, func(old codec.KVRow, pkBytes []byte, _ int) (ScanChunkVisitResult, error) {
						got = append(got, old.Values()[0].AsInt64())
						// Mutate the visitor slice to confirm LastPK is unaliased.
						if len(pkBytes) > 0 {
							pkBytes[0] ^= 0xff
						}
						return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
					})
					if cerr != nil {
						t.Fatalf("maxRows=%d: ScanChunk error: %v", maxRows, cerr)
					}
					if chunkRes.VisitedRows > maxRows {
						t.Fatalf("maxRows=%d: VisitedRows=%d exceeded cap", maxRows, chunkRes.VisitedRows)
					}
					if pk, ok := chunkRes.LastPK.Get(); ok {
						if prevPK != nil && bytes.Compare(pk, prevPK) <= 0 {
							t.Fatalf("maxRows=%d: LastPK did not strictly advance (%x -> %x)", maxRows, prevPK, pk)
						}
						prevPK = bytes.Clone(pk)
						afterPK = opt.Some(bytes.Clone(pk))
						// Mutate returned LastPK to ensure caller mutation does not corrupt internal state.
						if len(pk) > 0 {
							pk[0] ^= 0xaa
						}
					} else if !chunkRes.ReachedEnd {
						t.Fatalf("maxRows=%d: stopped without LastPK", maxRows)
					}
					if chunkRes.ReachedEnd {
						break
					}
				}
				if !slices.Equal(got, fullSeq) {
					t.Fatalf("maxRows=%d: chunked seq len=%d != full seq len=%d", maxRows, len(got), len(fullSeq))
				}
			}
		})
	}
}

func TestScanChunkBoundaries(t *testing.T) {
	tbl := pageTestTable(t)
	tx := newChunkScanTxn()
	acct := statementAccount(t)
	ids := []int64{1, 2, 3, 4, 5, 6}
	seedChunkRows(t, tx, acct, tbl, ids, strings.Repeat("x", 256))
	ks := makeRowKeySet(t, tbl, opt.None[[]int64]())

	t.Run("max_read_bytes", func(t *testing.T) {
		var rowSize int64
		fullRes, err := ScanChunk(baseChunkConfig(tx, acct, tbl, ks), func(_ codec.KVRow, _ []byte, size int) (ScanChunkVisitResult, error) {
			if rowSize == 0 {
				rowSize = int64(size)
			} else if int64(size) != rowSize {
				t.Fatalf("row size = %d, want uniform %d", size, rowSize)
			}
			return ScanChunkAccept{}, nil
		})
		if err != nil || !fullRes.ReachedEnd || fullRes.VisitedRows != len(ids) || rowSize <= 0 {
			t.Fatalf("size probe = (%+v, %v, rowSize=%d), want %d rows with rowSize > 0", fullRes, err, rowSize, len(ids))
		}

		for _, tc := range []struct {
			name        string
			maxRead     int64
			wantVisited []int
			wantEntries []uint64
		}{
			{
				name:        "tiny_visits_row0",
				maxRead:     10,
				wantVisited: []int{1, 1, 1, 1, 1, 1},
				// Each non-final chunk reads batch + lookahead row, then one probe row after batchFull.
				wantEntries: []uint64{3, 3, 3, 3, 3, 1},
			},
			{
				name:        "exact_two_rows",
				maxRead:     2 * rowSize,
				wantVisited: []int{2, 2, 2},
				wantEntries: []uint64{4, 4, 2},
			},
			{
				name:        "one_byte_under_two_rows",
				maxRead:     2*rowSize - 1,
				wantVisited: []int{1, 1, 1, 1, 1, 1},
				wantEntries: []uint64{3, 3, 3, 3, 3, 1},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got []int64
				var afterPK opt.Val[[]byte]
				for i, wantVisited := range tc.wantVisited {
					tx.resetCounts()
					ccfg := baseChunkConfig(tx, acct, tbl, mustResumeKeySet(t, tbl, ks, afterPK))
					ccfg.MaxReadBytes = tc.maxRead
					cRes, cerr := ScanChunk(ccfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
						got = append(got, old.Values()[0].AsInt64())
						return ScanChunkAccept{}, nil
					})
					if cerr != nil {
						t.Fatalf("chunk %d error: %v", i, cerr)
					}
					wantEnd := i == len(tc.wantVisited)-1
					if cRes.VisitedRows != wantVisited || cRes.ReachedEnd != wantEnd {
						t.Fatalf("chunk %d: res=%+v, want VisitedRows=%d ReachedEnd=%t", i, cRes, wantVisited, wantEnd)
					}
					if tx.lookupEntries != tc.wantEntries[i] {
						t.Fatalf("chunk %d: lookupEntries=%d, want %d", i, tx.lookupEntries, tc.wantEntries[i])
					}
					afterPK = cRes.LastPK
				}
				if !slices.Equal(got, ids) {
					t.Fatalf("parity = %v, want %v", got, ids)
				}
			})
		}
	})

	t.Run("sub_batch_cap", func(t *testing.T) {
		tx.resetCounts()
		cfg := baseChunkConfig(tx, acct, tbl, ks)
		cfg.SubBatchCap = opt.Some(2)
		cfg.MaxReadBytes = 64 << 20
		var got []int64
		res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
			got = append(got, old.Values()[0].AsInt64())
			return ScanChunkAccept{}, nil
		})
		if err != nil || res.VisitedRows != len(ids) || !res.ReachedEnd {
			t.Fatalf("SubBatchCap = (%+v, %v), want VisitedRows=%d ReachedEnd=true", res, err, len(ids))
		}
		if !slices.Equal(got, ids) {
			t.Fatalf("SubBatchCap parity = %v, want %v", got, ids)
		}
		if tx.lookupCalls != 3 || tx.lookupEntries != 8 {
			t.Fatalf("SubBatchCap lookupCalls=%d lookupEntries=%d, want 3 and 8", tx.lookupCalls, tx.lookupEntries)
		}
	})

	t.Run("max_write_bytes", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			maxWrite    int64
			wantVisited []int
		}{
			{name: "below_single_row", maxWrite: 40, wantVisited: []int{1, 1, 1, 1, 1, 1}},
			{name: "exact_two_rows", maxWrite: 100, wantVisited: []int{2, 2, 2}},
			{name: "one_byte_over_two_rows", maxWrite: 101, wantVisited: []int{3, 3}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got []int64
				var afterPK opt.Val[[]byte]
				for i, wantVisited := range tc.wantVisited {
					cfg := baseChunkConfig(tx, acct, tbl, mustResumeKeySet(t, tbl, ks, afterPK))
					cfg.MaxWriteBytes = tc.maxWrite
					res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
						got = append(got, old.Values()[0].AsInt64())
						return ScanChunkAccept{WriteBytes: 50, HeldBytes: 0}, nil
					})
					if err != nil {
						t.Fatalf("chunk %d error: %v", i, err)
					}
					wantEnd := i == len(tc.wantVisited)-1
					if res.VisitedRows != wantVisited || res.ReachedEnd != wantEnd {
						t.Fatalf("chunk %d: res=%+v, want VisitedRows=%d ReachedEnd=%t", i, res, wantVisited, wantEnd)
					}
					afterPK = res.LastPK
				}
				if !slices.Equal(got, ids) {
					t.Fatalf("parity = %v, want %v", got, ids)
				}
			})
		}
	})

	t.Run("max_held_bytes", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			maxHeld     int64
			wantVisited []int
		}{
			{name: "below_single_row", maxHeld: 40, wantVisited: []int{1, 1, 1, 1, 1, 1}},
			{name: "exact_two_rows", maxHeld: 100, wantVisited: []int{2, 2, 2}},
			{name: "one_byte_over_two_rows", maxHeld: 101, wantVisited: []int{3, 3}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got []int64
				var afterPK opt.Val[[]byte]
				for i, wantVisited := range tc.wantVisited {
					cfg := baseChunkConfig(tx, acct, tbl, mustResumeKeySet(t, tbl, ks, afterPK))
					cfg.MaxHeldBytes = opt.Some(tc.maxHeld)
					res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
						got = append(got, old.Values()[0].AsInt64())
						return ScanChunkAccept{WriteBytes: 0, HeldBytes: 50}, nil
					})
					if err != nil {
						t.Fatalf("chunk %d error: %v", i, err)
					}
					wantEnd := i == len(tc.wantVisited)-1
					if res.VisitedRows != wantVisited || res.ReachedEnd != wantEnd {
						t.Fatalf("chunk %d: res=%+v, want VisitedRows=%d ReachedEnd=%t", i, res, wantVisited, wantEnd)
					}
					afterPK = res.LastPK
				}
				if !slices.Equal(got, ids) {
					t.Fatalf("parity = %v, want %v", got, ids)
				}
			})
		}
	})

	t.Run("min_statement_memory", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			headroom    int64
			wantVisited []int
		}{
			{name: "exact_two_rows", headroom: 20, wantVisited: []int{2, 2, 2}},
			{name: "one_byte_over_two_rows", headroom: 21, wantVisited: []int{3, 3}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got []int64
				var afterPK opt.Val[[]byte]
				for i, wantVisited := range tc.wantVisited {
					mAcct := statementAccount(t)
					cfg := baseChunkConfig(tx, mAcct, tbl, mustResumeKeySet(t, tbl, ks, afterPK))
					cfg.MaxHeldBytes = opt.None[int64]()
					cfg.MinStatementMemory = opt.Some(mAcct.Available() - tc.headroom)
					res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
						if herr := mAcct.Hold(10); herr != nil {
							return nil, herr
						}
						got = append(got, old.Values()[0].AsInt64())
						return ScanChunkAccept{}, nil
					})
					if err != nil {
						t.Fatalf("chunk %d error: %v", i, err)
					}
					wantEnd := i == len(tc.wantVisited)-1
					if res.VisitedRows != wantVisited || res.ReachedEnd != wantEnd {
						t.Fatalf("chunk %d: res=%+v, want VisitedRows=%d ReachedEnd=%t", i, res, wantVisited, wantEnd)
					}
					afterPK = res.LastPK
				}
				if !slices.Equal(got, ids) {
					t.Fatalf("parity = %v, want %v", got, ids)
				}
			})
		}
	})

	t.Run("read_record_reserve", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			reserve     int64
			wantVisited []int
		}{
			{name: "exact_two_rows", reserve: 50, wantVisited: []int{2, 2, 2}},
			{name: "one_byte_below_reserve", reserve: 49, wantVisited: []int{3, 3}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got []int64
				var afterPK opt.Val[[]byte]
				for i, wantVisited := range tc.wantVisited {
					rtx := newChunkScanTxn()
					rtx.pageMemTxn = tx.pageMemTxn
					rtx.remainingReadRecord = 100
					cfg := baseChunkConfig(rtx, acct, tbl, mustResumeKeySet(t, tbl, ks, afterPK))
					cfg.ReadRecordReserve = opt.Some(tc.reserve)
					res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
						rtx.remainingReadRecord -= 25
						got = append(got, old.Values()[0].AsInt64())
						return ScanChunkAccept{}, nil
					})
					if err != nil {
						t.Fatalf("chunk %d error: %v", i, err)
					}
					wantEnd := i == len(tc.wantVisited)-1
					if res.VisitedRows != wantVisited || res.ReachedEnd != wantEnd {
						t.Fatalf("chunk %d: res=%+v, want VisitedRows=%d ReachedEnd=%t", i, res, wantVisited, wantEnd)
					}
					afterPK = res.LastPK
				}
				if !slices.Equal(got, ids) {
					t.Fatalf("parity = %v, want %v", got, ids)
				}
			})
		}
	})

	t.Run("stop_before_row_preserves_cursor_and_visited_rows", func(t *testing.T) {
		var chunk1 []int64
		cfg := baseChunkConfig(tx, acct, tbl, ks)
		res1, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
			id := old.Values()[0].AsInt64()
			if id == 3 {
				return ScanChunkStopBefore{}, nil
			}
			chunk1 = append(chunk1, id)
			return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
		})
		if err != nil {
			t.Fatalf("chunk1 error: %v", err)
		}
		wantPK2 := mustPKBytes(t, tbl, 2)
		gotPK, hasPK := res1.LastPK.Get()
		if res1.VisitedRows != 2 || res1.ReachedEnd || !hasPK || !bytes.Equal(gotPK, wantPK2) || res1.FailedPK.IsSome() {
			t.Fatalf("chunk1 = %+v, want VisitedRows=2 LastPK=%x FailedPK=None ReachedEnd=false", res1, wantPK2)
		}
		if !slices.Equal(chunk1, []int64{1, 2}) {
			t.Fatalf("chunk1 rows = %v, want [1 2]", chunk1)
		}

		var chunk2 []int64
		res2, err := ScanChunk(baseChunkConfig(tx, acct, tbl, mustResumeKeySet(t, tbl, ks, res1.LastPK)), func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
			chunk2 = append(chunk2, old.Values()[0].AsInt64())
			return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
		})
		if err != nil || !res2.ReachedEnd || res2.VisitedRows != 4 {
			t.Fatalf("chunk2 = (%+v, %v), want VisitedRows=4 ReachedEnd=true", res2, err)
		}
		if !slices.Equal(chunk2, []int64{3, 4, 5, 6}) {
			t.Fatalf("chunk2 rows = %v, want [3 4 5 6]", chunk2)
		}
	})

	t.Run("stop_before_first_row_and_invalid_results_fail_internal", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			result ScanChunkVisitResult
		}{
			{name: "stop_before_row0", result: ScanChunkStopBefore{}},
			{name: "nil_result", result: nil},
			{name: "ptr_accept", result: &ScanChunkAccept{}},
			{name: "ptr_stop_before", result: &ScanChunkStopBefore{}},
			{name: "typed_nil_accept", result: (*ScanChunkAccept)(nil)},
			{name: "typed_nil_stop_before", result: (*ScanChunkStopBefore)(nil)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := baseChunkConfig(tx, acct, tbl, ks)
				cfg.MaxRows = opt.Some(1)
				calls := 0
				res, err := ScanChunk(cfg, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
					calls++
					return tc.result, nil
				})
				wantReason(t, tc.name, err, reasons.Internal)
				if calls != 1 || res.VisitedRows != 0 || res.ReachedEnd || res.LastPK.IsSome() {
					t.Fatalf("%s: calls=%d res=%+v, want calls=1 VisitedRows=0 ReachedEnd=false LastPK=None", tc.name, calls, res)
				}
			})
		}
	})

	t.Run("count_scan_bytes_toggle", func(t *testing.T) {
		aOn := statementAccount(t)
		cOn := baseChunkConfig(tx, aOn, tbl, ks)
		cOn.CountScanBytes = true
		if _, err := ScanChunk(cOn, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if aOn.ScannedBytes() == 0 {
			t.Fatal("CountScanBytes=true recorded 0 scanned bytes")
		}

		aOff := statementAccount(t)
		cOff := baseChunkConfig(tx, aOff, tbl, ks)
		cOff.CountScanBytes = false
		if _, err := ScanChunk(cOff, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
		}); err != nil {
			t.Fatal(err)
		}
		if aOff.ScannedBytes() != 0 {
			t.Fatalf("CountScanBytes=false recorded %d scanned bytes, want 0", aOff.ScannedBytes())
		}
	})

	t.Run("invalid_config", func(t *testing.T) {
		badMax := baseChunkConfig(tx, acct, tbl, ks)
		badMax.MaxRows = opt.Some(0)
		if _, err := ScanChunk(badMax, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{}, nil
		}); err == nil {
			t.Fatal("expected error for MaxRows=0")
		}
		badSub := baseChunkConfig(tx, acct, tbl, ks)
		badSub.SubBatchCap = opt.Some(0)
		if _, err := ScanChunk(badSub, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{}, nil
		}); err == nil {
			t.Fatal("expected error for SubBatchCap=0")
		}
		badNil := baseChunkConfig(tx, acct, tbl, ks)
		badNil.Get = nil
		if _, err := ScanChunk(badNil, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{}, nil
		}); err == nil {
			t.Fatal("expected error for nil Get")
		}
	})

	t.Run("canceled_ctx_over_empty_spans", func(t *testing.T) {
		rowSpace, err := tablekey.TableRowSpan(tbl.Def.ID, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		spans := make([]keyspace.Span, 0, 1100)
		for i := range 1100 {
			k := mustRowKey(t, tbl, int64(1000+i*2))
			spans = append(spans, keyspace.Span{Start: k, End: codec.KeyAfter(k)})
		}
		emptyKS, err := scanplan.KeySetOf(rowSpace, spans...)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		cAcct := account.NewRequest(ctx, tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		_, err = ScanChunk(baseChunkConfig(tx, cAcct, tbl, emptyKS), func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{}, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled ctx over empty spans err = %v, want context.Canceled", err)
		}
	})
}

func TestScanChunkPhantomAbsentAndFailedPK(t *testing.T) {
	tbl := pageTestTable(t)
	splitErr := dberr.New(reasons.TxTooLarge, "tx too large")

	t.Run("phantom_absent_skipped_and_subbatch_advances", func(t *testing.T) {
		tx := newChunkScanTxn()
		acct := statementAccount(t)
		seedChunkRows(t, tx, acct, tbl, []int64{1, 2, 3, 4, 5}, strings.Repeat("z", 200))
		tx.deleteBeforeGet = map[string]bool{
			string(mustRowKey(t, tbl, 1)): true,
			string(mustRowKey(t, tbl, 2)): true,
			string(mustRowKey(t, tbl, 4)): true,
		}
		cfg := baseChunkConfig(tx, acct, tbl, makeRowKeySet(t, tbl, opt.None[[]int64]()))
		cfg.SubBatchCap = opt.Some(2)
		cfg.MaxReadBytes = 64 << 20
		var got []int64
		res, err := ScanChunk(cfg, func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
			got = append(got, old.Values()[0].AsInt64())
			return ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
		})
		if err != nil {
			t.Fatalf("ScanChunk error: %v", err)
		}
		if !slices.Equal(got, []int64{3, 5}) || res.VisitedRows != 2 || !res.ReachedEnd {
			t.Fatalf("phantom absent scan = (rows=%v, res=%+v), want ([3 5], VisitedRows=2, ReachedEnd=true)", got, res)
		}
		if tx.lookupCalls != 3 {
			t.Fatalf("lookupCalls = %d, want 3 sub-batches of size 2", tx.lookupCalls)
		}
	})

	t.Run("phantom_absent_clears_failed_pk", func(t *testing.T) {
		tx := newChunkScanTxn()
		acct := statementAccount(t)
		seedChunkRows(t, tx, acct, tbl, []int64{1, 3}, "p")
		tx.deleteBeforeGet = map[string]bool{string(mustRowKey(t, tbl, 1)): true}
		tx.failLookupAt = 2
		tx.failLookupErr = splitErr
		ks := makeRowKeySet(t, tbl, opt.Some([]int64{1, 3}))
		res, err := ScanChunk(baseChunkConfig(tx, acct, tbl, ks), func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{}, nil
		})
		if !errors.Is(err, splitErr) || res.VisitedRows != 0 || res.FailedPK.IsSome() || res.LastPK.IsSome() {
			t.Fatalf("phantom then lookup err = (%+v, %v), want VisitedRows=0 FailedPK=None LastPK=None", res, err)
		}
	})

	t.Run("failed_pk_on_get_row0_and_mid_chunk", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			failID      int64
			wantVisited int
			wantLastID  opt.Val[int64]
		}{
			{name: "row0", failID: 1, wantVisited: 0, wantLastID: opt.None[int64]()},
			{name: "row2", failID: 3, wantVisited: 2, wantLastID: opt.Some[int64](2)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx := newChunkScanTxn()
				acct := statementAccount(t)
				seedChunkRows(t, tx, acct, tbl, []int64{1, 2, 3}, "p")
				tx.failGetKey = map[string]error{string(mustRowKey(t, tbl, tc.failID)): splitErr}
				res, err := ScanChunk(baseChunkConfig(tx, acct, tbl, makeRowKeySet(t, tbl, opt.None[[]int64]())), func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
					return ScanChunkAccept{}, nil
				})
				if !errors.Is(err, splitErr) {
					t.Fatalf("err = %v, want %v", err, splitErr)
				}
				gotFail, hasFail := res.FailedPK.Get()
				wantFail := mustPKBytes(t, tbl, tc.failID)
				if res.VisitedRows != tc.wantVisited || !hasFail || !bytes.Equal(gotFail, wantFail) {
					t.Fatalf("res = %+v, want VisitedRows=%d FailedPK=%x", res, tc.wantVisited, wantFail)
				}
				if wantLast, hasWant := tc.wantLastID.Get(); hasWant {
					gotLast, hasLast := res.LastPK.Get()
					if !hasLast || !bytes.Equal(gotLast, mustPKBytes(t, tbl, wantLast)) {
						t.Fatalf("LastPK = %x (ok=%t), want %x", gotLast, hasLast, mustPKBytes(t, tbl, wantLast))
					}
				} else if res.LastPK.IsSome() {
					t.Fatalf("LastPK = %v, want None", res.LastPK)
				}
			})
		}
	})

	t.Run("failed_pk_on_decode_and_visit", func(t *testing.T) {
		tx := newChunkScanTxn()
		acct := statementAccount(t)
		seedChunkRows(t, tx, acct, tbl, []int64{1, 2, 3}, "p")
		tx.corruptGetKey = map[string][]byte{string(mustRowKey(t, tbl, 2)): {0xff}}
		res, err := ScanChunk(baseChunkConfig(tx, acct, tbl, makeRowKeySet(t, tbl, opt.None[[]int64]())), func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
			return ScanChunkAccept{}, nil
		})
		if err == nil {
			t.Fatal("expected decode error for corrupt value")
		}
		if gotFail, has := res.FailedPK.Get(); res.VisitedRows != 1 || !has || !bytes.Equal(gotFail, mustPKBytes(t, tbl, 2)) {
			t.Fatalf("corrupt decode res = %+v, want VisitedRows=1 FailedPK=%x", res, mustPKBytes(t, tbl, 2))
		}

		tx.corruptGetKey = nil
		resV, errV := ScanChunk(baseChunkConfig(tx, acct, tbl, makeRowKeySet(t, tbl, opt.None[[]int64]())), func(old codec.KVRow, _ []byte, _ int) (ScanChunkVisitResult, error) {
			if old.Values()[0].AsInt64() == 2 {
				return nil, splitErr
			}
			return ScanChunkAccept{}, nil
		})
		if !errors.Is(errV, splitErr) {
			t.Fatalf("visit err = %v, want %v", errV, splitErr)
		}
		if gotFail, has := resV.FailedPK.Get(); resV.VisitedRows != 1 || !has || !bytes.Equal(gotFail, mustPKBytes(t, tbl, 2)) {
			t.Fatalf("visit error res = %+v, want VisitedRows=1 FailedPK=%x", resV, mustPKBytes(t, tbl, 2))
		}
	})
}

func TestWorkScanChunkFlatPerChunkReads(t *testing.T) {
	sizes := workmeter.Sizes{Small: 200, Large: 2000}
	const maxRows = 16
	tbl := pageTestTable(t)

	for _, cache := range []string{"cold", "warm"} {
		for _, mode := range []string{"single_span", "multi_span"} {
			t.Run(cache+"/"+mode, func(t *testing.T) {
				workmeter.Check(t, cache+"/"+mode+"/kv_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					tx := newChunkScanTxn()
					acct := statementAccount(t)
					allIDs := make([]int64, n)
					evenIDs := make([]int64, 0, n)
					for i := range n {
						id := int64(i*2 + 2)
						allIDs[i] = id
						evenIDs = append(evenIDs, id)
					}
					seedChunkRows(t, tx, acct, tbl, allIDs, "p")
					var ks scanplan.KeySet
					if mode == "single_span" {
						ks = makeRowKeySet(t, tbl, opt.None[[]int64]())
					} else {
						ks = makeRowKeySet(t, tbl, opt.Some(evenIDs))
					}

					var afterPK opt.Val[[]byte]
					if cache == "warm" {
						wcfg := baseChunkConfig(tx, acct, tbl, ks)
						wcfg.MaxRows = opt.Some(maxRows)
						wres, werr := ScanChunk(wcfg, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
							return ScanChunkAccept{}, nil
						})
						if werr != nil || wres.VisitedRows != maxRows || wres.ReachedEnd {
							t.Fatalf("warmup n=%d: (%+v, %v), want VisitedRows=%d ReachedEnd=false", n, wres, werr, maxRows)
						}
						afterPK = wres.LastPK
					}

					tx.resetCounts()
					cfg := baseChunkConfig(tx, acct, tbl, mustResumeKeySet(t, tbl, ks, afterPK))
					cfg.MaxRows = opt.Some(maxRows)
					res, err := ScanChunk(cfg, func(codec.KVRow, []byte, int) (ScanChunkVisitResult, error) {
						return ScanChunkAccept{}, nil
					})
					if err != nil || res.VisitedRows != maxRows || res.ReachedEnd {
						t.Fatalf("measured n=%d: (%+v, %v), want VisitedRows=%d ReachedEnd=false", n, res, err, maxRows)
					}
					reads := tx.kvReads()
					if reads == 0 {
						t.Fatalf("n=%d: measured 0 KV reads", n)
					}
					return reads
				})
			})
		}
	}
}
