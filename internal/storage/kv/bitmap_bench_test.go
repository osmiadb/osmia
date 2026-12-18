package kv_test

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

const (
	benchTableID         uint64 = 1
	benchStatusIndexID   uint64 = 1 // 10 distinct values -> dense Bitmap chunks (513 B)
	benchCategoryIndexID uint64 = 2 // 100 distinct values -> sparse Array chunks (~83 B)
	benchOrderIndexID    uint64 = 3 // 1,000 ordered buckets -> contiguous Run chunks (5 B)

	benchStatusCard   = 10
	benchCategoryCard = 100
	benchOrderBuckets = 1000
	benchOrderLimit   = 100
)

var benchScales = []struct {
	name string
	rows uint64
}{
	{name: "1M", rows: 1_000_000},
	{name: "100M", rows: 100_000_000},
}

var errBenchLimitReached = errors.New("limit reached")

type bitmapBenchStats struct {
	totalKeys  int64
	totalBytes int64
}

// setupBitmapBenchStore populates an EngineStore with canonical 4,096-bit
// forward bitmap chunks for one single tenant across three indexes covering
// rows [0 .. rows-1], then closes and reopens the store so reads hit real
// SSTable files.
//
// Row attributes:
//   - status(r)         = r % 10                        (Bitmap chunks, 513 B each)
//   - category(r)       = (r/10 + (r%10)*10) % 100      (Array chunks, 83 B each)
//   - created_bucket(r) = r / (rows / 1000)             (Run chunks, 5 B each)
//
// Because (status, category) maps bijectively onto r mod 1000, any pair
// (status=X, category=Y) matches exactly rows/1000 rows (1,000 at 1M;
// 100,000 at 100M).
func setupBitmapBenchStore(b *testing.B, rows uint64) (*kv.EngineStore, bitmapBenchStats) {
	b.Helper()
	fsys := vfs.NewMem()
	s, err := openBench(fsys)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	tenant := keyspace.ForTenant(testTenantType, "bench-tenant")
	numChunks := (rows + bitmap.ChunkBits - 1) / bitmap.ChunkBits

	var stats bitmapBenchStats
	var batch kv.Batch
	const batchLimit = 4096
	batchCount := 0
	flush := func() {
		if batchCount == 0 {
			return
		}
		if err := s.Write(&batch); err != nil {
			b.Fatalf("Write setup batch: %v", err)
		}
		batch = kv.Batch{}
		batchCount = 0
	}
	put := func(k, v []byte) {
		batch.Set(k, v)
		stats.totalKeys++
		stats.totalBytes += int64(len(k) + len(v))
		batchCount++
		if batchCount >= batchLimit {
			flush()
		}
	}

	// Precompute periodic full-chunk encodings for status (period 10 in chunkID)
	// and category (period 125 in chunkID since lcm(4096, 1000)/4096 = 125).
	const statusPeriod = 10
	statusTemplates := make([][]byte, statusPeriod)
	for rem := range statusPeriod {
		var c bitmap.Chunk
		for off := uint16(rem); off < bitmap.ChunkBits; off += benchStatusCard {
			c.Set(off)
		}
		statusTemplates[rem] = c.Encode()
	}

	const catPeriod = 125
	catTemplates := make([][benchCategoryCard][]byte, catPeriod)
	for p := range catPeriod {
		var chunks [benchCategoryCard]bitmap.Chunk
		base := uint64(p) * bitmap.ChunkBits
		for off := range uint16(bitmap.ChunkBits) {
			r := base + uint64(off)
			cat := (r/benchStatusCard + (r%benchStatusCard)*10) % benchCategoryCard
			chunks[cat].Set(off)
		}
		for v := range benchCategoryCard {
			catTemplates[p][v] = chunks[v].Encode()
		}
	}
	if statusTemplates[0][0] != bitmap.TagBitmap {
		b.Fatalf("status template encoded as tag %02x, want TagBitmap", statusTemplates[0][0])
	}
	if catTemplates[0][0][0] != bitmap.TagArray {
		b.Fatalf("category template encoded as tag %02x, want TagArray", catTemplates[0][0][0])
	}

	// 1. Write status forward chunks (sorted by value, then chunkID).
	for val := range uint64(benchStatusCard) {
		for cid := range numChunks {
			base := cid * bitmap.ChunkBits
			var encoded []byte
			if base+bitmap.ChunkBits <= rows {
				rem := (int(val) - int(base%benchStatusCard) + benchStatusCard) % benchStatusCard
				encoded = statusTemplates[rem]
			} else {
				var c bitmap.Chunk
				rem := (int(val) - int(base%benchStatusCard) + benchStatusCard) % benchStatusCard
				limit := rows - base
				for off := uint64(rem); off < limit; off += benchStatusCard {
					c.Set(uint16(off))
				}
				encoded = c.Encode()
			}
			if encoded == nil {
				continue
			}
			k, err := tablekey.BitmapForwardKey(ids.ObjectID(benchTableID), ids.IndexID(benchStatusIndexID), tenant, tablekey.BitmapOf(tablekey.Int64(int64(val))), ids.ChunkID(cid))
			if err != nil {
				b.Fatalf("BitmapForwardKey status: %v", err)
			}
			put(k, encoded)
		}
	}

	// 2. Write category forward chunks (sorted by value, then chunkID).
	for val := range uint64(benchCategoryCard) {
		for cid := range numChunks {
			base := cid * bitmap.ChunkBits
			var encoded []byte
			if base+bitmap.ChunkBits <= rows {
				encoded = catTemplates[cid%catPeriod][val]
			} else {
				var c bitmap.Chunk
				limit := rows - base
				for off := range limit {
					r := base + off
					if (r/benchStatusCard+(r%benchStatusCard)*10)%benchCategoryCard == val {
						c.Set(uint16(off))
					}
				}
				encoded = c.Encode()
			}
			if encoded == nil {
				continue
			}
			k, err := tablekey.BitmapForwardKey(ids.ObjectID(benchTableID), ids.IndexID(benchCategoryIndexID), tenant, tablekey.BitmapOf(tablekey.Int64(int64(val))), ids.ChunkID(cid))
			if err != nil {
				b.Fatalf("BitmapForwardKey category: %v", err)
			}
			put(k, encoded)
		}
	}

	// 3. Write created_bucket forward chunks (contiguous Run chunks, sorted by bucket then chunkID).
	rowsPerBucket := rows / benchOrderBuckets
	var fullChunk bitmap.Chunk
	for off := range uint16(bitmap.ChunkBits) {
		fullChunk.Set(off)
	}
	fullEncoded := fullChunk.Encode()
	if fullEncoded[0] != bitmap.TagRun {
		b.Fatalf("full order chunk encoded as tag %02x, want TagRun", fullEncoded[0])
	}

	for bucket := range uint64(benchOrderBuckets) {
		loRow := bucket * rowsPerBucket
		hiRow := loRow + rowsPerBucket - 1
		if bucket == benchOrderBuckets-1 {
			hiRow = rows - 1
		}
		loCID := tablekey.BitmapChunkID(ids.RowID(loRow))
		hiCID := tablekey.BitmapChunkID(ids.RowID(hiRow))
		for cid := loCID; cid <= hiCID; cid++ {
			cStart := cid * bitmap.ChunkBits
			cEnd := cStart + bitmap.ChunkBits - 1
			var encoded []byte
			if ids.ChunkID(loRow) <= cStart && ids.ChunkID(hiRow) >= cEnd {
				encoded = fullEncoded
			} else {
				var c bitmap.Chunk
				sOff := uint16(0)
				if ids.ChunkID(loRow) > cStart {
					sOff = uint16(ids.ChunkID(loRow) - cStart)
				}
				eOff := uint16(bitmap.ChunkBits - 1)
				if ids.ChunkID(hiRow) < cEnd {
					eOff = uint16(ids.ChunkID(hiRow) - cStart)
				}
				for off := sOff; off <= eOff; off++ {
					c.Set(off)
				}
				encoded = c.Encode()
			}
			k, err := tablekey.BitmapForwardKey(ids.ObjectID(benchTableID), ids.IndexID(benchOrderIndexID), tenant, tablekey.BitmapOf(tablekey.Int64(int64(bucket))), cid)
			if err != nil {
				b.Fatalf("BitmapForwardKey order: %v", err)
			}
			put(k, encoded)
		}
	}
	flush()

	// Close and reopen so all benchmark data resides in flushed SSTable files.
	if err := s.Close(); err != nil {
		b.Fatalf("Close after setup: %v", err)
	}
	s, err = openBench(fsys)
	if err != nil {
		b.Fatalf("Reopen after setup: %v", err)
	}
	b.Cleanup(func() {
		if err := s.Close(); err != nil {
			b.Errorf("Close: %v", err)
		}
	})
	return s, stats
}

func scanBitmapValue(r kv.Reader, indexID uint64, tenant keyspace.Tenant, val int64) (*bitmap.RoaringBitmap, int, int64, error) {
	span, err := tablekey.BitmapForwardValueSpan(ids.ObjectID(benchTableID), ids.IndexID(indexID), tenant, tablekey.BitmapOf(tablekey.Int64(val)))
	if err != nil {
		return nil, 0, 0, err
	}
	rb := bitmap.NewRoaring()
	chunks := 0
	var scannedBytes int64
	err = r.Scan(span.Start, span.End, func(k, v []byte) error {
		_, _, _, _, cid, derr := tablekey.DecodeBitmapForwardKey(k, testTenantType, tablekey.Int64Kind)
		if derr != nil {
			return derr
		}
		if aerr := rb.AddChunk(uint64(cid), v); aerr != nil {
			return aerr
		}
		chunks++
		scannedBytes += int64(len(k) + len(v))
		return nil
	})
	if err != nil {
		return nil, 0, 0, err
	}
	return rb, chunks, scannedBytes, nil
}

// BenchmarkBitmapIndex measures single-tenant bitmap index costs on
// kv.EngineStore at 1M-row and 100M-row scales:
//   - multi_cond_read: AND intersection of a dense Bitmap index (10 values) and
//     a sparse Array index (100 values), verifying exact expected match count.
//   - key_order_read: filtered ORDER BY ... LIMIT 100 scan over the Run-encoded
//     ordered index with early termination.
//   - write: single-row insert updating 3 forward chunks, 3 reverse keys,
//     row_id_map, and row_id_counter in one KV batch.
func BenchmarkBitmapIndex(b *testing.B) {
	tenant := keyspace.ForTenant(testTenantType, "bench-tenant")
	for _, sc := range benchScales {
		b.Run("rows="+sc.name, func(b *testing.B) {
			store, stats := setupBitmapBenchStore(b, sc.rows)
			snap, err := store.View()
			if err != nil {
				b.Fatalf("View: %v", err)
			}
			b.Cleanup(func() {
				if err := snap.Close(); err != nil {
					b.Errorf("View.Close: %v", err)
				}
			})
			wantMatches := sc.rows / (benchStatusCard * benchCategoryCard)

			b.Run("op=multi_cond_read", func(b *testing.B) {
				var totalChunks int64
				var totalBytes int64
				var totalRoaring int64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					stVal := int64(i % benchStatusCard)
					catVal := int64((i * 7) % benchCategoryCard)
					bmStatus, c1, b1, err := scanBitmapValue(snap, benchStatusIndexID, tenant, stVal)
					if err != nil {
						b.Fatalf("scan status: %v", err)
					}
					bmCat, c2, b2, err := scanBitmapValue(snap, benchCategoryIndexID, tenant, catVal)
					if err != nil {
						b.Fatalf("scan category: %v", err)
					}
					peak := bmStatus.ByteSize() + bmCat.ByteSize()
					bmStatus.And(bmCat)
					if got := bmStatus.Cardinality(); got != wantMatches {
						b.Fatalf("AND cardinality = %d, want %d", got, wantMatches)
					}
					totalChunks += int64(c1 + c2)
					totalBytes += b1 + b2
					totalRoaring += peak
				}
				b.StopTimer()
				b.ReportMetric(float64(totalChunks)/float64(b.N), "chunks/op")
				b.ReportMetric(float64(totalBytes)/float64(b.N), "kv_bytes/op")
				b.ReportMetric(float64(totalRoaring)/float64(b.N), "roaring_bytes/op")
				b.ReportMetric(float64(stats.totalBytes)/(1<<20), "store_MiB")
			})

			b.Run("op=key_order_read", func(b *testing.B) {
				orderSpan, err := tablekey.BitmapForwardSpan(ids.ObjectID(benchTableID), ids.IndexID(benchOrderIndexID), tenant)
				if err != nil {
					b.Fatalf("BitmapForwardSpan: %v", err)
				}
				var totalOrderChunks int64
				var totalRoaring int64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					stVal := int64(i % benchStatusCard)
					catVal := int64((i * 7) % benchCategoryCard)
					bmStatus, _, _, err := scanBitmapValue(snap, benchStatusIndexID, tenant, stVal)
					if err != nil {
						b.Fatalf("scan status: %v", err)
					}
					bmCat, _, _, err := scanBitmapValue(snap, benchCategoryIndexID, tenant, catVal)
					if err != nil {
						b.Fatalf("scan category: %v", err)
					}
					totalRoaring += bmStatus.ByteSize() + bmCat.ByteSize()
					bmStatus.And(bmCat)

					collected := make([]uint64, 0, benchOrderLimit)
					orderChunks := 0
					err = snap.Scan(orderSpan.Start, orderSpan.End, func(k, v []byte) error {
						_, _, _, _, cid, derr := tablekey.DecodeBitmapForwardKey(k, testTenantType, tablekey.Int64Kind)
						if derr != nil {
							return derr
						}
						ch, derr := bitmap.DecodeChunk(v)
						if derr != nil {
							return derr
						}
						orderChunks++
						ch.ForEach(func(off uint16) bool {
							rid := tablekey.BitmapRowID(cid, off)
							if bmStatus.Contains(uint64(rid)) {
								collected = append(collected, uint64(rid))
								if len(collected) >= benchOrderLimit {
									return false
								}
							}
							return true
						})
						if len(collected) >= benchOrderLimit {
							return errBenchLimitReached
						}
						return nil
					})
					if err != nil && !errors.Is(err, errBenchLimitReached) {
						b.Fatalf("order scan: %v", err)
					}
					if len(collected) != benchOrderLimit {
						b.Fatalf("key-order read collected %d rows, want %d", len(collected), benchOrderLimit)
					}
					totalOrderChunks += int64(orderChunks)
				}
				b.StopTimer()
				b.ReportMetric(float64(totalOrderChunks)/float64(b.N), "order_chunks/op")
				b.ReportMetric(float64(totalRoaring)/float64(b.N), "roaring_bytes/op")
			})

			b.Run("op=write", func(b *testing.B) {
				// Simulate Adjudicator's cached chunk map for hot tail chunks.
				chunkCache := map[string][]byte{}
				ctrKey, err := tablekey.RowIdCounterKey(ids.ObjectID(benchTableID), tenant)
				if err != nil {
					b.Fatalf("RowIdCounterKey: %v", err)
				}
				revValStatus, _ := tablekey.EncodeBitmapValue(tablekey.BitmapOf(tablekey.Int64(0)))
				revValCat, _ := tablekey.EncodeBitmapValue(tablekey.BitmapOf(tablekey.Int64(0)))
				revValOrder, _ := tablekey.EncodeBitmapValue(tablekey.BitmapOf(tablekey.Int64(benchOrderBuckets - 1)))
				pkPayload := make([]byte, 16)
				applied := []byte{0x08, 0x80, 0x80, 0x04}

				var totalBatchBytes int64
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rid := sc.rows + uint64(i)
					cid := tablekey.BitmapChunkID(ids.RowID(rid))
					off := tablekey.BitmapChunkOffset(ids.RowID(rid))
					stVal := int64(rid % benchStatusCard)
					catVal := int64((rid/benchStatusCard + (rid%benchStatusCard)*10) % benchCategoryCard)
					ordVal := int64(benchOrderBuckets - 1)

					var batch kv.Batch
					var batchBytes int64
					updateFwd := func(indexID uint64, val int64) {
						k, err := tablekey.BitmapForwardKey(ids.ObjectID(benchTableID), ids.IndexID(indexID), tenant, tablekey.BitmapOf(tablekey.Int64(val)), cid)
						if err != nil {
							b.Fatalf("BitmapForwardKey: %v", err)
						}
						raw, ok := chunkCache[string(k)]
						if !ok {
							raw, _, err = store.Get(k)
							if err != nil {
								b.Fatalf("Get: %v", err)
							}
						}
						next, err := bitmap.ApplyChunk(raw, []uint16{off}, nil)
						if err != nil {
							b.Fatalf("ApplyChunk: %v", err)
						}
						chunkCache[string(k)] = next
						batch.Set(k, next)
						batchBytes += int64(len(k) + len(next))
					}
					updateFwd(benchStatusIndexID, stVal)
					updateFwd(benchCategoryIndexID, catVal)
					updateFwd(benchOrderIndexID, ordVal)

					// Reverse keys (0x01) + row_id_map + row_id_counter.
					r1, err := tablekey.BitmapReverseKey(ids.ObjectID(benchTableID), ids.IndexID(benchStatusIndexID), tenant, ids.RowID(rid))
					if err != nil {
						b.Fatalf("BitmapReverseKey: %v", err)
					}
					r2, err := tablekey.BitmapReverseKey(ids.ObjectID(benchTableID), ids.IndexID(benchCategoryIndexID), tenant, ids.RowID(rid))
					if err != nil {
						b.Fatalf("BitmapReverseKey: %v", err)
					}
					r3, err := tablekey.BitmapReverseKey(ids.ObjectID(benchTableID), ids.IndexID(benchOrderIndexID), tenant, ids.RowID(rid))
					if err != nil {
						b.Fatalf("BitmapReverseKey: %v", err)
					}
					mapKey, err := tablekey.RowIdMapKey(ids.ObjectID(benchTableID), tenant, ids.RowID(rid))
					if err != nil {
						b.Fatalf("RowIdMapKey: %v", err)
					}
					ctrVal := binary.AppendUvarint([]byte{0x08}, rid)
					batch.Set(r1, revValStatus)
					batch.Set(r2, revValCat)
					batch.Set(r3, revValOrder)
					batch.Set(mapKey, pkPayload)
					batch.Set(ctrKey, ctrVal)
					batch.SetApplied(applied)
					batchBytes += int64(len(r1) + len(revValStatus) + len(r2) + len(revValCat) + len(r3) + len(revValOrder) + len(mapKey) + len(pkPayload) + len(ctrKey) + len(ctrVal))

					if err := store.Write(&batch); err != nil {
						b.Fatalf("Write: %v", err)
					}
					totalBatchBytes += batchBytes
				}
				b.StopTimer()
				b.ReportMetric(float64(totalBatchBytes)/float64(b.N), "batch_bytes/op")
			})
		})
	}
}

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1
