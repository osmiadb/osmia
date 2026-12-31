package queryprocessor

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

var errFirstRowFound = errors.New("first row found")

// shardMapOf reads the locally applied ShardMap from meta, falling back to
// shardmap.Default() when no ShardMap record is persisted yet.
func shardMapOf(meta *Processor) (sm shardmap.Map, retErr error) {
	if meta == nil {
		return shardmap.Default(), nil
	}
	v, err := meta.storage.View()
	if err != nil {
		return shardmap.Map{}, snapshots.StateStopped()
	}
	raw, found, gerr := v.Get(keyspace.ShardMapKey())
	if cerr := v.Close(); cerr != nil {
		return shardmap.Map{}, errors.Join(gerr, cerr)
	}
	if gerr != nil {
		return shardmap.Map{}, gerr
	}
	if !found {
		return shardmap.Default(), nil
	}
	sm, uerr := shardmap.Unmarshal(raw)
	if uerr != nil {
		return shardmap.Map{}, unreadableShardMap(uerr)
	}
	return sm, nil
}

// ownedBuckets returns the sorted, deduplicated virtual buckets (0..1023)
// owned by shardID for tenant type tt under sm. In single-shard mode it
// returns all buckets 0..1023 for any tenant type.
func ownedBuckets(multiShard bool, sm shardmap.Map, shardID ids.ShardID, tt ids.TenantTypeID) []uint16 {
	if tt == ids.NoTenantType {
		return nil
	}
	if !multiShard {
		all := make([]uint16, keyspace.BucketCount)
		for i := range all {
			all[i] = uint16(i)
		}
		return all
	}
	if shardID == shardmap.GlobalID {
		return nil
	}
	var out []uint16
	for _, r := range sm.Ranges {
		if r.ShardID != shardID {
			continue
		}
		for b := r.Start; b < r.End; b++ {
			out = append(out, b)
		}
	}
	for tn, sid := range sm.Pins {
		if sid == shardID && tn.TypeID == tt {
			out = append(out, keyspace.BucketOf(tn.TypeID, tn.ID))
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func contiguousBucketRuns(buckets []uint16) [][2]uint16 {
	if len(buckets) == 0 {
		return nil
	}
	var runs [][2]uint16
	lo := buckets[0]
	hi := lo + 1
	for _, b := range buckets[1:] {
		if b == hi {
			hi++
			continue
		}
		runs = append(runs, [2]uint16{lo, hi})
		lo, hi = b, b+1
	}
	runs = append(runs, [2]uint16{lo, hi})
	return runs
}

func jobProgressTypeSpan(tt ids.TenantTypeID) keyspace.Span {
	prefix := binary.BigEndian.AppendUint64(keys.JobProgress.Tag(), uint64(tt))
	return keyspace.Span{
		Start: binary.BigEndian.AppendUint16(append([]byte(nil), prefix...), 0),
		End:   binary.BigEndian.AppendUint16(append([]byte(nil), prefix...), keyspace.BucketCount),
	}
}

// listTablesCtx is catalog.ListObjects of the tables. It returns the error of
// ctx before it reads the next name or decodes the next definition. A catalog
// can be large, and a task that stops must not wait for all of it.
func listTablesCtx(ctx context.Context, scan catalog.Scan, get catalog.Get) ([]catalog.Named[*catalog.Table], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return catalog.ListObjects[*catalog.Table](
		func(lower, upper []byte, fn func(key, value []byte) error) error {
			return scan(lower, upper, func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				return fn(key, value)
			})
		},
		func(key []byte) ([]byte, bool, error) {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			return get(key)
		})
}

type bucketProgressEntry struct {
	bucket uint16
	key    []byte
	prog   jobfmt.JobProgress
}

func scanJobProgressOnView(
	shardID ids.ShardID,
	scan func(lower, upper []byte, fn func(key, value []byte) error) error,
	tt ids.TenantTypeID,
	jobID ids.JobID,
) ([]bucketProgressEntry, error) {
	sp := jobProgressTypeSpan(tt)
	var out []bucketProgressEntry
	err := scan(sp.Start, sp.End, func(key, value []byte) error {
		keyTT, bucket, keyJID, derr := keyspace.DecodeJobProgressKey(key)
		if derr != nil {
			return unreadableKey(shardID, keys.JobProgress, derr)
		}
		if keyTT != tt || keyJID != jobID {
			return nil
		}
		prog, perr := jobfmt.DecodeJobProgress(value)
		if perr != nil {
			return unreadableJobProgress(shardID, keyTT, bucket, keyJID, perr)
		}
		keyCopy := make([]byte, len(key))
		copy(keyCopy, key)
		out = append(out, bucketProgressEntry{
			bucket: bucket,
			key:    keyCopy,
			prog:   prog,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b bucketProgressEntry) int {
		return cmp.Compare(a.bucket, b.bucket)
	})
	return out, nil
}

func bucketDoneIntervals(entries []bucketProgressEntry) [][2]uint16 {
	var intervals [][2]uint16
	for _, e := range entries {
		if cur, done := e.prog.Cursor.(jobfmt.CursorBucketDone); done {
			hi := cur.ThroughBucket
			if hi < e.bucket {
				continue
			}
			intervals = append(intervals, [2]uint16{e.bucket, hi})
		}
	}
	return intervals
}

func isBucketDone(b uint16, intervals [][2]uint16) bool {
	for _, iv := range intervals {
		if b >= iv[0] && b <= iv[1] {
			return true
		}
	}
	return false
}

func summarizeShardProgress(owned []uint16, entries []bucketProgressEntry) (totalProcessed uint64, allDone bool, firstIncomplete jobfmt.ProgressCursor, anyFound bool) {
	anyFound = len(entries) > 0
	byBucket := make(map[uint16]jobfmt.JobProgress, len(entries))
	for _, e := range entries {
		totalProcessed += e.prog.ProcessedRows
		byBucket[e.bucket] = e.prog
	}
	intervals := bucketDoneIntervals(entries)
	allDone = true
	firstIncomplete = jobfmt.CursorNotStarted{}
	sawIncomplete := false
	for _, b := range owned {
		if isBucketDone(b, intervals) {
			continue
		}
		allDone = false
		if !sawIncomplete {
			if prog, ok := byBucket[b]; ok {
				firstIncomplete = prog.Cursor
				sawIncomplete = true
			}
		}
	}
	return totalProcessed, allDone, firstIncomplete, anyFound
}

type bucketWork interface {
	bucketWork()
}

type bucketWorkAllDone struct {
	totalProcessed uint64
}

type bucketWorkEmptySpan struct {
	bucket          uint16
	progKey         []byte
	bucketProcessed uint64
	throughBucket   uint16
	rangeStart      []byte
	rangeEnd        []byte
}

type bucketWorkResumeTenant struct {
	bucket            uint16
	progKey           []byte
	bucketProcessed   uint64
	tenantID          string
	legacyPK          []byte
	legacyMoveFromKey []byte
	legacyDoneThrough uint16
}

type bucketWorkStartTenant struct {
	bucket          uint16
	progKey         []byte
	bucketProcessed uint64
	tenant          keyspace.Tenant
	gapStart        []byte
	gapEnd          []byte
}

func (bucketWorkAllDone) bucketWork()      {}
func (bucketWorkEmptySpan) bucketWork()    {}
func (bucketWorkResumeTenant) bucketWork() {}
func (bucketWorkStartTenant) bucketWork()  {}

func firstRowInSpan(
	scan func(lower, upper []byte, fn func(key, value []byte) error) error,
	lower, upper []byte,
) ([]byte, bool, error) {
	var foundKey []byte
	var found bool
	if bytes.Compare(lower, upper) >= 0 {
		return nil, false, nil
	}
	err := scan(lower, upper, func(key, _ []byte) error {
		foundKey = make([]byte, len(key))
		copy(foundKey, key)
		found = true
		return errFirstRowFound
	})
	if errors.Is(err, errFirstRowFound) {
		err = nil
	}
	return foundKey, found, err
}

// checkEmptySpanInTx records [lower, upper) in tx's OCC read set and reports
// whether any key now exists in that range.
func checkEmptySpanInTx(tx *txn.Tx, lower, upper []byte) (bool, error) {
	if bytes.Compare(lower, upper) >= 0 {
		return false, nil
	}
	_, found, err := firstRowInSpan(func(lo, hi []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lo, hi, fn)
	}, lower, upper)
	return found, err
}

func nextBucketWork(
	shardID ids.ShardID,
	scan func(lower, upper []byte, fn func(key, value []byte) error) error,
	owned []uint16,
	tableID ids.ObjectID,
	tt ids.TenantTypeID,
	jobID ids.JobID,
	allowLegacyBucket0 bool,
) (bucketWork, error) {
	entries, err := scanJobProgressOnView(shardID, scan, tt, jobID)
	if err != nil {
		return nil, err
	}
	var totalProcessed uint64
	byBucket := make(map[uint16]bucketProgressEntry, len(entries))
	for _, e := range entries {
		totalProcessed += e.prog.ProcessedRows
		byBucket[e.bucket] = e
	}
	intervals := bucketDoneIntervals(entries)
	if allowLegacyBucket0 {
		if e0, has0 := byBucket[0]; has0 {
			if cur0, isAR := e0.prog.Cursor.(jobfmt.CursorAfterRow); isAR && len(cur0.PrimaryKey) > 0 {
				if tid, hasTID := cur0.TenantID.Get(); hasTID {
					targetBucket := keyspace.BucketOf(tt, tid)
					if targetBucket > 0 && slices.Contains(owned, targetBucket) && !isBucketDone(targetBucket, intervals) {
						if _, hasTarget := byBucket[targetBucket]; !hasTarget {
							return bucketWorkResumeTenant{
								bucket:            targetBucket,
								progKey:           keyspace.JobProgressKey(tt, targetBucket, jobID),
								bucketProcessed:   e0.prog.ProcessedRows,
								tenantID:          tid,
								legacyPK:          cur0.PrimaryKey,
								legacyMoveFromKey: e0.key,
								legacyDoneThrough: targetBucket - 1,
							}, nil
						}
					}
				}
			}
		}
	}
	for _, run := range contiguousBucketRuns(owned) {
		lo, hi := run[0], run[1]
		for b := lo; b < hi; {
			if isBucketDone(b, intervals) {
				b++
				continue
			}
			if e, hasEntry := byBucket[b]; hasEntry {
				switch cur := e.prog.Cursor.(type) {
				case jobfmt.CursorAfterRow:
					tid, hasTID := cur.TenantID.Get()
					if !hasTID {
						return nil, unreadableJobProgress(shardID, tt, b, jobID, fmt.Errorf("bucket %d progress for job %s has CursorAfterRow without tenant_id", b, jobID))
					}
					return bucketWorkResumeTenant{
						bucket:          b,
						progKey:         e.key,
						bucketProcessed: e.prog.ProcessedRows,
						tenantID:        tid,
						legacyPK:        cur.PrimaryKey,
					}, nil
				case jobfmt.CursorAfterTenant:
					bucketSpan, serr := codec.TableRowSpan(tableID, keyspace.BucketsForType(tt, b, b+1))
					if serr != nil {
						return nil, serr
					}
					prevSpan, serr := codec.TableRowSpan(tableID, keyspace.ForTenant(tt, cur.TenantID).Scope())
					if serr != nil {
						return nil, serr
					}
					start := prevSpan.End
					firstKey, found, ferr := firstRowInSpan(scan, start, bucketSpan.End)
					if ferr != nil {
						return nil, ferr
					}
					if !found {
						return bucketWorkEmptySpan{
							bucket:          b,
							progKey:         e.key,
							bucketProcessed: e.prog.ProcessedRows,
							throughBucket:   b,
							rangeStart:      start,
							rangeEnd:        bucketSpan.End,
						}, nil
					}
					_, kt, _, derr := codec.DecodeTableRowPrefix(firstKey, tt)
					if derr != nil {
						return nil, derr
					}
					return bucketWorkStartTenant{
						bucket:          b,
						progKey:         e.key,
						bucketProcessed: e.prog.ProcessedRows,
						tenant:          kt,
						gapStart:        start,
						gapEnd:          firstKey,
					}, nil
				case jobfmt.CursorNotStarted:
					bucketSpan, serr := codec.TableRowSpan(tableID, keyspace.BucketsForType(tt, b, b+1))
					if serr != nil {
						return nil, serr
					}
					firstKey, found, ferr := firstRowInSpan(scan, bucketSpan.Start, bucketSpan.End)
					if ferr != nil {
						return nil, ferr
					}
					if !found {
						return bucketWorkEmptySpan{
							bucket:          b,
							progKey:         e.key,
							bucketProcessed: e.prog.ProcessedRows,
							throughBucket:   b,
							rangeStart:      bucketSpan.Start,
							rangeEnd:        bucketSpan.End,
						}, nil
					}
					_, kt, _, derr := codec.DecodeTableRowPrefix(firstKey, tt)
					if derr != nil {
						return nil, derr
					}
					return bucketWorkStartTenant{
						bucket:          b,
						progKey:         e.key,
						bucketProcessed: e.prog.ProcessedRows,
						tenant:          kt,
						gapStart:        bucketSpan.Start,
						gapEnd:          firstKey,
					}, nil
				case jobfmt.CursorBucketDone:
					b++
					continue
				}
			}

			bEnd := b + 1
			for bEnd < hi && !isBucketDone(bEnd, intervals) {
				if _, hasEntry := byBucket[bEnd]; hasEntry {
					break
				}
				bEnd++
			}
			span, serr := codec.TableRowSpan(tableID, keyspace.BucketsForType(tt, b, bEnd))
			if serr != nil {
				return nil, serr
			}
			firstKey, found, ferr := firstRowInSpan(scan, span.Start, span.End)
			if ferr != nil {
				return nil, ferr
			}
			progKey := keyspace.JobProgressKey(tt, b, jobID)
			if !found {
				return bucketWorkEmptySpan{
					bucket:          b,
					progKey:         progKey,
					bucketProcessed: 0,
					throughBucket:   bEnd - 1,
					rangeStart:      span.Start,
					rangeEnd:        span.End,
				}, nil
			}
			_, kt, _, derr := codec.DecodeTableRowPrefix(firstKey, tt)
			if derr != nil {
				return nil, derr
			}
			if kt.Bucket() > b {
				emptySpan, eserr := codec.TableRowSpan(tableID, keyspace.BucketsForType(tt, b, kt.Bucket()))
				if eserr != nil {
					return nil, eserr
				}
				return bucketWorkEmptySpan{
					bucket:          b,
					progKey:         progKey,
					bucketProcessed: 0,
					throughBucket:   kt.Bucket() - 1,
					rangeStart:      emptySpan.Start,
					rangeEnd:        emptySpan.End,
				}, nil
			}
			return bucketWorkStartTenant{
				bucket:          b,
				progKey:         progKey,
				bucketProcessed: 0,
				tenant:          kt,
				gapStart:        span.Start,
				gapEnd:          firstKey,
			}, nil
		}
	}
	return bucketWorkAllDone{totalProcessed: totalProcessed}, nil
}

// isShardFinishedAfter returns true if writing CursorBucketDone{ThroughBucket:
// through} at bucket completes every remaining bucket in owned.
func isShardFinishedAfter(entries []bucketProgressEntry, owned []uint16, bucket, through uint16) bool {
	intervals := bucketDoneIntervals(entries)
	intervals = append(intervals, [2]uint16{bucket, through})
	for _, b := range owned {
		if !isBucketDone(b, intervals) {
			return false
		}
	}
	return true
}

// totalProcessedAfter returns the sum of ProcessedRows across entries,
// replacing bucket's value with nextBucketProcessed.
func totalProcessedAfter(entries []bucketProgressEntry, bucket uint16, nextBucketProcessed uint64) uint64 {
	total := nextBucketProcessed
	for _, e := range entries {
		if e.bucket != bucket {
			total += e.prog.ProcessedRows
		}
	}
	return total
}
