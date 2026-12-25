package check

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
)

// ExtractJobFrames converts raw CommitLog frames into jobcheck.RawFrame
// values BEFORE BuildEpochCommits filters Data Shard catalog-sync entries,
// preserving local LSN, RefLSN, IsSync, and DroppedSpans range deletes.
func ExtractJobFrames(frames []commitlog.FrameEntry) ([]jobcheck.RawFrame, error) {
	shardCatalog := make(map[ids.ShardID]logentry.LSN)
	shardTables := make(map[ids.ShardID]map[catalog.ObjectID]*catalog.Table)
	out := make([]jobcheck.RawFrame, 0, len(frames))
	for _, fe := range frames {
		e, err := logentry.DecodeEntry(fe.LSN, fe.Data)
		if err != nil {
			return nil, fmt.Errorf("decode commit frame on %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
		}
		isSync := false
		if fe.ShardID != shardmap.MetaID && e.CatalogVersion > shardCatalog[fe.ShardID] {
			isSync = true
			shardCatalog[fe.ShardID] = e.CatalogVersion
		}
		var dropped []keyspace.Span
		if shardTables[fe.ShardID] == nil {
			shardTables[fe.ShardID] = make(map[catalog.ObjectID]*catalog.Table)
		}
		for _, m := range e.Mutations {
			switch mm := m.(type) {
			case logentry.TableDeleteRange:
				dropped = append(dropped, keyspace.Span{Start: mm.Lower, End: mm.Upper})
			case logentry.TablePut:
				if !bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()) {
					continue
				}
				oid, derr := catalog.DecodeDescriptorKey(mm.Key)
				if derr != nil {
					return nil, fmt.Errorf("decode descriptor key on %q at LSN %d: %w", fe.ShardID, fe.LSN, derr)
				}
				desc, derr := catalog.DecodeDescriptor(oid, mm.Value)
				if derr != nil {
					return nil, fmt.Errorf("decode descriptor %d on %q at LSN %d: %w", oid, fe.ShardID, fe.LSN, derr)
				}
				tbl, isTbl := desc.(*catalog.Table)
				if !isTbl {
					continue
				}
				if old := shardTables[fe.ShardID][oid]; old != nil {
					spans, serr := catalog.DroppedSpans(old, tbl)
					if serr != nil {
						return nil, fmt.Errorf("compute dropped spans for table %d on %q at LSN %d: %w", oid, fe.ShardID, fe.LSN, serr)
					}
					dropped = append(dropped, spans...)
				}
				shardTables[fe.ShardID][oid] = tbl
			}
		}
		out = append(out, jobcheck.RawFrame{
			ShardID:      fe.ShardID,
			LSN:          fe.LSN,
			RefLSN:       e.RefLSN,
			Entry:        e,
			IsSync:       isSync,
			DroppedSpans: dropped,
		})
	}
	return out, nil
}

// observeMetaJobTerminal records every job ID whose terminal 0x06 record
// physically committed on Meta so BuildEpochCommits can annotate subsequent
// Data Shard ProgressCleanup entries without reordering any shard's LSN stream.
func observeMetaJobTerminal(terminal map[ids.JobID]bool, e logentry.Entry) {
	var last map[ids.JobID]jobfmt.JobRecord
	for _, m := range e.Mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Job.Tag()) {
			continue
		}
		jid, err := keyspace.DecodeJobKey(put.Key)
		if err != nil {
			continue
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err != nil || rec.Spec == nil {
			continue
		}
		if last == nil {
			last = map[ids.JobID]jobfmt.JobRecord{}
		}
		last[jid] = rec
	}
	for _, jid := range slices.SortedFunc(maps.Keys(last), func(a, b ids.JobID) int { return a.Compare(b) }) {
		rec := last[jid]
		if rec.State().IsTerminal(rec.Spec.Kind()) {
			terminal[jid] = true
		}
	}
}

// jobPhysicallyTerminalIDs returns the sorted, deduplicated job IDs deleted by
// a pure Data Shard 0x27 JobProgressCleanup entry whose terminal Meta 0x06
// record physically preceded e in the CommitLog.
func jobPhysicallyTerminalIDs(terminal map[ids.JobID]bool, e logentry.Entry) []ids.JobID {
	if len(terminal) == 0 || len(e.Mutations) == 0 {
		return nil
	}
	var seen map[ids.JobID]struct{}
	for _, m := range e.Mutations {
		del, ok := m.(logentry.TableDelete)
		if !ok || !bytes.HasPrefix(del.Key, keys.JobProgress.Tag()) {
			return nil
		}
		_, _, jid, err := keyspace.DecodeJobProgressKey(del.Key)
		if err != nil {
			return nil
		}
		if !terminal[jid] {
			continue
		}
		if seen == nil {
			seen = map[ids.JobID]struct{}{}
		}
		seen[jid] = struct{}{}
	}
	if len(seen) == 0 {
		return nil
	}
	return slices.SortedFunc(maps.Keys(seen), func(a, b ids.JobID) int { return a.Compare(b) })
}
