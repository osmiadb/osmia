package check

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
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
