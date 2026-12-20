package check

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// CheckRemovedKeys checks TX-2 on the keys that the committed entries
// removed. commits are the committed entries in LSN order. state is a state
// of the State Machine of the run, and layers is the content of its two
// layers. The check reads the entries up to the LSN of state.
//
//   - A committed entry that deletes the descriptor of an object drops the
//     object. The DB never gives an object ID again, so from that entry on,
//     the Table / State layer holds no key that begins with the ID of the
//     object: no row, no index entry, no unique entry, and no counter. It
//     also holds no descriptor of the object, and no name of it.
//   - A committed entry that deletes a range of keys, for DROP TABLE,
//     TRUNCATE TABLE, or PURGE TENANT, leaves no key of the range, unless
//     that entry or a later one puts the key. An entry applies its ranges
//     before its puts.
//
// A key that remains is a part of the mutation of the entry that did not
// appear: data of a dropped table, of a truncated table, or of a purged
// tenant.
//
// The check reads the keys of the layer, and not its files. A View that the
// DB took before the drop still reads the keys, and the files keep their
// bytes until such Views close. A read after the drop sees no key.
func CheckRemovedKeys(commits []history.Commit, state State, layers history.Model) []history.Violation {
	var vs []history.Violation
	add := func(format string, args ...any) {
		vs = append(vs, history.Violation{Check: history.CheckNameHistory, Invariant: "TX-2", Message: fmt.Sprintf(format, args...)})
	}
	// dropped holds the LSN of the entry that dropped each object.
	dropped := map[catalog.ObjectID]logentry.LSN{}
	// ranges are the ranges that the entries delete, and put holds the LSN
	// of the last entry that puts each key.
	type removal struct {
		lsn  logentry.LSN
		span keyspace.Span
	}
	type streamRangeRemoval struct {
		lsn    logentry.LSN
		stream logentry.StreamID
		ranges []logentry.StreamPosRange
	}
	var ranges []removal
	streamDrops := map[logentry.StreamID]logentry.LSN{}
	var streamRemovals []streamRangeRemoval
	put := map[string]logentry.LSN{}
	for _, c := range commits {
		if c.LSN > state.LSN {
			break
		}
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			add("the committed entry at LSN %d does not decode, so the check does not know whether it removes keys: %v", c.LSN, err)
			continue
		}
		for _, eff := range e.Mutations {
			switch eff := eff.(type) {
			case logentry.TablePut:
				put[string(eff.Key)] = c.LSN
			case logentry.TableDeleteRange:
				ranges = append(ranges, removal{lsn: c.LSN, span: keyspace.Span{Start: eff.Lower, End: eff.Upper}})
			case logentry.TableDelete:
				if !bytes.HasPrefix(eff.Key, keys.Descriptor.Tag()) {
					continue
				}
				id, err := catalog.DecodeDescriptorKey(eff.Key)
				if err != nil {
					add("the committed entry at LSN %d deletes the descriptor key %x, which does not decode: %v", c.LSN, eff.Key, err)
					continue
				}
				if _, ok := dropped[id]; !ok {
					dropped[id] = c.LSN
				}
			case logentry.StreamDelete:
				if eff.Drop {
					if _, ok := streamDrops[eff.Stream]; !ok {
						streamDrops[eff.Stream] = c.LSN
					}
				}
				if len(eff.Ranges) > 0 {
					streamRemovals = append(streamRemovals, streamRangeRemoval{lsn: c.LSN, stream: eff.Stream, ranges: eff.Ranges})
				}
			}
		}
	}
	sorted := slices.Sorted(maps.Keys(layers.Tables))
	// reported holds the keys of the violations, so that a key of a dropped
	// object is reported once, and not again for the range of the drop.
	reported := map[string]bool{}
	for _, id := range slices.Sorted(maps.Keys(dropped)) {
		lsn := dropped[id]
		for _, span := range catalog.TableSpans(id) {
			i, _ := slices.BinarySearch(sorted, string(span.Start))
			for ; i < len(sorted) && span.Contains([]byte(sorted[i])); i++ {
				reported[sorted[i]] = true
				add("the state at LSN %d has the key %x of the table %d, which the committed entry at LSN %d dropped", state.LSN, sorted[i], id, lsn)
			}
		}
		streamSpans := []keyspace.Span{
			streamkey.StreamEventGroupSpan(id),
			streamkey.StreamMetaGroupSpan(id),
		}
		for _, span := range streamSpans {
			i, _ := slices.BinarySearch(sorted, string(span.Start))
			for ; i < len(sorted) && span.Contains([]byte(sorted[i])); i++ {
				reported[sorted[i]] = true
				add("the state at LSN %d has the key %x of the stream %d, which the committed entry at LSN %d dropped", state.LSN, sorted[i], id, lsn)
			}
		}
		if endKey := string(streamkey.StreamEndKey(id)); layers.Tables[endKey] != "" {
			reported[endKey] = true
			add("the state at LSN %d has stream_end for the stream %d, which the committed entry at LSN %d dropped", state.LSN, id, lsn)
		}
		if _, ok := layers.Tables[string(catalog.DescriptorKey(id))]; ok {
			add("the state at LSN %d has the descriptor of the table %d, which the committed entry at LSN %d dropped", state.LSN, id, lsn)
		}
		if _, ok := layers.Streams[logentry.StreamID(id)]; ok {
			add("the state at LSN %d has stream %d in the stream layer, which the committed entry at LSN %d dropped", state.LSN, id, lsn)
		}
	}
	for _, r := range ranges {
		i, _ := slices.BinarySearch(sorted, string(r.span.Start))
		for ; i < len(sorted) && r.span.Contains([]byte(sorted[i])); i++ {
			key := sorted[i]
			if reported[key] || put[key] >= r.lsn {
				continue
			}
			reported[key] = true
			add("the state at LSN %d has the key %x, which the range [%x, %x) of the committed entry at LSN %d deleted, and no later entry puts", state.LSN, key, r.span.Start, r.span.End, r.lsn)
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(streamDrops)) {
		if _, isDropped := dropped[catalog.ObjectID(sid)]; isDropped {
			continue
		}
		if _, ok := layers.Streams[sid]; ok {
			add("the state at LSN %d has stream %d in the stream layer, which StreamDelete(drop) at LSN %d dropped", state.LSN, sid, streamDrops[sid])
		}
	}
	for _, sr := range streamRemovals {
		if _, isDropped := dropped[catalog.ObjectID(sr.stream)]; isDropped {
			continue
		}
		if _, isSDropped := streamDrops[sr.stream]; isSDropped {
			continue
		}
		for _, ev := range layers.Streams[sr.stream] {
			for _, rng := range sr.ranges {
				if ev.Pos >= uint64(rng.Start) && ev.Pos < uint64(rng.End) {
					add("the state at LSN %d has stream %d event at position %d, which StreamDelete [%d, %d) at LSN %d removed", state.LSN, sr.stream, ev.Pos, rng.Start, rng.End, sr.lsn)
					break
				}
			}
		}
	}
	// CheckState reports a name that does not decode.
	i, _ := slices.BinarySearch(sorted, string(keys.Name.Tag()))
	for ; i < len(sorted) && bytes.HasPrefix([]byte(sorted[i]), keys.Name.Tag()); i++ {
		_, name, err := catalog.DecodeNameKey([]byte(sorted[i]))
		if err != nil {
			continue
		}
		target, err := catalog.DecodeNameTarget([]byte(layers.Tables[sorted[i]]))
		if err != nil {
			continue
		}
		if lsn, ok := dropped[target.ID]; ok {
			add("the state at LSN %d has the name %s of the table %d, which the committed entry at LSN %d dropped", state.LSN, name, target.ID, lsn)
		}
	}
	return vs
}
