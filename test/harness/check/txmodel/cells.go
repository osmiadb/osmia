package txmodel

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

// External cell scene names counted by CheckCells from committed entries.
const (
	SceneCellWritten                = "cell_written"
	SceneCellKeptOnRowWrite         = "cell_kept_on_row_write"
	SceneCellDeletedOnShrink        = "cell_deleted_on_shrink"
	SceneCellDeletedAfterDropColumn = "cell_deleted_after_drop_column"
)

// CellSceneNames returns a fresh slice of the four external cell scene names.
func CellSceneNames() []string {
	return []string{
		SceneCellWritten,
		SceneCellKeptOnRowWrite,
		SceneCellDeletedOnShrink,
		SceneCellDeletedAfterDropColumn,
	}
}

func keyInRanges(key []byte, ranges []logentry.TableDeleteRange) bool {
	for _, r := range ranges {
		if (keyspace.Span{Start: r.Lower, End: r.Upper}).Contains(key) {
			return true
		}
	}
	return false
}

type entryCellLookup struct {
	puts   map[string][]byte
	dels   map[string]bool
	ranges []logentry.TableDeleteRange
	prior  map[string][]byte
}

func (l entryCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	if v, ok := l.puts[string(key)]; ok {
		return v, true, nil
	}
	if l.dels[string(key)] || keyInRanges(key, l.ranges) {
		return nil, false, nil
	}
	if l.prior != nil {
		if v, ok := l.prior[string(key)]; ok {
			return v, true, nil
		}
	}
	return nil, false, nil
}

func indexCellMutations(muts []logentry.Mutation) (puts map[string][]byte, dels map[string]bool) {
	if len(muts) == 0 {
		return nil, nil
	}
	puts = map[string][]byte{}
	dels = map[string]bool{}
	for _, mut := range muts {
		switch mm := mut.(type) {
		case logentry.TablePut:
			k := string(mm.Key)
			puts[k] = mm.Value
			delete(dels, k)
		case logentry.TableDelete:
			k := string(mm.Key)
			dels[k] = true
			delete(puts, k)
		}
	}
	return puts, dels
}

// cellLookup returns a codec.Lookup resolving row_cell keys from the entry's
// own cell mutations first (in any mutation order) and then from m.cells.
func (ch *EntryChanges) cellLookup(m *Model) entryCellLookup {
	puts, dels := indexCellMutations(ch.Cells)
	var prior map[string][]byte
	if m != nil {
		prior = m.cells
	}
	return entryCellLookup{puts: puts, dels: dels, ranges: ch.Ranges, prior: prior}
}

func walkRowMarks(raw []byte) (map[uint32]rowvalue.Mark, error) {
	var out map[uint32]rowvalue.Mark
	err := rowvalue.WalkMarks(raw, func(colID uint32, m rowvalue.Mark) error {
		if out == nil {
			out = map[uint32]rowvalue.Mark{}
		}
		out[colID] = m
		return nil
	})
	return out, err
}

func verifyMarkBytes(cellKey string, payload []byte, m rowvalue.Mark, what string, add func(invariant, format string, args ...any)) bool {
	if uint64(len(payload)) != m.EncodedLength {
		add("TX-2", "row_cell %x %s has %d bytes, mark expects %d", []byte(cellKey), what, len(payload), m.EncodedLength)
		return false
	}
	if sum := sha256.Sum256(payload); sum != m.SHA256 {
		add("TX-2", "row_cell %x %s SHA-256 mismatch against mark", []byte(cellKey), what)
		return false
	}
	if m.HasPrefix && (len(payload) < rowvalue.MarkStringPrefixBytes || !bytes.Equal(payload[:rowvalue.MarkStringPrefixBytes], m.StringPrefix[:])) {
		add("TX-2", "row_cell %x %s string prefix mismatch against mark", []byte(cellKey), what)
		return false
	}
	return true
}

// CheckCells checks the exact 0x2c row_cell puts and deletes of a committed
// entry ch against its row puts and deletes and the state of m before the
// entry, reporting any mismatch as a TX-2 violation naming the cell key. It
// returns the counts of external cell scenes observed in the entry.
func CheckCells(m *Model, ch *EntryChanges, add func(invariant, format string, args ...any)) checkcore.Scenes {
	scenes := checkcore.Scenes{}
	cellPuts, cellDels := indexCellMutations(ch.Cells)
	for _, k := range slices.Sorted(maps.Keys(cellPuts)) {
		if _, _, err := rowvalue.DecodeCellKey([]byte(k)); err != nil {
			add("TX-2", "writes malformed row_cell key %x: %v", []byte(k), err)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(cellDels)) {
		if _, _, err := rowvalue.DecodeCellKey([]byte(k)); err != nil {
			add("TX-2", "deletes malformed row_cell key %x: %v", []byte(k), err)
		}
	}

	wantPuts := map[string]rowvalue.Mark{}
	wantDels := map[string]string{}

	for _, rowKey := range slices.Sorted(maps.Keys(ch.Puts)) {
		tbl := ch.RowTables[rowKey]
		newMarks, err := walkRowMarks(ch.Puts[rowKey])
		if err != nil {
			continue
		}
		var oldMarks map[uint32]rowvalue.Mark
		if m != nil && !keyInRanges([]byte(rowKey), ch.Ranges) {
			if prevRaw, ok := m.rawRows[tbl.ID][rowKey]; ok {
				if parsed, perr := walkRowMarks(prevRaw); perr == nil {
					oldMarks = parsed
				}
			}
		}
		for _, colID := range slices.Sorted(maps.Keys(oldMarks)) {
			oldMark := oldMarks[colID]
			ckBytes, kerr := rowvalue.CellKey([]byte(rowKey), colID)
			if kerr != nil {
				add("TX-2", "row_cell key for table_row %x column %d failed to encode: %v", []byte(rowKey), colID, kerr)
				continue
			}
			ck := string(ckBytes)
			if newMark, stillMarked := newMarks[colID]; stillMarked {
				if newMark.EncodedLength == oldMark.EncodedLength && newMark.SHA256 == oldMark.SHA256 && !keyInRanges(ckBytes, ch.Ranges) {
					// Unchanged mark: no cell write or delete is expected;
					// verify the cell still exists and matches in prior state.
					if _, hasPut := cellPuts[ck]; hasPut || cellDels[ck] {
						continue
					}
					var priorVal []byte
					var hasPrior bool
					if m != nil {
						priorVal, hasPrior = m.cells[ck]
					}
					if !hasPrior {
						add("TX-2", "row_cell %x is missing for kept mark on table_row %x column %d (expected %d bytes)", ckBytes, []byte(rowKey), colID, newMark.EncodedLength)
						continue
					}
					if verifyMarkBytes(ck, priorVal, newMark, "for kept mark", add) {
						scenes[SceneCellKeptOnRowWrite]++
					}
					continue
				}
				wantPuts[ck] = newMark
				continue
			}
			if _, live := tbl.ColumnIndex(catalog.ColumnID(colID)); live {
				wantDels[ck] = "shrink"
			} else {
				wantDels[ck] = "drop_column"
			}
		}
		for _, colID := range slices.Sorted(maps.Keys(newMarks)) {
			if _, hadOld := oldMarks[colID]; hadOld {
				continue
			}
			ckBytes, kerr := rowvalue.CellKey([]byte(rowKey), colID)
			if kerr != nil {
				add("TX-2", "row_cell key for table_row %x column %d failed to encode: %v", []byte(rowKey), colID, kerr)
				continue
			}
			wantPuts[string(ckBytes)] = newMarks[colID]
		}
	}

	if m != nil {
		for _, key := range ch.Deletes {
			if !bytes.HasPrefix(key, keys.TableRow.Tag()) {
				continue
			}
			if _, alsoPut := ch.Puts[string(key)]; alsoPut || keyInRanges(key, ch.Ranges) {
				continue
			}
			id, err := checkcore.RowTable(key)
			if err != nil {
				continue
			}
			prevRaw, ok := m.rawRows[id][string(key)]
			if !ok {
				continue
			}
			oldMarks, err := walkRowMarks(prevRaw)
			if err != nil {
				continue
			}
			for _, colID := range slices.Sorted(maps.Keys(oldMarks)) {
				ckBytes, kerr := rowvalue.CellKey(key, colID)
				if kerr != nil {
					add("TX-2", "row_cell key for deleted table_row %x column %d failed to encode: %v", key, colID, kerr)
					continue
				}
				wantDels[string(ckBytes)] = "delete"
			}
		}
	}

	for _, ck := range slices.Sorted(maps.Keys(wantPuts)) {
		wantMark := wantPuts[ck]
		gotVal, hasPut := cellPuts[ck]
		if !hasPut {
			add("TX-2", "row_cell %x is missing for mark on table_row (expected %d bytes)", []byte(ck), wantMark.EncodedLength)
			continue
		}
		if verifyMarkBytes(ck, gotVal, wantMark, "put", add) {
			scenes[SceneCellWritten]++
		}
	}
	for _, ck := range slices.Sorted(maps.Keys(cellPuts)) {
		if _, wanted := wantPuts[ck]; !wanted {
			add("TX-2", "writes unexpected or needless row_cell %x", []byte(ck))
		}
	}
	for _, ck := range slices.Sorted(maps.Keys(wantDels)) {
		if !cellDels[ck] {
			add("TX-2", "row_cell %x was not deleted (%s)", []byte(ck), wantDels[ck])
			continue
		}
		switch wantDels[ck] {
		case "shrink":
			scenes[SceneCellDeletedOnShrink]++
		case "drop_column":
			scenes[SceneCellDeletedAfterDropColumn]++
		}
	}
	for _, ck := range slices.Sorted(maps.Keys(cellDels)) {
		if _, wanted := wantDels[ck]; !wanted {
			add("TX-2", "deletes unexpected row_cell %x", []byte(ck))
		}
	}
	return scenes
}
