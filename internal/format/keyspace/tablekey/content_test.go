package tablekey_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

var (
	contentSink tablekey.Content
	boolSink    bool
)

func TestContentClassificationCoversAllKinds(t *testing.T) {
	wantTable := map[keys.Kind]tablekey.Content{
		keys.TableRow:          tablekey.ContentRowData,
		keys.IndexEntry:        tablekey.ContentRowData,
		keys.UniqueEntry:       tablekey.ContentRowData,
		keys.RowIdMap:          tablekey.ContentRowData,
		keys.RowCell:           tablekey.ContentRowData,
		keys.AutoIncrement:     tablekey.ContentCounter,
		keys.RowIdCounter:      tablekey.ContentCounter,
		keys.ColumnarPart:      tablekey.ContentColumnarCopy,
		keys.ColumnarWatermark: tablekey.ContentColumnarCopy,
		keys.ColumnarMark:      tablekey.ContentColumnarCopy,
	}

	var rowCount, counterCount, columnarCount int
	for _, k := range keys.Kinds() {
		want, wantOK := wantTable[k]
		got, gotOK := tablekey.ContentOf(k)
		if got != want || gotOK != wantOK {
			t.Errorf("ContentOf(%s) = (%d, %t), want (%d, %t)", k.Name(), got, gotOK, want, wantOK)
		}
		if gotRow := tablekey.IsRowDataKind(k); gotRow != (wantOK && want == tablekey.ContentRowData) {
			t.Errorf("IsRowDataKind(%s) = %t, want %t", k.Name(), gotRow, wantOK && want == tablekey.ContentRowData)
		}
		if gotCounter := tablekey.IsCounterKind(k); gotCounter != (wantOK && want == tablekey.ContentCounter) {
			t.Errorf("IsCounterKind(%s) = %t, want %t", k.Name(), gotCounter, wantOK && want == tablekey.ContentCounter)
		}
		if gotCol := tablekey.IsColumnarCopyKind(k); gotCol != (wantOK && want == tablekey.ContentColumnarCopy) {
			t.Errorf("IsColumnarCopyKind(%s) = %t, want %t", k.Name(), gotCol, wantOK && want == tablekey.ContentColumnarCopy)
		}
		if wantOK {
			switch want {
			case tablekey.ContentRowData:
				rowCount++
			case tablekey.ContentCounter:
				counterCount++
			case tablekey.ContentColumnarCopy:
				columnarCount++
			}
		}

		wantKey := wantOK && want == tablekey.ContentColumnarCopy
		longKey := append(k.Tag(), make([]byte, 48)...)
		for _, sample := range [][]byte{k.Tag(), append(k.Tag(), 0x01, 0xff), longKey} {
			if gotKey := tablekey.IsColumnarKey(sample); gotKey != wantKey {
				t.Errorf("IsColumnarKey(%x) for %s = %t, want %t", sample, k.Name(), gotKey, wantKey)
			}
		}
	}
	if rowCount != 5 || counterCount != 2 || columnarCount != 3 {
		t.Fatalf("counts = (row=%d, counter=%d, columnar=%d), want (5, 2, 3)", rowCount, counterCount, columnarCount)
	}

	var zero keys.Kind
	if got, ok := tablekey.ContentOf(zero); ok || got != 0 {
		t.Errorf("ContentOf(zero) = (%d, %t), want (0, false)", got, ok)
	}
	if tablekey.IsRowDataKind(zero) || tablekey.IsCounterKind(zero) || tablekey.IsColumnarCopyKind(zero) {
		t.Error("zero keys.Kind matched a table content predicate")
	}
}

func TestIsColumnarKeyBoundaries(t *testing.T) {
	nonColumnar := [][]byte{
		nil,
		{},
		{0x00},
		{0x14},
		{0x17},
		{0x1b},
		{0xff},
		append([]byte{0x14}, make([]byte, 48)...),
		append([]byte{0x17}, make([]byte, 48)...),
	}
	for _, key := range nonColumnar {
		if tablekey.IsColumnarKey(key) {
			t.Errorf("IsColumnarKey(%x) = true, want false", key)
		}
	}
	for _, k := range []keys.Kind{keys.ColumnarPart, keys.ColumnarWatermark, keys.ColumnarMark} {
		for _, key := range [][]byte{k.Tag(), append(k.Tag(), 0x00), append(k.Tag(), make([]byte, 48)...)} {
			if !tablekey.IsColumnarKey(key) {
				t.Errorf("IsColumnarKey(%x) = false, want true", key)
			}
		}
	}
}

func TestContentPredicatesZeroAlloc(t *testing.T) {
	longMatch := append(keys.ColumnarMark.Tag(), make([]byte, 48)...)
	longMiss := append(keys.TableRow.Tag(), make([]byte, 48)...)

	checks := []struct {
		name string
		fn   func()
	}{
		{"ContentOf", func() { contentSink, boolSink = tablekey.ContentOf(keys.TableRow) }},
		{"IsRowDataKind", func() { boolSink = tablekey.IsRowDataKind(keys.TableRow) }},
		{"IsCounterKind", func() { boolSink = tablekey.IsCounterKind(keys.AutoIncrement) }},
		{"IsColumnarCopyKind", func() { boolSink = tablekey.IsColumnarCopyKind(keys.ColumnarPart) }},
		{"IsColumnarKey_match_gt32", func() { boolSink = tablekey.IsColumnarKey(longMatch) }},
		{"IsColumnarKey_miss_gt32", func() { boolSink = tablekey.IsColumnarKey(longMiss) }},
	}
	for _, tc := range checks {
		if allocs := testing.AllocsPerRun(100, tc.fn); allocs != 0 {
			t.Errorf("%s allocated %.1f times/op, want 0", tc.name, allocs)
		}
	}
}
