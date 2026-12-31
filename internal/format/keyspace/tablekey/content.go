package tablekey

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// Content classifies a table key kind by what its keys store.
type Content uint8

const (
	// ContentRowData classifies kinds that hold table row data and secondary
	// entries derived from rows.
	ContentRowData Content = iota + 1
	// ContentCounter classifies kinds that hold monotonic table counters.
	ContentCounter
	// ContentColumnarCopy classifies kinds that hold replica-local columnar
	// copy state.
	ContentColumnarCopy
)

type contentKinds struct{}

var _ Kinds[Content] = contentKinds{}

func (contentKinds) TableRow() Content          { return ContentRowData }
func (contentKinds) IndexEntry() Content        { return ContentRowData }
func (contentKinds) UniqueEntry() Content       { return ContentRowData }
func (contentKinds) AutoIncrement() Content     { return ContentCounter }
func (contentKinds) ColumnarPart() Content      { return ContentColumnarCopy }
func (contentKinds) ColumnarWatermark() Content { return ContentColumnarCopy }
func (contentKinds) RowIdCounter() Content      { return ContentCounter }
func (contentKinds) RowIdMap() Content          { return ContentRowData }
func (contentKinds) ColumnarMark() Content      { return ContentColumnarCopy }
func (contentKinds) RowCell() Content           { return ContentRowData }

// columnarTags caches the tag byte prefix of each ContentColumnarCopy kind so
// IsColumnarKey avoids per-call tag allocations and checks only columnar tags.
var columnarTags = func() [][]byte {
	var tags [][]byte
	for _, k := range keys.Kinds() {
		if IsColumnarCopyKind(k) {
			tags = append(tags, k.Tag())
		}
	}
	return slices.Clip(tags)
}()

// ContentOf returns the content classification of k and true when k is a table
// key kind, or the zero Content and false otherwise.
func ContentOf(k keys.Kind) (Content, bool) {
	return MatchKind(k, contentKinds{})
}

// IsRowDataKind reports whether k holds row data of a table.
func IsRowDataKind(k keys.Kind) bool {
	c, ok := ContentOf(k)
	return ok && c == ContentRowData
}

// IsCounterKind reports whether k holds a counter of a table.
func IsCounterKind(k keys.Kind) bool {
	c, ok := ContentOf(k)
	return ok && c == ContentCounter
}

// IsColumnarCopyKind reports whether k holds replica-local columnar copy state.
func IsColumnarCopyKind(k keys.Kind) bool {
	c, ok := ContentOf(k)
	return ok && c == ContentColumnarCopy
}

// IsColumnarKey reports whether key begins with the tag of a replica-local
// columnar copy kind.
func IsColumnarKey(key []byte) bool {
	for _, tag := range columnarTags {
		if bytes.HasPrefix(key, tag) {
			return true
		}
	}
	return false
}
