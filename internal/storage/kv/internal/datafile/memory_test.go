package datafile

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

func TestReaderMemoryBytes(t *testing.T) {
	const n = 1000
	items := make([]base.Item, n)
	for i := range n {
		items[i] = base.Item{
			Key:   fmt.Appendf(nil, "row/%06d", i),
			Kind:  base.KindValue,
			Value: []byte("value"),
		}
	}
	r, _ := openOn(t, newOpFS(), items, testOptions(), noCache())
	if !r.HasFilter() {
		t.Fatal("expected filter on default data file")
	}
	if got := r.MemoryBytes(); got < 2*n {
		t.Fatalf("MemoryBytes with filter = %d, want >= %d", got, 2*n)
	}
	noFilterOpts := testOptions()
	noFilterOpts.NoFilter = true
	rf, _ := openOn(t, newOpFS(), items, noFilterOpts, noCache())
	if rf.HasFilter() {
		t.Fatal("unexpected filter when NoFilter is true")
	}
	if got, want := rf.MemoryBytes(), rf.root.ByteSize(); got != want || got <= 0 {
		t.Fatalf("MemoryBytes without filter = %d, want root index size %d (> 0)", got, want)
	}
	var nilReader *Reader
	if got := nilReader.MemoryBytes(); got != 0 {
		t.Fatalf("nil Reader.MemoryBytes() = %d, want 0", got)
	}
}
