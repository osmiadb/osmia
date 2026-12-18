package tablekey

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The key of an entry has an array of its own: two keys from one prefix
// with room past its length keep their own values.
func TestTheKeysOfEntriesFromOnePrefixKeepTheirValues(t *testing.T) {
	prefix := make([]byte, 2, 64)
	copy(prefix, "pp")
	a, err := entryKey(prefix, keys.IndexEntry, []EntryValue{EntryOf(Int64(1), false)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(a)
	if _, err := entryKey(prefix, keys.IndexEntry, []EntryValue{EntryOf(Int64(2), true)}, nil); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, want) {
		t.Errorf("the key of the first entry changed to %x after the key of the second, want %x", a, want)
	}
	if string(prefix[:cap(prefix)][2:4]) != "\x00\x00" {
		t.Errorf("the room of the prefix past its length holds %x", prefix[2:4])
	}
}
