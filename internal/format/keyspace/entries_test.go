package keyspace_test

import (
	"bytes"
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The key of an entry is the prefix of its index or constraint, then each
// value of a column with its mark, inverted in a descending column, and then
// the primary key. The bytes are written here by hand, so a change of the
// encoding fails.
func TestTheEntriesHaveTheBytesOfTheirParts(t *testing.T) {
	key := must[[]byte](t)
	values := []keyspace.EntryValue{
		keyspace.EntryOf(keyspace.Int64(1), false),
		keyspace.EntryNull(false),
		keyspace.EntryOf(keyspace.String("a"), true),
		keyspace.EntryNull(true),
	}
	pk := []keyspace.Value{keyspace.Int64(5)}
	columns := []byte{
		0x00, 0x80, 0, 0, 0, 0, 0, 0, 0x01,
		0x01,
		0xff, 0x9e, 0xff, 0xfe,
		0xfe,
	}
	primary := []byte{0x80, 0, 0, 0, 0, 0, 0, 0x05}
	index := append(append(keyenc.AppendUint(keyenc.AppendUint(keys.IndexEntry.Tag(), 7), 2), columns...), primary...)
	if got := key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), values, pk)); !bytes.Equal(got, index) {
		t.Errorf("the key of the entry of an index is %x, want %x", got, index)
	}
	unique := append(append(bucketedTenantID(t, keyenc.AppendUint(keyenc.AppendUint(keys.UniqueEntry.Tag(), 7), 3), "t1"), columns...), primary...)
	if got := key(keyspace.UniqueEntryKey(7, 3, keyspace.ForTenant(testTenantType, "t1"), values, pk)); !bytes.Equal(got, unique) {
		t.Errorf("the key of the entry of a unique constraint is %x, want %x", got, unique)
	}
}

// entryTuple is the values of the two columns of an entry and its primary
// key. A nil value is NULL.
type entryTuple struct {
	n  *int64
	s  *string
	pk int64
}

func (e entryTuple) String() string {
	f := func(p any) string {
		switch p := p.(type) {
		case *int64:
			if p != nil {
				return fmt.Sprint(*p)
			}
		case *string:
			if p != nil {
				return fmt.Sprintf("%q", *p)
			}
		}
		return "NULL"
	}
	return fmt.Sprintf("(%s, %s, pk %d)", f(e.n), f(e.s), e.pk)
}

// compareNullLast compares two values of a column in ascending order, with
// NULL, a nil, after every value.
func compareNullLast[T cmp.Ordered](a, b *T) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	}
	return cmp.Compare(*a, *b)
}

// The order of the keys of the entries is the order of their values: each
// column in its order, with NULL after every value in an ascending column,
// and before every value in a descending one, and then the order of the
// primary key. Each key decodes to its values.
func TestTheOrderOfTheEntriesIsTheOrderOfTheirValues(t *testing.T) {
	ints := []*int64{nil}
	for _, n := range []int64{-1 << 63, -2, -1, 0, 1, 2, 1<<63 - 1} {
		ints = append(ints, &n)
	}
	strs := []*string{nil}
	for _, s := range []string{"", "\x00", "\x00\x00", "\x01", "a", "a\x00", "a\x00b", "ab", "b", "\xff"} {
		strs = append(strs, &s)
	}
	var tuples []entryTuple
	for _, n := range ints {
		for _, s := range strs {
			for _, pk := range []int64{-1, 3} {
				tuples = append(tuples, entryTuple{n: n, s: s, pk: pk})
			}
		}
	}
	columns := func(descN, descS bool) []keyspace.EntryColumn {
		return []keyspace.EntryColumn{{Kind: keyspace.Int64Kind, Descending: descN}, {Kind: keyspace.StringKind, Descending: descS}}
	}
	values := func(e entryTuple, descN, descS bool) []keyspace.EntryValue {
		out := []keyspace.EntryValue{keyspace.EntryNull(descN), keyspace.EntryNull(descS)}
		if e.n != nil {
			out[0] = keyspace.EntryOf(keyspace.Int64(*e.n), descN)
		}
		if e.s != nil {
			out[1] = keyspace.EntryOf(keyspace.String(*e.s), descS)
		}
		return out
	}
	for _, descN := range []bool{false, true} {
		for _, descS := range []bool{false, true} {
			want := slices.Clone(tuples)
			slices.SortFunc(want, func(a, b entryTuple) int {
				c := compareNullLast(a.n, b.n)
				if descN {
					c = -c
				}
				if c != 0 {
					return c
				}
				if c = compareNullLast(a.s, b.s); descS {
					c = -c
				}
				if c != 0 {
					return c
				}
				return cmp.Compare(a.pk, b.pk)
			})
			type keyed struct {
				key []byte
				e   entryTuple
			}
			var got []keyed
			for _, e := range tuples {
				vs := values(e, descN, descS)
				key, err := keyspace.IndexEntryKey(7, 2, keyspace.ForTenant(testTenantType, "t"), vs, []keyspace.Value{keyspace.Int64(e.pk)})
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, keyed{key, e})
				table, index, tenant, dv, dpk, err := keyspace.DecodeIndexEntryKey(key, testTenantType, columns(descN, descS), []keyspace.ValueKind{keyspace.Int64Kind})
				if err != nil || table != 7 || index != 2 || tenant != keyspace.ForTenant(testTenantType, "t") || !reflect.DeepEqual(dv, vs) || !reflect.DeepEqual(dpk, []keyspace.Value{keyspace.Int64(e.pk)}) {
					t.Errorf("DecodeIndexEntryKey of the key %x of %v = %d, %d, %v, %v, %v, %v", key, e, table, index, tenant, dv, dpk, err)
				}
			}
			slices.SortFunc(got, func(a, b keyed) int { return bytes.Compare(a.key, b.key) })
			for i := range got {
				if got[i].e != want[i] {
					t.Fatalf("descending %v, %v: the entry %d in the order of the keys is %v, want %v", descN, descS, i, got[i].e, want[i])
				}
			}
		}
	}
}

// The range of the entries with the values of the first columns holds each
// entry with those values, and no other entry, in each order of the column.
func TestTheRangeOfValuesHoldsOnlyTheEntriesWithThem(t *testing.T) {
	span := must[keyspace.Span](t)
	key := must[[]byte](t)
	for _, desc := range []bool{false, true} {
		a := keyspace.EntryOf(keyspace.String("a"), desc)
		ab := keyspace.EntryOf(keyspace.String("ab"), desc)
		null := keyspace.EntryNull(desc)
		two := keyspace.EntryOf(keyspace.Int64(2), false)
		pk := []keyspace.Value{keyspace.Int64(1)}
		for _, c := range []struct {
			name   string
			span   keyspace.Span
			in     [][]byte
			notIn  [][]byte
			reason string
		}{
			{
				name:  "the value a",
				span:  span(keyspace.IndexEntryValuesSpan(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{a})),
				in:    [][]byte{key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{a, two}, pk)), key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{a, keyspace.EntryNull(false)}, pk))},
				notIn: [][]byte{key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{ab, two}, pk)), key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{null, two}, pk)), key(keyspace.IndexEntryKey(7, 3, keyspace.NoTenant(), []keyspace.EntryValue{a, two}, pk))},
			},
			{
				name:  "NULL",
				span:  span(keyspace.UniqueEntryValuesSpan(7, 2, keyspace.ForTenant(testTenantType, "t"), []keyspace.EntryValue{null})),
				in:    [][]byte{key(keyspace.UniqueEntryKey(7, 2, keyspace.ForTenant(testTenantType, "t"), []keyspace.EntryValue{null, two}, pk))},
				notIn: [][]byte{key(keyspace.UniqueEntryKey(7, 2, keyspace.ForTenant(testTenantType, "t"), []keyspace.EntryValue{a, two}, pk)), key(keyspace.UniqueEntryKey(7, 2, keyspace.ForTenant(testTenantType, "t2"), []keyspace.EntryValue{null, two}, pk)), key(keyspace.IndexEntryKey(7, 2, keyspace.ForTenant(testTenantType, "t"), []keyspace.EntryValue{null, two}, pk))},
			},
			{
				name: "two values",
				span: span(keyspace.IndexEntryValuesSpan(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{a, two})),
				in:   [][]byte{key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{a, two}, []keyspace.Value{keyspace.Int64(-5)}))},
				notIn: [][]byte{
					key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{a, keyspace.EntryOf(keyspace.Int64(3), false)}, pk)),
					key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{ab, two}, pk)),
				},
			},
		} {
			for _, k := range c.in {
				if !c.span.Contains(k) {
					t.Errorf("descending %v: the range of %s does not hold the key %x", desc, c.name, k)
				}
			}
			for _, k := range c.notIn {
				if c.span.Contains(k) {
					t.Errorf("descending %v: the range of %s holds the key %x", desc, c.name, k)
				}
			}
		}
	}
}

// The decoders refuse a key that does not have the parts of an entry.
func TestDecodeRefusesAKeyThatIsNoEntry(t *testing.T) {
	key := must[[]byte](t)
	cols := []keyspace.EntryColumn{{Kind: keyspace.Int64Kind}, {Kind: keyspace.StringKind, Descending: true}}
	pkKinds := []keyspace.ValueKind{keyspace.Int64Kind}
	values := []keyspace.EntryValue{keyspace.EntryOf(keyspace.Int64(1), false), keyspace.EntryOf(keyspace.String("x"), true)}
	pk := []keyspace.Value{keyspace.Int64(5)}
	good := key(keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), values, pk))
	prefix := key(keyspace.IndexEntryPrefix(7, 2, keyspace.NoTenant()))
	badMark := append(slices.Clone(prefix), 0x02)
	for name, k := range map[string][]byte{
		"a key with a byte after the primary key": append(slices.Clone(good), 0x00),
		"a key without the primary key":           good[:len(good)-8],
		"a key that ends before a value":          prefix,
		"a key with a mark of no value":           badMark,
		"the key of a unique entry":               key(keyspace.UniqueEntryKey(7, 2, keyspace.NoTenant(), values, pk)),
	} {
		if _, _, _, _, _, err := keyspace.DecodeIndexEntryKey(k, 0, cols, pkKinds); err == nil {
			t.Errorf("DecodeIndexEntryKey of %s: no error", name)
		}
	}
	if _, _, _, _, _, err := keyspace.DecodeUniqueEntryKey(good, 0, cols, pkKinds); err == nil {
		t.Error("DecodeUniqueEntryKey of the key of an index entry: no error")
	}
	if _, err := keyspace.IndexEntryKey(7, 2, keyspace.NoTenant(), []keyspace.EntryValue{keyspace.EntryOf(keyspace.Value{}, false)}, pk); err == nil {
		t.Error("IndexEntryKey with a value of no kind: no error")
	}
	if _, err := keyspace.UniqueEntryKey(7, 2, keyspace.NoTenant(), values, []keyspace.Value{{}}); err == nil {
		t.Error("UniqueEntryKey with a primary key of no kind: no error")
	}
}
