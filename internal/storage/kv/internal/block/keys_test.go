package block

import (
	"testing"
)

func TestKeyBufferAtClampsSlice(t *testing.T) {
	var buf keyBuffer
	for _, key := range []string{"alpha", "beta", "gamma"} {
		if ok, why := buf.add([]byte(key)); !ok {
			t.Fatalf("add(%q): %s", key, why)
		}
	}
	first := buf.at(0)
	if cap(first) != len(first) {
		t.Fatalf("cap(at(0)) = %d, len = %d, want equal", cap(first), len(first))
	}
	_ = append(first, []byte("ZZZZZ")...)
	if got := string(buf.at(1)); got != "beta" {
		t.Fatalf("at(1) after append to at(0) = %q, want %q", got, "beta")
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = buf.at(0) }); allocs != 0 {
		t.Fatalf("buf.at(0) allocated %.2f times per run, want 0", allocs)
	}
}

func TestKeyColumnSuffixAtClampsSlice(t *testing.T) {
	var buf keyBuffer
	for _, key := range []string{"aa1", "aa22", "aa333"} {
		if ok, why := buf.add([]byte(key)); !ok {
			t.Fatalf("add(%q): %s", key, why)
		}
	}
	prefix, heads, ends, suffixes := buf.encode()
	col := keyColumn{n: buf.len(), prefix: prefix, heads: heads, ends: ends, suffix: suffixes}
	first := col.suffixAt(0)
	if cap(first) != len(first) {
		t.Fatalf("cap(suffixAt(0)) = %d, len = %d, want equal", cap(first), len(first))
	}
	_ = append(first, []byte("ZZ")...)
	if got := string(col.suffixAt(1)); got != "22" {
		t.Fatalf("suffixAt(1) after append to suffixAt(0) = %q, want %q", got, "22")
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = col.suffixAt(0) }); allocs != 0 {
		t.Fatalf("col.suffixAt(0) allocated %.2f times per run, want 0", allocs)
	}
}
