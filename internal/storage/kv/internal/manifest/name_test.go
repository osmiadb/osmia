package manifest

import (
	"crypto/sha256"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

func TestTheNameOfAManifestHoldsItsGenerationIn20Digits(t *testing.T) {
	cases := []struct {
		gen  uint64
		name string
	}{
		{0, "00000000000000000000.manifest"},
		{1, "00000000000000000001.manifest"},
		{1234567, "00000000000001234567.manifest"},
		{math.MaxUint64, "18446744073709551615.manifest"},
	}
	for _, c := range cases {
		if got := Name(c.gen); got != c.name {
			t.Errorf("Name(%d) = %s, want %s", c.gen, got, c.name)
		}
		if gen, ok := ParseName(c.name); !ok || gen != c.gen {
			t.Errorf("ParseName(%s) = %d, %t", c.name, gen, ok)
		}
	}
	if Name(9) >= Name(10) {
		t.Errorf("the name of the generation 9 does not sort before the name of the generation 10")
	}
}

func TestParseNameRefusesOtherNames(t *testing.T) {
	for _, s := range []string{
		"",
		".manifest",
		"1.manifest",
		"0000000000000000001.manifest",
		"000000000000000000001.manifest",
		"0000000000000000000a.manifest",
		"+0000000000000000001.manifest",
		"18446744073709551616.manifest",
		"99999999999999999999.manifest",
		"00000000000000000001.manifest" + TempSuffix,
		"00000000000000000001.data",
		LockName,
		TempDir,
		fileName(base.DataFile, "x").String(),
	} {
		if gen, ok := ParseName(s); ok {
			t.Errorf("ParseName(%q) = %d, want no manifest", s, gen)
		}
	}
}

// TestCompareNamesIsTheOrderOfTheStrings checks the comparison of names that
// does not allocate against the comparison of base.
func TestCompareNamesIsTheOrderOfTheStrings(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	var names []base.FileName
	for range 40 {
		var sum [sha256.Size]byte
		for i := range sum {
			sum[i] = byte(r.IntN(3)) * 0x77
		}
		kind := base.DataFile
		if r.IntN(2) == 0 {
			kind = base.ValueFile
		}
		names = append(names, base.NewFileName(kind, sum))
	}
	names = append(names, base.FileName{})
	for _, a := range names {
		for _, b := range names {
			if got, want := compareNames(a, b), a.Compare(b); got != want {
				t.Fatalf("compareNames(%s, %s) = %d, want %d", a, b, got, want)
			}
		}
	}
}

func FuzzParseName(f *testing.F) {
	f.Add(Name(1))
	f.Add(Name(math.MaxUint64))
	f.Add("99999999999999999999.manifest")
	f.Add(LockName)
	f.Fuzz(func(t *testing.T, s string) {
		var gen uint64
		var ok bool
		fuzzcheck.Alloc(t, len(s), func() { gen, ok = ParseName(s) })
		if ok && Name(gen) != s {
			t.Fatalf("ParseName(%q) = %d, whose name is %s", s, gen, Name(gen))
		}
	})
}
