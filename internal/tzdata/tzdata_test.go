package tzdata

import (
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/tzdata/tzdatatest"
)

// source returns the source files of the embedded release.
func source(t *testing.T) *tzdatatest.Source {
	t.Helper()
	s, err := tzdatatest.Load()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// names returns each name of the embedded data, sorted.
func names() []string {
	var ns []string
	for n := range files() {
		ns = append(ns, n)
	}
	slices.Sort(ns)
	return ns
}

// unix returns the Unix time of the start of the year in UTC.
func unix(year int) int64 { return time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC).Unix() }

// changes returns the offset of loc at the instant from, and its changes
// after from and before to, from the embedded data.
func changes(loc *time.Location, from, to int64) (initial int64, cs []tzdatatest.Change) {
	_, initial = Period(loc, from)
	offset := initial
	for t := from; ; {
		end, _ := Period(loc, t)
		if end >= to {
			return initial, cs
		}
		if _, next := Period(loc, end); next != offset {
			cs = append(cs, tzdatatest.Change{At: end, Offset: next})
			offset = next
		}
		t = end
	}
}

// sourceChanges returns the offset of the zone name at the instant from, and
// its changes after from and before the year lastYear+1, from the source.
func sourceChanges(t *testing.T, s *tzdatatest.Source, name string, from int64, lastYear int64) (int64, []tzdatatest.Change) {
	t.Helper()
	z, err := s.Zone(name, lastYear)
	if err != nil {
		t.Fatal(err)
	}
	return z.OffsetAt(from), z.Changes[sort.Search(len(z.Changes), func(i int) bool { return z.Changes[i].At > from }):]
}

func TestVersionIsTheVersionOfTheSource(t *testing.T) {
	if got, want := Version(), source(t).Version; got != want || got == "" {
		t.Errorf("Version() = %q, want %q", got, want)
	}
}

func TestTheDataHasEveryZoneAndLinkOfTheSource(t *testing.T) {
	if got, want := names(), source(t).Names(); !slices.Equal(got, want) {
		t.Errorf("the embedded data has %d names, and the source has %d; names only in the data: %v; only in the source: %v",
			len(got), len(want), without(got, want), without(want, got))
	}
}

// without returns the names of a that b does not have.
func without(a, b []string) []string {
	var out []string
	for _, n := range a {
		if !slices.Contains(b, n) {
			out = append(out, n)
		}
	}
	return out
}

func TestOffsetsAgreeWithTheSource(t *testing.T) {
	s := source(t)
	from, to := unix(1), unix(2101)
	for _, name := range names() {
		loc, ok := LoadLocation(name)
		if !ok {
			t.Fatalf("LoadLocation(%q) failed", name)
		}
		gotInitial, got := changes(loc, from, to)
		wantInitial, want := sourceChanges(t, s, name, from, 2100)
		if gotInitial != wantInitial || !slices.Equal(got, want) {
			t.Errorf("%s: the data and the source differ at %s", name, firstDifference(gotInitial, got, wantInitial, want))
		}
	}
}

// TestOffsetsAgreeWithTheSourceAtTheEndOfTheRange checks the offsets of the
// last years of TIMESTAMP, which the data gives with a rule and not with a
// list of changes.
func TestOffsetsAgreeWithTheSourceAtTheEndOfTheRange(t *testing.T) {
	s := source(t)
	from, to := unix(9990), unix(10000)
	for _, name := range []string{"America/New_York", "Europe/London", "Australia/Lord_Howe", "America/Santiago", "Pacific/Auckland", "Asia/Tokyo"} {
		loc, _ := LoadLocation(name)
		gotInitial, got := changes(loc, from, to)
		wantInitial, want := sourceChanges(t, s, name, from, 9999)
		if gotInitial != wantInitial || !slices.Equal(got, want) || len(want) == 0 && name != "Asia/Tokyo" {
			t.Errorf("%s: the data and the source differ at %s", name, firstDifference(gotInitial, got, wantInitial, want))
		}
	}
}

// firstDifference describes the first change at which two lists differ.
func firstDifference(gotInitial int64, got []tzdatatest.Change, wantInitial int64, want []tzdatatest.Change) string {
	if gotInitial != wantInitial {
		return "the start: offset " + itoa(gotInitial) + ", want " + itoa(wantInitial)
	}
	for i := range max(len(got), len(want)) {
		var g, w tzdatatest.Change
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			return "change " + itoa(int64(i)) + ": " + describe(g) + ", want " + describe(w)
		}
	}
	return "nothing"
}

func describe(c tzdatatest.Change) string {
	if c == (tzdatatest.Change{}) {
		return "none"
	}
	return time.Unix(c.At, 0).UTC().Format(time.RFC3339) + " to offset " + itoa(c.Offset)
}

func itoa(n int64) string { return time.Duration(n * int64(time.Second)).String() }

func TestLoadLocationReadsOnlyTheNamesOfTheData(t *testing.T) {
	for _, name := range []string{"", "Local", "asia/tokyo", "Asia/Tokyo/", "/Asia/Tokyo", "Asia/../Asia/Tokyo", "Asia", "zone.tab", "posixrules", "Mars/Olympus_Mons"} {
		if loc, ok := LoadLocation(name); ok {
			t.Errorf("LoadLocation(%q) = %v, want no location", name, loc)
		}
	}
}

func TestLoadLocationReturnsTheSameLocationForAName(t *testing.T) {
	a, okA := LoadLocation("Asia/Tokyo")
	b, okB := LoadLocation("Asia/Tokyo")
	if !okA || !okB || a != b || a.String() != "Asia/Tokyo" {
		t.Errorf("LoadLocation(\"Asia/Tokyo\") = %v and %v, want the same location of that name", a, b)
	}
}
