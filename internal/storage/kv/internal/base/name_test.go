package base

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
)

// emptySum is the SHA-256 of no bytes.
const emptySum = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func TestTheNameOfAFileIsTheSHA256OfItsBytesAndTheExtensionOfItsKind(t *testing.T) {
	if got := FileNameOf(DataFile, nil).String(); got != emptySum+".data" {
		t.Errorf("the name of an empty data file is %s", got)
	}
	if got := FileNameOf(ValueFile, nil).String(); got != emptySum+".value" {
		t.Errorf("the name of an empty value file is %s", got)
	}
	n := FileNameOf(DataFile, []byte("x"))
	if n.Kind() != DataFile || n.IsZero() || n.Sum() == FileNameOf(DataFile, nil).Sum() {
		t.Errorf("the name of a data file has the kind %s, IsZero %t", n.Kind(), n.IsZero())
	}
	if !(FileName{}).IsZero() {
		t.Errorf("the zero FileName is not zero")
	}
}

func TestParseFileNameReadsTheNamesThatStringWrites(t *testing.T) {
	for _, n := range []FileName{FileNameOf(DataFile, []byte("a")), FileNameOf(ValueFile, []byte("b"))} {
		got, ok := ParseFileName(n.String())
		if !ok || got != n {
			t.Errorf("ParseFileName(%s) = %v, %t", n, got, ok)
		}
	}
}

func TestParseFileNameRefusesOtherNames(t *testing.T) {
	for _, s := range []string{
		"",
		emptySum,
		emptySum + ".manifest",
		emptySum + ".data.tmp",
		emptySum[1:] + ".data",
		"0" + emptySum + ".data",
		strings.ToUpper(emptySum) + ".data",
		"g" + emptySum[1:] + ".data",
		"00000000000000000001",
		"LOCK",
	} {
		if n, ok := ParseFileName(s); ok {
			t.Errorf("ParseFileName(%q) = %v, want no name", s, n)
		}
	}
}

func TestTheNamesCompareAsTheirStrings(t *testing.T) {
	a, b := FileNameOf(DataFile, []byte("a")), FileNameOf(DataFile, []byte("b"))
	if want := strings.Compare(a.String(), b.String()); a.Compare(b) != want || b.Compare(a) != -want || a.Compare(a) != 0 {
		t.Errorf("Compare does not agree with the order of the strings")
	}
}

func TestNewFileNameRefusesAKindThatIsNotAKind(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Errorf("NewFileName took the kind 0")
		}
	}()
	NewFileName(0, [32]byte{})
}

func TestTheKindsOfAFileHaveNames(t *testing.T) {
	if DataFile.String() != "data file" || ValueFile.String() != "value file" || FileKind(9).String() == "" || FileKind(9).Extension() != "" {
		t.Errorf("the names of the kinds of a file are wrong")
	}
}

func FuzzParseFileName(f *testing.F) {
	f.Add(emptySum + ".data")
	f.Add(emptySum + ".value")
	f.Add(emptySum + ".manifest")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		var n FileName
		var ok bool
		fuzzcheck.Alloc(t, len(s), func() { n, ok = ParseFileName(s) })
		if !ok {
			return
		}
		fuzzcheck.SameBytes(t, "file name", []byte(s), []byte(n.String()))
	})
}
