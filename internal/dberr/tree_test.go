package dberr_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
)

type emptyMultiErr struct{}

func (emptyMultiErr) Error() string   { return "empty" }
func (emptyMultiErr) Unwrap() []error { return []error{nil, nil} }

func TestVisitChildren(t *testing.T) {
	a := errors.New("a")
	b := errors.New("b")

	var got []error
	collect := func(e error) { got = append(got, e) }

	if dberr.VisitChildren(nil, collect) || len(got) != 0 {
		t.Fatalf("VisitChildren(nil) visited %v", got)
	}
	if dberr.VisitChildren(a, collect) || len(got) != 0 {
		t.Fatalf("VisitChildren(leaf) visited %v", got)
	}
	if dberr.VisitChildren(emptyMultiErr{}, collect) || len(got) != 0 {
		t.Fatalf("VisitChildren(emptyMultiErr) visited %v", got)
	}

	wrapped := fmt.Errorf("wrap: %w", a)
	if !dberr.VisitChildren(wrapped, collect) || !slices.Equal(got, []error{a}) {
		t.Fatalf("VisitChildren(single) = %v, want [%v]", got, a)
	}

	got = nil
	joined := errors.Join(nil, a, nil, b)
	if !dberr.VisitChildren(joined, collect) || !slices.Equal(got, []error{a, b}) {
		t.Fatalf("VisitChildren(join) = %v, want [%v %v]", got, a, b)
	}
}
