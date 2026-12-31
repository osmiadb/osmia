package scanplan

import "testing"

func TestNarrowColsOperations(t *testing.T) {
	u := Unnarrowed()
	if u.Cols() != 0 || u.IsNarrowed() {
		t.Fatalf("Unnarrowed() = %d (narrowed=%t), want 0 (false)", u.Cols(), u.IsNarrowed())
	}
	c1 := NarrowedCols(1)
	c2 := NarrowedCols(2)
	if c1.Cols() != 1 || !c1.IsNarrowed() || c2.Cols() != 2 || !c2.IsNarrowed() {
		t.Fatalf("NarrowedCols unexpected: c1=%d c2=%d", c1, c2)
	}
	if NarrowedCols(0) != Unnarrowed() {
		t.Fatalf("NarrowedCols(0) != Unnarrowed()")
	}

	if got := u.And(c2); got != c2 {
		t.Fatalf("u.And(2) = %d, want 2", got)
	}
	if got := c1.And(c2); got != c2 {
		t.Fatalf("1.And(2) = %d, want 2", got)
	}
	if got := c2.And(c1); got != c2 {
		t.Fatalf("2.And(1) = %d, want 2", got)
	}

	if got := u.Or(c2); got != u {
		t.Fatalf("u.Or(2) = %d, want 0", got)
	}
	if got := c2.Or(u); got != u {
		t.Fatalf("2.Or(u) = %d, want 0", got)
	}
	if got := c1.Or(c2); got != c2 {
		t.Fatalf("1.Or(2) = %d, want 2", got)
	}
	if got := c2.Or(c1); got != c2 {
		t.Fatalf("2.Or(1) = %d, want 2", got)
	}

	if got := c2.Not(); got != u {
		t.Fatalf("2.Not() = %d, want 0", got)
	}
	if got := u.Not(); got != u {
		t.Fatalf("u.Not() = %d, want 0", got)
	}

	if got := u.Cover(c2); got != u {
		t.Fatalf("u.Cover(2) = %d, want 0", got)
	}
	if got := c1.Cover(c2); got != c1 {
		t.Fatalf("1.Cover(2) = %d, want 1", got)
	}
	if got := c2.Cover(c1); got != c1 {
		t.Fatalf("2.Cover(1) = %d, want 1", got)
	}
}

func TestNarrowedColsPanicsOnNegative(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("NarrowedCols(-1) did not panic")
		}
	}()
	_ = NarrowedCols(-1)
}
