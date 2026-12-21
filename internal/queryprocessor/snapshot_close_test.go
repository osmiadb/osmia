package queryprocessor

import (
	"testing"
)

// TestASecondCloseOfASnapshotKeepsTheHoldsOfAnother takes two snapshots of
// one catalog version, which a later change of the catalog makes old, and
// closes one of them twice: the second Close returns nil and releases
// nothing, so the other snapshot still holds the decoded catalog of its
// version and its entry in the registry.
func TestASecondCloseOfASnapshotKeepsTheHoldsOfAnother(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	s1, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	newest, err := l.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if newest.CatalogVersion() == s2.CatalogVersion() {
		t.Fatalf("the change of the catalog left the catalog version %d", newest.CatalogVersion())
	}
	if err := newest.Close(); err != nil {
		t.Fatal(err)
	}
	if got := l.catalogs.Len(); got != 2 {
		t.Fatalf("the reader keeps %d catalog versions, want the version of the two snapshots and the newest", got)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s1.Close(); err != nil {
		t.Errorf("the second Close of a snapshot = %v, want nil", err)
	}
	if got := l.catalogs.Len(); got != 2 {
		t.Errorf("after the second Close of a snapshot the reader keeps %d catalog versions, want 2: the other snapshot still holds its version", got)
	}
	if got := l.Snapshots().Len(); got != 1 {
		t.Errorf("after the second Close of a snapshot the registry has %d live entries, want 1", got)
	}
	if oldest, ok := l.Snapshots().Oldest(); !ok || oldest.LSN() != s2.Entry().LSN() {
		t.Errorf("oldest snapshot = (%+v, %t), want LSN %d", oldest, ok, s2.Entry().LSN())
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if got := l.catalogs.Len(); got != 1 {
		t.Errorf("after each snapshot closed the reader keeps %d catalog versions, want the newest alone", got)
	}
}
