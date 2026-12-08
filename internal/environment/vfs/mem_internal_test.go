package vfs

import "testing"

func TestMemCloneSharesBackingArrayUntilMutation(t *testing.T) {
	src := NewMem()
	f, err := src.Create("/f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("shared-bytes")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	clone := src.Clone()
	srcNode := src.root.entries["f"]
	cloneNode := clone.root.entries["f"]
	if !srcNode.shared || !cloneNode.shared {
		t.Fatalf("shared flags = (%v, %v), want (true, true)", srcNode.shared, cloneNode.shared)
	}
	if &srcNode.data[0] != &cloneNode.data[0] {
		t.Fatal("Clone copied file bytes instead of sharing the backing array")
	}

	// Mutating clone unshares only clone's node.
	cf, err := clone.OpenReadWrite("/f")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cf.WriteAt([]byte("X"), 0); err != nil {
		t.Fatal(err)
	}
	if err := cf.Close(); err != nil {
		t.Fatal(err)
	}
	if cloneNode.shared {
		t.Fatal("clone node remained marked shared after write")
	}
	if &srcNode.data[0] == &cloneNode.data[0] {
		t.Fatal("write did not unshare clone backing array")
	}

	// Truncating src unshares src's node.
	sf, err := src.OpenReadWrite("/f")
	if err != nil {
		t.Fatal(err)
	}
	if err := sf.Truncate(4); err != nil {
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}
	if srcNode.shared {
		t.Fatal("src node remained marked shared after truncate")
	}
}
