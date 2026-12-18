package statemachine_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// TestTheDigestSkipsTheColumnarStore applies the same entries to two
// Machines. One of them seals, rewrites, and purges a sealed tenant; the
// other never seals. Their digests are the same after each entry, also the
// digests of Views of their states: the keys of the Columnar Store are a
// projection that each replica builds on its own time.
func TestTheDigestSkipsTheColumnarStore(t *testing.T) {
	sealed := newColModel(t, vfs.NewMem())
	plain := newColModel(t, vfs.NewMem())
	same := func(what string) {
		t.Helper()
		a, b := digest(t, sealed.m), digest(t, plain.m)
		if a != b {
			t.Fatalf("%s: the digest of the sealing replica is %s, and of the other %s", what, a, b)
		}
		v, err := sealed.m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := v.Close(); err != nil {
				t.Error(err)
			}
		}()
		if d, err := v.Digest(); err != nil || d != a {
			t.Fatalf("%s: the digest of a View is %s, %v, want %s", what, d, err, a)
		}
	}
	both := func(f func(c *colModel)) {
		f(sealed)
		f(plain)
	}
	same("at the start")
	both(func(c *colModel) { c.put("a", 1, pks("r", 30)...) })
	both(func(c *colModel) { c.put("b", 1, pks("r", 30)...) })
	sealed.seal("a", "b")
	if len(sealed.parts()) == 0 {
		t.Fatal("the seal wrote no file")
	}
	same("after a seal")
	both(func(c *colModel) { c.put("a", 2, pks("r", 10)...) })
	both(func(c *colModel) { c.del("b", "r0001") })
	same("after writes that mark sealed rows")
	sealed.rewrite(sealed.parts()[0].Hash)
	same("after a rewrite")
	both(func(c *colModel) { c.purge("b") })
	same("after a purge")
	both(func(c *colModel) { c.drop() })
	same("after a drop")
}
