package adjudicator

import (
	"bytes"
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// The commit of a run appends the ranges that the run truncated to the
// ranges of the caller in a slice of its own: the spare capacity of the
// slice of the caller keeps what it held.
func TestCommitKeepsTheSpareCapacityOfTheRangesOfTheCaller(t *testing.T) {
	k := kvStage{diff: map[string]diffValue{}, truncated: []keyspace.Span{{Start: []byte("t0"), End: []byte("t9")}}}
	buf := make([]commitrequest.Range, 2)
	buf[0] = commitrequest.Point([]byte("a"))
	buf[1] = commitrequest.Point([]byte("spare"))
	e := k.commit(7, buf[:1])
	if !bytes.Equal(buf[1].Lower, []byte("spare")) {
		t.Fatalf("the commit wrote the range %q into the spare capacity of the ranges of the caller", buf[1].Lower)
	}
	if len(e.Ranges) != 2 || !bytes.Equal(e.Ranges[0].Lower, []byte("a")) || !bytes.Equal(e.Ranges[1].Lower, []byte("t0")) || e.LSN != 7 {
		t.Fatalf("the commit at 7 has the ranges %v at %d, want the range of a and then the truncated range", e.Ranges, e.LSN)
	}
}

// pointRead is a read of a state of points: a key of values with an empty
// value holds a value of 0 bytes, and a key of absent does not exist.
type pointRead struct {
	values map[string][]byte
	at     logentry.LSN
}

func (r pointRead) LSN() logentry.LSN { return r.at }

func (r pointRead) Get(key []byte) (opt.Val[[]byte], error) { return valueAt(r.values, key), nil }

func (r pointRead) Scan([]byte, []byte, int) ([]commitrequest.KeyValue, error) { return nil, nil }

func (r pointRead) Close() error { return nil }

// A key with a value of 0 bytes exists: the run finds it after a preload,
// after the commit of an entry that writes it, and after the cache let go
// of it and read it again. A key that does not exist is not found, and a key
// that the run does not have is missing, apart from both.
func TestAnEmptyValueIsAValue(t *testing.T) {
	values := map[string][]byte{"empty": nil, "full": []byte("v")}
	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return pointRead{values: values, at: max(from, 1)}, nil
	}
	c := newStreamCache(1, 1<<20)
	l := newStreamLoads()
	for _, key := range []string{"empty", "full", "absent"} {
		l.wantPoint([]byte(key))
	}
	if err := c.preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	check := func(stage string, k *kvStage, key string, wantFound bool, want string) {
		t.Helper()
		val, ab, ok := k.lookup([]byte(key)).Unwrap()
		v, found := val.Get()
		if !ok || found != wantFound || string(v) != want {
			t.Fatalf("%s: lookup(%q) = %q, found %v, ok %v (abort %v), want %q, found %v, ok true", stage, key, v, found, ok, ab, want, wantFound)
		}
	}
	k := &kvStage{c: &c, loads: l, diff: map[string]diffValue{}}
	check("after the preload", k, "empty", true, "")
	check("after the preload", k, "full", true, "v")
	check("after the preload", k, "absent", false, "")
	if _, ab, ok := k.lookup([]byte("unread")).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("the run has a key that it did not read: ok=%v abort=%v", ok, ab)
	}

	// An entry writes a value of 0 bytes at a key that did not exist, and
	// deletes the key of 1 byte.
	k = &kvStage{c: &c, loads: newStreamLoads(), diff: map[string]diffValue{}}
	k.put([]byte("absent"), nil, false)
	k.del([]byte("full"))
	c.mu.Lock()
	c.cache.ApplyCommit(k.commit(2, nil))
	c.mu.Unlock()
	k = &kvStage{c: &c, loads: newStreamLoads(), diff: map[string]diffValue{}}
	check("after the commit", k, "absent", true, "")
	check("after the commit", k, "full", false, "")
	check("after the commit", k, "empty", true, "")

	// Larger items make the cache let go of the least recently used ones: a
	// key of 0 bytes is then missing, and the run reads it again.
	c.mu.Lock()
	for i := range 8 {
		c.cache.PutPoint([]byte{'l', byte(i)}, make([]byte, 1<<18), 2)
	}
	held := c.cache.Get(kvcache.PointID([]byte("absent"))) != nil || c.cache.Get(kvcache.PointID([]byte("empty"))) != nil
	c.mu.Unlock()
	if held {
		t.Fatal("the cache holds the keys of 0 bytes after the large item")
	}
	k = &kvStage{c: &c, loads: newStreamLoads(), diff: map[string]diffValue{}}
	if _, ab, ok := k.lookup([]byte("empty")).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("the run has a key that the cache let go of, and that it did not read again: ok=%v abort=%v", ok, ab)
	}
	values = map[string][]byte{"absent": {}, "empty": nil}
	l = newStreamLoads()
	for _, key := range []string{"empty", "full", "absent"} {
		l.wantPoint([]byte(key))
	}
	if err := c.preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	k = &kvStage{c: &c, loads: l, diff: map[string]diffValue{}}
	check("after the eviction", k, "absent", true, "")
	check("after the eviction", k, "empty", true, "")
	check("after the eviction", k, "full", false, "")
}
