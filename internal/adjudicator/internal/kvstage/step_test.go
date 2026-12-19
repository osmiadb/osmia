package kvstage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestStepOutcomesAndAbortInto(t *testing.T) {
	var zero Step[int]
	if v, ab, ok := zero.Unwrap(); ok || ab.IsFault() || ab.Err() != nil || v != 0 {
		t.Fatalf("zero Step[int].Unwrap() = (%v, %v, %v), want (0, miss, false)", v, ab, ok)
	}
	if v, ab, ok := Ready(42).Unwrap(); !ok || ab.IsFault() || v != 42 {
		t.Fatalf("Ready(42).Unwrap() = (%v, %v, %v), want (42, zero, true)", v, ab, ok)
	}
	if v, ab, ok := Missing[string]().Unwrap(); ok || ab.IsFault() || v != "" {
		t.Fatalf("Missing[string]().Unwrap() = (%q, %v, %v), want (\"\", miss, false)", v, ab, ok)
	}
	sentinel := errors.New("corrupt record")
	if v, ab, ok := Fault[int](sentinel).Unwrap(); ok || !ab.IsFault() || !errors.Is(ab.Err(), sentinel) || v != 0 {
		t.Fatalf("Fault(sentinel).Unwrap() = (%v, %v, %v), want (0, sentinel, false)", v, ab, ok)
	}

	_, missAbort, _ := Missing[int]().Unwrap()
	if _, ab, ok := missAbort.Into[string]().Unwrap(); ok || ab.IsFault() {
		t.Fatalf("missAbort.Into[string]() = (%v, %v), want miss", ab, ok)
	}
	_, faultAbort, _ := Fault[int](sentinel).Unwrap()
	if _, ab, ok := faultAbort.Into[string]().Unwrap(); ok || !ab.IsFault() || !errors.Is(ab.Err(), sentinel) {
		t.Fatalf("faultAbort.Into[string]() = (%v, %v), want sentinel", ab, ok)
	}

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("Fault(nil) did not panic")
		}
	}()
	_ = Fault[int](nil)
}

func TestPreloadGatherPreservesFirstFault(t *testing.T) {
	errFirst := errors.New("first")
	errSecond := errors.New("second")

	var readyG PreloadGather
	if v, ab, ok := Gather(&readyG, Ready(7)); !ok || ab.IsFault() || v != 7 {
		t.Fatalf("Gather(Ready(7)) = (%v, %v, %v), want (7, zero, true)", v, ab, ok)
	}
	if _, ab, ok := readyG.Done().Unwrap(); !ok || ab.IsFault() {
		t.Fatalf("readyG.Done() = (%v, %v), want ready", ab, ok)
	}

	var missG PreloadGather
	if _, ab, ok := Gather(&missG, Missing[int]()); ok || ab.IsFault() {
		t.Fatalf("Gather(Missing) = (%v, %v), want miss", ab, ok)
	}
	if _, ab, ok := Gather(&missG, Ready(3)); !ok || ab.IsFault() {
		t.Fatalf("Gather(Ready) after Missing = (%v, %v), want ready", ab, ok)
	}
	if _, ab, ok := missG.Done().Unwrap(); ok || ab.IsFault() {
		t.Fatalf("missG.Done() = (%v, %v), want miss", ab, ok)
	}

	var faultThenMiss PreloadGather
	if _, ab, ok := Gather(&faultThenMiss, Fault[int](errFirst)); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("Gather(Fault(first)) = (%v, %v), want first", ab, ok)
	}
	Gather(&faultThenMiss, Missing[int]())
	Gather(&faultThenMiss, Fault[int](errSecond))
	if _, ab, ok := faultThenMiss.Done().Unwrap(); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("faultThenMiss.Done() = (%v, %v), want first", ab, ok)
	}

	var missThenFault PreloadGather
	Gather(&missThenFault, Missing[int]())
	if _, ab, ok := Gather(&missThenFault, Fault[int](errFirst)); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("Gather(Fault(first)) after Missing = (%v, %v), want first", ab, ok)
	}
	if _, ab, ok := missThenFault.Done().Unwrap(); ok || !errors.Is(ab.Err(), errFirst) {
		t.Fatalf("missThenFault.Done() = (%v, %v), want first", ab, ok)
	}
}

func TestStepAndPreloadGatherZeroAllocs(t *testing.T) {
	sentinel := errors.New("decode failure")
	var sinkInt int
	var sinkErr error
	var sinkOK bool

	checkZero := func(name string, fn func()) {
		t.Helper()
		if n := testing.AllocsPerRun(100, fn); n != 0 {
			t.Fatalf("%s allocated %v times per run, want 0", name, n)
		}
	}

	checkZero("Ready+Unwrap", func() {
		v, ab, ok := Ready(99).Unwrap()
		sinkInt, sinkErr, sinkOK = v, ab.Err(), ok
	})
	checkZero("Missing+Into+Unwrap", func() {
		_, ab, ok := Missing[int]().Unwrap()
		_, ab2, ok2 := ab.Into[string]().Unwrap()
		sinkErr, sinkOK = ab2.Err(), ok || ok2
	})
	checkZero("Fault+Into+Unwrap", func() {
		_, ab, ok := Fault[int](sentinel).Unwrap()
		_, ab2, ok2 := ab.Into[string]().Unwrap()
		sinkErr, sinkOK = ab2.Err(), ok || ok2
	})
	checkZero("PreloadGather ready", func() {
		var g PreloadGather
		v1, _, ok1 := Gather(&g, Ready(11))
		v2, _, ok2 := Gather(&g, Ready(22))
		_, ab, ok3 := g.Done().Unwrap()
		sinkInt, sinkErr, sinkOK = v1+v2, ab.Err(), ok1 && ok2 && ok3
	})
	checkZero("PreloadGather miss", func() {
		var g PreloadGather
		_, _, ok1 := Gather(&g, Missing[int]())
		v2, _, ok2 := Gather(&g, Ready(5))
		_, ab, ok3 := g.Done().Unwrap()
		sinkInt, sinkErr, sinkOK = v2, ab.Err(), ok1 && ok2 && ok3
	})
	checkZero("PreloadGather fault", func() {
		var g PreloadGather
		_, _, ok1 := Gather(&g, Missing[int]())
		_, _, ok2 := Gather(&g, Fault[int](sentinel))
		_, ab, ok3 := g.Done().Unwrap()
		sinkErr, sinkOK = ab.Err(), ok1 && ok2 && ok3
	})
	_ = sinkInt
	_ = sinkErr
	_ = sinkOK
}

// TestCommitKeepsTheSpareCapacityOfTheRangesOfTheCaller checks that Commit
// appends truncated ranges into a slice of its own without overwriting the
// caller's spare capacity.
func TestCommitKeepsTheSpareCapacityOfTheRangesOfTheCaller(t *testing.T) {
	k := NewStage(nil, nil)
	k.TruncateRange(keyspace.Span{Start: []byte("t0"), End: []byte("t9")})
	buf := make([]commitrequest.Range, 2)
	buf[0] = commitrequest.Point([]byte("a"))
	buf[1] = commitrequest.Point([]byte("spare"))
	e := k.Commit(7, buf[:1])
	if !bytes.Equal(buf[1].Lower, []byte("spare")) {
		t.Fatalf("the commit wrote the range %q into the spare capacity of the ranges of the caller", buf[1].Lower)
	}
	if len(e.Ranges) != 2 || !bytes.Equal(e.Ranges[0].Lower, []byte("a")) || !bytes.Equal(e.Ranges[1].Lower, []byte("t0")) || e.LSN != 7 {
		t.Fatalf("the commit at 7 has the ranges %v at %d, want the range of a and then the truncated range", e.Ranges, e.LSN)
	}
}

func TestStageFreshDeleteUnstagesAndReputIsNotFresh(t *testing.T) {
	k := NewStage(nil, nil)
	k.Put([]byte("fresh"), []byte("1"), true)
	if staged := k.Del([]byte("fresh")); staged || k.WritesState() {
		t.Fatalf("deleting a fresh put returned staged=%v writesState=%v, want false, false", staged, k.WritesState())
	}

	k.Del([]byte("existing"))
	k.Put([]byte("existing"), []byte("2"), true)
	if staged := k.Del([]byte("existing")); !staged || !k.Deletes([]byte("existing")) {
		t.Fatalf("deleting a reput key after delete returned staged=%v deletes=%v, want true, true", staged, k.Deletes([]byte("existing")))
	}
}

type pointRead struct {
	values map[string][]byte
	at     logentry.LSN
}

func (r pointRead) LSN() logentry.LSN { return r.at }

func (r pointRead) Get(key []byte) (opt.Val[[]byte], error) {
	v, ok := r.values[string(key)]
	if !ok {
		return opt.None[[]byte](), nil
	}
	return opt.Some(v), nil
}

func (r pointRead) Scan([]byte, []byte, int) ([]commitrequest.KeyValue, error) { return nil, nil }

func (r pointRead) Close() error { return nil }

// TestAnEmptyValueIsAValue checks that a zero-byte value stays distinct from
// an absent key and from a preload miss across preload, commit, and eviction.
func TestAnEmptyValueIsAValue(t *testing.T) {
	values := map[string][]byte{"empty": nil, "full": []byte("v")}
	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return pointRead{values: values, at: max(from, 1)}, nil
	}
	c := NewCache(1, 1<<20)
	l := NewLoads()
	for _, key := range []string{"empty", "full", "absent"} {
		l.WantPoint([]byte(key))
	}
	if err := c.Preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	check := func(stage string, k *Stage, key string, wantFound bool, want string) {
		t.Helper()
		val, ab, ok := k.Lookup([]byte(key)).Unwrap()
		v, found := val.Get()
		if !ok || found != wantFound || string(v) != want {
			t.Fatalf("%s: Lookup(%q) = %q, found %v, ok %v (abort %v), want %q, found %v, ok true", stage, key, v, found, ok, ab, want, wantFound)
		}
	}
	k := c.NewStage(l)
	check("after the preload", k, "empty", true, "")
	check("after the preload", k, "full", true, "v")
	check("after the preload", k, "absent", false, "")
	if _, ab, ok := k.Lookup([]byte("unread")).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("the run has a key that it did not read: ok=%v abort=%v", ok, ab)
	}

	k = c.NewStage(NewLoads())
	k.Put([]byte("absent"), nil, false)
	k.Del([]byte("full"))
	c.ApplyCommit(k.Commit(2, nil))
	k = c.NewStage(NewLoads())
	check("after the commit", k, "absent", true, "")
	check("after the commit", k, "full", false, "")
	check("after the commit", k, "empty", true, "")

	for i := range 8 {
		c.PutPoint([]byte{'l', byte(i)}, make([]byte, 1<<18), 2)
	}
	if c.HasPoint([]byte("absent")) || c.HasPoint([]byte("empty")) {
		t.Fatal("the cache holds the keys of 0 bytes after the large item")
	}
	k = c.NewStage(NewLoads())
	if _, ab, ok := k.Lookup([]byte("empty")).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("the run has a key that the cache let go of, and that it did not read again: ok=%v abort=%v", ok, ab)
	}
	values = map[string][]byte{"absent": {}, "empty": nil}
	l = NewLoads()
	for _, key := range []string{"empty", "full", "absent"} {
		l.WantPoint([]byte(key))
	}
	if err := c.Preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	k = c.NewStage(l)
	check("after the eviction", k, "absent", true, "")
	check("after the eviction", k, "empty", true, "")
	check("after the eviction", k, "full", false, "")
}
