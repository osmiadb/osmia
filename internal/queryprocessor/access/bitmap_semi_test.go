package access

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// countedDriver is a SemiJoinDriver of keys inner keys, which records the
// calls of the choice.
type countedDriver struct {
	keys      uint64
	limits    []uint64
	pulled    bool
	lazy      bool
	pullBacks int
}

func (d *countedDriver) PullUpTo(limit uint64) (bool, error) {
	d.limits = append(d.limits, limit)
	return d.keys <= limit, nil
}

func (d *countedDriver) Pullback() (BitmapPredicate, error) {
	d.pullBacks++
	d.pulled = true
	return nil, nil
}

func (d *countedDriver) Lazy() error {
	d.lazy = true
	return nil
}

// A scan pulls back the inner keys of a semi-join when they are at most
// its candidates, at most semiPullMaxKeys, or at most SemiNoLocalPullLimit
// when it does not know the number of its candidates, and probes lazily
// otherwise, and without counting the keys when it has no candidate. It
// pulls back once.
func TestAScanChoosesTheSmallerSideOfASemiJoin(t *testing.T) {
	small := SmallCandidateLimit()
	for _, c := range []struct {
		name      string
		keys      uint64
		local     uint64
		known     bool
		wantLimit []uint64
		wantPull  bool
	}{
		{name: "no candidate", keys: 1, local: 0, known: true},
		{name: "fewer keys than few candidates", keys: 1, local: 2, known: true, wantLimit: []uint64{2}, wantPull: true},
		{name: "as many keys as candidates", keys: small + 2, local: small + 2, known: true, wantLimit: []uint64{small + 2}, wantPull: true},
		{name: "more keys than candidates", keys: small + 3, local: small + 2, known: true, wantLimit: []uint64{small + 2}},
		{name: "more keys than the most", keys: semiPullMaxKeys + 1, local: semiPullMaxKeys * 4, known: true, wantLimit: []uint64{semiPullMaxKeys}},
		{name: "few keys without the number of the candidates", keys: SemiNoLocalPullLimit, wantLimit: []uint64{SemiNoLocalPullLimit}, wantPull: true},
		{name: "many keys without the number of the candidates", keys: SemiNoLocalPullLimit + 1, wantLimit: []uint64{SemiNoLocalPullLimit}},
	} {
		d := &countedDriver{keys: c.keys}
		_, pulled, err := ChooseSemiJoin(d, c.local, c.known)
		if err != nil {
			t.Fatal(err)
		}
		if pulled != c.wantPull || d.pulled != c.wantPull || d.lazy == c.wantPull || len(d.limits) != len(c.wantLimit) || len(d.limits) > 0 && d.limits[0] != c.wantLimit[0] {
			t.Errorf("%s: pulled %t (Pullback %t, Lazy %t) after the limits %v, want Pullback %t after %v", c.name, pulled, d.pulled, d.lazy, d.limits, c.wantPull, c.wantLimit)
		}
		if d.pullBacks > 1 {
			t.Errorf("%s: %d Pullbacks, want at most 1", c.name, d.pullBacks)
		}
	}
}

// A memo of a Lazy-probe charges its fixed size once, keeps the first
// SmallCandidateLimit keys that the probes put, and no key past them nor a
// key larger than semiMemoKeyBytes: those keys are probed again, and the
// memo holds no more than its charge.
func TestASemiJoinMemoKeepsAFixedNumberOfKeys(t *testing.T) {
	acct := newBitmapAcct(t)
	m, err := NewSemiJoinMemo(acct)
	if err != nil {
		t.Fatal(err)
	}
	charge := int64(SmallCandidateLimit()) * (account.HashEntryOverhead + semiMemoKeyBytes)
	if got := acct.Memory(); got != charge {
		t.Fatalf("a new memo holds %d bytes, want %d", got, charge)
	}
	limit := int(SmallCandidateLimit())
	key := func(i int) []types.Value { return []types.Value{types.Int64Value(int64(i)), types.StringValue("k")} }
	for i := range limit + 10 {
		m.Put(key(i), i%2 == 0)
	}
	for i := range limit + 10 {
		found, ok := m.Get(key(i))
		switch {
		case i < limit && (!ok || found != (i%2 == 0)):
			t.Errorf("the key %d of the memo = %t, %t, want %t, true", i, found, ok, i%2 == 0)
		case i >= limit && ok:
			t.Errorf("the key %d past the size of the memo = %t, %t, want no key", i, found, ok)
		}
	}
	big := []types.Value{types.StringValue(string(make([]byte, semiMemoKeyBytes)))}
	m2, err := NewSemiJoinMemo(acct)
	if err != nil {
		t.Fatal(err)
	}
	m2.Put(big, true)
	if _, ok := m2.Get(big); ok {
		t.Errorf("a memo keeps a key of %d bytes, larger than %d", account.ValuesMemorySize(big), semiMemoKeyBytes)
	}
	if got := acct.Memory(); got != 2*charge {
		t.Errorf("two memos hold %d bytes after their keys, want %d", got, 2*charge)
	}
}
