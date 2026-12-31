package scanplan

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

var keySetSink KeySet

func assertCanonical(t *testing.T, s KeySet, space keyspace.Span) {
	t.Helper()
	gotSpace := s.Space()
	if !bytes.Equal(gotSpace.Start, space.Start) || !bytes.Equal(gotSpace.End, space.End) {
		t.Fatalf("Space() = [%x, %x), want [%x, %x)", gotSpace.Start, gotSpace.End, space.Start, space.End)
	}
	spans := s.Spans()
	if s.Len() != len(spans) {
		t.Fatalf("Len() = %d, len(Spans()) = %d", s.Len(), len(spans))
	}
	if s.IsEmpty() != (len(spans) == 0) {
		t.Fatalf("IsEmpty() = %t, len(Spans()) = %d", s.IsEmpty(), len(spans))
	}
	for i, sp := range spans {
		if bytes.Compare(sp.Start, sp.End) >= 0 {
			t.Fatalf("span[%d] is empty or reversed: [%x, %x)", i, sp.Start, sp.End)
		}
		if bytes.Compare(sp.Start, space.Start) < 0 || bytes.Compare(sp.End, space.End) > 0 {
			t.Fatalf("span[%d] = [%x, %x) escapes space [%x, %x)", i, sp.Start, sp.End, space.Start, space.End)
		}
		if i > 0 && bytes.Compare(spans[i-1].End, sp.Start) >= 0 {
			t.Fatalf("spans[%d].End (%x) >= spans[%d].Start (%x): not disjoint and non-adjacent", i-1, spans[i-1].End, i, sp.Start)
		}
	}
}

func assertSpansEqual(t *testing.T, got, want []keyspace.Span) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("span count = %d (%+v), want %d (%+v)", len(got), got, len(want), want)
	}
	for i := range want {
		if !bytes.Equal(got[i].Start, want[i].Start) || !bytes.Equal(got[i].End, want[i].End) {
			t.Fatalf("span[%d] = [%x, %x), want [%x, %x)", i, got[i].Start, got[i].End, want[i].Start, want[i].End)
		}
	}
}

func makeKey(b byte) []byte { return []byte{b} }

func makeSpan(start, end byte) keyspace.Span {
	return keyspace.Span{Start: makeKey(start), End: makeKey(end)}
}

func makeLongKey(fill byte, suffix uint64) []byte {
	buf := make([]byte, 48)
	for i := range 40 {
		buf[i] = fill
	}
	binary.BigEndian.PutUint64(buf[40:], suffix)
	return buf
}

func TestKeySetMergingAndCanonicalForm(t *testing.T) {
	space := makeSpan(10, 100)

	empty := EmptyKeySet(space)
	assertCanonical(t, empty, space)
	if !empty.IsEmpty() || empty.Len() != 0 || empty.Spans() != nil {
		t.Fatalf("EmptyKeySet = (empty=%t, len=%d, spans=%v), want empty", empty.IsEmpty(), empty.Len(), empty.Spans())
	}

	none, err := KeySetOf(space)
	if err != nil {
		t.Fatalf("KeySetOf(space): %v", err)
	}
	assertCanonical(t, none, space)
	if !none.IsEmpty() {
		t.Fatalf("KeySetOf(space) is not empty")
	}

	full, err := KeySetOf(space, space)
	if err != nil {
		t.Fatalf("KeySetOf(space, space): %v", err)
	}
	assertCanonical(t, full, space)
	assertSpansEqual(t, full.Spans(), []keyspace.Span{space})

	onlyEmpty, err := KeySetOf(
		space,
		keyspace.Span{},
		makeSpan(20, 20),
		makeSpan(50, 30),
		makeSpan(5, 5),
		makeSpan(120, 110),
	)
	if err != nil {
		t.Fatalf("KeySetOf(only empty spans): %v", err)
	}
	assertCanonical(t, onlyEmpty, space)
	if !onlyEmpty.IsEmpty() {
		t.Fatalf("KeySetOf(only empty spans) = %v, want empty", onlyEmpty.Spans())
	}

	merged, err := KeySetOf(
		space,
		makeSpan(40, 50),
		makeSpan(20, 25),
		makeSpan(25, 30), // adjacent to [20, 25)
		makeSpan(22, 28), // contained inside merged [20, 30)
		makeSpan(20, 25), // duplicate
		makeSpan(30, 30), // empty inside
		makeSpan(45, 55), // overlapping [40, 50)
		makeSpan(80, 60), // reversed
		makeSpan(70, 75),
		makeSpan(75, 76),  // adjacent to [70, 75)
		makeSpan(55, 60),  // adjacent to merged [40, 55)
		keyspace.Span{},   // zero empty span
		makeSpan(10, 12),  // touches space.Start
		makeSpan(95, 100), // touches space.End
	)
	if err != nil {
		t.Fatalf("KeySetOf(merged): %v", err)
	}
	assertCanonical(t, merged, space)
	assertSpansEqual(t, merged.Spans(), []keyspace.Span{
		makeSpan(10, 12),
		makeSpan(20, 30),
		makeSpan(40, 60),
		makeSpan(70, 76),
		makeSpan(95, 100),
	})
}

func TestKeySetEachDirectionsAndError(t *testing.T) {
	space := makeSpan(0, 100)
	base, err := KeySetOf(space, makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60))
	if err != nil {
		t.Fatalf("KeySetOf: %v", err)
	}
	cases := []struct {
		name string
		set  KeySet
		want []keyspace.Span
	}{
		{
			name: "plain",
			set:  base,
			want: []keyspace.Span{makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60)},
		},
		{
			name: "with_head",
			set:  base.ResumeAfter(makeKey(15)),
			want: []keyspace.Span{makeSpan(15, 20), makeSpan(30, 40), makeSpan(50, 60)},
		},
		{
			name: "head_only",
			set:  base.ResumeAfter(makeKey(55)),
			want: []keyspace.Span{makeSpan(55, 60)},
		},
		{
			name: "empty",
			set:  EmptyKeySet(space),
			want: nil,
		},
	}
	sentinel := errors.New("stop")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertCanonical(t, tc.set, space)
			var fwd []keyspace.Span
			if err := tc.set.Each(false, func(sp keyspace.Span) error {
				fwd = append(fwd, sp)
				return nil
			}); err != nil {
				t.Fatalf("Each(false): %v", err)
			}
			assertSpansEqual(t, fwd, tc.want)

			var rev []keyspace.Span
			if err := tc.set.Each(true, func(sp keyspace.Span) error {
				rev = append(rev, sp)
				return nil
			}); err != nil {
				t.Fatalf("Each(true): %v", err)
			}
			wantRev := make([]keyspace.Span, len(tc.want))
			for i := range tc.want {
				wantRev[i] = tc.want[len(tc.want)-1-i]
			}
			assertSpansEqual(t, rev, wantRev)

			if len(tc.want) > 0 {
				var seen int
				err := tc.set.Each(false, func(keyspace.Span) error {
					seen++
					return sentinel
				})
				if !errors.Is(err, sentinel) || seen != 1 {
					t.Fatalf("Each(false) error stop = (%v, seen=%d), want (sentinel, 1)", err, seen)
				}
				seen = 0
				err = tc.set.Each(true, func(keyspace.Span) error {
					seen++
					return sentinel
				})
				if !errors.Is(err, sentinel) || seen != 1 {
					t.Fatalf("Each(true) error stop = (%v, seen=%d), want (sentinel, 1)", err, seen)
				}
			}
		})
	}
}

func TestKeySetErrors(t *testing.T) {
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("%s did not panic", name)
			}
		}()
		fn()
	}

	mustPanic("EmptyKeySet(zero)", func() { _ = EmptyKeySet(keyspace.Span{}) })
	mustPanic("EmptyKeySet(equal)", func() { _ = EmptyKeySet(makeSpan(5, 5)) })
	mustPanic("EmptyKeySet(reversed)", func() { _ = EmptyKeySet(makeSpan(9, 4)) })

	for _, badSpace := range []struct {
		name string
		sp   keyspace.Span
	}{
		{"zero", keyspace.Span{}},
		{"equal", makeSpan(5, 5)},
		{"reversed", makeSpan(9, 4)},
	} {
		if _, err := KeySetOf(badSpace.sp); err == nil {
			t.Errorf("KeySetOf(%s space) = nil error, want error", badSpace.name)
		}
	}

	space := makeSpan(10, 20)
	for _, out := range []struct {
		name string
		sp   keyspace.Span
	}{
		{"before_start", makeSpan(5, 10)},
		{"straddle_start", makeSpan(9, 12)},
		{"straddle_end", makeSpan(18, 21)},
		{"after_end", makeSpan(20, 25)},
		{"wider_than_space", makeSpan(9, 21)},
	} {
		if _, err := KeySetOf(space, out.sp); err == nil {
			t.Errorf("KeySetOf(space, %s) = nil error, want error", out.name)
		}
		if _, err := KeySetOf(space, makeSpan(12, 14), out.sp); err == nil {
			t.Errorf("KeySetOf(space, valid, %s) = nil error, want error", out.name)
		}
	}

	a := EmptyKeySet(makeSpan(10, 20))
	diffStart := EmptyKeySet(makeSpan(11, 20))
	diffEnd := EmptyKeySet(makeSpan(10, 21))
	var zero KeySet
	for _, tc := range []struct {
		name string
		l, r KeySet
	}{
		{"diff_start", a, diffStart},
		{"diff_end", a, diffEnd},
		{"left_zero", zero, a},
		{"right_zero", a, zero},
		{"both_zero", zero, zero},
	} {
		if _, err := tc.l.Union(tc.r); err == nil {
			t.Errorf("%s Union = nil error, want error", tc.name)
		}
		if _, err := tc.l.Intersect(tc.r); err == nil {
			t.Errorf("%s Intersect = nil error, want error", tc.name)
		}
	}
}

func TestKeySetResumeAfterCases(t *testing.T) {
	space := makeSpan(0, 100)
	base, err := KeySetOf(space, makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60))
	if err != nil {
		t.Fatalf("KeySetOf: %v", err)
	}

	cases := []struct {
		name string
		set  KeySet
		key  []byte
		want []keyspace.Span
	}{
		{"before_all", base, makeKey(5), []keyspace.Span{makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60)}},
		{"nil_key", base, nil, []keyspace.Span{makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60)}},
		{"empty_key", base, []byte{}, []keyspace.Span{makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60)}},
		{"at_first_start", base, makeKey(10), []keyspace.Span{makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60)}},
		{"inside_first", base, makeKey(15), []keyspace.Span{makeSpan(15, 20), makeSpan(30, 40), makeSpan(50, 60)}},
		{"at_first_end", base, makeKey(20), []keyspace.Span{makeSpan(30, 40), makeSpan(50, 60)}},
		{"in_gap", base, makeKey(25), []keyspace.Span{makeSpan(30, 40), makeSpan(50, 60)}},
		{"at_middle_start", base, makeKey(30), []keyspace.Span{makeSpan(30, 40), makeSpan(50, 60)}},
		{"inside_middle", base, makeKey(35), []keyspace.Span{makeSpan(35, 40), makeSpan(50, 60)}},
		{"at_middle_end", base, makeKey(40), []keyspace.Span{makeSpan(50, 60)}},
		{"inside_last", base, makeKey(58), []keyspace.Span{makeSpan(58, 60)}},
		{"at_last_end", base, makeKey(60), nil},
		{"past_all", base, makeKey(99), nil},
		{"empty_set", EmptyKeySet(space), makeKey(15), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.set.ResumeAfter(tc.key)
			assertCanonical(t, got, space)
			assertSpansEqual(t, got.Spans(), tc.want)
		})
	}

	// Verify repeated ResumeAfter calls with a head span.
	r1 := base.ResumeAfter(makeKey(12))
	r2 := r1.ResumeAfter(makeKey(10)) // before head.Start
	r3 := r1.ResumeAfter(makeKey(12)) // at head.Start
	r4 := r1.ResumeAfter(makeKey(16)) // inside head
	r5 := r1.ResumeAfter(makeKey(20)) // at head.End
	r6 := r1.ResumeAfter(makeKey(35)) // past head, inside tail span
	assertSpansEqual(t, base.Spans(), []keyspace.Span{makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60)})
	assertSpansEqual(t, r1.Spans(), []keyspace.Span{makeSpan(12, 20), makeSpan(30, 40), makeSpan(50, 60)})
	assertSpansEqual(t, r2.Spans(), r1.Spans())
	assertSpansEqual(t, r3.Spans(), r1.Spans())
	assertSpansEqual(t, r4.Spans(), []keyspace.Span{makeSpan(16, 20), makeSpan(30, 40), makeSpan(50, 60)})
	assertSpansEqual(t, r5.Spans(), []keyspace.Span{makeSpan(30, 40), makeSpan(50, 60)})
	assertSpansEqual(t, r6.Spans(), []keyspace.Span{makeSpan(35, 40), makeSpan(50, 60)})

	// Verify Union and Intersect accept sets carrying a head span.
	other, err := KeySetOf(space, makeSpan(18, 32), makeSpan(55, 65))
	if err != nil {
		t.Fatalf("KeySetOf(other): %v", err)
	}
	u, err := r1.Union(other)
	if err != nil {
		t.Fatalf("r1.Union(other): %v", err)
	}
	assertCanonical(t, u, space)
	assertSpansEqual(t, u.Spans(), []keyspace.Span{makeSpan(12, 40), makeSpan(50, 65)})
	inter, err := r1.Intersect(other)
	if err != nil {
		t.Fatalf("r1.Intersect(other): %v", err)
	}
	assertCanonical(t, inter, space)
	assertSpansEqual(t, inter.Spans(), []keyspace.Span{makeSpan(18, 20), makeSpan(30, 32), makeSpan(55, 60)})

	// Verify zero KeySet stays zero/empty under ResumeAfter.
	var zero KeySet
	zr := zero.ResumeAfter(makeKey(5))
	if !zr.IsEmpty() || zr.Len() != 0 {
		t.Fatalf("zero.ResumeAfter = %v, want empty", zr.Spans())
	}
	if _, err := zr.Union(EmptyKeySet(space)); err == nil {
		t.Fatalf("zr.Union(empty) = nil error, want error")
	}
}

func TestKeySetImmutability(t *testing.T) {
	flip := func(b []byte) {
		for i := range b {
			b[i] ^= 0xff
		}
	}
	cloneSpanIn := func(start, end []byte) keyspace.Span {
		return keyspace.Span{Start: bytes.Clone(start), End: bytes.Clone(end)}
	}
	run := func(name string, spStart, spEnd, aStart, aEnd, bStart, bEnd, resumeKey1, resumeKey2 []byte) {
		t.Run(name, func(t *testing.T) {
			wantSpace := keyspace.Span{Start: spStart, End: spEnd}
			wantBase := []keyspace.Span{{Start: aStart, End: aEnd}, {Start: bStart, End: bEnd}}
			wantResumed := []keyspace.Span{{Start: resumeKey1, End: aEnd}, {Start: bStart, End: bEnd}}
			wantResumed2 := []keyspace.Span{{Start: resumeKey2, End: aEnd}, {Start: bStart, End: bEnd}}

			spaceIn := cloneSpanIn(spStart, spEnd)
			empty := EmptyKeySet(spaceIn)
			flip(spaceIn.Start)
			flip(spaceIn.End)

			noSpansSpace := cloneSpanIn(spStart, spEnd)
			noSpans, err := KeySetOf(noSpansSpace)
			if err != nil {
				t.Fatalf("KeySetOf(no spans): %v", err)
			}
			flip(noSpansSpace.Start)
			flip(noSpansSpace.End)

			onlyEmptySpace := cloneSpanIn(spStart, spEnd)
			emptySpansIn := []keyspace.Span{
				{},
				cloneSpanIn(aStart, aStart),
				cloneSpanIn(aEnd, aStart),
			}
			onlyEmpty, err := KeySetOf(onlyEmptySpace, emptySpansIn...)
			if err != nil {
				t.Fatalf("KeySetOf(only empty spans): %v", err)
			}
			flip(onlyEmptySpace.Start)
			flip(onlyEmptySpace.End)
			for i := range emptySpansIn {
				flip(emptySpansIn[i].Start)
				flip(emptySpansIn[i].End)
				emptySpansIn[i] = keyspace.Span{}
			}

			ksSpace := cloneSpanIn(spStart, spEnd)
			spansIn := []keyspace.Span{cloneSpanIn(aStart, aEnd), cloneSpanIn(bStart, bEnd)}
			ks, err := KeySetOf(ksSpace, spansIn...)
			if err != nil {
				t.Fatalf("KeySetOf: %v", err)
			}
			flip(ksSpace.Start)
			flip(ksSpace.End)
			for i := range spansIn {
				flip(spansIn[i].Start)
				flip(spansIn[i].End)
				spansIn[i] = keyspace.Span{}
			}

			for _, s := range []KeySet{empty, noSpans, onlyEmpty} {
				assertCanonical(t, s, wantSpace)
				if !s.IsEmpty() {
					t.Fatalf("expected empty KeySet, got %v", s.Spans())
				}
				gotSp := s.Space()
				flip(gotSp.Start)
				flip(gotSp.End)
				assertCanonical(t, s, wantSpace)
			}
			assertCanonical(t, ks, wantSpace)
			assertSpansEqual(t, ks.Spans(), wantBase)

			// Mutate resume input key after ResumeAfter trims inside a span in spans.
			rk1 := bytes.Clone(resumeKey1)
			resumed := ks.ResumeAfter(rk1)
			flip(rk1)
			assertSpansEqual(t, ks.Spans(), wantBase)
			assertSpansEqual(t, resumed.Spans(), wantResumed)

			// Mutate second resume key after ResumeAfter trims inside an existing head.
			rk2 := bytes.Clone(resumeKey2)
			resumed2 := resumed.ResumeAfter(rk2)
			flip(rk2)
			assertSpansEqual(t, ks.Spans(), wantBase)
			assertSpansEqual(t, resumed.Spans(), wantResumed)
			assertSpansEqual(t, resumed2.Spans(), wantResumed2)

			// Mutate returned Space, Spans, and Each slices on ks, resumed, and resumed2.
			for _, cur := range []struct {
				s    KeySet
				want []keyspace.Span
			}{
				{ks, wantBase},
				{resumed, wantResumed},
				{resumed2, wantResumed2},
			} {
				gotSp := cur.s.Space()
				flip(gotSp.Start)
				flip(gotSp.End)

				got := cur.s.Spans()
				for i := range got {
					flip(got[i].Start)
					flip(got[i].End)
					got[i] = keyspace.Span{}
				}

				for _, rev := range []bool{false, true} {
					if err := cur.s.Each(rev, func(sp keyspace.Span) error {
						flip(sp.Start)
						flip(sp.End)
						return nil
					}); err != nil {
						t.Fatalf("Each(%t): %v", rev, err)
					}
				}
				assertCanonical(t, cur.s, wantSpace)
				assertSpansEqual(t, cur.s.Spans(), cur.want)
			}
		})
	}

	run("short", makeKey(0), makeKey(100), makeKey(10), makeKey(50), makeKey(60), makeKey(80), makeKey(20), makeKey(35))
	run("long_gt_32", makeLongKey('a', 0), makeLongKey('a', 100), makeLongKey('a', 10), makeLongKey('a', 50), makeLongKey('a', 60), makeLongKey('a', 80), makeLongKey('a', 20), makeLongKey('a', 35))
}

func TestKeySetLawsAgainstModel(t *testing.T) {
	const keyCount = 32
	keys := make([][]byte, keyCount+1)
	for i := range keyCount + 1 {
		keys[i] = makeLongKey('k', uint64(i))
	}
	space := keyspace.Span{Start: keys[0], End: keys[keyCount]}
	full := mustKeySet(t, space, space)
	empty := EmptyKeySet(space)

	modelOf := func(s KeySet) [keyCount]bool {
		var m [keyCount]bool
		for i := range keyCount {
			for _, sp := range s.Spans() {
				if sp.Contains(keys[i]) {
					m[i] = true
					break
				}
			}
		}
		return m
	}

	mustUnion := func(a, b KeySet) KeySet {
		u, err := a.Union(b)
		if err != nil {
			t.Fatalf("Union: %v", err)
		}
		assertCanonical(t, u, space)
		return u
	}

	mustIntersect := func(a, b KeySet) KeySet {
		inter, err := a.Intersect(b)
		if err != nil {
			t.Fatalf("Intersect: %v", err)
		}
		assertCanonical(t, inter, space)
		return inter
	}

	assertModel := func(what string, s KeySet, want [keyCount]bool) {
		t.Helper()
		assertCanonical(t, s, space)
		if got := modelOf(s); got != want {
			t.Fatalf("%s: membership mismatch\n got=%v\nwant=%v", what, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x542603, 0x9e3779b9))
	randomSet := func() (KeySet, [keyCount]bool) {
		n := rng.IntN(8)
		spans := make([]keyspace.Span, 0, n)
		var model [keyCount]bool
		for range n {
			a := rng.IntN(keyCount + 1)
			b := rng.IntN(keyCount + 1)
			spans = append(spans, keyspace.Span{Start: keys[a], End: keys[b]})
			for i := a; i < b; i++ {
				model[i] = true
			}
		}
		ks, err := KeySetOf(space, spans...)
		if err != nil {
			t.Fatalf("KeySetOf(random): %v", err)
		}
		return ks, model
	}

	for trial := range 200 {
		a, ma := randomSet()
		b, mb := randomSet()
		c, mc := randomSet()
		if trial%3 == 0 {
			a = a.ResumeAfter(keys[rng.IntN(keyCount+1)])
			ma = modelOf(a)
		}
		assertModel("a", a, ma)
		assertModel("b", b, mb)
		assertModel("c", c, mc)

		var uab, iab [keyCount]bool
		for i := range keyCount {
			uab[i] = ma[i] || mb[i]
			iab[i] = ma[i] && mb[i]
		}
		assertModel("union", mustUnion(a, b), uab)
		assertModel("intersect", mustIntersect(a, b), iab)

		// Commutativity.
		assertSpansEqual(t, mustUnion(a, b).Spans(), mustUnion(b, a).Spans())
		assertSpansEqual(t, mustIntersect(a, b).Spans(), mustIntersect(b, a).Spans())
		// Associativity.
		assertSpansEqual(t, mustUnion(mustUnion(a, b), c).Spans(), mustUnion(a, mustUnion(b, c)).Spans())
		assertSpansEqual(t, mustIntersect(mustIntersect(a, b), c).Spans(), mustIntersect(a, mustIntersect(b, c)).Spans())
		// Idempotence.
		assertSpansEqual(t, mustUnion(a, a).Spans(), a.Spans())
		assertSpansEqual(t, mustIntersect(a, a).Spans(), a.Spans())
		// Identity and absorption.
		assertSpansEqual(t, mustUnion(a, empty).Spans(), a.Spans())
		assertSpansEqual(t, mustIntersect(a, full).Spans(), a.Spans())
		assertSpansEqual(t, mustUnion(a, mustIntersect(a, b)).Spans(), a.Spans())
		assertSpansEqual(t, mustIntersect(a, mustUnion(a, b)).Spans(), a.Spans())
		// Distributivity.
		assertSpansEqual(
			t,
			mustIntersect(a, mustUnion(b, c)).Spans(),
			mustUnion(mustIntersect(a, b), mustIntersect(a, c)).Spans(),
		)

		// ResumeAfter matches key >= startKey.
		pos := rng.IntN(keyCount + 1)
		var mr [keyCount]bool
		for i := pos; i < keyCount; i++ {
			mr[i] = ma[i]
		}
		assertModel("resume", a.ResumeAfter(keys[pos]), mr)
	}
}

func TestKeySetResumeIndexComparisons(t *testing.T) {
	sizes := workmeter.Sizes{Small: 100, Large: 10000}
	workmeter.Check(t, "resumeIndex comparisons", sizes, workmeter.Flat{Slack: 8}, func(n int) uint64 {
		total := n + 2
		spans := make([]keyspace.Span, total)
		for i := range total {
			base := uint64(i * 4)
			spans[i] = keyspace.Span{
				Start: makeLongKey('r', base),
				End:   makeLongKey('r', base+2),
			}
		}
		target := makeLongKey('r', uint64(n*4))
		var cmpCount uint64
		idx := resumeIndex(spans, target, func(a, b []byte) int {
			cmpCount++
			return bytes.Compare(a, b)
		})
		if idx != n {
			t.Fatalf("resumeIndex(n=%d) = %d, want %d", n, idx, n)
		}
		return cmpCount
	})
}

func TestKeySetResumeAfterAllocations(t *testing.T) {
	sizes := workmeter.Sizes{Small: 100, Large: 10000}
	build := func(n int, long bool) (keyspace.Span, KeySet, []byte, []byte) {
		keyOf := func(v uint64) []byte {
			if long {
				return makeLongKey('a', v)
			}
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], v)
			return b[:]
		}
		space := keyspace.Span{Start: keyOf(0), End: keyOf(uint64(n*4 + 10))}
		spans := make([]keyspace.Span, n)
		for i := range n {
			base := uint64(i * 4)
			spans[i] = keyspace.Span{Start: keyOf(base), End: keyOf(base + 2)}
		}
		ks := mustKeySet(t, space, spans...)
		return space, ks, keyOf(0), keyOf(1)
	}

	for _, mode := range []struct {
		name string
		long bool
	}{
		{"short_keys", false},
		{"long_keys_gt_32", true},
	} {
		t.Run(mode.name+"_at_start", func(t *testing.T) {
			workmeter.Check(t, "allocs", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
				_, ks, atStart, _ := build(n, mode.long)
				allocs := testing.AllocsPerRun(100, func() {
					keySetSink = ks.ResumeAfter(atStart)
				})
				if keySetSink.Len() != n {
					t.Fatalf("Len() = %d, want %d", keySetSink.Len(), n)
				}
				return uint64(allocs)
			})
		})
		t.Run(mode.name+"_inside_first", func(t *testing.T) {
			workmeter.Check(t, "allocs", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
				space, ks, _, inside := build(n, mode.long)
				allocs := testing.AllocsPerRun(100, func() {
					keySetSink = ks.ResumeAfter(inside)
				})
				if keySetSink.Len() != n {
					t.Fatalf("Len() = %d, want %d", keySetSink.Len(), n)
				}
				assertCanonical(t, keySetSink, space)
				return uint64(allocs)
			})
		})
	}
}

func TestKeySetResumeAfterSharesTail(t *testing.T) {
	space := makeSpan(0, 100)
	ks := mustKeySet(t, space, makeSpan(10, 20), makeSpan(30, 40), makeSpan(50, 60), makeSpan(70, 80))

	assertShares := func(name string, got KeySet, wantHead bool, wantIdx int) {
		t.Helper()
		assertCanonical(t, got, space)
		if got.head.IsSome() != wantHead {
			t.Fatalf("%s: head.IsSome() = %t, want %t", name, got.head.IsSome(), wantHead)
		}
		wantLen := len(ks.spans) - wantIdx
		if len(got.spans) != wantLen {
			t.Fatalf("%s: len(spans) = %d, want %d", name, len(got.spans), wantLen)
		}
		if cap(got.spans) != len(got.spans) {
			t.Fatalf("%s: cap(spans) = %d, want clipped %d", name, cap(got.spans), len(got.spans))
		}
		if wantLen == 0 {
			if got.spans != nil {
				t.Fatalf("%s: empty tail spans != nil", name)
			}
			return
		}
		if &got.spans[0] != &ks.spans[wantIdx] {
			t.Fatalf("%s: tail backing array was copied (&got.spans[0]=%p, &ks.spans[%d]=%p)", name, &got.spans[0], wantIdx, &ks.spans[wantIdx])
		}
	}

	assertShares("at_first_start", ks.ResumeAfter(makeKey(10)), false, 0)
	assertShares("at_middle_start", ks.ResumeAfter(makeKey(30)), false, 1)
	r1 := ks.ResumeAfter(makeKey(15))
	assertShares("inside_first", r1, true, 1)
	assertShares("inside_middle", ks.ResumeAfter(makeKey(35)), true, 2)
	assertShares("inside_last", ks.ResumeAfter(makeKey(75)), true, 4)

	// Chained ResumeAfter calls reuse the same backing array from r1.
	assertShares("chained_before_head", r1.ResumeAfter(makeKey(12)), true, 1)
	assertShares("chained_at_head_start", r1.ResumeAfter(makeKey(15)), true, 1)
	assertShares("chained_inside_head", r1.ResumeAfter(makeKey(17)), true, 1)
	assertShares("chained_at_next_start", r1.ResumeAfter(makeKey(30)), false, 1)
	assertShares("chained_inside_next", r1.ResumeAfter(makeKey(35)), true, 2)
}

func mustKeySet(t *testing.T, space keyspace.Span, spans ...keyspace.Span) KeySet {
	t.Helper()
	ks, err := KeySetOf(space, spans...)
	if err != nil {
		t.Fatalf("KeySetOf: %v", err)
	}
	return ks
}
