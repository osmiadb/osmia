package kvstage

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

type memStateRead struct {
	data    map[string][]byte
	keys    []string
	at      logentry.LSN
	scans   int
	scanErr error
}

func newMemStateRead(data map[string][]byte, at logentry.LSN) *memStateRead {
	return &memStateRead{data: maps.Clone(data), keys: slices.Sorted(maps.Keys(data)), at: at}
}

func (r *memStateRead) LSN() logentry.LSN { return r.at }

func (r *memStateRead) Get(key []byte) (opt.Val[[]byte], error) {
	v, ok := r.data[string(key)]
	if !ok {
		return opt.None[[]byte](), nil
	}
	return opt.Some(bytes.Clone(v)), nil
}

func (r *memStateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	r.scans++
	if r.scanErr != nil {
		return nil, r.scanErr
	}
	out := make([]commitrequest.KeyValue, 0, max(0, min(limit, len(r.keys))))
	i, _ := slices.BinarySearch(r.keys, string(lower))
	for ; i < len(r.keys) && r.keys[i] < string(upper) && len(out) < limit; i++ {
		out = append(out, commitrequest.KeyValue{
			Key:   []byte(r.keys[i]),
			Value: bytes.Clone(r.data[r.keys[i]]),
		})
	}
	return out, nil
}

func (r *memStateRead) Close() error { return nil }

var (
	groupSkipRule = SkipRule{Name: "group", Next: groupNext}
	stopSkipRule  = SkipRule{Name: "stop", Next: func([]byte) ([]byte, bool) { return nil, false }}
	sameSkipRule  = SkipRule{Name: "same", Next: func(k []byte) ([]byte, bool) { return k, true }}
)

func groupNext(key []byte) ([]byte, bool) {
	group, _, ok := bytes.Cut(key, []byte{':'})
	if !ok || len(group) == 0 {
		return nil, false
	}
	nxt := append(bytes.Clone(group), ';') // ';' (0x3b) is immediately after ':' (0x3a).
	if bytes.Compare(nxt, key) <= 0 {
		return nil, false
	}
	return nxt, true
}

func modelAfterStage(base map[string][]byte, ops []stageOp) map[string][]byte {
	after := maps.Clone(base)
	// Stage applies range truncations before final diff entries; ClearRange
	// also drops earlier diff entries inside its span.
	diff := map[string]opt.Val[[]byte]{}
	var truncated []keyspace.Span
	for _, op := range ops {
		switch op.kind {
		case opPut:
			diff[string(op.key)] = opt.Some(bytes.Clone(op.val))
		case opDel:
			diff[string(op.key)] = opt.None[[]byte]()
		case opClearRange:
			for _, k := range slices.Sorted(maps.Keys(diff)) {
				if op.span.Contains([]byte(k)) {
					delete(diff, k)
				}
			}
			truncated = append(truncated, op.span)
		case opTruncateRange:
			truncated = append(truncated, op.span)
		}
	}
	for _, t := range truncated {
		for _, k := range slices.Sorted(maps.Keys(after)) {
			if t.Contains([]byte(k)) {
				delete(after, k)
			}
		}
	}
	for k, v := range diff {
		if val, ok := v.Get(); ok {
			after[k] = val
		} else {
			delete(after, k)
		}
	}
	return after
}

func modelOverlay(base map[string][]byte, ops []stageOp, span keyspace.Span, raw []commitrequest.KeyValue, more bool) []commitrequest.KeyValue {
	after := modelAfterStage(base, ops)
	upper := span.End
	if more && len(raw) > 0 {
		upper = append(bytes.Clone(raw[len(raw)-1].Key), 0)
	}
	var out []commitrequest.KeyValue
	for _, k := range slices.Sorted(maps.Keys(after)) {
		kb := []byte(k)
		if bytes.Compare(kb, span.Start) >= 0 && bytes.Compare(kb, upper) < 0 {
			out = append(out, commitrequest.KeyValue{Key: kb, Value: bytes.Clone(after[k])})
		}
	}
	return out
}

func modelSkip(base map[string][]byte, ops []stageOp, span keyspace.Span, rawLast []byte, more bool, next func([]byte) ([]byte, bool)) []commitrequest.KeyValue {
	after := modelAfterStage(base, ops)
	upper := span.End
	if more && len(rawLast) > 0 {
		upper = append(bytes.Clone(rawLast), 0)
	}
	keys := slices.Sorted(maps.Keys(after))
	var out []commitrequest.KeyValue
	cur := span.Start
	for bytes.Compare(cur, upper) < 0 {
		i, _ := slices.BinarySearch(keys, string(cur))
		if i >= len(keys) || bytes.Compare([]byte(keys[i]), upper) >= 0 {
			break
		}
		k := []byte(keys[i])
		out = append(out, commitrequest.KeyValue{Key: k, Value: bytes.Clone(after[keys[i]])})
		nxt, ok := next(k)
		if !ok || bytes.Compare(nxt, k) <= 0 {
			break
		}
		cur = nxt
	}
	return out
}

type stageOpKind uint8

const (
	opPut stageOpKind = iota
	opDel
	opClearRange
	opTruncateRange
)

type stageOp struct {
	kind stageOpKind
	key  []byte
	val  []byte
	span keyspace.Span
}

func applyStageOp(st *Stage, op stageOp) {
	switch op.kind {
	case opPut:
		st.Put(op.key, op.val, false)
	case opDel:
		st.Del(op.key)
	case opClearRange:
		st.ClearRange(op.span)
	case opTruncateRange:
		st.TruncateRange(op.span)
	}
}

func equalKVs(a, b []commitrequest.KeyValue) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i].Key, b[i].Key) || !bytes.Equal(a[i].Value, b[i].Value) {
			return false
		}
		if (a[i].Value == nil) != (b[i].Value == nil) && len(a[i].Value) == 0 && len(b[i].Value) == 0 {
			// Empty slice vs nil slice are both valid zero-byte values.
			continue
		}
	}
	return true
}

func TestOverlayViewMatchesMapModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 7))
	groups := []string{"g0", "g1", "g2", "g3", "g4", "g5", "g6", "g7"}
	suffixes := []string{"1", "2", "3"}
	allKeys := make([]string, 0, len(groups)*len(suffixes))
	for _, g := range groups {
		for _, s := range suffixes {
			allKeys = append(allKeys, g+":"+s)
		}
	}

	for iter := range 300 {
		base := map[string][]byte{}
		for _, k := range allKeys {
			if rng.IntN(3) == 0 {
				if rng.IntN(5) == 0 {
					base[k] = []byte{}
				} else {
					base[k] = fmt.Appendf(nil, "b-%d-%s", iter, k)
				}
			}
		}
		c := NewCache(1, 1<<20)
		l := NewLoads()
		st := c.NewStage(l)
		var ops []stageOp
		nOps := rng.IntN(12)
		for range nOps {
			var op stageOp
			switch rng.IntN(4) {
			case 0:
				k := allKeys[rng.IntN(len(allKeys))]
				var v []byte
				if rng.IntN(4) != 0 {
					v = fmt.Appendf(nil, "s-%d-%s", iter, k)
				}
				op = stageOp{kind: opPut, key: []byte(k), val: v}
			case 1:
				op = stageOp{kind: opDel, key: []byte(allKeys[rng.IntN(len(allKeys))])}
			case 2:
				g := groups[rng.IntN(len(groups))]
				op = stageOp{kind: opClearRange, span: keyspace.Span{Start: []byte(g + ":"), End: []byte(g + ";")}}
			case 3:
				g := groups[rng.IntN(len(groups))]
				op = stageOp{kind: opTruncateRange, span: keyspace.Span{Start: []byte(g + ":"), End: []byte(g + ";")}}
			}
			applyStageOp(st, op)
			ops = append(ops, op)
		}

		sortedBase := slices.Sorted(maps.Keys(base))
		ov := st.OverlayView()
		for spanIdx := range 4 {
			loIdx := rng.IntN(len(groups))
			hiIdx := loIdx + 1 + rng.IntN(len(groups)-loIdx)
			span := keyspace.Span{Start: []byte(groups[loIdx] + ":"), End: []byte(groups[hiIdx-1] + ";")}
			var raw []commitrequest.KeyValue
			for _, k := range sortedBase {
				if span.Contains([]byte(k)) {
					raw = append(raw, commitrequest.KeyValue{Key: []byte(k), Value: bytes.Clone(base[k])})
				}
			}
			limit := 1 + rng.IntN(5)
			more := false
			if len(raw) > limit {
				raw = raw[:limit]
				more = true
			} else if len(raw) > 0 && rng.IntN(4) == 0 {
				more = true
			}
			got := ov.Overlay(span, raw, more)
			want := modelOverlay(base, ops, span, raw, more)
			if !equalKVs(got, want) {
				t.Fatalf("iter=%d span=%d more=%t: Overlay mismatch\ngot=%+v\nwant=%+v", iter, spanIdx, more, got, want)
			}
		}
	}
}

func TestSkipOverlayMatchesMapModelAndPaginates(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 13))
	groups := make([]string, 10)
	for i := range groups {
		groups[i] = fmt.Sprintf("g%02d", i)
	}
	suffixes := []string{"1", "2", "3"}

	for iter := range 300 {
		base := map[string][]byte{}
		for _, g := range groups {
			if rng.IntN(2) == 0 {
				continue
			}
			base[g+":1"] = fmt.Appendf(nil, "head-%d-%s", iter, g)
			for _, s := range suffixes[1:] {
				if rng.IntN(2) == 0 {
					base[g+":"+s] = fmt.Appendf(nil, "body-%d-%s-%s", iter, g, s)
				}
			}
		}
		c := NewCache(1, 1<<20)
		l := NewLoads()
		st := c.NewStage(l)
		var ops []stageOp
		for range rng.IntN(10) {
			g := groups[rng.IntN(len(groups))]
			gSpan := keyspace.Span{Start: []byte(g + ":"), End: []byte(g + ";")}
			var op stageOp
			switch rng.IntN(5) {
			case 0:
				// Insert or overwrite a whole group (head + body keys).
				applyStageOp(st, stageOp{kind: opPut, key: []byte(g + ":1"), val: fmt.Appendf(nil, "new-%d-%s", iter, g)})
				ops = append(ops, stageOp{kind: opPut, key: []byte(g + ":1"), val: fmt.Appendf(nil, "new-%d-%s", iter, g)})
				op = stageOp{kind: opPut, key: []byte(g + ":2"), val: fmt.Appendf(nil, "body2-%d-%s", iter, g)}
			case 1:
				// ClearRange deletes an entire group cleanly.
				op = stageOp{kind: opClearRange, span: gSpan}
			case 2:
				// TruncateRange followed by re-putting head+body verifies that
				// staged diff entries override truncated spans.
				applyStageOp(st, stageOp{kind: opTruncateRange, span: gSpan})
				ops = append(ops, stageOp{kind: opTruncateRange, span: gSpan})
				applyStageOp(st, stageOp{kind: opPut, key: []byte(g + ":1"), val: fmt.Appendf(nil, "reput-%d-%s", iter, g)})
				ops = append(ops, stageOp{kind: opPut, key: []byte(g + ":1"), val: fmt.Appendf(nil, "reput-%d-%s", iter, g)})
				op = stageOp{kind: opPut, key: []byte(g + ":2"), val: fmt.Appendf(nil, "rebody-%d-%s", iter, g)}
			case 3:
				// Stage a body key only on a group whose head is currently live
				// in the Stage (matching SkipOverlay's group-head contract).
				if _, has := modelAfterStage(base, ops)[g+":1"]; has {
					op = stageOp{kind: opPut, key: []byte(g + ":3"), val: fmt.Appendf(nil, "b3-%d", iter)}
				} else {
					op = stageOp{kind: opPut, key: []byte(g + ":1"), val: nil}
				}
			case 4:
				// Overwrite existing head key with empty value or delete whole group via Del.
				if rng.IntN(2) == 0 {
					op = stageOp{kind: opPut, key: []byte(g + ":1"), val: []byte{}}
				} else {
					for _, s := range suffixes {
						delOp := stageOp{kind: opDel, key: []byte(g + ":" + s)}
						applyStageOp(st, delOp)
						ops = append(ops, delOp)
					}
					continue
				}
			}
			applyStageOp(st, op)
			ops = append(ops, op)
		}

		read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
			return newMemStateRead(base, max(from, 1)), nil
		}
		span := keyspace.Span{Start: []byte("g00:"), End: []byte("g99;")}
		limit := 1 + rng.IntN(4)

		// Single window check against modelSkip.
		ov := st.OverlayView()
		_, ab, ok := ov.SkipOverlay(span, limit, groupSkipRule).Unwrap()
		if ok || ab.IsFault() {
			t.Fatalf("iter=%d: expected initial SkipOverlay miss, got ok=%t ab=%v", iter, ok, ab)
		}
		if err := c.Preload(t.Context(), l, read); err != nil {
			t.Fatalf("iter=%d: Preload: %v", iter, err)
		}
		if c.Bytes() == 0 {
			t.Fatalf("iter=%d: WantSkip did not store result in kvcache", iter)
		}
		res, ab, ok := ov.SkipOverlay(span, limit, groupSkipRule).Unwrap()
		if !ok {
			t.Fatalf("iter=%d: SkipOverlay after Preload aborted: %v", iter, ab)
		}
		want := modelSkip(base, ops, span, res.LastBaseKey, !res.Complete, groupNext)
		if !equalKVs(res.Entries, want) {
			t.Fatalf("iter=%d limit=%d complete=%t last=%q: SkipOverlay mismatch\ngot=%+v\nwant=%+v", iter, limit, res.Complete, res.LastBaseKey, res.Entries, want)
		}

		// Paginated traversal check must recover every live group head in order.
		var paged []commitrequest.KeyValue
		pos := span.Start
		for step := 0; step < 30; step++ {
			sub := keyspace.Span{Start: pos, End: span.End}
			stepRes, ab, ok := st.SkipOverlay(sub, limit, groupSkipRule).Unwrap()
			if !ok {
				if ab.IsFault() {
					t.Fatalf("iter=%d: fault: %v", iter, ab)
				}
				if err := c.Preload(t.Context(), l, read); err != nil {
					t.Fatalf("iter=%d: Preload page: %v", iter, err)
				}
				stepRes, ab, ok = st.SkipOverlay(sub, limit, groupSkipRule).Unwrap()
				if !ok {
					t.Fatalf("iter=%d: page still missing: %v", iter, ab)
				}
			}
			paged = append(paged, stepRes.Entries...)
			if stepRes.Complete {
				break
			}
			nxt, ok := groupNext(stepRes.LastBaseKey)
			if !ok || bytes.Compare(nxt, pos) <= 0 {
				t.Fatalf("iter=%d: pagination stalled at %q", iter, stepRes.LastBaseKey)
			}
			pos = nxt
		}
		wantAll := modelSkip(base, ops, span, nil, false, groupNext)
		if !equalKVs(paged, wantAll) {
			t.Fatalf("iter=%d limit=%d: paginated SkipOverlay mismatch\ngot=%+v\nwant=%+v", iter, limit, paged, wantAll)
		}
	}
}

func TestSkipOverlayEdgeCasesAndFreshness(t *testing.T) {
	base := map[string][]byte{
		"a:1": []byte("a1"),
		"a:2": []byte("a2"),
		"b:1": []byte("b1"),
		"b:2": []byte("b2"),
		"c:1": []byte("c1"),
	}
	span := keyspace.Span{Start: []byte("a:"), End: []byte("z;")}

	// 1. skipID never collides with PointID, WindowID, or another rule on the same span.
	if s, w, p := skipID(groupSkipRule, span), kvcache.WindowID(span), kvcache.PointID(span.Start); s == w || s == p || w == p {
		t.Fatalf("ID collision: skip=%q window=%q point=%q", s, w, p)
	}
	if s1, s2 := skipID(groupSkipRule, span), skipID(stopSkipRule, span); s1 == s2 {
		t.Fatalf("distinct rules collided: %q == %q", s1, s2)
	}
	if s1, s2 := skipID(SkipRule{Name: "a", Next: groupNext}, keyspace.Span{Start: []byte("\x00b"), End: []byte("z")}),
		skipID(SkipRule{Name: "a\x00", Next: groupNext}, keyspace.Span{Start: []byte("b"), End: []byte("z")}); s1 == s2 {
		t.Fatalf("NUL-boundary rule/span collision: %q == %q", s1, s2)
	}

	// 2. Preload caches skip-scan in kvcache and stops after exact count without extra scan for completed end.
	c := NewCache(1, 1<<20)
	l := NewLoads()
	st := c.NewStage(l)
	var lastReader *memStateRead
	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		lastReader = newMemStateRead(base, max(from, 1))
		return lastReader, nil
	}
	st.WantSkip(span, 2, groupSkipRule)
	if err := c.Preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	if lastReader.scans != 2 {
		t.Fatalf("WantSkip(limit=2) issued %d scans, want 2", lastReader.scans)
	}
	if c.Bytes() == 0 {
		t.Fatalf("kvcache holds 0 bytes after WantSkip, want cached skip-scan")
	}
	res, _, ok := st.SkipOverlay(span, 2, groupSkipRule).Unwrap()
	if !ok || res.Complete || len(res.Entries) != 2 || string(res.LastBaseKey) != "b:1" {
		t.Fatalf("SkipOverlay(2) = (%+v, ok=%t), want 2 entries incomplete last=b:1", res, ok)
	}

	// 3b. Staged put after LastBaseKey is omitted while incomplete; deleting
	// LastBaseKey keeps LastBaseKey for pagination.
	st.Del([]byte("b:1"))
	st.Put([]byte("d:1"), []byte("later"), false)
	res, _, ok = st.SkipOverlay(span, 2, groupSkipRule).Unwrap()
	if !ok || res.Complete || string(res.LastBaseKey) != "b:1" || len(res.Entries) != 1 || string(res.Entries[0].Key) != "a:1" {
		t.Fatalf("incomplete SkipOverlay with staged delete+tail put = (%+v, ok=%t), want [a:1] incomplete last=b:1", res, ok)
	}
	st = c.NewStage(l)

	// 3. Asking for a larger limit returns Missing and re-preloads.
	if _, ab, ok := st.SkipOverlay(span, 4, groupSkipRule).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("SkipOverlay(4) returned ok=%t ab=%v, want miss", ok, ab)
	}
	if err := c.Preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	res, _, ok = st.SkipOverlay(span, 4, groupSkipRule).Unwrap()
	if !ok || !res.Complete || len(res.Entries) != 3 || res.LastBaseKey != nil {
		t.Fatalf("SkipOverlay(4) = (%+v, ok=%t), want 3 entries complete", res, ok)
	}

	// 4. Staged puts/overwrites/deletes: new group with body keys skipped, overwritten head kept, cleared group removed.
	st.Put([]byte("aa:1"), []byte("new0"), false)
	st.Put([]byte("aa:2"), []byte("skip0"), false)
	st.Put([]byte("a:1"), []byte("modA"), false)
	st.ClearRange(keyspace.Span{Start: []byte("b:"), End: []byte("b;")})
	st.Put([]byte("d:1"), []byte("newD"), false)
	st.Put([]byte("d:2"), []byte("skipD"), false)
	res, _, ok = st.SkipOverlay(span, 4, groupSkipRule).Unwrap()
	if !ok || !res.Complete {
		t.Fatalf("staged SkipOverlay = (%+v, ok=%t), want ready complete", res, ok)
	}
	wantKeys := []string{"a:1", "aa:1", "c:1", "d:1"}
	wantVals := []string{"modA", "new0", "c1", "newD"}
	if len(res.Entries) != len(wantKeys) {
		t.Fatalf("staged SkipOverlay entries = %+v, want keys %v", res.Entries, wantKeys)
	}
	for i, wk := range wantKeys {
		if string(res.Entries[i].Key) != wk || string(res.Entries[i].Value) != wantVals[i] {
			t.Fatalf("entry[%d] = %q:%q, want %q:%q", i, res.Entries[i].Key, res.Entries[i].Value, wk, wantVals[i])
		}
	}

	// 5. An unrelated commit outside span leaves the skip-scan cached (HIT),
	// while an overlapping point write or ClearRange invalidates it (MISS).
	c.ApplyCommit(kvcacheCommit(2, []byte("zz-unrelated"), []byte("v")))
	lUnrel := NewLoads()
	lUnrel.WantSkip(span, 4, groupSkipRule)
	reads := 0
	countRead := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		reads++
		return newMemStateRead(base, max(from, 2)), nil
	}
	if err := c.Preload(t.Context(), lUnrel, countRead); err != nil {
		t.Fatal(err)
	}
	if reads != 0 {
		t.Fatalf("Preload after unrelated commit issued %d reads, want 0 (cache HIT)", reads)
	}
	if r, _, ok := c.NewStage(lUnrel).SkipOverlay(span, 4, groupSkipRule).Unwrap(); !ok || !r.Complete || len(r.Entries) != 3 {
		t.Fatalf("SkipOverlay after unrelated commit = (%+v, ok=%t), want cache HIT with 3 entries complete", r, ok)
	}
	// A different rule on the same span misses independently and coexists in kvcache.
	if _, ab, ok := c.NewStage(lUnrel).SkipOverlay(span, 4, stopSkipRule).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("different SkipRule on same span unexpectedly hit cache: ok=%t ab=%v", ok, ab)
	}
	c.ApplyCommit(kvcacheCommit(3, []byte("b:1"), []byte("v2")))
	if _, ab, ok := c.NewStage(lUnrel).SkipOverlay(span, 4, groupSkipRule).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("SkipOverlay after overlapping point commit returned ok=%t ab=%v, want miss", ok, ab)
	}
	// Re-preload and invalidate with an overlapping ClearRange (no point writes).
	lClr := NewLoads()
	lClr.WantSkip(span, 4, groupSkipRule)
	if err := c.Preload(t.Context(), lClr, read); err != nil {
		t.Fatal(err)
	}
	clrStage := NewStage(nil, nil)
	clrStage.ClearRange(keyspace.Span{Start: []byte("b:"), End: []byte("b;")})
	c.ApplyCommit(clrStage.Commit(4, nil))
	if _, ab, ok := c.NewStage(lClr).SkipOverlay(span, 4, groupSkipRule).Unwrap(); ok || ab.IsFault() {
		t.Fatalf("SkipOverlay after overlapping ClearRange returned ok=%t ab=%v, want miss", ok, ab)
	}

	// 6. Concurrent commit during readWants: writing outside the span succeeds
	// in 1 attempt, while writing inside the span forces a retry (2 attempts).
	for _, tc := range []struct {
		name         string
		writeKey     []byte
		wantAttempts int
	}{
		{name: "outside span", writeKey: []byte("zz"), wantAttempts: 1},
		{name: "inside span", writeKey: []byte("concurrent"), wantAttempts: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := NewCache(1, 1<<20)
			attempts := 0
			retryRead := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
				attempts++
				at := max(from, 4)
				if attempts == 1 {
					cc.ApplyCommit(kvcacheCommit(5, tc.writeKey, []byte("v")))
				}
				return newMemStateRead(base, at), nil
			}
			l2 := NewLoads()
			l2.WantSkip(span, 4, groupSkipRule)
			if err := cc.Preload(t.Context(), l2, retryRead); err != nil {
				t.Fatal(err)
			}
			if attempts != tc.wantAttempts {
				t.Fatalf("Preload made %d attempts under concurrent commit of %q, want %d", attempts, tc.writeKey, tc.wantAttempts)
			}
		})
	}

	// 7. next returning ok=false or <= key stops cleanly as complete.
	for _, rule := range []SkipRule{stopSkipRule, sameSkipRule} {
		lc := NewLoads()
		lc.WantSkip(span, 4, rule)
		if err := c.Preload(t.Context(), lc, read); err != nil {
			t.Fatalf("%s: Preload: %v", rule.Name, err)
		}
		r, _, ok := c.NewStage(lc).SkipOverlay(span, 4, rule).Unwrap()
		if !ok || !r.Complete || len(r.Entries) != 1 || string(r.Entries[0].Key) != "a:1" {
			t.Fatalf("%s: SkipOverlay = (%+v, ok=%t), want [a:1] complete", rule.Name, r, ok)
		}
	}

	// 8. Empty span and limit == 0 on a cold cache; warm cache returns its cached entries.
	emptySpan := keyspace.Span{Start: []byte("z:"), End: []byte("z:")}
	cold := NewCache(1, 1<<20)
	le := NewLoads()
	le.WantSkip(emptySpan, 4, groupSkipRule)
	le.WantSkip(span, 0, groupSkipRule)
	if err := cold.Preload(t.Context(), le, read); err != nil {
		t.Fatal(err)
	}
	se := cold.NewStage(le)
	if r, _, ok := se.SkipOverlay(emptySpan, 4, groupSkipRule).Unwrap(); !ok || !r.Complete || len(r.Entries) != 0 {
		t.Fatalf("empty span SkipOverlay = (%+v, ok=%t), want empty complete", r, ok)
	}
	if r, _, ok := se.SkipOverlay(span, 0, groupSkipRule).Unwrap(); !ok || r.Complete || len(r.Entries) != 0 {
		t.Fatalf("limit=0 SkipOverlay = (%+v, ok=%t), want empty incomplete", r, ok)
	}
	lw := NewLoads()
	lw.WantSkip(span, 4, groupSkipRule)
	if err := c.Preload(t.Context(), lw, read); err != nil {
		t.Fatal(err)
	}
	if r, _, ok := c.NewStage(NewLoads()).SkipOverlay(span, 0, groupSkipRule).Unwrap(); !ok || !r.Complete || len(r.Entries) != 3 {
		t.Fatalf("warm cache limit=0 SkipOverlay = (%+v, ok=%t), want cached 3 entries complete", r, ok)
	}

	// 9. Empty Name or nil Next panics loudly instead of colliding or dropping keys.
	for _, bad := range []SkipRule{
		{Name: "", Next: groupNext},
		{Name: "missing-next", Next: nil},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("WantSkip accepted invalid SkipRule %+v", bad)
				}
			}()
			NewLoads().WantSkip(span, 1, bad)
		}()
	}
}

// A cache that cannot retain a skip-scan still serves it from the run's loads,
// so a decision does not ask for it again forever.
func TestSkipOverlayUsesLoadsWhenCacheCannotRetain(t *testing.T) {
	base := map[string][]byte{
		"a:1": []byte("a1"),
		"a:2": []byte("a2"),
		"b:1": []byte("b1"),
		"c:1": []byte("c1"),
	}
	span := keyspace.Span{Start: []byte("a:"), End: []byte("z;")}
	c := NewCache(1, 1)
	l := NewLoads()
	l.WantSkip(span, 4, groupSkipRule)
	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return newMemStateRead(base, max(from, 1)), nil
	}
	if err := c.Preload(t.Context(), l, read); err != nil {
		t.Fatal(err)
	}
	res, ab, ok := c.NewStage(l).SkipOverlay(span, 4, groupSkipRule).Unwrap()
	if !ok {
		t.Fatalf("SkipOverlay = %v, want ready from the loads", ab)
	}
	want := []commitrequest.KeyValue{
		{Key: []byte("a:1"), Value: []byte("a1")},
		{Key: []byte("b:1"), Value: []byte("b1")},
		{Key: []byte("c:1"), Value: []byte("c1")},
	}
	if !res.Complete || !equalKVs(res.Entries, want) {
		t.Fatalf("SkipOverlay = %+v, want complete %+v", res, want)
	}
}

func kvcacheCommit(lsn logentry.LSN, key, val []byte) kvcache.Commit {
	st := NewStage(nil, nil)
	st.Put(key, val, false)
	return st.Commit(lsn, nil)
}

func TestStageOverlayDelegates(t *testing.T) {
	// Ensure Stage.Overlay delegates cleanly with empty and non-empty diff.
	st := NewStage(nil, nil)
	raw := []commitrequest.KeyValue{{Key: []byte("a:1"), Value: []byte("1")}}
	span := keyspace.Span{Start: []byte("a:"), End: []byte("b;")}
	if got := st.Overlay(span, raw, false); !equalKVs(got, raw) {
		t.Fatalf("empty Stage.Overlay = %+v, want %+v", got, raw)
	}
	st.Del([]byte("a:1"))
	if got := st.Overlay(span, raw, false); len(got) != 0 {
		t.Fatalf("deleted Stage.Overlay = %+v, want empty", got)
	}
}
