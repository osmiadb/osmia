package kvstage

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
)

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
		ov := st.overlayView()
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
			got := ov.overlay(span, raw, more)
			want := modelOverlay(base, ops, span, raw, more)
			if !equalKVs(got, want) {
				t.Fatalf("iter=%d span=%d more=%t: Overlay mismatch\ngot=%+v\nwant=%+v", iter, spanIdx, more, got, want)
			}
		}
	}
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
