package choice_test

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/choice"
)

// node is a node of the tree of the tree generator: a leaf with a value, or
// an operation on its children.
type node struct {
	op   string
	val  int
	kids []*node
}

func (n *node) String() string {
	if n.op == "leaf" {
		return fmt.Sprint(n.val)
	}
	parts := make([]string, len(n.kids))
	for i, k := range n.kids {
		parts[i] = k.String()
	}
	return n.op + "(" + strings.Join(parts, ",") + ")"
}

// size returns the number of nodes of the tree.
func (n *node) size() int {
	s := 1
	for _, k := range n.kids {
		s += k.size()
	}
	return s
}

// genNode draws a tree of at most depth levels below the root, each node in
// a scope "node".
func genNode(s *choice.Source, depth int) *node {
	n := &node{op: "leaf"}
	s.Scope("node", func() {
		if depth > 0 {
			n.op = choice.Pick(s, []string{"leaf", "neg", "add"})
		}
		switch n.op {
		case "leaf":
			n.val = s.IntN(100)
		case "neg":
			n.kids = []*node{genNode(s, depth-1)}
		case "add":
			s.Repeat("args", 3, func(int) { n.kids = append(n.kids, genNode(s, depth-1)) })
		}
	})
	return n
}

// negOfLarge reports whether a neg node of the tree holds a leaf of 37 or
// more.
func negOfLarge(n *node) bool {
	var large func(*node) bool
	large = func(n *node) bool {
		return n.op == "leaf" && n.val >= 37 || slices.ContainsFunc(n.kids, large)
	}
	return n.op == "neg" && large(n) || slices.ContainsFunc(n.kids, negOfLarge)
}

func treeFails(s *choice.Source) bool { return negOfLarge(genNode(s, 4)) }

// stmt is a statement of the list generator. where is -1 when it has no
// where clause.
type stmt struct {
	tag   string
	where int
	val   int
	blob  string
}

// genStmts draws a list of at most 12 statements.
func genStmts(s *choice.Source) []stmt {
	var out []stmt
	s.Repeat("stmt", 12, func(int) {
		st := stmt{tag: choice.Pick(s, []string{"a", "b", "x"}), where: -1}
		s.Maybe("where", func() { st.where = s.IntN(10) })
		st.val = s.IntN(10)
		st.blob = string(s.Bytes(3))
		out = append(out, st)
	})
	return out
}

// xThenWhere reports whether a statement x with the value 7 comes before a
// statement with the where clause 4.
func xThenWhere(sts []stmt) bool {
	for i, st := range sts {
		if st.tag == "x" && st.val == 7 && slices.ContainsFunc(sts[i+1:], func(o stmt) bool { return o.where == 4 }) {
			return true
		}
	}
	return false
}

// op is an operation of the store generator.
type op struct {
	kind     string
	key, val int
}

func (o op) String() string {
	if o.kind == "put" {
		return fmt.Sprintf("put(%d,%d)", o.key, o.val)
	}
	return fmt.Sprintf("%s(%d)", o.kind, o.key)
}

// genOps draws a list of at most 30 operations on 8 keys.
func genOps(s *choice.Source) []op {
	var ops []op
	s.Repeat("op", 30, func(int) {
		o := op{kind: choice.Pick(s, []string{"put", "del", "get"}), key: s.IntN(8)}
		if o.kind == "put" {
			o.val = s.IntN(100)
		}
		ops = append(ops, o)
	})
	return ops
}

// storeFails runs the operations on a map and on a store with a defect, and
// reports whether they differ. The store keeps the key 5 on a delete after
// two puts of it.
func storeFails(ops []op) bool {
	model := map[int]int{}
	type entry struct{ val, puts int }
	store := map[int]entry{}
	for _, o := range ops {
		switch o.kind {
		case "put":
			model[o.key] = o.val
			store[o.key] = entry{o.val, store[o.key].puts + 1}
		case "del":
			delete(model, o.key)
			if o.key != 5 || store[o.key].puts < 2 {
				delete(store, o.key)
			}
		case "get":
			v, ok := model[o.key]
			e, eok := store[o.key]
			if ok != eok || v != e.val {
				return true
			}
		}
	}
	if len(model) != len(store) {
		return true
	}
	for k, v := range model {
		if store[k].val != v {
			return true
		}
	}
	return false
}

// genAll draws from every generator and every kind of draw, and describes
// what it drew.
func genAll(s *choice.Source) string {
	return fmt.Sprint(genNode(s, 3), genStmts(s), genOps(s), s.Uint64N(math.MaxUint64), s.Uint64N(1<<40), s.Uint64N(1), s.Bool(), fmt.Sprintf("%x", s.Bytes(300)))
}

// failingSeed returns the first seed whose run fails and is at least big.
func failingSeed[T any](t *testing.T, gen func(*choice.Source) T, fails func(T) bool, big func(T) bool) (uint64, []byte) {
	t.Helper()
	for seed := range uint64(100_000) {
		s := choice.FromSeed(seed)
		v := gen(s)
		if fails(v) && big(v) {
			return seed, s.Encode()
		}
	}
	t.Fatalf("no seed below 100000 gives a big failing run")
	return 0, nil
}

// checkReplay checks that FromBytes(b) and FromBytes of its encoding draw
// the same, and that the encoding is a fixed point.
func checkReplay(t *testing.T, b []byte) {
	t.Helper()
	s := choice.FromBytes(b)
	got := genAll(s)
	enc := s.Encode()
	again := choice.FromBytes(enc)
	if g := genAll(again); g != got {
		t.Fatalf("the encoding of %x draws %s, the input drew %s", b, g, got)
	}
	if e := again.Encode(); !bytes.Equal(e, enc) {
		t.Fatalf("the encoding of %x is %x, and its encoding again is %x", b, enc, e)
	}
}

func TestSeedReplaysTheSameRun(t *testing.T) {
	seen := map[string]bool{}
	for seed := range uint64(50) {
		a, b := choice.FromSeed(seed), choice.FromSeed(seed)
		ga, gb := genAll(a), genAll(b)
		if ga != gb || !bytes.Equal(a.Encode(), b.Encode()) {
			t.Fatalf("the seed %d drew %s and then %s", seed, ga, gb)
		}
		r := choice.FromBytes(a.Encode())
		if g := genAll(r); g != ga {
			t.Fatalf("the encoding of the seed %d draws %s, the seed drew %s", seed, g, ga)
		}
		if !bytes.Equal(r.Encode(), a.Encode()) {
			t.Fatalf("the encoding of the seed %d is %x, and its encoding again is %x", seed, a.Encode(), r.Encode())
		}
		seen[ga] = true
	}
	if len(seen) != 50 {
		t.Fatalf("50 seeds drew %d different runs", len(seen))
	}
}

func TestEncodingOfBytesIsCanonical(t *testing.T) {
	for seed := range uint64(50) {
		raw := choice.FromSeed(seed).Bytes(2000)
		checkReplay(t, raw)
	}
}

func TestEncodingOfANumberUsesTheWidthOfItsBound(t *testing.T) {
	s := choice.FromBytes([]byte{0x01, 0x02, 0x03, 0xff, 0x05, 0x06, 0x07})
	got := []uint64{s.Uint64N(1), s.Uint64N(256), s.Uint64N(257), s.Uint64N(10), s.Uint64N(1 << 16)}
	want := []uint64{0, 0x01, 0x0203 % 257, 0xff % 10, 0x0506}
	if !slices.Equal(got, want) {
		t.Fatalf("the draws are %v, want %v", got, want)
	}
	if b, want := s.Bytes(4), []byte{0, 0}; !bytes.Equal(b, want) {
		t.Fatalf("Bytes(4) of the length 7 mod 5 past the end of the input is %x, want %x", b, want)
	}
	if e, want := s.Encode(), []byte{0x01, 0x00, 0x01, 0x05, 0x05, 0x06, 0x02}; !bytes.Equal(e, want) {
		t.Fatalf("the encoding is %x, want %x", e, want)
	}
}

func TestDamagedInputsReplay(t *testing.T) {
	for seed := range uint64(5) {
		s := choice.FromSeed(seed)
		genAll(s)
		enc := s.Encode()
		for n := range len(enc) + 1 {
			checkReplay(t, enc[:n])
		}
		for i := range min(len(enc), 64) {
			for bit := range 8 {
				d := slices.Clone(enc)
				d[i] ^= 1 << bit
				checkReplay(t, d)
			}
		}
		checkReplay(t, append(slices.Clone(enc), bytes.Repeat([]byte{0xff}, 100)...))
	}
	for _, b := range [][]byte{nil, {}, {0}, {0xff}, bytes.Repeat([]byte{0xff}, 5000), bytes.Repeat([]byte{0x80}, 5000)} {
		checkReplay(t, b)
	}
}

func FuzzFromBytes(f *testing.F) {
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte{0xff}, 64))
	s := choice.FromSeed(1)
	genAll(s)
	f.Add(s.Encode())
	f.Fuzz(func(t *testing.T, b []byte) { checkReplay(t, b) })
}

func TestInvalidBoundsPanic(t *testing.T) {
	for name, fn := range map[string]func(*choice.Source){
		"IntN(0)":     func(s *choice.Source) { s.IntN(0) },
		"IntN(-1)":    func(s *choice.Source) { s.IntN(-1) },
		"Uint64N(0)":  func(s *choice.Source) { s.Uint64N(0) },
		"Bytes(-1)":   func(s *choice.Source) { s.Bytes(-1) },
		"Repeat(-1)":  func(s *choice.Source) { s.Repeat("r", -1, func(int) {}) },
		"Pick(empty)": func(s *choice.Source) { choice.Pick(s, []int{}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			fn(choice.FromSeed(0))
		}()
	}
}

// shrinkOK shrinks the input with the budget, checks that the result fails
// and replays to its own bytes, and returns the result.
func shrinkOK(t *testing.T, input []byte, budget int, fails func(*choice.Source) bool) choice.Result {
	t.Helper()
	r := choice.Shrink(input, budget, fails)
	if !r.Failed {
		t.Fatalf("the input %x does not fail", input)
	}
	s := choice.FromBytes(r.Input)
	if !fails(s) {
		t.Fatalf("the shrunk input %x does not fail", r.Input)
	}
	if !bytes.Equal(s.Encode(), r.Input) {
		t.Fatalf("the shrunk input %x replays to %x", r.Input, s.Encode())
	}
	if len(r.Input) > len(input) {
		t.Fatalf("the shrunk input %x is longer than the input %x", r.Input, input)
	}
	return r
}

func TestShrinkTreeToMinimal(t *testing.T) {
	seed, input := failingSeed(t, func(s *choice.Source) *node { return genNode(s, 4) }, negOfLarge,
		func(n *node) bool { return n.size() >= 15 })
	r := shrinkOK(t, input, 2000, treeFails)
	if got := genNode(choice.FromBytes(r.Input), 4).String(); got != "neg(37)" {
		t.Fatalf("the tree of the seed %d shrank to %s in %d runs, want neg(37)", seed, got, r.Runs)
	}
}

func TestShrinkKeepsSiblingsAligned(t *testing.T) {
	// Each statement x with the value 7 of the seed has a where clause, so
	// the shrink must drop a Maybe as well as delete statements.
	big := func(sts []stmt) bool {
		return len(sts) >= 6 && !slices.ContainsFunc(sts, func(st stmt) bool { return st.tag == "x" && st.val == 7 && st.where < 0 })
	}
	seed, input := failingSeed(t, genStmts, xThenWhere, big)
	r := shrinkOK(t, input, 2000, func(s *choice.Source) bool { return xThenWhere(genStmts(s)) })
	got := genStmts(choice.FromBytes(r.Input))
	want := []stmt{{tag: "x", where: -1, val: 7}, {tag: "a", where: 4}}
	if !slices.Equal(got, want) {
		t.Fatalf("the statements of the seed %d shrank to %+v, want %+v", seed, got, want)
	}
}

func TestShrinkKeepsTheValuesOfLaterSiblings(t *testing.T) {
	var sts []stmt
	var input []byte
	for seed := uint64(0); ; seed++ {
		s := choice.FromSeed(seed)
		sts = genStmts(s)
		if len(sts) >= 8 && sts[2] != sts[len(sts)-1] {
			input = s.Encode()
			break
		}
	}
	first, last := sts[2], sts[len(sts)-1]
	fails := func(s *choice.Source) bool {
		got := genStmts(s)
		i := slices.Index(got, first)
		return i >= 0 && slices.Contains(got[i+1:], last)
	}
	r := shrinkOK(t, input, 4000, fails)
	if got := genStmts(choice.FromBytes(r.Input)); !slices.Equal(got, []stmt{first, last}) {
		t.Fatalf("the statements %+v shrank to %+v, want %+v", sts, got, []stmt{first, last})
	}
}

func TestShrinkOperationsToMinimal(t *testing.T) {
	seed, input := failingSeed(t, genOps, storeFails, func(ops []op) bool { return len(ops) >= 20 })
	r := shrinkOK(t, input, 3000, func(s *choice.Source) bool { return storeFails(genOps(s)) })
	got := fmt.Sprint(genOps(choice.FromBytes(r.Input)))
	if want := "[put(5,0) put(5,0) del(5)]"; got != want {
		t.Fatalf("the operations of the seed %d shrank to %s in %d runs, want %s", seed, got, r.Runs, want)
	}
}

func TestShrinkKeepsTheBudget(t *testing.T) {
	_, input := failingSeed(t, func(s *choice.Source) *node { return genNode(s, 4) }, negOfLarge,
		func(n *node) bool { return n.size() >= 15 })
	full := choice.Shrink(input, 100_000, treeFails)
	if full.Runs >= 100_000 {
		t.Fatalf("the shrink took the whole budget of 100000 runs")
	}
	for _, budget := range []int{0, 1, 2, 3, 5, 8, 13, 50, full.Runs - 1, full.Runs, full.Runs + 1} {
		calls := 0
		r := choice.Shrink(input, budget, func(s *choice.Source) bool { calls++; return treeFails(s) })
		if calls > budget || r.Runs != calls {
			t.Fatalf("the budget %d gave %d calls and Runs %d", budget, calls, r.Runs)
		}
		if budget >= 1 {
			shrinkOK(t, input, budget, treeFails)
		}
		if budget >= full.Runs && (r.Runs != full.Runs || !bytes.Equal(r.Input, full.Input)) {
			t.Fatalf("the budget %d gave %x in %d runs, the full shrink %x in %d runs", budget, r.Input, r.Runs, full.Input, full.Runs)
		}
	}
}

func TestShrinkIsDeterministic(t *testing.T) {
	_, input := failingSeed(t, genOps, storeFails, func(ops []op) bool { return len(ops) >= 20 })
	fails := func(s *choice.Source) bool { return storeFails(genOps(s)) }
	a, b := choice.Shrink(input, 500, fails), choice.Shrink(input, 500, fails)
	if !bytes.Equal(a.Input, b.Input) || a.Runs != b.Runs {
		t.Fatalf("two shrinks gave %x in %d runs and %x in %d runs", a.Input, a.Runs, b.Input, b.Runs)
	}
}

func TestShrinkOfAPassingInput(t *testing.T) {
	r := choice.Shrink([]byte{1, 2, 3}, 10, func(*choice.Source) bool { return false })
	if r.Failed || r.Input != nil || r.Runs != 1 {
		t.Fatalf("the shrink of a passing input gave %+v", r)
	}
}

// genGrid draws a list of at most 2 rows of at most 3 numbers each, and a
// number after the list.
func genGrid(s *choice.Source) ([][]int, int) {
	var rows [][]int
	s.Repeat("row", 2, func(int) {
		var row []int
		s.Repeat("col", 3, func(int) { row = append(row, s.IntN(100)) })
		rows = append(rows, row)
	})
	return rows, s.IntN(100)
}

func TestShrinkOfAFullRepeatKeepsTheChoicesAfterIt(t *testing.T) {
	gen := func(s *choice.Source) ([]int, int) {
		var cols []int
		s.Repeat("col", 4, func(int) { cols = append(cols, s.IntN(100)) })
		return cols, s.IntN(100)
	}
	fails := func(s *choice.Source) bool {
		cols, q := gen(s)
		return slices.Contains(cols, 77) && q == 55
	}
	r := shrinkOK(t, []byte{1, 10, 1, 20, 1, 30, 1, 77, 55}, 2000, fails)
	if cols, q := gen(choice.FromBytes(r.Input)); !slices.Equal(cols, []int{77}) || q != 55 {
		t.Fatalf("the full list shrank to %v and %d, want [77] and 55", cols, q)
	}

	gridFails := func(s *choice.Source) bool {
		rows, q := genGrid(s)
		return slices.ContainsFunc(rows, func(row []int) bool { return slices.Contains(row, 77) }) && q == 55
	}
	r = shrinkOK(t, []byte{1, 1, 10, 1, 20, 1, 30, 1, 1, 40, 1, 50, 1, 77, 55}, 2000, gridFails)
	if rows, q := genGrid(choice.FromBytes(r.Input)); fmt.Sprint(rows) != "[[77]]" || q != 55 {
		t.Fatalf("the full grid shrank to %v and %d, want [[77]] and 55", rows, q)
	}
}
