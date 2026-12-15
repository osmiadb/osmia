package ring

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

type item struct {
	key string
	id  int
}

func (it *item) Key() string { return it.key }

// shape is what check found in a tree: its height, and the number of its
// nodes.
type shape struct {
	height, nodes int
}

// check returns an error when t breaks an invariant of the package
// documentation, and the shape of t otherwise.
func check(t *Tree[*item]) (shape, error) {
	if t.root == nil {
		if t.count != 0 || t.nodes != 0 || t.Bytes() != 0 {
			return shape{}, fmt.Errorf("empty tree has count %d, %d nodes, and %d bytes", t.count, t.nodes, t.Bytes())
		}
		return shape{}, nil
	}
	var keys []string
	nodes, leafDepth := 0, -1
	var walk func(x *node[*item], depth int) error
	walk = func(x *node[*item], depth int) error {
		nodes++
		switch {
		case x.n > maxItems:
			return fmt.Errorf("node at depth %d holds %d items, over %d", depth, x.n, maxItems)
		case x != t.root && x.n < minItems:
			return fmt.Errorf("node at depth %d holds %d items, under %d", depth, x.n, minItems)
		case x.n == 0:
			return fmt.Errorf("root holds no item")
		}
		for j := x.n; j < maxItems; j++ {
			if x.items[j] != nil {
				return fmt.Errorf("node at depth %d keeps an item in its free slot %d", depth, j)
			}
		}
		if x.leaf {
			if leafDepth >= 0 && depth != leafDepth {
				return fmt.Errorf("leaves at depths %d and %d", leafDepth, depth)
			}
			leafDepth = depth
			for j := range order {
				if x.children[j] != nil {
					return fmt.Errorf("leaf at depth %d has a child at %d", depth, j)
				}
			}
			for j := range x.n {
				keys = append(keys, x.items[j].key)
			}
			return nil
		}
		for j := range x.n + 1 {
			if x.children[j] == nil {
				return fmt.Errorf("node at depth %d with %d items lacks its child %d", depth, x.n, j)
			}
			if err := walk(x.children[j], depth+1); err != nil {
				return err
			}
			if j < x.n {
				keys = append(keys, x.items[j].key)
			}
		}
		for j := x.n + 1; j < order; j++ {
			if x.children[j] != nil {
				return fmt.Errorf("node at depth %d keeps a child in its free slot %d", depth, j)
			}
		}
		return nil
	}
	if err := walk(t.root, 0); err != nil {
		return shape{}, err
	}
	for j := 1; j < len(keys); j++ {
		if keys[j-1] >= keys[j] {
			return shape{}, fmt.Errorf("key %q at %d follows %q", keys[j], j, keys[j-1])
		}
	}
	if len(keys) != t.count || t.Len() != t.count {
		return shape{}, fmt.Errorf("tree holds %d items, count = %d", len(keys), t.count)
	}
	if nodes != t.nodes {
		return shape{}, fmt.Errorf("tree has %d nodes, nodes = %d", nodes, t.nodes)
	}
	if want := int64(nodes) * int64(reflect.TypeFor[node[*item]]().Size()); t.Bytes() != want {
		return shape{}, fmt.Errorf("Bytes = %d, want %d", t.Bytes(), want)
	}
	return shape{height: leafDepth + 1, nodes: nodes}, nil
}

// cyclic returns what CollectFrom(turn, limit) returns for the sorted keys.
func cyclic(keys []string, turn string, limit int) []string {
	idx, _ := slices.BinarySearch(keys, turn)
	var out []string
	for j := idx; j < len(keys) && len(out) < limit; j++ {
		out = append(out, keys[j])
	}
	for j := 0; j < idx && len(out) < limit; j++ {
		out = append(out, keys[j])
	}
	return out
}

func collected(t *Tree[*item], turn string, limit int) []string {
	var out []string
	for _, it := range t.CollectFrom(turn, limit) {
		out = append(out, it.key)
	}
	return out
}

// modelKeys is the key universe of the model test: decimal numbers, which
// sort as byte strings and not as numbers, and keys that are prefixes of
// others.
var modelKeys = func() []string {
	var out []string
	for i := range 2600 {
		k := strconv.Itoa(i)
		out = append(out, k)
		if i%7 == 0 {
			out = append(out, k+"\x00", k+"\xff")
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}()

// modelCoverage is what a run of the model test reached.
type modelCoverage struct {
	maxHeight      int
	heightDrops    int
	emptied        int
	dupInserts     int
	absentRemoves  int
	wrappedCollect int
}

// runModel drives a tree and a sorted slice with the same steps, and returns
// an error at the first difference. A run grows the tree, then shrinks it to
// empty, so that it splits and merges at each depth.
func runModel(src *choice.Source, steps int) (cov modelCoverage, err error) {
	var tree Tree[*item]
	held := map[string]*item{}
	var keys []string
	prev := shape{}
	step := func(i int) {
		if err != nil {
			return
		}
		grow := i < steps/2
		k := choice.Pick(src, modelKeys)
		switch op := src.IntN(8); {
		case op < 6 && grow || op < 2 && !grow:
			it := &item{key: k, id: i}
			_, dup := held[k]
			if got := tree.Insert(it); got == dup {
				err = fmt.Errorf("step %d: Insert(%q) = %v with the key held = %v", i, k, got, dup)
				return
			}
			if dup {
				cov.dupInserts++
				break
			}
			held[k] = it
			j, _ := slices.BinarySearch(keys, k)
			keys = slices.Insert(keys, j, k)
		case op < 7:
			if !grow && len(keys) > 0 && src.Bool() {
				k = keys[src.IntN(len(keys))]
			}
			_, in := held[k]
			if got := tree.Remove(k); got != in {
				err = fmt.Errorf("step %d: Remove(%q) = %v with the key held = %v", i, k, got, in)
				return
			}
			if !in {
				cov.absentRemoves++
				break
			}
			delete(held, k)
			j, _ := slices.BinarySearch(keys, k)
			keys = slices.Delete(keys, j, j+1)
		default:
			turn := k
			switch src.IntN(4) {
			case 0:
				turn = ""
			case 1:
				turn = k + "\x00"
			}
			limit := src.IntN(len(keys) + 3)
			want, got := cyclic(keys, turn, limit), collected(&tree, turn, limit)
			if !slices.Equal(got, want) {
				err = fmt.Errorf("step %d: CollectFrom(%q, %d) = %q, want %q", i, turn, limit, got, want)
				return
			}
			if j, _ := slices.BinarySearch(keys, turn); j > 0 && limit > len(keys)-j {
				cov.wrappedCollect++
			}
		}
		for _, it := range tree.CollectFrom("", len(keys)) {
			if held[it.key] != it {
				err = fmt.Errorf("step %d: tree holds item %d at %q, not the inserted one", i, it.id, it.key)
				return
			}
		}
		s, cerr := check(&tree)
		if cerr != nil {
			err = fmt.Errorf("step %d: %w", i, cerr)
			return
		}
		cov.maxHeight = max(cov.maxHeight, s.height)
		if s.height < prev.height {
			cov.heightDrops++
		}
		if s.height == 0 && prev.height > 0 {
			cov.emptied++
		}
		prev = s
	}
	src.Repeat("step", steps, step)
	if err != nil {
		return cov, err
	}
	for len(keys) > 0 && err == nil {
		k := keys[0]
		keys = keys[1:]
		if !tree.Remove(k) {
			return cov, fmt.Errorf("drain: Remove(%q) = false", k)
		}
		if _, cerr := check(&tree); cerr != nil {
			return cov, fmt.Errorf("drain: %w", cerr)
		}
	}
	return cov, err
}

func reportShrunk(t *testing.T, name string, input []byte, err error, run func(*choice.Source) error) {
	t.Helper()
	res := choice.Shrink(input, 200, func(s *choice.Source) bool { return run(s) != nil })
	small := run(choice.FromBytes(res.Input))
	t.Fatalf("%s: %v\nit shrinks in %d runs to the input %x, which fails with: %v", name, err, res.Runs, res.Input, small)
}

// The tree agrees with a sorted slice on every Insert, Remove, and
// CollectFrom, and keeps the B-Tree invariants after each, while it grows to
// three levels and shrinks back to empty.
func TestTreeMatchesASortedSlice(t *testing.T) {
	const steps = 4000
	var total modelCoverage
	for seed := range uint64(6) {
		src := choice.FromSeed(seed)
		cov, err := runModel(src, steps)
		if err != nil {
			reportShrunk(t, fmt.Sprintf("seed %d", seed), src.Encode(), err, func(s *choice.Source) error {
				_, err := runModel(s, steps)
				return err
			})
		}
		total.maxHeight = max(total.maxHeight, cov.maxHeight)
		total.heightDrops += cov.heightDrops
		total.emptied += cov.emptied
		total.dupInserts += cov.dupInserts
		total.absentRemoves += cov.absentRemoves
		total.wrappedCollect += cov.wrappedCollect
	}
	if total.maxHeight < 3 {
		t.Errorf("the runs reached height %d, want 3", total.maxHeight)
	}
	for name, n := range map[string]int{
		"drop of the height": total.heightDrops, "Insert of a held key": total.dupInserts,
		"Remove of an absent key": total.absentRemoves, "CollectFrom that wraps": total.wrappedCollect,
	} {
		if n == 0 {
			t.Errorf("no run reached a %s", name)
		}
	}
}

// FuzzTree runs the model test with the choices of the fuzz input.
func FuzzTree(f *testing.F) {
	f.Add(choice.FromSeed(0).Encode())
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := runModel(choice.FromBytes(data), 400); err != nil {
			t.Fatal(err)
		}
	})
}

func numbered(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("k%05d", i)
	}
	return out
}

// Removing every key of a three-level tree in each order keeps the
// invariants: from the left end the nodes borrow from their right siblings,
// from the right end from their left siblings, and from the middle they
// replace inner items with predecessors and successors and merge.
func TestRemoveInEachOrderKeepsTheInvariants(t *testing.T) {
	keys := numbered(2000)
	orders := map[string]func([]string) []string{
		"ascending": func(k []string) []string { return k },
		"descending": func(k []string) []string {
			out := slices.Clone(k)
			slices.Reverse(out)
			return out
		},
		"middle out": func(k []string) []string {
			var out []string
			for lo, hi := len(k)/2-1, len(k)/2; lo >= 0; lo, hi = lo-1, hi+1 {
				out = append(out, k[hi], k[lo])
			}
			return out
		},
		"strided": func(k []string) []string {
			var out []string
			for s := range 7 {
				for j := s; j < len(k); j += 7 {
					out = append(out, k[j])
				}
			}
			return out
		},
	}
	for _, name := range []string{"ascending", "descending", "middle out", "strided"} {
		var tree Tree[*item]
		for i, k := range keys {
			if !tree.Insert(&item{key: k, id: i}) {
				t.Fatalf("%s: Insert(%q) = false", name, k)
			}
		}
		if s, err := check(&tree); err != nil || s.height != 3 {
			t.Fatalf("%s: tree of %d keys has height %d: %v", name, len(keys), s.height, err)
		}
		left := slices.Clone(keys)
		for _, k := range orders[name](keys) {
			if !tree.Remove(k) {
				t.Fatalf("%s: Remove(%q) = false", name, k)
			}
			j, _ := slices.BinarySearch(left, k)
			left = slices.Delete(left, j, j+1)
			if _, err := check(&tree); err != nil {
				t.Fatalf("%s: after Remove(%q): %v", name, k, err)
			}
			if got := collected(&tree, k, 3); !slices.Equal(got, cyclic(left, k, 3)) {
				t.Fatalf("%s: after Remove(%q): CollectFrom = %q, want %q", name, k, got, cyclic(left, k, 3))
			}
		}
	}
}

// An Insert of a key that a full child holds at its middle splits the child
// and then reports the key as held. The tree keeps the first item.
func TestInsertOfTheMiddleKeyOfAFullChild(t *testing.T) {
	keys := numbered(47)
	var tree Tree[*item]
	first := map[string]*item{}
	for i, k := range keys {
		it := &item{key: k, id: i}
		first[k] = it
		tree.Insert(it)
	}
	if tree.root.n != 1 || tree.root.children[1].n != maxItems {
		t.Fatalf("root holds %d items and its right child %d, want 1 and %d", tree.root.n, tree.root.children[1].n, maxItems)
	}
	mid := tree.root.children[1].items[minItems].key
	if tree.Insert(&item{key: mid, id: -1}) {
		t.Fatalf("Insert(%q) of a held key = true", mid)
	}
	if _, err := check(&tree); err != nil {
		t.Fatal(err)
	}
	if tree.root.n != 2 || tree.Len() != len(keys) {
		t.Fatalf("root holds %d items and the tree %d, want 2 and %d", tree.root.n, tree.Len(), len(keys))
	}
	for _, it := range tree.CollectFrom("", len(keys)) {
		if first[it.key] != it {
			t.Fatalf("tree holds item %d at %q, not the first one", it.id, it.key)
		}
	}
}

// A Remove of an absent key reshapes the nodes on its way down and reports
// false: the tree keeps its items and its invariants.
func TestRemoveOfAnAbsentKey(t *testing.T) {
	var tree Tree[*item]
	if tree.Remove("a") {
		t.Fatal("Remove on an empty tree = true")
	}
	keys := numbered(600)
	for i, k := range keys {
		tree.Insert(&item{key: k, id: i})
	}
	for _, k := range []string{"", "k", "k00000\x00", "k00299\x00", "k99999"} {
		if tree.Remove(k) {
			t.Fatalf("Remove(%q) = true", k)
		}
		if _, err := check(&tree); err != nil {
			t.Fatalf("after Remove(%q): %v", k, err)
		}
		if got := collected(&tree, "", len(keys)+1); !slices.Equal(got, keys) {
			t.Fatalf("after Remove(%q): the tree holds %d keys, want %d", k, len(got), len(keys))
		}
	}
}

// CollectFrom returns nothing for an empty tree and a limit that is not
// positive, and wraps from the end of the keys to their start.
func TestCollectFromBounds(t *testing.T) {
	var tree Tree[*item]
	if got := tree.CollectFrom("", 5); got != nil {
		t.Fatalf("CollectFrom on an empty tree = %v", got)
	}
	for i, k := range []string{"b", "d", "f"} {
		tree.Insert(&item{key: k, id: i})
	}
	for _, c := range []struct {
		turn  string
		limit int
		want  []string
	}{
		{"", 0, nil},
		{"b", -1, nil},
		{"", 5, []string{"b", "d", "f"}},
		{"d", 5, []string{"d", "f", "b"}},
		{"c", 2, []string{"d", "f"}},
		{"g", 2, []string{"b", "d"}},
		{"f\x00", 3, []string{"b", "d", "f"}},
		{"a", 1, []string{"b"}},
	} {
		if got := collected(&tree, c.turn, c.limit); !slices.Equal(got, c.want) {
			t.Errorf("CollectFrom(%q, %d) = %q, want %q", c.turn, c.limit, got, c.want)
		}
	}
	if !tree.Remove("b") || !tree.Remove("d") || !tree.Remove("f") {
		t.Fatal("Remove of a held key = false")
	}
	if tree.Len() != 0 || tree.Bytes() != 0 || tree.CollectFrom("", 1) != nil {
		t.Fatalf("emptied tree has %d items and %d bytes", tree.Len(), tree.Bytes())
	}
}
