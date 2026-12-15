package choice

import (
	"bytes"
	"slices"
)

// Result is the result of Shrink.
type Result struct {
	// Failed reports whether the input failed. When it is false, Shrink made
	// no other run, and Input is nil.
	Failed bool
	// Input is the canonical bytes of the smallest failing run that Shrink
	// found. FromBytes of it replays that run.
	Input []byte
	// Runs is the number of times that Shrink called the predicate.
	Runs int
}

// Shrink runs fails on FromBytes(input), and when it fails, looks for a
// smaller run that fails, as the package documentation says. It calls fails
// at most budget times, the first run included. fails must be deterministic,
// and must not keep the Source after it returns.
func Shrink(input []byte, budget int, fails func(*Source) bool) Result {
	if budget < 1 {
		return Result{}
	}
	first := FromBytes(input)
	if !fails(first) {
		return Result{Runs: 1}
	}
	sh := &shrinker{fails: fails, budget: budget, runs: 1, best: first, enc: first.Encode()}
	for !sh.spent() {
		before := sh.enc
		sh.deleteScopes()
		sh.hoistScopes()
		sh.lowerChoices()
		if bytes.Equal(before, sh.enc) {
			break
		}
	}
	return Result{Failed: true, Input: sh.enc, Runs: sh.runs}
}

// shrinker holds the smallest failing run found so far.
type shrinker struct {
	fails  func(*Source) bool
	budget int
	runs   int
	best   *Source
	enc    []byte
}

// spent reports whether the budget is spent, or no run can be smaller than
// the best one.
func (sh *shrinker) spent() bool { return sh.runs >= sh.budget || len(sh.enc) == 0 }

// try replays the choices d, and keeps the run when it fails and its
// encoding is smaller than the best one. It reports whether it kept it.
func (sh *shrinker) try(d []draw) bool {
	if sh.spent() || slices.EqualFunc(d, sh.best.run, sameDraw) {
		return false
	}
	sh.runs++
	s := fromDraws(d)
	if !sh.fails(s) {
		return false
	}
	enc := s.Encode()
	if len(enc) > len(sh.enc) || len(enc) == len(sh.enc) && bytes.Compare(enc, sh.enc) >= 0 {
		return false
	}
	sh.best, sh.enc = s, enc
	return true
}

func sameDraw(a, b draw) bool {
	return a.isBytes == b.isBytes && a.v == b.v && bytes.Equal(a.b, b.b)
}

// deleteScopes deletes the children of each scope, from the top down, by
// ddmin.
func (sh *shrinker) deleteScopes() {
	for depth := 0; !sh.spent(); depth++ {
		found := false
		for i := 0; !sh.spent(); i++ {
			parents := sh.best.scopesAt(depth)
			if i >= len(parents) {
				break
			}
			found = true
			sh.ddmin(parents[i])
		}
		if !found {
			return
		}
	}
}

// scopesAt returns the scopes at the depth: the top, -1, at the depth 0, and
// the children of the scopes at depth-1 at the depth.
func (s *Source) scopesAt(depth int) []int {
	if depth == 0 {
		return []int{-1}
	}
	var out []int
	for i := range s.scopes {
		d := 0
		for p := i; p >= 0; p = s.scopes[p].parent {
			d++
		}
		if d == depth {
			out = append(out, i)
		}
	}
	return out
}

// ddmin deletes groups of the children of the scope p: all of them, then
// halves, quarters, and so on down to single children, and after each
// deletion that it keeps, larger groups again. The Source records the scopes
// in the order that they open, and p and the scopes before it open before any
// choice inside p. So p names the same scope after a deletion inside it.
func (sh *shrinker) ddmin(p int) {
	n := 1
	for !sh.spent() {
		kids := sh.best.droppable(p)
		if len(kids) == 0 {
			return
		}
		n = min(n, len(kids))
		cut := false
		for c := range n {
			if sh.try(sh.best.without(kids[c*len(kids)/n : (c+1)*len(kids)/n])) {
				cut = true
				n = max(n-1, 1)
				break
			}
			if sh.spent() {
				return
			}
		}
		if !cut {
			if n == len(kids) {
				return
			}
			n = min(2*n, len(kids))
		}
	}
}

// droppable returns the children of the scope p (the top when p is -1) that
// the shrinker can drop, and whose drop changes the run.
func (s *Source) droppable(p int) []int {
	if p >= len(s.scopes) {
		return nil
	}
	var out []int
	for i, sc := range s.scopes {
		if sc.parent != p {
			continue
		}
		switch sc.kind {
		case kindPlain, kindItem:
			if sc.end > sc.start {
				out = append(out, i)
			}
		case kindMaybe:
			if sc.end-sc.start > 1 || s.run[sc.start].v != 0 {
				out = append(out, i)
			}
		case kindList, kindFixed:
		}
	}
	return out
}

// without returns the choices of the run with the sibling scopes drop
// dropped: a Maybe becomes one false Bool, and another scope becomes no
// choices. A Repeat of max parts has no zero at its end, so when parts of it
// are dropped, a zero ends it. Without the zero, the Repeat would read the
// choices after it as more parts.
func (s *Source) without(drop []int) []draw {
	var out []draw
	at := 0
	for _, i := range drop {
		sc := s.scopes[i]
		out = append(out, s.run[at:sc.start]...)
		if sc.kind == kindMaybe {
			out = append(out, draw{n: 2})
		}
		at = sc.end
	}
	if len(drop) > 0 && s.full(s.scopes[drop[0]].parent) {
		end := s.scopes[s.scopes[drop[0]].parent].end
		out = append(out, s.run[at:end]...)
		out = append(out, draw{n: s.run[s.scopes[drop[0]].start].n})
		at = end
	}
	return append(out, s.run[at:]...)
}

// full reports whether the scope p is a Repeat of max parts: a Repeat whose
// last child is a part, not the zero that ends it. A Repeat of max 0 has no
// child, and is not full.
func (s *Source) full(p int) bool {
	if p < 0 || s.scopes[p].kind != kindList {
		return false
	}
	last := -1
	for i := p + 1; i < len(s.scopes) && s.inside(i, p); i++ {
		if s.scopes[i].parent == p {
			last = i
		}
	}
	return last >= 0 && s.scopes[last].kind == kindItem
}

// hoistScopes replaces each scope with a scope inside it of the same label
// and kind, the outer ones first. The scopes inside a scope follow it in the
// order of the scopes, and the first scope that is not inside it ends them.
func (sh *shrinker) hoistScopes() {
	for i := 0; !sh.spent() && i < len(sh.best.scopes); i++ {
		for j := i + 1; !sh.spent() && j < len(sh.best.scopes); j++ {
			s := sh.best
			if !s.inside(j, i) {
				break
			}
			outer, inner := s.scopes[i], s.scopes[j]
			if inner.label != outer.label || inner.kind != outer.kind {
				continue
			}
			d := slices.Concat(s.run[:outer.start], s.run[inner.start:inner.end], s.run[outer.end:])
			if sh.try(d) {
				j = i
			}
		}
	}
}

// inside reports whether the scope j is inside the scope i.
func (s *Source) inside(j, i int) bool {
	for p := s.scopes[j].parent; p >= 0; p = s.scopes[p].parent {
		if p == i {
			return true
		}
	}
	return false
}

// lowerChoices lowers each choice, from the first to the last: a number
// toward zero, and a byte string toward a shorter one with lower bytes.
func (sh *shrinker) lowerChoices() {
	for i := 0; !sh.spent() && i < len(sh.best.run); i++ {
		c := sh.best.run[i]
		if !c.isBytes {
			sh.lower(c.v, func(v uint64) []draw { return sh.best.with(i, draw{n: c.n, v: v}) })
			continue
		}
		sh.lower(uint64(len(c.b)), func(l uint64) []draw {
			b := sh.best.run[i].b
			return sh.best.with(i, draw{n: c.n, b: b[:l], isBytes: true})
		})
		for k := 0; !sh.spent() && k < len(sh.best.run[i].b); k++ {
			sh.lower(uint64(sh.best.run[i].b[k]), func(v uint64) []draw {
				b := bytes.Clone(sh.best.run[i].b)
				b[k] = byte(v)
				return sh.best.with(i, draw{n: c.n, b: b, isBytes: true})
			})
		}
	}
}

// lower tries the value 0 and then halves the distance to the smallest
// value below v that it kept, with set building the choices of each value.
// The choices before the one that set changes stay the same, so the value
// that it keeps is the value of the best run.
func (sh *shrinker) lower(v uint64, set func(uint64) []draw) {
	if v == 0 || sh.try(set(0)) {
		return
	}
	lo, hi := uint64(0), v
	for lo+1 < hi && !sh.spent() {
		mid := lo + (hi-lo)/2
		if sh.try(set(mid)) {
			hi = mid
		} else {
			lo = mid
		}
	}
}

// with returns the choices of the run with the choice i replaced by c.
func (s *Source) with(i int, c draw) []draw {
	d := slices.Clone(s.run)
	d[i] = c
	return d
}
