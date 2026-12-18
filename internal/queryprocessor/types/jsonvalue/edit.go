package jsonvalue

import (
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
)

// Set returns the text form doc with the text form value at the path p. It
// follows p from the start. A step .key that is there goes on to the value
// of the key, or puts value there at the end of p. A step .key that is not
// there adds the key, with value at the end of p and an empty object before
// it. A step [n] that is there goes on to the element, or puts value there
// at the end of p. Set fails when a step [n] is not there, as Set does not
// make an array longer, when a step .key is on a value that is not an
// object, when a step [n] is on a value that is not an array, and when the
// result nests objects and arrays deeper than MaxDepth. A p without steps
// gives value.
func Set(doc string, p Path, value string) (Doc, *PathError) {
	if len(p) == 0 {
		return Doc{text: value}, nil
	}
	if len(p)+Depth(value) > MaxDepth {
		return Doc{}, pathError(dberr.Sprintf("puts the value at a depth where the result nests objects and arrays more than the limit of %d levels", MaxDepth))
	}
	start, end := 0, len(doc)
	for k, s := range p {
		v := doc[start:end]
		if err := kindOf(v, s, k); err != nil {
			return Doc{}, err
		}
		cs, ce, ok := child(v, s)
		if ok {
			start, end = start+cs, start+ce
			continue
		}
		if s.IsIndex {
			return Doc{}, pathError(dberr.Sprintf("has the step %d [n], and the array there has no element n; an array does not grow", k+1))
		}
		rest, err := built(p[k+1:], k+1, value)
		if err != nil {
			return Doc{}, err
		}
		at, member := insertion(v, s.Key, rest)
		at += start
		return Doc{text: doc[:at] + member + doc[at:]}, nil
	}
	return Doc{text: doc[:start] + value + doc[end:]}, nil
}

// kindOf fails when the step s, the step k of a path from 0, is on the
// text form v of a kind that the step does not take: a step .key on a value
// that is not an object, or a step [n] on a value that is not an array.
func kindOf(v string, s Step, k int) *PathError {
	if s.IsIndex && v[0] != '[' {
		return pathError(dberr.Sprintf("has the step %d [n], and the value there is not an array", k+1))
	}
	if !s.IsIndex && v[0] != '{' {
		return pathError(dberr.Sprintf("has the step %d .key, and the value there is not an object", k+1))
	}
	return nil
}

// built returns the text form of the value that holds value at the steps
// p, which begin with the step first of the path from 0, in empty objects:
// {"a":{"b":value}} for .a.b. It fails for a step [n], as an empty object
// is not an array.
func built(p Path, first int, value string) (string, *PathError) {
	var b strings.Builder
	for k, s := range p {
		if s.IsIndex {
			return "", pathError(dberr.Sprintf("has the step %d [n], and the value there is not an array", first+k+1))
		}
		b.WriteByte('{')
		b.WriteString(quote(s.Key))
		b.WriteByte(':')
	}
	b.WriteString(value)
	b.WriteString(strings.Repeat("}", len(p)))
	return b.String(), nil
}

// insertion returns the offset in the object o, a text form, where the
// member with the key and the value goes in the order of the keys, and the
// text to insert there, with its comma.
func insertion(o, key, value string) (int, string) {
	member := quote(key) + ":" + value
	last := -1
	for m := range memberSpans(o) {
		if unquote(o[m.keyStart:m.valueStart-1]) > key {
			return m.keyStart, member + ","
		}
		last = m.end
	}
	if last < 0 {
		return 1, member
	}
	return last, "," + member
}

// Remove returns the text form doc without the value at the path p: a
// member of an object without its key, or an element of an array, whose
// later elements move forward. A p that matches nothing gives doc. Remove
// fails for a p without steps, as it would remove the whole document.
func Remove(doc string, p Path) (Doc, *PathError) {
	if len(p) == 0 {
		return Doc{}, pathError(dberr.Sprintf("is $ alone, and the whole document cannot be removed"))
	}
	start, end := 0, len(doc)
	for _, s := range p[:len(p)-1] {
		cs, ce, ok := child(doc[start:end], s)
		if !ok {
			return Doc{text: doc}, nil
		}
		start, end = start+cs, start+ce
	}
	parent := doc[start:end]
	last := p[len(p)-1]
	from, to, ok := child(parent, last)
	if !ok {
		return Doc{text: doc}, nil
	}
	if !last.IsIndex {
		// The member begins at its key, before the value.
		for m := range memberSpans(parent) {
			if m.valueStart == from {
				from = m.keyStart
				break
			}
		}
	}
	switch {
	case parent[to] == ',':
		to++
	case parent[from-1] == ',':
		from--
	}
	return Doc{text: doc[:start+from] + doc[start+to:]}, nil
}

// Work counts the work of Contains, and stops it.
type Work interface {
	// Pass counts one step that handles size bytes. It returns an error
	// to stop Contains, which then returns the error.
	Pass(size int) error
}

// Contains reports whether the text form doc contains the text form
// candidate. An object contains an object when it has each key of the
// candidate with a value that contains the value of the candidate. An array
// contains an array when, for each element of the candidate, it has an
// element that contains it, in any order and any number of times. A scalar
// contains a scalar that Equal finds equal to it. No other pair contains.
//
// Contains counts in w each pair of values that it compares, and each
// element of an array that it reads, with their bytes, and stops with the
// error of w. It finds a scalar element of the candidate among the scalar
// elements of the array by a hash, so its time for two arrays of scalars
// grows with their lengths. It compares an object or an array element of the
// candidate with each element of its kind, so its time for two arrays of
// those can grow with the product of their lengths.
func Contains(doc, candidate string, w Work) (bool, error) {
	if err := w.Pass(len(doc) + len(candidate)); err != nil {
		return false, err
	}
	d, c := doc[0], candidate[0]
	switch {
	case d == '{' && c == '{':
		members := map[string][2]int{}
		for m := range memberSpans(doc) {
			members[doc[m.keyStart:m.valueStart-1]] = [2]int{m.valueStart, m.end}
		}
		for m := range memberSpans(candidate) {
			at, ok := members[candidate[m.keyStart:m.valueStart-1]]
			if !ok {
				return false, nil
			}
			if in, err := Contains(doc[at[0]:at[1]], candidate[m.valueStart:m.end], w); err != nil || !in {
				return false, err
			}
		}
		return true, nil
	case d == '[' && c == '[':
		return containsElements(doc, candidate, w)
	case d == '{' || d == '[' || c == '{' || c == '[':
		return false, nil
	}
	return Equal(doc, candidate), nil
}

// containsElements reports whether the array doc contains the array
// candidate, as Contains does. It finds a scalar of the candidate among the
// scalars of doc by its key. It compares an object or an array of the
// candidate with each element of doc of its kind, in their order.
func containsElements(doc, candidate string, w Work) (bool, error) {
	if candidate == "[]" {
		return true, nil
	}
	scalars := map[scalarKey]struct{}{}
	// composites holds the objects and the arrays of doc.
	var composites []string
	for start, end := range elementSpans(doc) {
		e := doc[start:end]
		if err := w.Pass(len(e)); err != nil {
			return false, err
		}
		if e[0] == '{' || e[0] == '[' {
			composites = append(composites, e)
		} else {
			scalars[keyOf(e)] = struct{}{}
		}
	}
	for start, end := range elementSpans(candidate) {
		c := candidate[start:end]
		if err := w.Pass(len(c)); err != nil {
			return false, err
		}
		if c[0] != '{' && c[0] != '[' {
			if _, ok := scalars[keyOf(c)]; !ok {
				return false, nil
			}
			continue
		}
		found := false
		for _, e := range composites {
			if e[0] != c[0] {
				continue
			}
			in, err := Contains(e, c, w)
			if err != nil {
				return false, err
			}
			if in {
				found = true
				break
			}
		}
		if !found {
			return false, nil
		}
	}
	return true, nil
}

// scalarKey is a scalar of a text form as containsElements finds it: two
// scalars that Equal finds equal have the same key. The key of a number is
// its value. The key of a string, true, false, or null is its text, which a
// text form writes in one way.
type scalarKey struct {
	text string
	num  number
}

// keyOf returns the key of the scalar text form v.
func keyOf(v string) scalarKey {
	if v[0] == '-' || isDigit(v[0]) {
		return scalarKey{num: parseNumber(v)}
	}
	return scalarKey{text: v}
}
