package dberr

type singleUnwrapper interface{ Unwrap() error }
type multiUnwrapper interface{ Unwrap() []error }

// VisitChildren calls fn for each non-nil error directly wrapped by e and
// reports whether e wrapped at least one non-nil error.
func VisitChildren(e error, fn func(error)) bool {
	if e == nil {
		return false
	}
	switch u := e.(type) { // the walk visits each error of the tree itself
	case singleUnwrapper:
		if inner := u.Unwrap(); inner != nil {
			fn(inner)
			return true
		}
	case multiUnwrapper:
		visited := false
		for _, c := range u.Unwrap() {
			if c != nil {
				visited = true
				fn(c)
			}
		}
		return visited
	}
	return false
}
