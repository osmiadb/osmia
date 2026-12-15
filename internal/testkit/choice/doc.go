// Package choice gives a generator of test cases its random choices, records
// them, and shrinks a failing run to a small one.
//
// A generator draws every choice from a Source: IntN, Uint64N, Bool, Bytes,
// and Pick. A Source takes its choices from a seed (FromSeed) or from the
// bytes of a fuzz input (FromBytes), and records each choice with its bound.
// Encode returns the recorded choices as bytes, and FromBytes of those bytes
// makes the same choices again. So a run from a seed can be saved as a seed
// entry of a fuzz test, and replayed in a unit test.
//
// # Scopes
//
// A generator brackets the choices of one part of a test case in a scope: an
// optional clause, a subtree of an expression, or one step of a sequence of
// operations. Scopes nest, and the Source records each one with its label
// and the span of its choices. There are three kinds:
//
//   - Scope brackets any part, such as a subtree of an expression. The
//     shrinker tries to delete its choices, and to replace it with a scope
//     of the same label inside it.
//   - Maybe draws a Bool and runs its function when the Bool is true. The
//     shrinker drops it by setting the Bool to false and deleting the
//     choices of the function.
//   - Repeat draws a list of at most max parts. Each part is a scope that
//     holds a number that is not zero and the choices of the part, and a
//     zero ends the list. The shrinker deletes the scope of a part.
//
// The shrinker works on the list of choices, not on the bytes. When it
// deletes the choices of a scope, the choices after it move up, and the
// generator reads them again at the same place in the next sibling. So the
// later parts of a test case keep their values. This holds when the
// generator reads a deleted part as absent, as with the parts of Repeat and
// a dropped Maybe. A list whose length is a separate number does not keep
// it: after a deletion, the generator reads one more part from the choices
// after the list. So a generator draws its lists with Repeat.
//
// # Shrink
//
// Shrink takes the bytes of a failing run and a predicate that runs the test
// on a Source and reports whether it fails. It makes the run smaller, and
// returns the smallest failing run that it found, as bytes. It calls the
// predicate at most budget times. It runs these passes again and again,
// until a round of them finds nothing smaller or the budget ends:
//
//  1. Delete scopes. For the children of each scope, from the outer scopes
//     to the inner ones, it deletes groups of children, first all of them,
//     then halves, then quarters, down to single children (ddmin).
//  2. Hoist scopes. It replaces a scope with a scope of the same label and
//     kind inside it, such as an expression with one of its operands.
//  3. Lower choices. It sets each number to zero, or finds the smallest
//     number below it by halving. It shortens each byte string and lowers its
//     bytes.
//
// A candidate is accepted only when the predicate fails and the encoding of
// the new run is smaller: shorter, or of the same length and lower byte by
// byte. So Shrink never makes a run larger, and it always ends. The predicate
// must be deterministic: the same choices give the same result. Shrink runs
// it on the goroutine that calls Shrink, one run at a time. A panic of the
// predicate goes to the caller of Shrink.
//
// # Encoding
//
// The encoding of a run is the choices in the order of the draws, with no
// header:
//
//   - A number of the bound n takes the fewest bytes that hold n-1, in
//     big-endian order. A number of the bound 1 takes no bytes.
//   - A byte string of at most max bytes takes its length as a number of the
//     bound max+1, then its bytes.
//
// Encode leaves out the zero bytes at the end. FromBytes reads any bytes.
// It reduces each number modulo its bound, and reads zero bytes after the
// end of the input. So Encode gives the canonical form of an input: FromBytes
// of it makes the same choices as the input, and Encode of that run gives the
// same bytes again.
//
// A Source replays the choices of a run that Shrink tries by their position
// in the list. A number read with another bound is reduced modulo the new
// bound, and a byte string is cut to the new max. A number read where the
// run has a byte string reads 0, a byte string read where the run has a
// number is empty, and every choice after the end of the list is 0 or empty.
//
// A Source is not safe for use by several goroutines at once. The package
// starts no goroutine and reads no clock.
package choice
