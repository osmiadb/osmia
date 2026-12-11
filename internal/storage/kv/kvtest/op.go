package kvtest

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
)

// WriteKind is the kind of a Write.
type WriteKind int

const (
	// Set writes Value at Key.
	Set WriteKind = iota + 1
	// Delete removes Key.
	Delete
	// DeleteRange removes every key from Key up to End.
	DeleteRange
)

// Write is one write of a batch.
type Write struct {
	Kind WriteKind
	// Key is the key of a Set and of a Delete, and the lower bound of a
	// DeleteRange.
	Key []byte
	// Value is the value of a Set.
	Value []byte
	// End is the upper bound of a DeleteRange, which is not in the range. A
	// nil End is after every key.
	End []byte
}

// String describes the write.
func (w Write) String() string {
	switch w.Kind {
	case Set:
		return "set " + quote(w.Key) + " to " + quote(w.Value)
	case Delete:
		return "delete " + quote(w.Key)
	case DeleteRange:
		return "delete [" + quote(w.Key) + ", " + quote(w.End) + ")"
	}
	return "WriteKind(" + strconv.Itoa(int(w.Kind)) + ")"
}

// OpKind is the kind of an Op.
type OpKind int

const (
	// OpWrite writes a batch of Writes. The batch also has an applied
	// record that names it: "batch n" for the n-th OpWrite of the list.
	OpWrite OpKind = iota + 1
	// OpFlush flushes the Store.
	OpFlush
	// OpView opens a View of the Store.
	OpView
	// OpGet reads Key from a View or from the Store, and the applied
	// record.
	OpGet
	// OpScan reads the keys from Lower up to Upper from a View or from the
	// Store, and the applied record.
	OpScan
	// OpCloseView closes a View.
	OpCloseView
	// OpReopen closes the Store and opens it again in the same directory.
	// The Close of the Store closes each View of it.
	OpReopen
	// OpStep runs the work of a Store that is a Stepper. Other Stores ignore
	// it.
	OpStep
	// OpAdvance moves the clock of a Store that is an Advancer forward by
	// Advance. Other Stores ignore it.
	OpAdvance
)

// Op is one operation on a Store. A list of operations is data: Generate
// makes the same list from the same seed, and a list describes itself.
type Op struct {
	Kind OpKind
	// Writes are the writes of the batch of an OpWrite, in their order.
	Writes []Write
	// View is the number of a View. The View that the n-th OpView of a list
	// opens has the number n. An OpView has the number of its View. An
	// OpGet or an OpScan reads the View, or the Store when View is 0. An
	// OpCloseView closes the View.
	View int
	// Key is the key of an OpGet.
	Key []byte
	// Lower and Upper are the bounds of an OpScan. A nil Upper is after
	// every key.
	Lower, Upper []byte
	// Advance is the time by which an OpAdvance moves the clock.
	Advance time.Duration
}

// String describes the operation.
func (o Op) String() string {
	switch o.Kind {
	case OpWrite:
		parts := make([]string, len(o.Writes))
		for i, w := range o.Writes {
			parts[i] = w.String()
		}
		return "write {" + strings.Join(parts, "; ") + "}"
	case OpFlush:
		return "flush"
	case OpView:
		return "open view " + strconv.Itoa(o.View)
	case OpGet:
		return "get " + quote(o.Key) + " from " + readerName(o.View)
	case OpScan:
		return "scan [" + quote(o.Lower) + ", " + quote(o.Upper) + ") of " + readerName(o.View)
	case OpCloseView:
		return "close view " + strconv.Itoa(o.View)
	case OpReopen:
		return "close the store and open it again"
	case OpStep:
		return "run one step"
	case OpAdvance:
		return "advance the clock by " + o.Advance.String()
	}
	return "OpKind(" + strconv.Itoa(int(o.Kind)) + ")"
}

// readerName names the View of the number view, or the Store for 0.
func readerName(view int) string {
	if view == 0 {
		return "the store"
	}
	return "view " + strconv.Itoa(view)
}

// appliedRecord returns the applied record of the n-th batch of a list,
// from 1.
func appliedRecord(n int) []byte { return fmt.Appendf(nil, "batch %d", n) }

// quote describes b for a message: a nil b is nil, and a value longer than
// 40 bytes shows its start and its length.
func quote(b []byte) string {
	switch {
	case b == nil:
		return "nil"
	case len(b) > 40:
		return strconv.Quote(string(b[:16])) + "... (" + strconv.Itoa(len(b)) + " bytes)"
	}
	return strconv.Quote(string(b))
}

// formatOps describes a list of operations, one on each line, with its
// index and, for a write, the number of its batch.
func formatOps(ops []Op) string {
	var sb strings.Builder
	batch := 0
	for i, o := range ops {
		fmt.Fprintf(&sb, "\t%d: ", i)
		if o.Kind == OpWrite {
			batch++
			fmt.Fprintf(&sb, "batch %d: ", batch)
		}
		sb.WriteString(o.String())
		sb.WriteByte('\n')
	}
	return sb.String()
}

// keys are the keys of the generated operations: the empty key, and each
// key of one or two bytes from 0x00, 'a', 'b', and 0xff. Many keys share a
// prefix, so that a range holds several keys. The bytes 0x00 and 0xff check
// the order of the bytes.
var keys = func() [][]byte {
	alphabet := []byte{0x00, 'a', 'b', 0xff}
	out := [][]byte{{}}
	for _, c := range alphabet {
		out = append(out, []byte{c})
		for _, d := range alphabet {
			out = append(out, []byte{c, d})
		}
	}
	return out
}()

// maxViews is the largest number of the Views that a generated list keeps
// open at one time.
const maxViews = 4

// advances are the times by which an OpAdvance moves the clock: a second,
// an hour, and the two ages after a range deletion at which the storage
// engine rewrites a data file, first when it has the time and then before
// the merges.
var advances = []time.Duration{time.Second, time.Hour, storagefixed.RewriteStartAge, storagefixed.RewriteUrgentAge}

// Generate returns a list of n operations from the seed. The list opens a
// View only while fewer than maxViews are open, and reads and closes only a
// View that is open.
func Generate(seed uint64, n int) []Op { return generate(Options{Seed: seed, Ops: n}) }

// generate returns the list of the operations of o: Generate(o.Seed, o.Ops).
func generate(o Options) []Op {
	g := &generator{r: rand.New(rand.NewPCG(o.Seed, 0))}
	ops := make([]Op, o.Ops)
	for i := range ops {
		ops[i] = g.next()
	}
	return ops
}

// generator makes the operations of one list.
type generator struct {
	r *rand.Rand
	// batches is the number of the OpWrite operations so far, and views is
	// the number of the OpView operations.
	batches, views int
	// open holds the numbers of the Views that are open.
	open []int
}

// next returns the next operation of the list.
func (g *generator) next() Op {
	for {
		switch n := g.r.IntN(116); {
		case n < 40:
			return g.write()
		case n < 48:
			return Op{Kind: OpFlush}
		case n >= 110:
			return Op{Kind: OpAdvance, Advance: advances[g.r.IntN(len(advances))]}
		case n >= 100:
			return Op{Kind: OpStep}
		case n < 56:
			if len(g.open) < maxViews {
				g.views++
				g.open = append(g.open, g.views)
				return Op{Kind: OpView, View: g.views}
			}
		case n < 72:
			return Op{Kind: OpGet, View: g.reader(), Key: g.key()}
		case n < 89:
			lower, upper := g.bounds()
			return Op{Kind: OpScan, View: g.reader(), Lower: lower, Upper: upper}
		case n < 97:
			if len(g.open) > 0 {
				i := g.r.IntN(len(g.open))
				v := g.open[i]
				g.open = slices.Delete(g.open, i, i+1)
				return Op{Kind: OpCloseView, View: v}
			}
		default:
			g.open = nil
			return Op{Kind: OpReopen}
		}
	}
}

// write returns an OpWrite of up to 5 writes and some more. A delete of a
// range can have a set of a key in the range after it, and a batch can
// write again to a key that it wrote.
func (g *generator) write() Op {
	g.batches++
	n := g.r.IntN(6)
	var writes []Write
	for len(writes) < n {
		switch x := g.r.IntN(10); {
		case x < 6:
			writes = append(writes, g.set(g.key(), len(writes)))
		case x < 8:
			writes = append(writes, Write{Kind: Delete, Key: g.key()})
		default:
			lower, upper := g.bounds()
			writes = append(writes, Write{Kind: DeleteRange, Key: lower, End: upper})
			var in [][]byte
			for _, k := range keys {
				if inRange(string(k), lower, upper) {
					in = append(in, k)
				}
			}
			if len(in) > 0 && g.r.IntN(2) == 0 {
				writes = append(writes, g.set(in[g.r.IntN(len(in))], len(writes)))
			}
		}
	}
	if len(writes) > 0 && g.r.IntN(4) == 0 {
		earlier := writes[g.r.IntN(len(writes))]
		if g.r.IntN(2) == 0 {
			writes = append(writes, g.set(earlier.Key, len(writes)))
		} else {
			writes = append(writes, Write{Kind: Delete, Key: earlier.Key})
		}
	}
	return Op{Kind: OpWrite, Writes: writes}
}

// set returns a Set of key with a value that no other write of the list
// has, except for the empty value. The value names the batch and the index
// of the write in it. Some values are longer than a few hundred bytes.
func (g *generator) set(key []byte, index int) Write {
	var value []byte
	switch g.r.IntN(16) {
	case 0, 1:
		value = []byte{}
	case 2:
		value = []byte(strings.Repeat(fmt.Sprintf("b%dw%d.", g.batches, index), 50))
	default:
		value = fmt.Appendf(nil, "b%dw%d", g.batches, index)
	}
	return Write{Kind: Set, Key: key, Value: value}
}

// key returns one of keys at random.
func (g *generator) key() []byte { return keys[g.r.IntN(len(keys))] }

// bounds returns the bounds of a range at random. The lower bound is not
// after the upper bound, and one upper bound in four is nil.
func (g *generator) bounds() (lower, upper []byte) {
	lower = g.key()
	if g.r.IntN(4) == 0 {
		return lower, nil
	}
	upper = g.key()
	if string(lower) > string(upper) {
		lower, upper = upper, lower
	}
	return lower, upper
}

// reader returns the number of an open View at random, or 0 for the Store.
func (g *generator) reader() int {
	if len(g.open) == 0 || g.r.IntN(2) == 0 {
		return 0
	}
	return g.open[g.r.IntN(len(g.open))]
}
