package launder

import (
	"unsafe"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/named"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type bad struct{ s string } // want `bad: the type implements dberr.Named`

func (b bad) IdentName() string { return b.s }

type ptrBad struct{} // want `ptrBad: the type implements dberr.Named`

func (*ptrBad) IdentName() string { return "" }

type Embeds struct{ named.Name } // want `Embeds: the type implements dberr.Named`

type embedsNamed struct{ dberr.Named } // want `embedsNamed: the type implements dberr.Named`

type embedsAnon struct{ v struct{ named.Name } }

type holder struct{ n named.Name }

type alias = bad

type withName interface{ IdentName() string }

type same struct {
	Text string
	At   int
}

func launder(s string, n named.Name, p *named.Name, e Embeds, ss []string) dberr.Ident {
	_ = named.Name{Text: s}       // want `is made only in its own package`
	_ = &named.Name{s, 1}         // want `is made only in its own package`
	_ = []named.Name{{Text: s}}   // want `is made only in its own package`
	_ = named.Name(same{Text: s}) // want `is made only in its own package`
	_ = (*named.Name)(&same{})    // want `is made only in its own package`
	n.Text = s                    // want `is made only in its own package`
	p.Text += s                   // want `is made only in its own package`
	e.Text = s                    // want `is made only in its own package`
	q := &n.Text                  // want `is made only in its own package`
	for _, n.Text = range ss {    // want `is made only in its own package`
	}
	*q = s
	q2 := (*same)(&n) // want `is made only in its own package`
	q2.Text = s
	(*shapeOf)(p).Text = s  // want `is made only in its own package`
	u := unsafe.Pointer(&n) // want `is made only in its own package`
	var ns []named.Name
	_ = unsafe.Pointer(&ns) // want `is made only in its own package`
	var h holder
	_ = unsafe.Pointer(&h) // want `is made only in its own package`
	_ = (*holder)(u)       // want `is made only in its own package`
	_ = (*same)(u)         // want `is made only in its own package`
	_ = forge[named.Name](same{Text: s})
	_ = forgePtr[named.Name](unsafe.Pointer(&same{Text: s})) // want `is made only in its own package`
	_ = literal[named.Name](s)
	_ = []*named.Name{{Text: s}} // want `is made only in its own package`
	_ = named.Name{Text: s}      //msgcheck:allow // want `is made only in its own package` `allows nothing here`
	var ea embedsAnon
	ea.v.Text = s // want `is made only in its own package`
	n.At = 2
	var z named.Name
	_ = z == named.Name{}
	_ = z.Text
	_ = named.Make(s)
	_ = same(n)
	_ = (*same)(nil)
	_ = (*named.Name)(nil) // want `is made only in its own package`
	var w withName = n
	_ = w
	return dberr.IdentOf(n)
}

type shapeOf = struct {
	Text string
	At   int
}

// shape admits named.Name, so an instance can make one.
type shape interface {
	~struct {
		Text string
		At   int
	}
}

func forge[T shape](x same) T { // want forge:"r0:p0"
	return T(x) // want `is made only in its own package`
}

func forgePtr[T shape](x unsafe.Pointer) *T { // want forgePtr:"r0:p0"
	return (*T)(x) // want `is made only in its own package`
}

func literal[T shape](s string) T { // want literal:"r0:p0"
	return T{Text: s} // want `is made only in its own package`
}

func reveal[P ~*named.Name](p P) *same { // want reveal:"r0:p0"
	return (*same)(p) // want `is made only in its own package`
}

func forgeViaArray[T any](x *same) T { // want forgeViaArray:"r0:p0"
	return (*[1]T)(unsafe.Pointer(x))[0] // want `is made only in its own package` `is made only in its own package`
}

type box[T any] struct{ v T }

func forgeViaStruct[T any](x *same) T {
	return (*box[T])(unsafe.Pointer(x)).v // want `is made only in its own package` `is made only in its own package`
}

func toUnsafe[T any](p *T) unsafe.Pointer { // want toUnsafe:"r0:p0"
	return unsafe.Pointer(p) // want `is made only in its own package`
}

type ptrT[T shape] *T

func viaPtrT[T shape](x unsafe.Pointer) ptrT[T] { // want viaPtrT:"r0:p0"
	return ptrT[T](x) // want `is made only in its own package`
}

type myUnsafe unsafe.Pointer

func viaMyUnsafe(n *named.Name) *same { // want viaMyUnsafe:"r0:p0"
	u := myUnsafe(n)  // want `is made only in its own package`
	return (*same)(u) // want `is made only in its own package`
}

func toHolder(u myUnsafe) *holder { // want toHolder:"r0:p0"
	return (*holder)(u) // want `is made only in its own package`
}

func fromU[U ~unsafe.Pointer](u U) *holder { // want fromU:"r0:p0"
	return (*holder)(u) // want `is made only in its own package`
}

func litPtrSlice[T shape](s string) []*T { // want litPtrSlice:"r0:p0"
	return []*T{{Text: s}} // want `is made only in its own package`
}

type namedPtrIface interface{ ~*named.Name }

type unionIface interface{ namedPtrIface | ~*same }

func revealUnionIface[P unionIface](p P) *same { // want revealUnionIface:"r0:p0"
	return (*same)(p) // want `is made only in its own package`
}

type myPtr *named.Name

type ptrTo[T any] *T

func definedPointers(s string, p myPtr, q ptrTo[named.Name]) *same {
	_ = []myPtr{{Text: s}}             // want `is made only in its own package`
	_ = []ptrTo[named.Name]{{Text: s}} // want `is made only in its own package`
	_, _ = p, q
	return nil
}

func unsafeShapes(m map[int]named.Name, ch chan named.Name, fn func() named.Name, i any) {
	_ = (*map[int]named.Name)(unsafe.Pointer(&m)) // want `is made only in its own package` `is made only in its own package`
	_ = (*chan named.Name)(unsafe.Pointer(&ch))   // want `is made only in its own package` `is made only in its own package`
	_ = (*func() named.Name)(unsafe.Pointer(&fn)) // want `is made only in its own package` `is made only in its own package`
	_ = unsafe.Pointer(&i)                        // want `is made only in its own package`
}

func forgeValidName(s string) {
	_, _ = types.ParseName("column", s)     // want `types\.ParseName and types\.ParseOutputName may be used only`
	_, _ = types.ParseOutputName(s, true)   // want `types\.ParseName and types\.ParseOutputName may be used only`
	f := types.ParseName                    // want `types\.ParseName and types\.ParseOutputName may be used only`
	_ = f
}

func forgeRestrictedConstructors(b [16]byte, s string) {
	_ = fencetoken.NewFenceID(b)         // want `fencetoken\.NewFenceID may be used only`
	_, _ = outboxkey.ParseTargetIdent(s) // want `outboxkey\.ParseTargetIdent may be used only`
}
