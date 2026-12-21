package a

import (
	"unsafe"

	"github.com/osmiadb/osmia/internal/opt"
)

type myPtr *int
type myFunc func()
type myChan chan int
type myMap map[string]int
type myIface interface{ M() }
type myStruct struct{ n int }
type aliasPtr = *int
type myUnsafe unsafe.Pointer

type bad struct {
	p   opt.Val[*int]           // want "uses a pointer type"
	np  opt.Val[myPtr]          // want "uses a pointer type"
	ap  opt.Val[aliasPtr]       // want "uses a pointer type"
	up  opt.Val[unsafe.Pointer] // want "uses an unsafe.Pointer type"
	nup opt.Val[myUnsafe]       // want "uses an unsafe.Pointer type"
	f   opt.Val[func()]         // want "uses a func type"
	nf  opt.Val[myFunc]         // want "uses a func type"
	c   opt.Val[chan int]       // want "uses a chan type"
	nc  opt.Val[myChan]         // want "uses a chan type"
	m   opt.Val[map[int]int]    // want "uses a map type"
	nm  opt.Val[myMap]          // want "uses a map type"
	i   opt.Val[myIface]        // want "uses an interface type"
	any opt.Val[any]            // want "uses an interface type"
}

type good struct {
	n   opt.Val[int]
	s   opt.Val[string]
	b   opt.Val[[]byte]
	st  opt.Val[myStruct]
	arr opt.Val[[4]byte]
}

// Generic type aliases.
type Maybe[T any] = opt.Val[T]
type Maybe2[T any] = Maybe[T]
type SliceMaybe[T any] = []Maybe[T]
type PtrAlias[T any] = *T

var (
	_ Maybe[*int]          // want "uses a pointer type"
	_ Maybe2[*int]         // want "uses a pointer type"
	_ SliceMaybe[*int]     // want "uses a pointer type"
	_ Maybe[PtrAlias[int]] // want "uses a pointer type"
	_ Maybe[int]
	_ Maybe[[]byte]
)

// Generic containers.
type Box[T any] struct{ V opt.Val[T] }
type OuterBox[T any] struct{ B Box[T] }
type Node[T any] struct {
	Next *Node[T]
	V    opt.Val[T]
}
type SliceBox[T any] struct{ V opt.Val[[]T] }
type MethodBox[T any] struct{ x T }

func (b MethodBox[T]) Get() opt.Val[T] { return opt.Some(b.x) }

var (
	_ Box[*int]       // want "uses a pointer type"
	_ OuterBox[*int]  // want "uses a pointer type"
	_ Node[*int]      // want "uses a pointer type"
	_ MethodBox[*int] // want "uses a pointer type"
	_ Box[int]
	_ Node[int]
	_ SliceBox[*int]
)

// Pointer and nilable-constrained type parameters.
type ptrConstraint interface{ ~*int }
type mixedNilable interface{ ~*int | ~map[string]int }
type okOrPtr interface{ ~*int | ~int }
type anyOrPtr interface{ ~*int | any }
type intersectAnyPtr interface {
	any
	~*int
}

func ptrParam[P ~*int](p P) (_ opt.Val[P])                 { return }          // want "uses a pointer type"
func namedPtrParam[P ptrConstraint](p P) (_ opt.Val[P])    { return }          // want "uses a pointer type"
func mixedParam[P mixedNilable](p P) (_ opt.Val[P])        { return }          // want "uses a nilable type"
func intersectParam[P intersectAnyPtr](p P) (_ opt.Val[P]) { return }          // want "uses a pointer type"
func ptrSome[P ~*int](p P)                                 { _ = opt.Some(p) } // want "uses a pointer type"
func maybePtrParam[P okOrPtr](p P) (_ opt.Val[P])          { return }
func anyOrPtrParam[P anyOrPtr](p P) (_ opt.Val[P])         { return }
func ifaceParam[P myIface](p P) (_ opt.Val[P])             { return }
func sliceParam[P ~[]byte](p P) (_ opt.Val[P])             { return }

func wrap[T any](v T) opt.Val[T]                   { return opt.Some(v) }
func wrapSlice[T any](v T) []opt.Val[T]            { return []opt.Val[T]{opt.Some(v)} }
func wrapPtr[T any](v T) *opt.Val[T]               { return new(opt.Some(v)) }
func wrapMap[T any](v T) map[string]opt.Val[T]     { return map[string]opt.Val[T]{"k": opt.Some(v)} }
func wrapChan[T any](v T) chan opt.Val[T]          { return nil }
func wrapFunc[T any](v T) func() opt.Val[T]        { return func() opt.Val[T] { return opt.Some(v) } }
func wrapStruct[T any](v T) struct{ V opt.Val[T] } { return struct{ V opt.Val[T] }{V: opt.Some(v)} }
func makeBadSlice() []opt.Val[*int]                { return nil } // want "uses a pointer type"

func calls(p *int, f myFunc, b []byte) {
	_ = opt.Some(p)        // want "uses a pointer type"
	_ = opt.Some(f)        // want "uses a func type"
	_ = opt.None[myChan]() // want "uses a chan type"
	_ = wrap(p)            // want "uses a pointer type"
	_ = wrapSlice(p)       // want "uses a pointer type"
	_ = wrapPtr(p)         // want "uses a pointer type"
	_ = wrapMap(p)         // want "uses a pointer type"
	_ = wrapChan(p)        // want "uses a pointer type"
	_ = wrapFunc(p)        // want "uses a pointer type"
	_ = wrapStruct(p)      // want "uses a pointer type"
	_ = wrap[*int]         // want "uses a pointer type"
	_ = wrapSlice[*int]    // want "uses a pointer type"
	_ = wrapPtr[*int]      // want "uses a pointer type"
	_ = wrapFunc[*int]     // want "uses a pointer type"
	_ = makeBadSlice()     // want "uses a pointer type"
	_ = maybePtrParam(p)   // want "uses a pointer type"
	_ = anyOrPtrParam(p)   // want "uses a pointer type"
	_ = opt.Some(b)
	_ = opt.None[[]byte]()
	_ = wrap(myStruct{n: 1})
	_ = wrapSlice(b)
	_ = wrapPtr(b)
	_ = wrap[[]byte]
	_ = wrapSlice[int]
	_ = maybePtrParam(1)
	_ = anyOrPtrParam(1)
}
