package a

import "github.com/osmiadb/osmia/internal/opt"

type myPtr *int
type myFunc func()
type myChan chan int
type myMap map[string]int
type myIface interface{ M() }
type myStruct struct{ n int }
type aliasPtr = *int

type bad struct {
	p   opt.Val[*int]       // want "uses a pointer type"
	np  opt.Val[myPtr]      // want "uses a pointer type"
	ap  opt.Val[aliasPtr]   // want "uses a pointer type"
	f   opt.Val[func()]     // want "uses a func type"
	nf  opt.Val[myFunc]     // want "uses a func type"
	c   opt.Val[chan int]   // want "uses a chan type"
	nc  opt.Val[myChan]     // want "uses a chan type"
	m   opt.Val[map[int]int] // want "uses a map type"
	nm  opt.Val[myMap]       // want "uses a map type"
	i   opt.Val[myIface]     // want "uses an interface type"
	any opt.Val[any]         // want "uses an interface type"
}

type good struct {
	n   opt.Val[int]
	s   opt.Val[string]
	b   opt.Val[[]byte]
	st  opt.Val[myStruct]
	arr opt.Val[[4]byte]
}

func wrap[T any](v T) opt.Val[T] { return opt.Some(v) }

func calls(p *int, f myFunc, b []byte) {
	_ = opt.Some(p)        // want "uses a pointer type"
	_ = opt.Some(f)        // want "uses a func type"
	_ = opt.None[myChan]() // want "uses a chan type"
	_ = wrap(p)            // want "uses a pointer type"
	_ = opt.Some(b)
	_ = opt.None[[]byte]()
	_ = wrap(myStruct{n: 1})
}
