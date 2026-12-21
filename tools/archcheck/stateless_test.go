package main

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

func loadOverlayHub(t *testing.T, relDir string, files map[string]string) hubMetrics {
	t.Helper()
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	overlay := make(map[string]string, len(files))
	// Use a dedicated virtual package under internal/node/stateless_probe_tmp
	// so imports of stdlib and golang.org/x/sync resolve against the repo go.mod
	// without writing anything to disk.
	pkgDir := filepath.Join(repoRoot, filepath.FromSlash(relDir))
	for name, content := range files {
		overlay[filepath.Join(pkgDir, name)] = content
	}
	overlayBytes := make(map[string][]byte, len(overlay))
	for p, content := range overlay {
		overlayBytes[p] = []byte(content)
	}
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles |
			packages.NeedImports | packages.NeedDeps | packages.NeedTypes |
			packages.NeedSyntax | packages.NeedTypesInfo,
		Dir:     repoRoot,
		Overlay: overlayBytes,
	}
	pkgs, err := packages.Load(cfg, module+"/"+relDir)
	if err != nil {
		t.Fatalf("packages.Load: %v", err)
	}
	if len(pkgs) != 1 {
		t.Fatalf("loaded %d packages, want 1", len(pkgs))
	}
	if len(pkgs[0].Errors) > 0 {
		t.Fatalf("package errors: %v", pkgs[0].Errors)
	}
	return analyzeHubPackage(pkgs[0].Types, pkgs[0].TypesInfo, pkgs[0].Syntax)
}

func TestStatelessZeroFalsePositivesOnValidHubCode(t *testing.T) {
	// Exported interface field, callback taking chan, immutable lookup table
	// (indexed/ranged/len/slices.Contains), sentinel errors, compiled regex,
	// blank interface assertion, borrowed *sync.Mutex param, pure structs,
	// and mutual intra-hub pointers must all produce zero counts.
	got := loadOverlayHub(t, "internal/archcheckprobe_ok", map[string]string{
		"ok.go": `package archcheckprobe_ok

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sync"
	"time"
)

type Reader interface{ Read() int }
type _ interface{}

type Node struct {
	R      Reader
	Shard  *shardUnit
	OnDone func(chan struct{})
	Name   string
}

type shardUnit struct {
	Parent *Node
	Count  int
}

var _ Reader = (*fakeReader)(nil)

type fakeReader struct{}

func (fakeReader) Read() int { return 0 }

var (
	errBad   = errors.New("bad")
	errX     = errors.New("x")
	errWrap  = fmt.Errorf("wrap: %w", errBad)
	epoch    = time.Unix(0, 0)
	nameExpr = regexp.MustCompile("^[a-z]+$")
	lookup   = map[string]int{"a": 1, "b": 2}
	names    = []string{"x", "y"}
)

func UseValid(mu *sync.Mutex, ch <-chan struct{}, k string, d time.Duration) (int, error) {
	mu.Lock()
	defer mu.Unlock()
	select {
	case <-ch:
	default:
	}
	_ = errX.Error()
	_ = epoch.Add(d)
	_ = epoch.Unix()
	if !nameExpr.MatchString(k) {
		return 0, errWrap
	}
	if slices.Contains(names, k) {
		return len(lookup), nil
	}
	for range names {
	}
	return lookup[k], nil
}
`,
	})
	if got != (hubMetrics{}) {
		t.Fatalf("valid hub code metrics = %+v, want all zero", got)
	}
}

func TestStatelessDetectsAllFiveGoodhartEvasions(t *testing.T) {
	// 1. sync.OnceFunc / OnceValue / OnceValues (direct, generic, value escape).
	onceMetrics := loadOverlayHub(t, "internal/archcheckprobe_once", map[string]string{
		"once.go": `package archcheckprobe_once

import "sync"

type Hub struct {
	f func()
	v func() int
	p func() (int, error)
}

func New() Hub {
	fn := sync.OnceFunc(func() {})
	val := sync.OnceValue(func() int { return 1 })
	pair := sync.OnceValues[int, error](func() (int, error) { return 1, nil })
	esc := sync.OnceFunc
	_ = esc
	return Hub{f: fn, v: val, p: pair}
}
`,
	})
	if onceMetrics.OnceFuncCalls != 4 {
		t.Errorf("OnceFuncCalls = %d, want 4 (got %+v)", onceMetrics.OnceFuncCalls, onceMetrics)
	}

	// 2. Go 1.23+ atomic.And* / Or* and other sync/atomic free functions via
	// *types.PkgName (including aliased import), without double-counting
	// method calls on atomic.* structs.
	atomicMetrics := loadOverlayHub(t, "internal/archcheckprobe_atomic", map[string]string{
		"atomic.go": `package archcheckprobe_atomic

import (
	"sync/atomic"
	a "sync/atomic"
)

type Hub struct {
	n atomic.Int64
	x int32
	u uint64
}

func (h *Hub) Run() {
	_ = h.n.Load()
	h.n.Store(1)
	_ = atomic.AndInt32(&h.x, 1)
	_ = a.OrUint64(&h.u, 2)
	_ = atomic.AddInt32(&h.x, 1)
	var local atomic.Bool
	local.Store(true)
}
`,
	})
	if atomicMetrics.AtomicFields != 1 {
		t.Errorf("AtomicFields = %d, want 1 (got %+v)", atomicMetrics.AtomicFields, atomicMetrics)
	}
	if atomicMetrics.LocalSync != 1 {
		t.Errorf("LocalSync = %d, want 1 (got %+v)", atomicMetrics.LocalSync, atomicMetrics)
	}
	if atomicMetrics.AtomicCalls != 3 {
		t.Errorf("AtomicCalls = %d, want 3 (got %+v)", atomicMetrics.AtomicCalls, atomicMetrics)
	}

	// 3. golang.org/x/sync/... primitives, *ast.GoStmt, WaitGroup.Go, errgroup.Go/TryGo.
	syncMetrics := loadOverlayHub(t, "internal/archcheckprobe_xsync", map[string]string{
		"xsync.go": `package archcheckprobe_xsync

import (
	"sync"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sync/singleflight"
)

type Hub struct {
	wg  sync.WaitGroup
	eg  errgroup.Group
	sf  singleflight.Group
	sem semaphore.Weighted
}

func (h *Hub) Spawn() {
	go func() {}()
	h.wg.Go(func() {})
	h.eg.Go(func() error { return nil })
	h.eg.TryGo(func() error { return nil })
	_ = semaphore.NewWeighted
}
`,
	})
	if syncMetrics.SyncFields != 4 {
		t.Errorf("SyncFields = %d, want 4 (got %+v)", syncMetrics.SyncFields, syncMetrics)
	}
	if syncMetrics.GoStmts != 4 {
		t.Errorf("GoStmts = %d, want 4 (got %+v)", syncMetrics.GoStmts, syncMetrics)
	}

	// 4. Unexported same-package interface struct fields (direct, pointer, slice, alias).
	ifaceMetrics := loadOverlayHub(t, "internal/archcheckprobe_iface", map[string]string{
		"iface.go": `package archcheckprobe_iface

type hidden interface{ get() int }
type aliasHidden = hidden

type Hub struct {
	a hidden
	b *hidden
	c []aliasHidden
	d map[string]hidden
}
`,
	})
	if ifaceMetrics.UnexpIfaceFlds != 4 {
		t.Errorf("UnexpIfaceFlds = %d, want 4 (got %+v)", ifaceMetrics.UnexpIfaceFlds, ifaceMetrics)
	}
	if ifaceMetrics.MapFields != 1 {
		t.Errorf("MapFields = %d, want 1 (got %+v)", ifaceMetrics.MapFields, ifaceMetrics)
	}

	// 5. Mutable map struct fields, aliases, generics, local struct/chan/sync,
	// empty literal pkg var, mutated pkg var, and aliased pkg var.
	mapVarMetrics := loadOverlayHub(t, "internal/archcheckprobe_mapvar", map[string]string{
		"mapvar.go": `package archcheckprobe_mapvar

import "sync"

type myMu = sync.Mutex
type myMap map[string]int
type box[T any] struct{ V T }

type Hub struct {
	direct  map[string]int
	named   myMap
	aliased myMu
	boxed   box[chan int]
}

var (
	emptyMap  = map[string]int{}
	mutMap    = map[string]int{"a": 1}
	aliasMap  = map[string]int{"a": 1}
	zeroCount int
	iife      = func() *Hub { return &Hub{} }()
)

func Mutate() {
	mutMap["b"] = 2
	m := aliasMap
	m["b"] = 2
	ch := make(chan int)
	_ = ch
	var s = struct{ mu sync.Mutex }{}
	_ = s
	type localHidden struct{ mu sync.Mutex }
	_ = localHidden{}
}
`,
	})
	if mapVarMetrics.MapFields != 2 {
		t.Errorf("MapFields = %d, want 2 (got %+v)", mapVarMetrics.MapFields, mapVarMetrics)
	}
	if mapVarMetrics.SyncFields != 2 {
		t.Errorf("SyncFields = %d, want 2 (got %+v)", mapVarMetrics.SyncFields, mapVarMetrics)
	}
	if mapVarMetrics.ChanFields != 1 {
		t.Errorf("ChanFields = %d, want 1 (got %+v)", mapVarMetrics.ChanFields, mapVarMetrics)
	}
	if mapVarMetrics.MutablePkgVars != 5 {
		t.Errorf("MutablePkgVars = %d, want 5 (got %+v)", mapVarMetrics.MutablePkgVars, mapVarMetrics)
	}
	if mapVarMetrics.LocalChan != 1 {
		t.Errorf("LocalChan = %d, want 1 (got %+v)", mapVarMetrics.LocalChan, mapVarMetrics)
	}
	if mapVarMetrics.LocalSync != 1 {
		t.Errorf("LocalSync = %d, want 1 (got %+v)", mapVarMetrics.LocalSync, mapVarMetrics)
	}
}

func TestStatelessImportedNamedNonStructAndSiblingCounting(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_named", map[string]string{
		"named.go": `package archcheckprobe_named

import (
	"net/http"
	"net/url"
	"sync"

	"github.com/osmiadb/osmia/internal/archcheckprobe_extnamed"
)

type Hub struct {
	vals  url.Values
	hdr   http.Header
	idx   archcheckprobe_extnamed.Index
	ch    archcheckprobe_extnamed.Signal
	locks struct {
		a, b sync.Mutex
		c    sync.RWMutex
	}
	hidden interface {
		lock()
		unlock()
	}
	empty  any
	empty2 interface{}
}

func LocalLocks() {
	var s = struct {
		a, b sync.Mutex
		c    sync.RWMutex
	}{}
	_ = s
}
`,
		"../archcheckprobe_extnamed/ext.go": `package archcheckprobe_extnamed

type Index map[string]int
type Signal chan struct{}
`,
	})
	if got.MapFields != 3 {
		t.Errorf("MapFields = %d, want 3 (got %+v)", got.MapFields, got)
	}
	if got.ChanFields != 1 {
		t.Errorf("ChanFields = %d, want 1 (got %+v)", got.ChanFields, got)
	}
	if got.SyncFields != 3 {
		t.Errorf("SyncFields = %d, want 3 (got %+v)", got.SyncFields, got)
	}
	if got.LocalSync != 3 {
		t.Errorf("LocalSync = %d, want 3 (got %+v)", got.LocalSync, got)
	}
	if got.UnexpIfaceFlds != 1 {
		t.Errorf("UnexpIfaceFlds = %d, want 1 (got %+v)", got.UnexpIfaceFlds, got)
	}
}

func TestStatelessDetectsMutablePkgVarBypasses(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_pkgvar", map[string]string{
		"pkgvar.go": `package archcheckprobe_pkgvar

type counter struct{ n int }

func (c *counter) inc() { c.n++ }

type myMap map[string]int

func (m myMap) Set(k string, v int) { m[k] = v }

type holder struct{ m map[string]int }

var (
	c             = counter{n: 1}
	tbl           = []counter{{n: 1}}
	t             = myMap{"a": 1}
	st            = holder{m: map[string]int{"a": 1}}
	gm            = []map[string]int{{"init": 1}}
	Registry      = map[string]int{"a": 1}
	ExportedNames = []string{"a"}
	okLookup      = map[string]int{"a": 1}
	okArray       = [...]int{1, 2}
	okStruct      = struct{ a int }{a: 1}
)

func Touch() int {
	c.inc()
	tbl[0].inc()
	t.Set("b", 2)
	m := st.m
	m["b"] = 2
	nested := gm[0]
	nested["k"] = 42
	return okLookup["a"] + okArray[0] + okStruct.a
}
`,
	})
	if got.MutablePkgVars != 7 {
		t.Errorf("MutablePkgVars = %d, want 7 (got %+v)", got.MutablePkgVars, got)
	}
}

func TestStatelessCountsAfterFuncAndGoroutineMethodValues(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_goval", map[string]string{
		"goval.go": `package archcheckprobe_goval

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

var pkgAfter = time.AfterFunc

type goer interface{ Go(func()) }

type errGoer interface {
	Go(func() error)
	TryGo(func() error) bool
}

type notGoer interface{ Go(int) }

type notGoParam interface{ Go(func(int)) }
type notGoResult interface{ Go(func()) error }
type notGoArgResult interface{ Go(func() int) }
type notGoVariadic interface{ Go(...func()) }
type notTryGoNoResult interface{ TryGo(func() error) }
type notTryGoArgVoid interface{ TryGo(func()) bool }

func spawnIface(g goer, eg errGoer, ng notGoer, f func(), fe func() error) {
	g.Go(f)
	meI := goer.Go
	meI(g, f)
	eg.Go(fe)
	_ = eg.TryGo(fe)
	ng.Go(1)
}

func spawnNonGoIface(gp notGoParam, gr notGoResult, gar notGoArgResult, gv notGoVariadic, tnr notTryGoNoResult, tav notTryGoArgVoid, f func(), fe func() error) {
	gp.Go(func(int) {})
	_ = gr.Go(f)
	gar.Go(func() int { return 0 })
	gv.Go(f)
	tnr.TryGo(fe)
	_ = tav.TryGo(f)
}

func spawnT[G interface{ Go(func()) }](g G, f func()) {
	g.Go(f)
}

func Spawn(ctx context.Context, wg *sync.WaitGroup, eg *errgroup.Group) {
	af := time.AfterFunc
	af(time.Second, func() {})
	caf := context.AfterFunc
	caf(ctx, func() {})
	g := wg.Go
	g(func() {})
	egg := eg.Go
	egg(func() error { return nil })
	egt := eg.TryGo
	egt(func() error { return nil })
	me := (*sync.WaitGroup).Go
	me(wg, func() {})
	eme := (*errgroup.Group).TryGo
	eme(eg, func() error { return nil })
}
`,
	})
	if got.GoStmts != 13 {
		t.Errorf("GoStmts = %d, want 13 (got %+v)", got.GoStmts, got)
	}
	if got.MutablePkgVars != 1 {
		t.Errorf("MutablePkgVars = %d, want 1 (got %+v)", got.MutablePkgVars, got)
	}
}

func TestStatelessDetectsR2MutablePkgVarBypasses(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_pkgvar_r2", map[string]string{
		"pkgvar_r2.go": `package archcheckprobe_pkgvar_r2

import (
	"regexp"
	"sort"
	"time"
)

var (
	Limit     = 5
	Cfg       = struct{ N int }{N: 1}
	arrDirect = [...]int{1, 2}
	arrAlias  = [...]int{1, 2}
	structArr = struct{ a [2]int }{a: [2]int{1, 2}}
	tbl       = sort.IntSlice{2, 1}
	t0        = time.Unix(0, 0)
	tConst    = time.Unix(1, 0)
	okStr     = "abcdef"
	okRegex   = regexp.MustCompile("^[a-z]+$")
)

func Mutate(b []byte) (time.Time, string, bool) {
	arrDirect[:][0] = 9
	s := arrAlias[:]
	s[0] = 9
	sa := structArr.a[:]
	sa[0] = 9
	tbl.Sort()
	_ = t0.UnmarshalText(b)
	return tConst, okStr[1:3], okRegex.MatchString("abc")
}
`,
	})
	if got.MutablePkgVars != 7 {
		t.Errorf("MutablePkgVars = %d, want 7 (got %+v)", got.MutablePkgVars, got)
	}
}

func TestStatelessBlankVarMultiLHSConstructorsAndAfterFunc(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_blank", map[string]string{
		"blank.go": `package archcheckprobe_blank

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

var _ = func() int {
	go func() {}()
	_ = sync.OnceFunc(func() {})
	var x int32
	_ = atomic.AddInt32(&x, 1)
	_ = make(chan int)
	var mu sync.Mutex
	_ = mu
	return 0
}()

var a, b = func() (int, int) {
	_ = sync.OnceFunc(func() {})
	return 1, 2
}()

func LocalAndTimers(ctx context.Context, l sync.Locker) {
	sem := semaphore.NewWeighted(1)
	c := sync.NewCond(l)
	eg, _ := errgroup.WithContext(ctx)
	_ = sem
	_ = c
	_ = eg
	time.AfterFunc(time.Second, func() {})
	context.AfterFunc(ctx, func() {})
}
`,
	})
	if got.GoStmts != 3 {
		t.Errorf("GoStmts = %d, want 3 (got %+v)", got.GoStmts, got)
	}
	if got.OnceFuncCalls != 2 {
		t.Errorf("OnceFuncCalls = %d, want 2 (got %+v)", got.OnceFuncCalls, got)
	}
	if got.AtomicCalls != 1 {
		t.Errorf("AtomicCalls = %d, want 1 (got %+v)", got.AtomicCalls, got)
	}
	if got.LocalChan != 1 {
		t.Errorf("LocalChan = %d, want 1 (got %+v)", got.LocalChan, got)
	}
	if got.LocalSync != 4 {
		t.Errorf("LocalSync = %d, want 4 (got %+v)", got.LocalSync, got)
	}
	if got.MutablePkgVars != 2 {
		t.Errorf("MutablePkgVars = %d, want 2 (got %+v)", got.MutablePkgVars, got)
	}
}

func TestStatelessZeroBackPointerExplosionAndExportedFieldRule(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_backptr", map[string]string{
		"a.go": `package archcheckprobe_backptr

import (
	"sync"

	"github.com/osmiadb/osmia/internal/archcheckprobe_ext"
)

type Node struct {
	mu    sync.Mutex
	unit  *shardUnit
	proc  *Processor
	ext   archcheckprobe_ext.Box
}

type shardUnit struct {
	node *Node
	proc *Processor
}

type Processor struct {
	node *Node
	unit *shardUnit
}
`,
		"../archcheckprobe_ext/ext.go": `package archcheckprobe_ext

import "sync"

type Box struct {
	ExportedMu   sync.Mutex
	unexportedMu sync.Mutex
}
`,
	})
	if got.SyncFields != 2 {
		t.Fatalf("SyncFields = %d, want 2 (Node.mu + ext.Box.ExportedMu; got %+v)", got.SyncFields, got)
	}
}

func TestCompareHubMetricsReportsExceededAndSlackCeilings(t *testing.T) {
	got := compareHubMetrics("internal/node", "osmiatest",
		hubMetrics{SyncFields: 3, AtomicCalls: 2, GoStmts: 1, MapFields: 4},
		hubMetrics{SyncFields: 2, AtomicCalls: 2, GoStmts: 0, MapFields: 7},
	)
	want := []string{
		"hub internal/node (build tag osmiatest) sync_fields = 3 exceeds ceiling 2",
		"hub internal/node (build tag osmiatest) map_fields = 4 is below ceiling 7; lower the ceiling to 4",
		"hub internal/node (build tag osmiatest) go_stmts = 1 exceeds ceiling 0",
	}
	if !slices.Equal(got, want) {
		t.Errorf("compareHubMetrics = %q, want %q", got, want)
	}
}

func TestStaleHubCeilingFindingsReportsRetiredKeys(t *testing.T) {
	got := staleHubCeilingFindings([]string{"", "osmiatest"}, []string{"internal/node"}, map[hubKey]hubMetrics{
		{rel: "internal/node", tag: ""}:          {},
		{rel: "internal/node", tag: "osmiatest"}: {},
		{rel: "internal/old", tag: ""}:           {},
		{rel: "internal/node", tag: "legacy"}:    {},
	})
	want := []string{
		`hubCeilings contains stale entry internal/node (build tag "legacy")`,
		`hubCeilings contains stale entry internal/old (build tag "")`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("staleHubCeilingFindings = %q, want %q", got, want)
	}
}

func TestStatelessDefsTableImmutability(t *testing.T) {
	got := loadOverlayHub(t, "internal/archcheckprobe_defstbl", map[string]string{
		"../gen/defs/probe/probe.go": `package probe

type Kind struct{ i int }

var A = Kind{1}

type Cases[V any] struct{ A V }
type FakeCases[V any] struct{ A V }
type Table[V any] struct{ v [2]V }

func NewTable[V any](c Cases[V]) Table[V] { return Table[V]{v: [2]V{1: c.A}} }
func NewWrongArgTable[V any](c Cases[V], _ int) Table[V] { return Table[V]{v: [2]V{1: c.A}} }
func NewFakeTable[V any](c FakeCases[V]) Table[V] { return Table[V]{v: [2]V{1: c.A}} }
func (t Table[V]) Get(k Kind) V { return t.v[k.i] }

type Forms[K any] interface{ A(Kind) K }
type Getter[V any] interface{ Get(Kind) V }
type Kernels[K any] struct{ k [2]K }

func FormKernels[K any](impl Forms[K]) Kernels[K] { return Kernels[K]{k: [2]K{1: impl.A(A)}} }
func FakeKernels[V any](c Cases[V]) Kernels[V] { return Kernels[V]{k: [2]V{1: c.A}} }
func (ks Kernels[K]) Of(k Kind) K { return ks.k[k.i] }
`,
		"../archcheckprobe_nondefs/nondefs.go": `package archcheckprobe_nondefs

type Cases[V any] struct{ A V }
type Table[V any] struct{ v V }

func NewTable[V any](c Cases[V]) Table[V] { return Table[V]{v: c.A} }
func NewFooTable[V any](c Cases[V]) Table[V] { return Table[V]{v: c.A} }
func (t Table[V]) Get(any) V { return t.v }
`,
		"defstbl.go": `package archcheckprobe_defstbl

import (
	"` + module + `/internal/archcheckprobe_nondefs"
	"` + module + `/internal/gen/defs/probe"
)

type counter struct{ n int }

func (c *counter) Inc() int { c.n++; return c.n }

type smuggler struct{}

func (smuggler) A(probe.Kind) func() int {
	n := 0
	return func() int { n++; return n }
}

type getter[T any] interface{ Get(probe.Kind) T }

type arrBox struct{ s []int }

func makeClosure() func() int { return func() int { return 1 } }

var (
	outerInt     int
	outerCounter counter
	okBoolTable  = probe.NewTable(probe.Cases[bool]{A: true})
	okFuncTable  = probe.NewTable(probe.Cases[func() int]{
		A: func() int { return 1 },
	})
	badSliceTable = probe.NewTable(probe.Cases[[]int]{
		A: []int{1},
	})
	badMapTable = probe.NewTable(probe.Cases[map[string]int]{
		A: map[string]int{"a": 1},
	})
	badCallTable = probe.NewTable(probe.Cases[func() int]{
		A: makeClosure(),
	})
	badMethodVal = probe.NewTable(probe.Cases[func() int]{
		A: (&counter{}).Inc,
	})
	badFuncLitAddr = probe.NewTable(probe.Cases[func() int]{
		A: func() int { p := &outerInt; return *p },
	})
	badFuncLitMV = probe.NewTable(probe.Cases[func() int]{
		A: func() int { f := outerCounter.Inc; return f() },
	})
	badKernels = probe.FormKernels(smuggler{})
	badCasesKernels = probe.FakeKernels(probe.Cases[bool]{A: true})
	badIfaceVar getter[bool] = probe.NewTable(probe.Cases[bool]{A: true})
	badDefsIfaceVar probe.Getter[bool] = probe.NewTable(probe.Cases[bool]{A: true})
	badNonDefs = archcheckprobe_nondefs.NewTable(archcheckprobe_nondefs.Cases[bool]{A: true})
	badNonDefsFoo = archcheckprobe_nondefs.NewFooTable(archcheckprobe_nondefs.Cases[bool]{A: true})
	badWrongArg = probe.NewWrongArgTable(probe.Cases[bool]{A: true}, 1)
	badFakeCases = probe.NewFakeTable(probe.FakeCases[bool]{A: true})
	badArraySlice = probe.NewTable(probe.Cases[[1][]int]{A: [1][]int{{1}}})
	badStructSlice = probe.NewTable(probe.Cases[arrBox]{A: arrBox{s: []int{1}}})
	badReassigned = probe.NewTable(probe.Cases[bool]{A: true})
	ExportedTable = probe.NewTable(probe.Cases[bool]{A: true})
)

func Use() bool {
	badReassigned = probe.NewTable(probe.Cases[bool]{})
	return okBoolTable.Get(probe.A) &&
		okFuncTable.Get(probe.A)() == 1 &&
		badSliceTable.Get(probe.A)[0] == 1 &&
		badMapTable.Get(probe.A)["a"] == 1 &&
		badCallTable.Get(probe.A)() == 1 &&
		badMethodVal.Get(probe.A)() == 1 &&
		badFuncLitAddr.Get(probe.A)() == 0 &&
		badFuncLitMV.Get(probe.A)() == 1 &&
		badKernels.Of(probe.A)() == 1 &&
		badCasesKernels.Of(probe.A) &&
		badIfaceVar.Get(probe.A) &&
		badDefsIfaceVar.Get(probe.A) &&
		badNonDefs.Get(probe.A) &&
		badNonDefsFoo.Get(probe.A) &&
		badWrongArg.Get(probe.A) &&
		badFakeCases.Get(probe.A) &&
		badArraySlice.Get(probe.A)[0][0] == 1 &&
		badStructSlice.Get(probe.A).s[0] == 1 &&
		badReassigned.Get(probe.A) &&
		ExportedTable.Get(probe.A)
}
`,
	})
	if got.MutablePkgVars != 20 {
		t.Errorf("MutablePkgVars = %d, want 20 (got %+v)", got.MutablePkgVars, got)
	}
}

func TestLiveHubsMatchStatelessCeilings(t *testing.T) {
	findings, err := checkHubStateless("../..", tags)
	if err != nil {
		t.Fatalf("checkHubStateless: %v", err)
	}
	for _, f := range findings {
		if strings.Contains(f, "has no ceiling") {
			t.Errorf("baseline needed: %s", f)
		} else {
			t.Error(f)
		}
	}
}
