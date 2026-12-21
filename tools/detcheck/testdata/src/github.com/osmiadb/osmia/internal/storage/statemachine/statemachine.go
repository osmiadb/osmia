package statemachine // want package:"imports github.com/osmiadb/osmia/internal/storage/initbad"

import (
	"cmp"
	crand "crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"hash/maphash"
	"io"
	"maps"
	. "maps"
	mrand "math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"uuid"
	"weak"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/storage/dep"
	_ "github.com/osmiadb/osmia/internal/storage/initbad" // want `imports .*initbad whose package initialization`
)

type table map[string]int

type mapLike interface{ ~map[string]int }

type nested interface{ mapLike }

func goroutines(wg *sync.WaitGroup, g *errgroup.Group) { // want goroutines:"starts no goroutine"
	go func() {}()                       // want `starts no goroutine`
	wg.Go(func() {})                     // want `starts no goroutine with sync.WaitGroup.Go`
	g.Go(func() error { return nil })    // want `starts no goroutine with errgroup.Group.Go`
	g.TryGo(func() error { return nil }) // want `starts no goroutine with errgroup.Group.TryGo`
}

func selects(c chan int, cases []reflect.SelectCase) { // want selects:"has no select"
	select { // want `has no select`
	case <-c:
	default:
	}
	_, _, _ = reflect.Select(cases) // want `has no reflect.Select`
}

func noAllowInStateMachine(c chan int) { // want noAllowInStateMachine:"has no select"
	//detcheck:allow forbidden inside statemachine // want `is not allowed in`
	select { // want `has no select`
	case <-c:
	default:
	}
}

func ranges(m map[string]int, t table, s []int) { // want ranges:"ranges over no map"
	for range m { // want `ranges over no map`
	}
	for k := range t { // want `ranges over no map`
		_ = k
	}
	for _, v := range s {
		_ = v
	}
	for i := range 3 {
		_ = i
	}
}

func generic[M mapLike, N nested, S ~[]int](m M, n N, s S) { // want generic:"ranges over no map"
	for range m { // want `ranges over no map`
	}
	for range n { // want `ranges over no map`
	}
	for range s {
	}
}

func iterators(m map[string]int, sm *sync.Map, rv reflect.Value) { // want iterators:"uses maps.Keys"
	for range maps.Keys(m) { // want `uses maps.Keys only as`
	}
	_ = slices.Collect(maps.Values(m)) // want `uses maps.Values only as`
	all := maps.All[map[string]int]    // want `uses maps.All only as`
	_ = all
	_ = slices.Collect(Keys(m))                                     // want `uses maps.Keys only as`
	_ = slices.SortedFunc(maps.Values(m), cmp.Compare[int])         // want `uses maps.Values only as`
	_ = slices.SortedStableFunc(maps.Keys(m), cmp.Compare[string])  // want `uses maps.Keys only as`
	_ = slices.SortedStableFunc(maps.Values(m), cmp.Compare[int])   // want `uses maps.Values only as`
	maps.DeleteFunc(m, func(string, int) bool { return false })     // want `calls no maps.DeleteFunc`
	_ = maps.EqualFunc(m, m, func(a, b int) bool { return a == b }) // want `calls no maps.EqualFunc`
	sm.Range(func(any, any) bool { return true })                   // want `calls no sync.Map.Range`
	_ = rv.MapRange()                                               // want `calls no reflect.Value.MapRange`
	_ = rv.MapKeys()                                                // want `calls no reflect.Value.MapKeys`
	_ = rv.Seq()                                                    // want `calls no reflect.Value.Seq`
	_ = rv.Seq2()                                                   // want `calls no reflect.Value.Seq2`
	fSeq := rv.Seq                                                  // want `uses no reflect.Value.Seq`
	fSeq2 := rv.Seq2                                                // want `uses no reflect.Value.Seq2`
	_, _ = fSeq, fSeq2
}

func sorted(m map[string]int) {
	for _, k := range slices.Sorted(maps.Keys(m)) {
		_ = k
	}
	_ = slices.Sorted((maps.Keys(m)))
	_ = slices.SortedFunc(maps.Keys(m), cmp.Compare[string])
	_ = slices.Sorted(maps.Values(m))
	_ = slices.Sorted(maps.Keys[map[string]int](m))
	_ = slices.Sorted(Keys(m))
	clear(m)
	maps.Copy(m, m)
	_ = maps.Clone(m)
	_ = maps.Equal(m, m)
	_ = len(m)
}

func protobufAndRand(msg proto.Message, opts proto.MarshalOptions) { // want protobufAndRand:"calls no proto.Marshal"
	_, _ = proto.Marshal(msg)                                      // want `calls no proto.Marshal`
	_, _ = proto.MarshalOptions{}.Marshal(msg)                     // want `only with Deterministic: true`
	_, _ = proto.MarshalOptions{Deterministic: false}.Marshal(msg) // want `only with Deterministic: true`
	_, _ = opts.Marshal(msg)                                       // want `only with Deterministic: true`
	_, _ = proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	_, _ = proto.MarshalOptions{Deterministic: true}.MarshalAppend(nil, msg)
	_, _ = proto.MarshalOptions{Deterministic: true}.MarshalState(proto.MarshalInput{})
	_, _ = proto.MarshalOptions{}.MarshalState(proto.MarshalInput{}) // want `only with Deterministic: true`
	pmsf := opts.MarshalState                                        // want `uses proto.MarshalOptions.MarshalState only in a direct call with Deterministic: true`
	_ = pmsf
	_ = maphash.MakeSeed()                // want `calls no hash/maphash.MakeSeed`
	_ = mrand.Int()                       // want `calls no math/rand/v2.Int`
	_, _ = crand.Read(nil)                // want `calls no crypto/rand.Read`
	_, _ = crand.Reader.Read(nil)         // want `uses no crypto/rand.Reader`
	_, _ = io.ReadFull(crand.Reader, nil) // want `uses no crypto/rand.Reader`
	_ = uuid.NewV4()                      // want `calls no uuid.NewV4`
}

func transitiveCalls(m map[string]int, ch chan struct{}, xs []int) { // want transitiveCalls:"uses IndirectMap"
	_ = dep.IndirectMap(m)  // want `uses .*dep\.IndirectMap which uses LeafMap`
	_ = dep.IndirectJSON(m) // want `uses .*dep\.IndirectJSON which uses LeafJSON`
	dep.AllowedWorker(ch)
	_ = dep.CleanHelper(xs)
	fn := dep.UnallowedSelect // want `uses .*dep\.UnallowedSelect which`
	_ = fn
}

func jsonV2Invalid(v map[string]int, w io.Writer, enc *jsontext.Encoder, flag bool, opaque json.Options, spread []json.Options) { // want jsonV2Invalid:`calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v)                                                     // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v, json.Deterministic(false))                          // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v, json.Deterministic(flag))                           // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v, spread...)                                          // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v, json.Deterministic(true), opaque)                   // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v, json.Deterministic(true), json.DefaultOptionsV2())  // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_, _ = json.Marshal(v, json.JoinOptions(json.Deterministic(true), opaque)) // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	_ = json.MarshalWrite(w, v)                                                // want `calls encoding/json/v2\.MarshalWrite only with json\.Deterministic\(true\)`
	_ = json.MarshalEncode(enc, v, json.OmitZeroStructFields(true))            // want `calls encoding/json/v2\.MarshalEncode only with json\.Deterministic\(true\)`
	fn1 := json.Marshal                                                        // want `uses encoding/json/v2\.Marshal only in a direct call with json\.Deterministic\(true\)`
	fn2 := json.MarshalWrite                                                   // want `uses encoding/json/v2\.MarshalWrite only in a direct call with json\.Deterministic\(true\)`
	fn3 := json.MarshalEncode                                                  // want `uses encoding/json/v2\.MarshalEncode only in a direct call with json\.Deterministic\(true\)`
	_, _, _ = fn1, fn2, fn3
}

func jsonV2Valid(v map[string]int, w io.Writer, enc *jsontext.Encoder, opaque json.Options, raw []byte) {
	_, _ = json.Marshal(v, json.Deterministic(true))
	_, _ = json.Marshal(v, json.Deterministic(true), json.OmitZeroStructFields(true), jsontext.SpaceAfterColon(true))
	_, _ = json.Marshal(v, opaque, json.Deterministic(true))
	_, _ = json.Marshal(v, json.JoinOptions(opaque, json.Deterministic(true)), jsontext.Multiline(true))
	_, _ = json.Marshal(v, nil, (json.Deterministic(true)))
	_ = json.MarshalWrite(w, v, json.Deterministic(true))
	_ = json.MarshalEncode(enc, v, json.Deterministic(true))
	var out map[string]int
	_ = json.Unmarshal(raw, &out)
}

func gcAndEnvInspection(p *int, rv reflect.Value) { // want gcAndEnvInspection:"calls no runtime.SetFinalizer"
	runtime.SetFinalizer(p, func(*int) {})     // want `calls no runtime\.SetFinalizer`
	_ = runtime.AddCleanup(p, func(int) {}, 1) // want `calls no runtime\.AddCleanup`
	_ = weak.Make(p)                           // want `calls no weak\.Make`
	_ = weak.Make[int](p)                      // want `calls no weak\.Make`
	_ = runtime.NumGoroutine()                 // want `calls no runtime\.NumGoroutine`
	_ = rv.Pointer()                           // want `calls no reflect\.Value\.Pointer`
	_ = rv.UnsafeAddr()                        // want `calls no reflect\.Value\.UnsafeAddr`

	f1 := runtime.SetFinalizer         // want `uses no runtime\.SetFinalizer`
	f2 := runtime.AddCleanup[int, int] // want `uses no runtime\.AddCleanup`
	f3 := weak.Make[int]               // want `uses no weak\.Make`
	f4 := runtime.NumGoroutine         // want `uses no runtime\.NumGoroutine`
	f5 := rv.Pointer                   // want `uses no reflect\.Value\.Pointer`
	f6 := (reflect.Value).UnsafeAddr   // want `uses no reflect\.Value\.UnsafeAddr`
	_, _, _, _, _, _ = f1, f2, f3, f4, f5, f6
}
