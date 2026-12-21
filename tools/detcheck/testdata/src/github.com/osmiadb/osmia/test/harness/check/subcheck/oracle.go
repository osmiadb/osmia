package oracle

import (
	"cmp"
	crand "crypto/rand"
	"encoding/json/v2"
	"hash/maphash"
	"io"
	"iter"
	"maps"
	"math/rand"
	randv2 "math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"

	"encoding/json/jsontext"

	"google.golang.org/protobuf/proto"
)

type myMap map[string]int

type holder struct {
	m map[string]int
}

func makeMap() map[string]int {
	return map[string]int{"a": 1}
}

func ranges(h holder, sliceOfMaps []map[string]int, nm myMap) {
	m := h.m
	for range m { // want `an oracle package ranges over no map`
	}
	for range h.m { // want `an oracle package ranges over no map`
	}
	for range sliceOfMaps[0] { // want `an oracle package ranges over no map`
	}
	for range makeMap() { // want `an oracle package ranges over no map`
	}
	for range map[string]int{"a": 1} { // want `an oracle package ranges over no map`
	}
	for range nm { // want `an oracle package ranges over no map`
	}
	for range (myMap{"a": 1}) { // want `an oracle package ranges over no map`
	}
	for i := range 3 {
		_ = i
	}
	for _, s := range sliceOfMaps {
		_ = s
	}
}

func genericRange[M ~map[string]int, S ~[]int](m M, s S) {
	for range m { // want `an oracle package ranges over no map`
	}
	for range s {
	}
}

func leakKeys(m map[string]int) iter.Seq[string] {
	return maps.Keys(m) // want `an oracle package uses maps.Keys only as`
}

func leakValues(m map[string]int) iter.Seq[int] {
	return maps.Values(m) // want `an oracle package uses maps.Values only as`
}

func leakAll(m map[string]int) iter.Seq2[string, int] {
	return maps.All(m) // want `an oracle package uses maps.All only as`
}

func takeSeq2(iter.Seq2[string, int]) {}

func mapAPIs(m map[string]int, sm *sync.Map, rv reflect.Value) {
	for _, k := range slices.Sorted(maps.Keys(m)) {
		_ = k
	}
	for _, k := range slices.Sorted(maps.Keys(makeMap())) {
		_ = k
	}
	_ = slices.SortedFunc(maps.Keys(m), strings.Compare)
	_ = slices.Sorted(maps.Values(m))
	_ = slices.Contains(slices.Collect(maps.Keys(m)), "a")
	_ = slices.Contains(slices.Collect(maps.Values(m)), 1)
	maps.Copy(m, m)
	_ = maps.Clone(m)
	_ = maps.Equal(m, m)
	clear(m)

	for range maps.Keys(m) { // want `an oracle package uses maps.Keys only as`
	}
	_ = slices.Collect(maps.Keys(m))                                                               // want `an oracle package uses maps.Keys only as`
	_ = slices.Collect(maps.Values(m))                                                             // want `an oracle package uses maps.Values only as`
	_ = slices.SortedFunc(maps.Values(m), cmp.Compare[int])                                        // want `an oracle package uses maps.Values only as`
	_ = slices.SortedStableFunc(maps.Keys(m), cmp.Compare[string])                                 // want `an oracle package uses maps.Keys only as`
	_ = slices.ContainsFunc(slices.Collect(maps.Keys(m)), func(s string) bool { return s == "a" }) // want `an oracle package uses maps.Keys only as`
	_ = slices.Contains(append(slices.Collect(maps.Keys(m)), "x"), "a")                            // want `an oracle package uses maps.Keys only as`
	takeSeq2(maps.All(m))                                                                          // want `an oracle package uses maps.All only as`
	_ = slices.Contains(slices.Collect(maps.Keys(m)), slices.Collect(maps.Keys(m))[0])             // want `an oracle package uses maps.Keys only as`
	for range maps.All(m) {                                                                        // want `an oracle package uses maps.All only as`
	}
	fKeys := maps.Keys[map[string]int]      // want `an oracle package uses maps.Keys only as`
	fAll := maps.All[map[string]int]        // want `an oracle package uses maps.All only as`
	fDel := maps.DeleteFunc[map[string]int] // want `an oracle package uses no maps.DeleteFunc`
	fRange := sm.Range                      // want `an oracle package uses no sync.Map.Range`
	fMapRange := rv.MapRange                // want `an oracle package uses no reflect.Value.MapRange`
	fSeq := rv.Seq                          // want `an oracle package uses no reflect.Value.Seq`
	fSeq2 := rv.Seq2                        // want `an oracle package uses no reflect.Value.Seq2`
	_, _, _, _, _, _, _ = fKeys, fAll, fDel, fRange, fMapRange, fSeq, fSeq2
	maps.DeleteFunc(m, func(string, int) bool { return false })     // want `an oracle package calls no maps.DeleteFunc`
	_ = maps.EqualFunc(m, m, func(a, b int) bool { return a == b }) // want `an oracle package calls no maps.EqualFunc`
	sm.Range(func(any, any) bool { return true })                   // want `an oracle package calls no sync.Map.Range`
	_ = rv.MapRange()                                               // want `an oracle package calls no reflect.Value.MapRange`
	_ = rv.MapKeys()                                                // want `an oracle package calls no reflect.Value.MapKeys`
	_ = rv.Seq()                                                    // want `an oracle package calls no reflect.Value.Seq`
	_ = rv.Seq2()                                                   // want `an oracle package calls no reflect.Value.Seq2`
}

func marshaling(m map[string]int, w io.Writer, enc *jsontext.Encoder, opaque json.Options, raw []byte, msg proto.Message, opts proto.MarshalOptions) {
	_, _ = json.Marshal(m, json.Deterministic(true))
	_ = json.MarshalWrite(w, m, json.Deterministic(true))
	_ = json.MarshalEncode(enc, m, json.Deterministic(true))
	_ = json.Unmarshal(raw, &m)
	_, _ = proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	_, _ = proto.MarshalOptions{Deterministic: true}.MarshalAppend(nil, msg)
	_, _ = proto.MarshalOptions{Deterministic: true}.MarshalState(proto.MarshalInput{})

	_, _ = json.Marshal(m)                                                               // want `an oracle package calls encoding/json/v2.Marshal only with json.Deterministic\(true\)`
	_, _ = json.Marshal(m, json.Deterministic(false))                                    // want `an oracle package calls encoding/json/v2.Marshal only with json.Deterministic\(true\)`
	_, _ = json.Marshal(m, json.Deterministic(true), opaque)                             // want `an oracle package calls encoding/json/v2.Marshal only with json.Deterministic\(true\)`
	_ = json.MarshalWrite(w, m)                                                          // want `an oracle package calls encoding/json/v2.MarshalWrite only with json.Deterministic\(true\)`
	_ = json.MarshalEncode(enc, m)                                                       // want `an oracle package calls encoding/json/v2.MarshalEncode only with json.Deterministic\(true\)`
	jf := json.Marshal                                                                   // want `an oracle package uses encoding/json/v2.Marshal only in a direct call with json.Deterministic\(true\)`
	_, _ = proto.Marshal(msg)                                                            // want `an oracle package calls no proto.Marshal`
	pf := proto.Marshal                                                                  // want `an oracle package uses no proto.Marshal`
	_, _ = proto.MarshalOptions{}.Marshal(msg)                                           // want `an oracle package calls proto.MarshalOptions only with Deterministic: true`
	_, _ = proto.MarshalOptions{Deterministic: false}.Marshal(msg)                       // want `an oracle package calls proto.MarshalOptions only with Deterministic: true`
	_, _ = opts.Marshal(msg)                                                             // want `an oracle package calls proto.MarshalOptions only with Deterministic: true`
	pmf := opts.Marshal                                                                  // want `an oracle package uses proto.MarshalOptions.Marshal only in a direct call with Deterministic: true`
	_, _ = proto.MarshalOptions{}.MarshalState(proto.MarshalInput{})                     // want `an oracle package calls proto.MarshalOptions only with Deterministic: true`
	_, _ = proto.MarshalOptions{Deterministic: false}.MarshalState(proto.MarshalInput{}) // want `an oracle package calls proto.MarshalOptions only with Deterministic: true`
	_, _ = opts.MarshalState(proto.MarshalInput{})                                       // want `an oracle package calls proto.MarshalOptions only with Deterministic: true`
	pmsf := opts.MarshalState                                                            // want `an oracle package uses proto.MarshalOptions.MarshalState only in a direct call with Deterministic: true`
	_, _, _, _ = jf, pf, pmf, pmsf
}

func randomness(buf []byte, seed maphash.Seed) {
	var pcg *randv2.PCG = randv2.NewPCG(1, 2)
	r := randv2.New(pcg)
	_ = r.IntN(10)
	_ = rand.New(rand.NewSource(1))       // want `an oracle package calls no math/rand.NewSource`
	_ = randv2.IntN(10)                   // want `an oracle package calls no math/rand/v2.IntN`
	fnv2 := randv2.IntN                   // want `an oracle package uses no math/rand/v2.IntN`
	_ = rand.Intn(10)                     // want `an oracle package calls no math/rand.Intn`
	fnv1 := rand.Int                      // want `an oracle package uses no math/rand.Int`
	_, _ = crand.Read(buf)                // want `an oracle package calls no crypto/rand.Read`
	fnc := crand.Read                     // want `an oracle package uses no crypto/rand.Read`
	_, _ = crand.Reader.Read(buf)         // want `an oracle package uses no crypto/rand.Reader`
	_, _ = io.ReadFull(crand.Reader, buf) // want `an oracle package uses no crypto/rand.Reader`
	_ = maphash.MakeSeed()                // want `an oracle package calls no hash/maphash.MakeSeed`
	_ = maphash.Bytes(seed, buf)          // want `an oracle package calls no hash/maphash.Bytes`
	fnm := maphash.MakeSeed               // want `an oracle package uses no hash/maphash.MakeSeed`
	var h maphash.Hash
	_, _ = h.WriteString("x") // want `an oracle package calls no hash/maphash.WriteString`
	_ = h.Sum64()             // want `an oracle package calls no hash/maphash.Sum64`
	_, _, _, _ = fnv2, fnv1, fnc, fnm
}

func nestedBranches(m map[string]int, cond bool, x int) {
	_ = slices.Sorted(maps.Keys(m))
	//detcheck:allow forbidden in oracle // want `//detcheck:allow is not allowed in`
	for i := range 2 {
		_ = i
		switch x {
		case 1:
			for range makeMap() { // want `an oracle package ranges over no map`
			}
		default:
			if cond {
				_ = slices.Sorted(maps.Values(m))
			} else {
				_ = maps.Keys(m) // want `an oracle package uses maps.Keys only as`
			}
		}
		defer func() {
			for range map[string]int{"x": 1} { // want `an oracle package ranges over no map`
			}
		}()
		go func() {
			_ = randv2.IntN(3) // want `an oracle package calls no math/rand/v2.IntN`
		}()
		fn := func() {
			_, _ = json.Marshal(m) // want `an oracle package calls encoding/json/v2.Marshal only with json.Deterministic\(true\)`
		}
		fn()
		func() {
			for range maps.All(m) { // want `an oracle package uses maps.All only as`
			}
		}()
	}
}
