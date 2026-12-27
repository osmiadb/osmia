package dep

import (
	"crypto/rand"
	"encoding/json/v2"
	"reflect"
	"runtime"
	"weak"

	"github.com/osmiadb/osmia/internal/storage/dep2"
)

func IndirectMap(m map[string]int) int { // want IndirectMap:"uses LeafMap"
	return dep2.LeafMap(m) // want `uses .*dep2\.LeafMap which`
}

func IndirectJSON(m map[string]int) []byte { // want IndirectJSON:"uses LeafJSON"
	return dep2.LeafJSON(m) // want `uses .*dep2\.LeafJSON which`
}

func AllowedWorker(ch chan struct{}) {
	//detcheck:allow background worker loop
	go func() {
		//detcheck:allow channel coordination wait
		select {
		case <-ch:
		case ch <- struct{}{}:
		}
	}()
}

func UnallowedSelect(ch, done chan struct{}) { // want UnallowedSelect:"has no select"
	select { // want `has no select`
	case <-ch:
	case <-done:
	default:
	}
}

func UnallowedBlockingSelect(ch chan struct{}) { // want UnallowedBlockingSelect:"has no select"
	select { // want `has no select`
	case <-ch:
	}
}

// Probe has a select of one channel case and a default, which has no choice
// to make: detcheck reports nothing, and gives the function no fact.
func Probe(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func IndirectProbe(ch chan struct{}) bool {
	return Probe(ch)
}

func AllowedCannotSilenceMap(m map[string]int) { // want AllowedCannotSilenceMap:"ranges over no map"
	//detcheck:allow maps cannot be silenced // want `allows nothing here`
	for range m { // want `ranges over no map`
	}
}

func AllowedCannotSilenceNewRules(m map[string]int, p *int, rv reflect.Value, b []byte) { // want AllowedCannotSilenceNewRules:`calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	//detcheck:allow json marshal cannot be silenced // want `allows nothing here`
	_, _ = json.Marshal(m) // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	//detcheck:allow weak pointer cannot be silenced // want `allows nothing here`
	_ = weak.Make(p) // want `calls no weak\.Make`
	//detcheck:allow goroutine count cannot be silenced // want `allows nothing here`
	_ = runtime.NumGoroutine() // want `calls no runtime\.NumGoroutine`
	//detcheck:allow address extraction cannot be silenced // want `allows nothing here`
	_ = rv.Pointer() // want `calls no reflect\.Value\.Pointer`
	//detcheck:allow random bytes cannot be silenced // want `allows nothing here`
	_, _ = rand.Read(b) // want `calls no crypto/rand\.Read`
	//detcheck:allow random source cannot be silenced // want `allows nothing here`
	_ = rand.Reader // want `uses no crypto/rand\.Reader`
}

func MissingReason(ch chan struct{}) {
	// want +1 `needs the reason after it`
	//detcheck:allow
	select {
	case <-ch:
	case ch <- struct{}{}:
	}
}

func CleanHelper(xs []int) int {
	return dep2.LeafClean(xs)
}
