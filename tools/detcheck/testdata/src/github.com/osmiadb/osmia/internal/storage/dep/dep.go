package dep

import (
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
		default:
		}
	}()
}

func UnallowedSelect(ch chan struct{}) { // want UnallowedSelect:"has no select"
	select { // want `has no select`
	case <-ch:
	default:
	}
}

func AllowedCannotSilenceMap(m map[string]int) { // want AllowedCannotSilenceMap:"ranges over no map"
	//detcheck:allow maps cannot be silenced // want `allows nothing here`
	for range m { // want `ranges over no map`
	}
}

func AllowedCannotSilenceNewRules(m map[string]int, p *int, rv reflect.Value) { // want AllowedCannotSilenceNewRules:`calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	//detcheck:allow json marshal cannot be silenced // want `allows nothing here`
	_, _ = json.Marshal(m) // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	//detcheck:allow weak pointer cannot be silenced // want `allows nothing here`
	_ = weak.Make(p) // want `calls no weak\.Make`
	//detcheck:allow goroutine count cannot be silenced // want `allows nothing here`
	_ = runtime.NumGoroutine() // want `calls no runtime\.NumGoroutine`
	//detcheck:allow address extraction cannot be silenced // want `allows nothing here`
	_ = rv.Pointer() // want `calls no reflect\.Value\.Pointer`
}

func MissingReason(ch chan struct{}) {
	// want +1 `needs the reason after it`
	//detcheck:allow
	select {
	case <-ch:
	default:
	}
}

func CleanHelper(xs []int) int {
	return dep2.LeafClean(xs)
}
