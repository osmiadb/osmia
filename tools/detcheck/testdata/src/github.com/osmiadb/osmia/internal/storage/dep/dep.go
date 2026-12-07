package dep

import "github.com/osmiadb/osmia/internal/storage/dep2"

func IndirectMap(m map[string]int) int { // want IndirectMap:"uses LeafMap"
	return dep2.LeafMap(m) // want `uses .*dep2\.LeafMap which`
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
