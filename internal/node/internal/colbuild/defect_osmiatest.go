//go:build osmiatest

package colbuild

import (
	"bytes"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

const (
	// defectSealDropsARow leaves the first row of each tenant out of a seal.
	defectSealDropsARow = "cpart_seal_drops_a_row"
	// defectNonDeterministicBytes writes the count of the seals of the
	// process as the size of each row.
	defectNonDeterministicBytes = "cpart_non_deterministic_bytes"
)

var sealCount atomic.Uint32

func sealDefects(fill statemachine.RowFill) statemachine.RowFill {
	seq := sealCount.Add(1)
	var last []byte
	seen := false
	return func(r *colpart.Row, key, value []byte) (bool, error) {
		first := !seen || !bytes.Equal(last, r.EncTenant)
		seen = true
		last = append(last[:0], r.EncTenant...)
		if first && defectOn(defectSealDropsARow) {
			return false, nil
		}
		keep, err := fill(r, key, value)
		if defectOn(defectNonDeterministicBytes) {
			r.KVBytes = seq
		}
		return keep, err
	}
}
