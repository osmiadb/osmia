//go:build osmiatest

package node

import (
	"bytes"
	"slices"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// defectAlterRewritesRows makes the sync of a change of the definition of a
// standard table write each row of the table again, as a change that
// rewrote the existing rows would.
const defectAlterRewritesRows = "alter_table_rewrites_rows"

// rewrittenRows returns a put of each row that the state of sh holds of each
// standard table whose definition, which sh has, mutations change, when the
// defect switch defectAlterRewritesRows is on, and nothing otherwise.
func rewrittenRows(sh *shardUnit, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
	if !defectOn(defectAlterRewritesRows) {
		return nil, nil
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return nil, err
	}
	out, err := rowPuts(v, mutations)
	if cerr := v.Close(); err == nil {
		err = cerr
	}
	return out, err
}

// rowPuts returns a put of each row that v holds of each standard table
// whose definition, which v has, mutations change.
func rowPuts(v *statemachine.View, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
	var out []logentry.Mutation
	for _, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(put.Key)
		if err != nil {
			return nil, err
		}
		d, err := catalog.DecodeDescriptor(id, put.Value)
		if err != nil {
			return nil, err
		}
		if _, ok := d.(*catalog.Table); !ok {
			continue
		}
		if _, found, err := v.Get(put.Key); err != nil || !found {
			if err != nil {
				return nil, err
			}
			continue
		}
		span := tablekey.TableRowGroupSpan(id)
		if err := v.Scan(span.Start, span.End, func(key, value []byte) error {
			out = append(out, logentry.TablePut{Key: bytes.Clone(key), Value: bytes.Clone(value)})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// reverseBatch puts the entries and the events of b in the reverse order of
// their group, as a send with defectReordersGroupEvents does.
func reverseBatch(b *outboxBatch) {
	slices.Reverse(b.entries)
	slices.Reverse(b.events)
}

// The defect switches of a seal.
const (
	// defectSealDropsARow leaves the first row of each tenant out of a
	// seal.
	defectSealDropsARow = "cpart_seal_drops_a_row"
	// defectNonDeterministicBytes writes the count of the seals of the
	// process as the size of each row.
	defectNonDeterministicBytes = "cpart_non_deterministic_bytes"
)

// sealCount counts the seals of the process, for the defect
// defectNonDeterministicBytes.
var sealCount atomic.Uint32

// sealDefects returns fill with the defect switches of a seal:
// defectSealDropsARow leaves out the first row of each tenant, and
// defectNonDeterministicBytes writes the count of the seals as the size of
// each row.
func sealDefects(fill statemachine.RowFill) statemachine.RowFill {
	seq := sealCount.Add(1)
	var last []byte
	seen := false
	return func(r *columnar.Row, key, value []byte) (bool, error) {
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
