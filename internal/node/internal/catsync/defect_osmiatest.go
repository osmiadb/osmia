//go:build osmiatest

package catsync

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// defectAlterRewritesRows makes the sync of a change of the definition of a
// standard table write each row of the table again.
const defectAlterRewritesRows = "alter_table_rewrites_rows"

func rewrittenRows(sh Shard, mutations []logentry.Mutation) ([]logentry.Mutation, error) {
	if !defectOn(defectAlterRewritesRows) {
		return nil, nil
	}
	v, err := sh.View()
	if err != nil {
		return nil, err
	}
	out, err := rowPuts(v, mutations)
	err = errors.Join(err, v.Close())
	return out, err
}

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
		kind, err := catalog.PeekDescriptorKind(put.Value)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		if kind != catalog.KindTable {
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
