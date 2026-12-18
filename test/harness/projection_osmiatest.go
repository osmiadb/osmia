//go:build osmiatest

package harness

import (
	"errors"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// shardState returns the state of the shard sid that m holds, as
// shardStateView does with a View of m.
func shardState(sid ids.ShardID, m *statemachine.Machine) (st check.State, vs []history.Violation, corrupted bool, err error) {
	v, err := m.Views().View()
	if err != nil {
		return check.State{}, nil, false, err
	}
	st, vs, corrupted, err = shardStateView(sid, v)
	if cerr := v.Close(); cerr != nil {
		return check.State{}, nil, corrupted, errors.Join(err, cerr)
	}
	return st, vs, corrupted, err
}
