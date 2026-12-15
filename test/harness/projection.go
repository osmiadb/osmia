package harness

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The harness reads the state of each shard that a server kept on its disk
// through node.VerifyView, the check of the state of the node: it reads
// each live .cpart file from the disk again and checks its SHA-256 and the
// checksum of each part, and it checks that the projected tuples of the
// rows that a reader reads from the files are those of the rows of the KV
// Store that the reader takes from the files. The digest of the state is
// the logical digest of the check, which skips the projection, so a state
// with its .cpart files has the digest of the replay of its committed
// entries from the empty state, which has none.

// shardState returns the state of the shard sid that m holds, and the
// violations that node.VerifyView finds in the projection of the state: a
// .cpart file or a row that fails a check of its bytes (CL-3), and
// projected tuples of the files that are not those of the rows (CL-1).
func shardState(sid string, m *statemachine.Machine) (check.State, []history.Violation, error) {
	v, err := m.Views().View()
	if err != nil {
		return check.State{}, nil, err
	}
	c, verr := node.VerifyView(v)
	if errors.Is(verr, diskerr.ErrDataCorrupted) {
		// The Columnar Store stops the Machine when it finds a corrupted
		// file, and the View still reads its logical state.
		l, err := v.Digest()
		err = errors.Join(err, v.Close())
		return check.State{LSN: v.LSN(), Digest: l}, []history.Violation{{
			Check:     history.CheckNameColumnar,
			Invariant: "CL-3",
			Message:   fmt.Sprintf("shard %q: the check of the state at LSN %d found corrupted data: %v", sid, v.LSN(), verr),
		}}, err
	}
	if err := v.Close(); err != nil {
		return check.State{}, nil, errors.Join(verr, err)
	}
	if verr != nil {
		return check.State{}, nil, verr
	}
	st := check.State{LSN: c.LSN, Digest: c.Logical}
	if p := c.Projection; !p.Match() {
		return st, []history.Violation{{
			Check:     history.CheckNameColumnar,
			Invariant: "CL-1",
			Message: fmt.Sprintf("shard %q: at LSN %d the %d projected tuples of the rows that a reader reads from the %d .cpart files have the sum %x, and the %d projected tuples of the rows of the KV Store that the reader takes from the files have the sum %x",
				sid, c.LSN, p.CpartRows, p.Files, p.Cpart.Sum(), p.KVRows, p.KVSealed.Sum()),
		}}, nil
	}
	return st, nil, nil
}

// closeChecked closes m after shardState returned the violations vs of
// its state. When the check found a corrupted .cpart file, the Columnar
// Store stopped m, and the close returns that stop, which vs reports.
func closeChecked(m *check.Machine, vs []history.Violation) error {
	err := m.Close()
	if len(vs) > 0 && errors.Is(err, diskerr.ErrDataCorrupted) {
		return nil
	}
	return err
}
