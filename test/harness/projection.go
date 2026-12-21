package harness

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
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

// shardStateView returns the state of the shard sid at v, and the
// violations that node.VerifyView finds in the projection of the state: a
// .cpart file or a row that fails a check of its bytes (CL-3), and
// projected tuples of the files that are not those of the rows (CL-1).
// corrupted says that the check found corrupted data, which stops the
// Machine of v. v stays open.
func shardStateView(sid ids.ShardID, v *statemachine.View) (check.State, []history.Violation, bool, error) {
	c, verr := node.VerifyView(v)
	if errors.Is(verr, diskerr.ErrDataCorrupted) {
		// The View still reads its logical state after the stop.
		l, err := v.Digest()
		return check.State{LSN: v.LSN(), Digest: l}, []history.Violation{{
			Check:     history.CheckNameColumnar,
			Invariant: "CL-3",
			Message:   fmt.Sprintf("shard %q: the check of the state at LSN %d found corrupted data: %v", sid, v.LSN(), verr),
		}}, true, err
	}
	if verr != nil {
		return check.State{}, nil, false, verr
	}
	st := check.State{LSN: c.LSN, Digest: c.Logical}
	if p := c.Projection; !p.Match() {
		return st, []history.Violation{{
			Check:     history.CheckNameColumnar,
			Invariant: "CL-1",
			Message: fmt.Sprintf("shard %q: at LSN %d the %d projected tuples of the rows that a reader reads from the %d .cpart files have the sum %x, and the %d projected tuples of the rows of the KV Store that the reader takes from the files have the sum %x",
				sid, c.LSN, p.CpartRows, p.Files, p.Cpart.Sum(), p.KVRows, p.KVSealed.Sum()),
		}}, false, nil
	}
	return st, nil, false, nil
}

// closeChecked closes m. corrupted says that the check of its state
// (shardStateView) found corrupted data, which stopped m and which a
// violation reports: the close then returns that stop, and closeChecked
// returns the other errors of the close.
func closeChecked(m interface{ Close() error }, corrupted bool) error {
	err := m.Close()
	if !corrupted {
		return err
	}
	return withoutCorruption(err)
}

type multiUnwrapper interface{ Unwrap() []error }

// withoutCorruption returns err without its parts that are
// diskerr.ErrDataCorrupted. It splits the errors that join others.
func withoutCorruption(err error) error {
	if err == nil {
		return nil
	}
	if j, ok := err.(multiUnwrapper); ok {
		var rest []error
		for _, e := range j.Unwrap() {
			if e = withoutCorruption(e); e != nil {
				rest = append(rest, e)
			}
		}
		return errors.Join(rest...)
	}
	if errors.Is(err, diskerr.ErrDataCorrupted) {
		return nil
	}
	return err
}
