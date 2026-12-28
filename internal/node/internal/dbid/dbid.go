// Package dbid owns the node's DatabaseHistory loaded from or persisted to
// Meta's 40-byte 0x24 database_id key.
//
// Invariants:
//   - All fields of Store are unexported; mu guards id across LoadOrInit and
//     Get.
//   - A database exists on the node when Meta carries database_id (0x24).
//   - LoadOrInit closes view before committing a newly generated identity and
//     never holds mu across view reads or WAL commits.
//   - Corrupt persisted bytes (including any length other than 40 bytes or any
//     zero component) fail with diskerr.ErrDataCorrupted and leave Get unset.
package dbid

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
)

// View provides the read snapshot of Meta needed to load or initialize
// database_id.
type View interface {
	Get(key []byte) ([]byte, bool, error)
	CatalogVersion() logentry.LSN
	LSN() logentry.LSN
	Close() error
}

// Committer supplies the identity source, Meta leader, and apply-wait
// callbacks used when persisting a new DatabaseHistory.
type Committer struct {
	// NewID returns the identity for a database that has none in Meta.
	NewID     func(ctx context.Context) (ids.DatabaseHistory, error)
	Leading   func() (shardcommit.Leader, error)
	Committed func(ctx context.Context, ans commitrequest.Answer) error
}

// Random returns a new random DatabaseHistory with history number 1.
func Random(context.Context) (ids.DatabaseHistory, error) {
	dbID, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		return ids.DatabaseHistory{}, fmt.Errorf("create initial database ID: %w", err)
	}
	histID, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		return ids.DatabaseHistory{}, fmt.Errorf("create initial history ID: %w", err)
	}
	id, err := ids.NewDatabaseHistory(dbID, 1, histID)
	if err != nil {
		return ids.DatabaseHistory{}, fmt.Errorf("create initial database history: %w", err)
	}
	return id, nil
}

// Store holds the DatabaseHistory once loaded or initialized on Meta. Every
// field is unexported.
type Store struct {
	mu sync.Mutex
	id opt.Val[ids.DatabaseHistory]
}

// New returns an empty Store with no DatabaseHistory loaded yet.
func New() *Store { return &Store{} }

// Get returns the loaded or initialized DatabaseHistory, or None before
// LoadOrInit succeeds.
func (s *Store) Get() opt.Val[ids.DatabaseHistory] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id
}

// LoadOrInit reads keyspace.DatabaseIdKey from view (always closing view), or
// obtains and commits a new DatabaseHistory via committer.NewID and committer
// when absent, and stores the resulting identity for subsequent Get calls.
func (s *Store) LoadOrInit(ctx context.Context, view View, committer Committer) (ids.DatabaseHistory, error) {
	key := keyspace.DatabaseIdKey()
	val, found, gerr := view.Get(key)
	catVer := view.CatalogVersion()
	lsn := view.LSN()
	gerr = errors.Join(gerr, view.Close())
	if gerr != nil {
		return ids.DatabaseHistory{}, gerr
	}
	var id ids.DatabaseHistory
	if found {
		var err error
		id, err = ids.DatabaseHistoryFromBytes(val)
		if err != nil {
			return ids.DatabaseHistory{}, diskerr.Corrupted(fmt.Errorf("decode database history from meta: %w", err))
		}
	} else {
		if committer.NewID == nil {
			return ids.DatabaseHistory{}, errors.New("create initial database history: identity source is nil")
		}
		var err error
		id, err = committer.NewID(ctx)
		if err != nil {
			return ids.DatabaseHistory{}, err
		}
		if err := id.Validate(); err != nil {
			return ids.DatabaseHistory{}, fmt.Errorf("create initial database history: %w", err)
		}
		raw := id.Bytes()
		unexpected := func(ans commitrequest.Answer) error {
			if ans.Err != nil {
				return ans.Err
			}
			return fmt.Errorf("persist initial database history got answer %d", ans.Kind)
		}
		if _, err := (shardcommit.Committer{
			Leading: committer.Leading,
			Build: func(context.Context) (commitrequest.Request, error) {
				return commitrequest.Request{
					Snapshot:           lsn,
					Reads:              []commitrequest.Range{commitrequest.Point(key)},
					Writes:             []commitrequest.Range{commitrequest.Point(key)},
					Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: raw[:]}},
					BaseCatalogVersion: ids.CatalogVersion(catVer),
					DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
				}, nil
			},
			Committed:    committer.Committed,
			Unknown:      shardcommit.UnknownErr,
			BeforeCommit: nil,
		}).CommitOnce(ctx, shardcommit.SingleShot{
			OnAborted:    unexpected,
			OnBuildAgain: func(_ context.Context, ans commitrequest.Answer) error { return unexpected(ans) },
		}); err != nil {
			return ids.DatabaseHistory{}, err
		}
	}
	s.mu.Lock()
	s.id = opt.Some(id)
	s.mu.Unlock()
	return id, nil
}
