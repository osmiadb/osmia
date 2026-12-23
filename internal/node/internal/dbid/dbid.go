// Package dbid owns the node's immutable DatabaseID loaded from or persisted
// to Meta's 0x24 database_id key.
//
// Invariants:
//   - All fields of Store are unexported; mu guards id across LoadOrInit and
//     Get.
//   - LoadOrInit closes view before committing a newly generated ID and never
//     holds mu across view reads or WAL commits.
//   - Corrupt persisted bytes fail with diskerr.ErrDataCorrupted and leave Get
//     unset.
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

// Committer supplies the Meta leader and apply-wait callbacks used when
// persisting a newly generated DatabaseID.
type Committer struct {
	Leading   func() (shardcommit.Leader, error)
	Committed func(ctx context.Context, ans commitrequest.Answer) error
}

// Store holds the immutable DatabaseID once loaded or initialized on Meta.
// Every field is unexported.
type Store struct {
	mu sync.Mutex
	id opt.Val[ids.DatabaseID]
}

// New returns an empty Store with no DatabaseID loaded yet.
func New() *Store { return &Store{} }

// Get returns the loaded or initialized DatabaseID, or None before LoadOrInit
// succeeds.
func (s *Store) Get() opt.Val[ids.DatabaseID] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.id
}

// LoadOrInit reads keyspace.DatabaseIdKey from view (always closing view), or
// generates and commits a new random DatabaseID via committer when absent, and
// stores the resulting ID for subsequent Get calls.
func (s *Store) LoadOrInit(ctx context.Context, view View, committer Committer) (ids.DatabaseID, error) {
	key := keyspace.DatabaseIdKey()
	val, found, gerr := view.Get(key)
	catVer := view.CatalogVersion()
	lsn := view.LSN()
	gerr = errors.Join(gerr, view.Close())
	if gerr != nil {
		return ids.DatabaseID{}, gerr
	}
	var id ids.DatabaseID
	if found {
		var err error
		id, err = ids.DatabaseIDFromBytes(val)
		if err != nil {
			return ids.DatabaseID{}, diskerr.Corrupted(fmt.Errorf("decode database ID from meta: %w", err))
		}
	} else {
		var err error
		id, err = ids.NewDatabaseID(rand.Reader)
		if err != nil {
			return ids.DatabaseID{}, fmt.Errorf("create initial database ID: %w", err)
		}
		raw := id.Bytes()
		unexpected := func(ans commitrequest.Answer) error {
			if ans.Err != nil {
				return ans.Err
			}
			return fmt.Errorf("persist initial database ID got answer %d", ans.Kind)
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
			return ids.DatabaseID{}, err
		}
	}
	s.mu.Lock()
	s.id = opt.Some(id)
	s.mu.Unlock()
	return id, nil
}
