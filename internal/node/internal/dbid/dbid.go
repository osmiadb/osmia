// Package dbid owns the node's DatabaseHistory and stamp SigningKey loaded from
// or persisted to Meta's 40-byte 0x24 database_id and 32-byte 0x2d
// stamp_signing_key keys.
//
// Invariants:
//   - All fields of Store are unexported; mu guards identity across
//     LoadOrInit, Get, SignStamp, and VerifyStamp.
//   - Store holds no View field and SignStamp/VerifyStamp accept no View
//     parameter, guaranteeing zero Meta KV reads when signing or verifying.
//   - A valid database carries both database_id (0x24) and stamp_signing_key
//     (0x2d); having only one or corrupt bytes in either fails with
//     diskerr.ErrDataCorrupted and leaves Get unset.
//   - LoadOrInit closes view before committing a newly generated pair and never
//     holds mu across view reads or WAL commits.
package dbid

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
)

// View provides the read snapshot of Meta needed to load or initialize
// database_id and stamp_signing_key.
type View interface {
	Get(key []byte) ([]byte, bool, error)
	CatalogVersion() logentry.LSN
	LSN() logentry.LSN
	Close() error
}

// Committer supplies the identity and signing-key sources, Meta leader, and
// apply-wait callbacks used when persisting a new DatabaseHistory and
// SigningKey pair.
type Committer struct {
	// NewID returns the identity for a database that has none in Meta.
	NewID func(ctx context.Context) (ids.DatabaseHistory, error)
	// NewSigningKey returns the stamp signing key for a database that has none
	// in Meta.
	NewSigningKey func(ctx context.Context) (stamp.SigningKey, error)
	Leading       func() (shardcommit.Leader, error)
	Committed     func(ctx context.Context, ans commitrequest.Answer) error
}

// Random returns a new random DatabaseHistory with history number 1.
func Random(context.Context) (ids.DatabaseHistory, error) {
	return ids.NewInitialDatabaseHistory(rand.Reader)
}

// RandomSigningKey returns a new non-zero 32-byte SigningKey from crypto/rand.
func RandomSigningKey(context.Context) (stamp.SigningKey, error) {
	return stamp.GenerateSigningKey(rand.Reader, opt.None[stamp.SigningKey]())
}

// Store holds the bound DatabaseHistory and stamp SigningKey once loaded or
// initialized on Meta. Every field is unexported and no View is retained.
type Store struct {
	mu       sync.Mutex
	identity opt.Val[stamp.Identity]
}

// New returns an empty Store with no DatabaseHistory or SigningKey loaded yet.
func New() *Store { return &Store{} }

// Get returns the loaded or initialized DatabaseHistory, or None before
// LoadOrInit succeeds.
func (s *Store) Get() opt.Val[ids.DatabaseHistory] {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id, ok := s.identity.Get(); ok {
		return opt.Some(id.History())
	}
	return opt.None[ids.DatabaseHistory]()
}

// SignStamp encodes and signs st under the cached Identity without reading
// Meta KV.
func (s *Store) SignStamp(st ids.Stamp) (string, error) {
	s.mu.Lock()
	idOpt := s.identity
	s.mu.Unlock()
	id, ok := idOpt.Get()
	if !ok {
		return "", errors.New("sign stamp: database identity and signing key are not loaded")
	}
	return id.Sign(st)
}

// VerifyStamp verifies p against the cached Identity (returning
// WATERMARK_INVALID on history mismatch and INVALID_VALUE on invalid format or
// signature mismatch) without reading Meta KV.
func (s *Store) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	s.mu.Lock()
	idOpt := s.identity
	s.mu.Unlock()
	id, ok := idOpt.Get()
	if !ok {
		return 0, errors.New("verify stamp: database identity and signing key are not loaded")
	}
	st, err := id.Verify(p)
	switch {
	case err == nil:
		return st, nil
	case errors.Is(err, stamp.ErrHistoryMismatch):
		return 0, dberr.New(reasons.WatermarkInvalid, "stamp database history does not match this database")
	case errors.Is(err, stamp.ErrInvalidStamp):
		return 0, dberr.New(reasons.InvalidValue, "stamp token is invalid")
	case errors.Is(err, stamp.ErrSignatureMismatch):
		return 0, dberr.New(reasons.InvalidValue, "stamp signature is invalid")
	default:
		return 0, err
	}
}

// LoadOrInit reads keyspace.DatabaseIdKey and keyspace.StampSigningKeyKey from
// view (always closing view), or obtains and commits a new pair atomically in
// one Meta entry when both are absent, and caches both for Get, SignStamp, and
// VerifyStamp.
func (s *Store) LoadOrInit(ctx context.Context, view View, committer Committer) (ids.DatabaseHistory, error) {
	idKey := keyspace.DatabaseIdKey()
	idVal, idFound, idErr := view.Get(idKey)
	sigKey := keyspace.StampSigningKeyKey()
	sigVal, sigFound, sigErr := view.Get(sigKey)
	catVer := view.CatalogVersion()
	lsn := view.LSN()
	gerr := errors.Join(idErr, sigErr, view.Close())
	if gerr != nil {
		return ids.DatabaseHistory{}, gerr
	}
	var (
		id    ids.DatabaseHistory
		sk    stamp.SigningKey
		ident stamp.Identity
	)
	switch {
	case idFound && sigFound:
		var err error
		id, err = ids.DatabaseHistoryFromBytes(idVal)
		if err != nil {
			return ids.DatabaseHistory{}, diskerr.Corrupted(fmt.Errorf("decode database history from meta: %w", err))
		}
		sk, err = stamp.DecodeSigningKey(sigVal)
		if err != nil {
			return ids.DatabaseHistory{}, diskerr.Corrupted(fmt.Errorf("decode stamp signing key from meta: %w", err))
		}
		ident, err = stamp.NewIdentity(id, sk)
		if err != nil {
			return ids.DatabaseHistory{}, diskerr.Corrupted(fmt.Errorf("build stamp identity from meta: %w", err))
		}
	case idFound:
		return ids.DatabaseHistory{}, diskerr.Corrupted(errors.New("meta has database_id without stamp_signing_key"))
	case sigFound:
		return ids.DatabaseHistory{}, diskerr.Corrupted(errors.New("meta has stamp_signing_key without database_id"))
	default:
		if committer.NewID == nil {
			return ids.DatabaseHistory{}, errors.New("create initial database history: identity source is nil")
		}
		if committer.NewSigningKey == nil {
			return ids.DatabaseHistory{}, errors.New("create initial database history: signing key source is nil")
		}
		var err error
		id, err = committer.NewID(ctx)
		if err != nil {
			return ids.DatabaseHistory{}, err
		}
		sk, err = committer.NewSigningKey(ctx)
		if err != nil {
			return ids.DatabaseHistory{}, err
		}
		ident, err = stamp.NewIdentity(id, sk)
		if err != nil {
			return ids.DatabaseHistory{}, fmt.Errorf("create initial database history: %w", err)
		}
		rawKey := sk.Bytes()
		rawID := id.Bytes()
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
					Snapshot: lsn,
					Reads:    []commitrequest.Range{commitrequest.Point(idKey), commitrequest.Point(sigKey)},
					Writes:   []commitrequest.Range{commitrequest.Point(idKey), commitrequest.Point(sigKey)},
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: idKey, Value: rawID[:]},
						logentry.TablePut{Key: sigKey, Value: rawKey[:]},
					},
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
	s.identity = opt.Some(ident)
	s.mu.Unlock()
	return id, nil
}
