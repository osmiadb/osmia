package queryprocessor

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

var (
	// errKeyedReadOnlyBatch rejects a data batch with an idempotency key when
	// every statement is SELECT or EXPLAIN of a SELECT.
	errKeyedReadOnlyBatch = dberr.New(reasons.InvalidRequest, "the batch has an idempotency key, and every statement only reads (SELECT or EXPLAIN of a SELECT); a transaction that commits nothing has no record to replay, so set read_only or leave out idempotency_key")
	// errKeyedExplainBatch rejects a data batch with an idempotency key when
	// every statement belongs to the query class (SELECT or EXPLAIN) and at
	// least one is EXPLAIN of a non-SELECT statement, which read_only rejects.
	errKeyedExplainBatch = dberr.New(reasons.InvalidRequest, "the batch has an idempotency key, and every statement only reads (SELECT or EXPLAIN), including EXPLAIN of a non-SELECT statement; a transaction that commits nothing has no record to replay, so send EXPLAIN with Query or leave out idempotency_key")
)

// keyedQueryOnlyError returns INVALID_REQUEST when every parsed statement
// belongs to the query class (SELECT or EXPLAIN), and nil otherwise. It
// reuses isReadOnlyStatement so batches with EXPLAIN of a non-SELECT
// statement point callers to Query instead of read_only.
func keyedQueryOnlyError(parsed []*syntax.Parsed) error {
	if len(parsed) == 0 {
		return nil
	}
	allReadOnly := true
	for _, ps := range parsed {
		if ps.Statement.Kind().Class() != statements.Select.Class() {
			return nil
		}
		if !isReadOnlyStatement(ps) {
			allReadOnly = false
		}
	}
	if allReadOnly {
		return errKeyedReadOnlyBatch
	}
	return errKeyedExplainBatch
}

// Idempotency is the idempotency key of a batch, and what the record of the
// key holds of the request and of its response.
type Idempotency struct {
	// Key is the idempotency key of the request, which the server checked.
	Key string
	// TTL is the time from the commit for which the record is valid.
	TTL time.Duration
	// Hash is the hash of the request without its tag.
	Hash [sha256.Size]byte
	// Response returns the bytes of the response of the batch.
	Response func() ([]byte, error)
	// Replay receives the first response of a valid record with the same hash.
	Replay func(response []byte) error
}

// keyOfBatch is the idempotency key state of a batch run.
type keyOfBatch struct {
	Idempotency
	record    []byte
	kind      idempotency.RecordKind
	fence     fencetoken.Digest
	privBytes []byte
	replaced  int64
	size      int64
	replayed  bool
}

type keyGetter interface {
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	Lookup(key []byte) (value []byte, found bool, err error)
	Tenant() tenant.Key
}

// replayPeek is the sealed result of inspecting a batch idempotency key
// without recording an OCC read.
type replayPeek interface{ replayPeek() }

type peekNone struct{}

type peekExpired struct{ rawLen int }

type peekValid struct {
	record      idempotency.Record
	rawLen      int
	sameRequest bool
	fenceAllows bool
	auth        interactive.ReplayAuthOutcome
}

func (peekNone) replayPeek()    {}
func (peekExpired) replayPeek() {}
func (peekValid) replayPeek()   {}

func (p *Processor) peekIdempotency(ctx context.Context, tx keyGetter, b batchRun, snapCatalog logentry.LSN, fenceAllowsFn func(idempotency.Record) bool) (replayPeek, error) {
	k := b.key
	if k == nil {
		return peekNone{}, nil
	}
	value, found, err := tx.Lookup(k.record)
	if err != nil || !found {
		return peekNone{}, err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return peekNone{}, err
	}
	rawLen := len(k.record) + len(value)
	if !r.Valid(p.adj.LeaderTime()) {
		return peekExpired{rawLen: rawLen}, nil
	}
	sameReq := r.Kind == k.kind && r.Hash == k.Hash
	fenceAllows := true
	if fenceAllowsFn != nil {
		fenceAllows = fenceAllowsFn(r)
	}
	authOut, err := p.auth.checkReplayAuth(ctx, b.auth.principal(), tx.Tenant(), b.hasDDL, snapCatalog, r)
	if err != nil {
		return nil, err
	}
	return peekValid{
		record:      r,
		rawLen:      rawLen,
		sameRequest: sameReq,
		fenceAllows: fenceAllows,
		auth:        authOut,
	}, nil
}

func (p *Processor) replayPeeked(ctx context.Context, tx *txn.Tx, b *batchRun, pk peekValid) (wm string, done bool, err error) {
	if b.hasDDL && batchHasDropCascade(b.parsed) {
		snapCatalog := tx.CatalogVersion()
		if err := tx.Close(); err != nil {
			return "", true, err
		}
		if err := p.router.AwaitJobStopBarrier(ctx, StopAllJobs{}, snapCatalog); err != nil {
			return "", true, err
		}
	}
	if !b.hasDDL {
		wm, err = encodeReplayWatermark(p.router, b.req.Tenant(), pk.record.CommitPos)
		if err != nil {
			return "", false, err
		}
	}
	if b.runs > 0 {
		p.countConflict(kindBatch, b.limited, nil)
	}
	b.tenant.markReplayed()
	b.key.replayed = true
	return wm, true, b.key.Replay(pk.record.Response)
}
