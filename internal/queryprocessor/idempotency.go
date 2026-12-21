package queryprocessor

import (
	"crypto/sha256"
	"time"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
)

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
	record   []byte
	kind     idempotency.RecordKind
	fence    fencetoken.Digest
	replaced int64
	size     int64
	replayed bool
}

type keyGetter interface {
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
}

func (p *Processor) recorded(tx keyGetter, b batchRun) (bool, error) {
	k := b.key
	if k == nil {
		return false, nil
	}
	done, err := lookupIdempotency(tx, p.adj, k)
	if (done || err != nil) && b.runs > 0 {
		p.countConflict(kindBatch, b.limited)
	}
	return done, err
}

func lookupIdempotency(tx keyGetter, clock ClockSource, k *keyOfBatch) (bool, error) {
	value, found, err := tx.Get(nil, k.record)
	if err != nil || !found {
		k.replaced = 0
		return false, err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return false, err
	}
	if !r.Valid(clock.LeaderTime()) {
		k.replaced = int64(len(k.record) + len(value))
		return false, nil
	}
	if r.Kind != k.kind || r.Hash != k.Hash {
		return true, idempotency.KeyReused(r, k.kind)
	}
	k.replayed = true
	return true, k.Replay(r.Response)
}
