package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Idempotency is the idempotency key of a batch, and what the record of the
// key holds of the request and of its response.
type Idempotency struct {
	// Key is the idempotency key of the request, which the server checked.
	Key string
	// TTL is the time from the commit for which the record is valid.
	TTL time.Duration
	// Hash is the hash of the request without its tag. A request with the
	// same key is the same request when it has the same hash.
	Hash [sha256.Size]byte
	// Response returns the bytes of the response of the batch. ExecuteTx
	// calls it after fit, before the commit, and records the bytes as the
	// first response.
	Response func() ([]byte, error)
	// Replay receives the first response of a valid record of the key with
	// the same hash. ExecuteTx then runs no statement, and returns no
	// result.
	Replay func(response []byte) error
}

// The record of an idempotency key is the value at the key of the kind
// idempotency_key with the tenant ID of the transaction and the key that the
// client sent. Its bytes are, in order:
//
//   - 1 byte, the kind of the RPC whose request wrote it:
//     recordOfExecuteTx, recordOfTransaction, or recordOfExecuteCatalogTx,
//     with recordFencedBit when the request had a fence_token.
//   - 32 bytes, only with recordFencedBit: the SHA-256 digest of the
//     fence_token of the request.
//   - 32 bytes, the SHA-256 hash of the request without its tag. For an
//     interactive transaction, it is the hash of its BeginTx without its
//     tag, because its statements are not compared.
//   - 8 bytes, the commit time, in nanoseconds since the Unix epoch, in
//     big-endian order. It is the leader time of the entry of the commit.
//   - 8 bytes, the expiry time: the commit time plus the TTL, in the same
//     encoding.
//   - the rest, the first response in Protobuf: an ExecuteTxResponse, a
//     CommitTxResult, or an ExecuteCatalogTxResponse, without replayed.
//
// The commit of the transaction writes the record with a mark, in the same
// entry as its other writes, so the Adjudicator fills the two times. A
// record is valid while the leader time is before its expiry time.
//
// A request with a key whose valid record another kind of RPC wrote fails
// with IDEMPOTENCY_KEY_REUSED: a record replays only to the kind of RPC
// that wrote it.
//
// The digest of the fence_token lets a request with the token replay its
// record after the tenant was unfenced, when the fence would refuse it
// otherwise (fences.go).
const (
	recordOfExecuteTx        byte = 1
	recordOfTransaction      byte = 2
	recordOfExecuteCatalogTx byte = 3

	recordFencedBit byte = 0x80
)

// recordHeader is the size of a record without recordFencedBit before its
// response, and recordFenceBytes the size of the digest of the fence_token
// of a record with it.
const (
	recordHeader     = 1 + sha256.Size + 2*commitrequest.LeaderTimeBytes
	recordFenceBytes = sha256.Size
)

// record is a decoded record of an idempotency key.
type record struct {
	kind byte
	// fenced is true when the request had a fence_token, and fence is then
	// the digest of the token.
	fenced    bool
	fence     [sha256.Size]byte
	hash      [sha256.Size]byte
	committed time.Time
	expires   time.Time
	response  []byte
}

// decodeRecord returns the record that value encodes. The record keeps a
// part of value.
func decodeRecord(value []byte) (record, error) {
	if len(value) == 0 {
		return record{}, errors.New("decode the record of an idempotency key: the value is empty")
	}
	r := record{kind: value[0] &^ recordFencedBit, fenced: value[0]&recordFencedBit != 0}
	header := recordHeader
	if r.fenced {
		header += recordFenceBytes
	}
	if len(value) < header {
		return record{}, fmt.Errorf("decode the record of an idempotency key: the value has %d bytes, fewer than the %d bytes before the response", len(value), header)
	}
	if r.kind != recordOfExecuteTx && r.kind != recordOfTransaction && r.kind != recordOfExecuteCatalogTx {
		return record{}, fmt.Errorf("decode the record of an idempotency key: the record has the kind %d, which no transaction writes", r.kind)
	}
	at := 1
	if r.fenced {
		copy(r.fence[:], value[at:])
		at += recordFenceBytes
	}
	copy(r.hash[:], value[at:])
	at += sha256.Size
	r.committed = commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(value[at:]))
	r.expires = commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(value[at+commitrequest.LeaderTimeBytes:]))
	r.response = value[header:]
	return r, nil
}

// fencedBy reports whether a request with the fence_token whose digest is
// token wrote r.
func (r record) fencedBy(token fencetoken.Digest) bool {
	return r.fenced && token.Has() && r.fence == token.Sum()
}

// valid reports whether r is valid at the leader time now. With the defect
// defectRecordIgnored, no record is valid.
func (r record) valid(now time.Time) bool {
	if defectOn(defectRecordIgnored) {
		return false
	}
	return now.Before(r.expires)
}

// recordKey returns the key of the record of the idempotency key name of the
// transactions with the tenant ID tn.
func recordKey(tn tenant.Key, name string) ([]byte, error) {
	kt := keyspace.NoTenant()
	if s, ok := tn.Get(); ok {
		kt = keyspace.ForTenant(ids.TenantTypeID(tn.TypeID()), s)
	}
	prefix, err := keyspace.IdempotencyKeyPrefix(kt)
	if err != nil {
		return nil, err
	}
	return append(prefix, name...), nil
}

// recordMark returns the mark that writes at key the record of a transaction
// of the kind kind, whose request has the hash hash and the fence_token
// whose digest is fence, with the TTL ttl and the first response response.
func recordMark(key []byte, kind byte, fence fencetoken.Digest, hash [sha256.Size]byte, ttl time.Duration, response []byte) commitrequest.Mark {
	prefix := make([]byte, 0, 1+recordFenceBytes+sha256.Size)
	if fence.Has() {
		sum := fence.Sum()
		prefix = append(append(prefix, kind|recordFencedBit), sum[:]...)
	} else {
		prefix = append(prefix, kind)
	}
	prefix = append(prefix, hash[:]...)
	return commitrequest.Mark{Key: key, Prefix: prefix, Value: commitrequest.LeaderTime, Plus: []uint64{uint64(ttl)}, Suffix: response}
}

// recordSize returns the size of the record of a key key with the response
// response, of a request with the fence_token whose digest is fence: the
// bytes of its key and of its value.
func recordSize(key, response []byte, fence fencetoken.Digest) int64 {
	n := len(key) + recordHeader + len(response)
	if fence.Has() {
		n += recordFenceBytes
	}
	return int64(n)
}

// keyOfBatch is the idempotency key of a batch that ExecuteTx runs.
type keyOfBatch struct {
	Idempotency
	// record is the key of the record.
	record []byte
	// kind is the record kind of the RPC of the batch.
	kind byte
	// fence is the digest of the fence_token of the batch.
	fence fencetoken.Digest
	// replaced is the size of the expired record that the last run read at
	// the key, or 0 when it read none.
	replaced int64
	// size is the size of the record that the last run wrote.
	size int64
	// replayed is true when a run found the valid record of the same
	// request, and gave its response to Replay.
	replayed bool
}

// recorded reads the record of the key of the batch b in tx, as a read of
// tx, so that the commit of tx conflicts with a commit of the same key after
// its snapshot. It reports true when the record is valid: then it gave the
// first response to Replay when the record holds the same request, and it
// fails with IDEMPOTENCY_KEY_REUSED when the record holds another one. A run
// after a conflict that ends there counts the conflict. It reports false
// when b has no key, or the key has no valid record, and the batch runs.
func (p *Processor) recorded(tx *txn.Tx, b batchRun) (bool, error) {
	k := b.key
	if k == nil {
		return false, nil
	}
	done, err := p.lookup(tx, k)
	if (done || err != nil) && b.runs > 0 {
		p.countConflict(kindBatch, b.limited)
	}
	return done, err
}

// lookup is recorded for the key k.
func (p *Processor) lookup(tx *txn.Tx, k *keyOfBatch) (bool, error) {
	value, found, err := tx.Get(nil, k.record)
	if err != nil || !found {
		k.replaced = 0
		return false, err
	}
	r, err := decodeRecord(value)
	if err != nil {
		return false, err
	}
	if now := p.adj.LeaderTime(); !r.valid(now) {
		k.replaced = int64(len(k.record) + len(value))
		return false, nil
	}
	if r.kind != k.kind || r.hash != k.Hash {
		return true, keyReused(r, k.kind)
	}
	k.replayed = true
	return true, k.Replay(r.response)
}

// keyReused returns the IDEMPOTENCY_KEY_REUSED error of a request of the
// record kind kind whose key has the valid record r of another request.
func keyReused(r record, kind byte) error {
	of := dberr.Sprintf("a request of %s", recordRPCMsg(r.kind))
	if r.kind == kind {
		of = dberr.Sprintf("a request of %s with other content", recordRPCMsg(r.kind))
	}
	return dberr.NewMsg(reasons.IdempotencyKeyReused, dberr.Sprintf("the idempotency key has the record of %s, which is valid until %s; a different request needs a new key", of, rfc3339NanoMsg(r.expires.UTC())))
}

func recordRPCMsg(kind byte) dberr.Msg {
	switch kind {
	case recordOfTransaction:
		return dberr.Sprintf("Transaction")
	case recordOfExecuteCatalogTx:
		return dberr.Sprintf("ExecuteCatalogTx")
	default:
		return dberr.Sprintf("ExecuteTx")
	}
}

func rfc3339NanoMsg(t time.Time) dberr.Msg {
	y, mo, d := t.Date()
	h, mi, s := t.Clock()
	ns := t.Nanosecond()
	if ns == 0 {
		return dberr.Sprintf("%04d-%02d-%02dT%02d:%02d:%02dZ", y, int(mo), d, h, mi, s)
	}
	digits := 9
	for ns%10 == 0 {
		ns /= 10
		digits--
	}
	return dberr.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%0*dZ", y, int(mo), d, h, mi, s, digits, ns)
}

// keysInProgress holds the keys of the records of the transactions with an
// idempotency key in progress on the leader, and of the records that a
// removal removes. A transaction holds its key from before it reads the
// record until its commit returned or it failed, so a transaction with the
// same key waits, and then reads the record that the first one wrote. The
// key of the record is a read and a write of each transaction with the key,
// so two commits of one key never both commit after the same snapshot, also
// when one holder gave up its key while its entry was not yet applied. Its
// methods are safe for concurrent use.
type keysInProgress struct {
	mu sync.Mutex
	// held maps the key of each record in progress to the channel that
	// closes when its holder releases it.
	held map[string]chan struct{}
}

// faultKeyWait is the disk fault of the point where a request whose key
// another transaction holds blocks before it waits for that transaction. A
// test that holds a request there knows that the request came while the key
// was held.
const faultKeyWait = "idempotency_key_wait"

// acquire waits until no transaction holds key, and holds it. It returns the
// function that releases key. It fails with the error of ctx when ctx ends
// first, and with errKeyWaitLimit when limit, which can be nil, fires first.
func (k *keysInProgress) acquire(ctx context.Context, key []byte, limit <-chan time.Time) (func(), error) {
	for {
		release, done := k.try(key)
		if release != nil {
			return release, nil
		}
		if testport.Enabled {
			testport.Stall(testport.Disk, faultKeyWait)
		}
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-limit:
			return nil, errKeyWaitLimit
		}
	}
}

// errKeyWaitLimit is the failure of a wait for a key whose limit passed.
var errKeyWaitLimit = errors.New("the wait for the key passed its limit")

// try holds key when no transaction holds it, and returns the function that
// releases it. When another holds key, try returns a nil function, and the
// channel that closes when the holder releases key.
func (k *keysInProgress) try(key []byte) (release func(), done <-chan struct{}) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if ch, ok := k.held[string(key)]; ok {
		return nil, ch
	}
	if k.held == nil {
		k.held = map[string]chan struct{}{}
	}
	ch := make(chan struct{})
	k.held[string(key)] = ch
	return func() {
		k.mu.Lock()
		defer k.mu.Unlock()
		delete(k.held, string(key))
		close(ch)
	}, nil
}

// recordCount is the number of the records of the idempotency keys, and
// their size in the bytes of their keys and values, as the leader counts
// them. A removal counts the records that it reads, and the commits change
// the count between two removals. Its methods are safe for concurrent use.
type recordCount struct {
	metrics Metrics

	mu       sync.Mutex
	n, bytes int64
	// counting is true while a removal counts the records. since then holds
	// the changes after the removal began.
	counting       bool
	sinceN, sinceB int64
	// void is true when the state changed under the removal in progress in
	// a way that the changes do not tell: its read does not count.
	void bool
}

// change adds n records of bytes bytes, which can be negative.
func (c *recordCount) change(n, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n += n
	c.bytes += bytes
	if c.counting {
		c.sinceN += n
		c.sinceB += bytes
	}
	c.metrics.IdempotencyRecords(c.n, c.bytes)
}

// begin starts the count of a removal.
func (c *recordCount) begin() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counting, c.sinceN, c.sinceB, c.void = true, 0, 0, false
}

// invalidate makes the count of the removal in progress void. The count
// keeps its value with the changes until the next removal counts the
// records again.
func (c *recordCount) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.void = c.counting
}

// counted ends the count of a removal, which read n records of bytes bytes.
// The count is then those records with the changes after the removal began.
// A record that a commit wrote after the removal began, and that the removal
// read, counts twice until the next removal.
func (c *recordCount) counted(n, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.void {
		c.n, c.bytes = n+c.sinceN, bytes+c.sinceB
	}
	c.counting, c.void = false, false
	c.metrics.IdempotencyRecords(c.n, c.bytes)
}

// discard ends the count of a removal that did not read every record. The
// count keeps its value with the changes.
func (c *recordCount) discard() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counting, c.void = false, false
}

// RecountIdempotencyRecords tells p that its state changed in a way that the
// commits of p do not tell, such as a snapshot that the State Machine
// installed or a new term of the leadership. The removal in progress then
// does not count the records from what it read, and the next removal counts
// them again from the state.
func (p *Processor) RecountIdempotencyRecords() { p.records.invalidate() }

// removalInterval is the leader time from the end of one removal of the
// expired records to the start of the next. A record expires at most this
// time, plus the time of a removal, before the removal that removes it.
// The specification promises 1 hour, so the removal itself has at least 30
// minutes.
const removalInterval = 30 * time.Minute

// faultRemovalTurn is the clock fault that makes the leader wait between two
// removals until the test lets it go on, in place of removalInterval. A test
// that holds the leader there passes it once for each removal.
const faultRemovalTurn = "idempotency_removal_turn"

// removalChunk is the largest number of records that one read of a removal
// reads from one snapshot, and so the largest number of records that one of
// its entries removes. The snapshot of a read stays short, and the entry
// holds at most this number of deletes.
const removalChunk = 1000

// Removal removes the records of the idempotency keys whose expiry time
// passed, and counts the records, as a task of the background executor
// runs it: one step at a time. A removal goes over the shards in turn, and
// over the records of each shard a chunk at a time. Each step reads one
// chunk on a snapshot of the last committed state, and removes the records
// of the chunk that are not valid at the leader time at which the removal
// of the shard began, in one entry. After the last chunk, the removal
// counts the records of the shard that it read, less the ones that it
// removed. The next removal starts removalInterval of the clock of the
// leader after the end of the last one, or, in the test-only build with
// faultRemovalTurn on, when the test lets the leader go on.
//
// A step that fails with an error of the DB, such as a leader that stops
// or a commit whose result is not known, leaves the rest of the records of
// its shard to the next removal, and the removal goes on with the next
// shard. The count of the records of that shard then keeps its value with
// the changes, because the removal did not read all of them. A step
// returns any other failure, which the owner treats as a stop of the
// leader.
type Removal struct {
	p    *Processor
	wake func()
	// held is true while the test port holds the leader between two
	// removals.
	held atomic.Bool

	// The removal in progress: the shards, nil between two removals, the
	// index of the shard of the next step, the key from which that step
	// reads, the end of the keys of the records, the leader time at which
	// the removal of the shard began, and the records of the shard that the
	// removal read, and their bytes. Only the steps use them, one at a
	// time.
	shards       []*Processor
	shard        int
	lower, upper []byte
	now          time.Time
	n, bytes     int64
}

// Removal returns the removal of the expired records of the shards of the
// leader p. wake wakes the task that runs its steps.
func (p *Processor) Removal(wake func()) *Removal { return &Removal{p: p, wake: wake} }

// Step runs one step of the removal, as the doc of Removal says, and returns
// when the removal has work again.
func (r *Removal) Step(ctx context.Context) (background.Next, error) {
	if r.held.Load() {
		return background.Next{}, nil
	}
	if r.shards == nil {
		r.shards = r.p.allShardProcessors()
		if err := r.begin(0); err != nil {
			r.shards = nil
			return background.Next{}, err
		}
	}
	sp := r.shards[r.shard]
	expired, next, err := sp.readRecords(ctx, r.lower, r.upper, r.now, &r.n, &r.bytes)
	if err == nil {
		err = sp.removeRecords(ctx, expired, r.now)
	}
	if err == nil && next != nil {
		r.lower = next
		return background.Next{More: true}, nil
	}
	if err == nil {
		sp.records.counted(r.n, r.bytes)
	} else {
		// The removal did not read every record of the shard, so it
		// counts none of them.
		sp.records.discard()
		if ctx.Err() != nil {
			r.shards = nil
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			r.shards = nil
			return background.Next{}, err
		}
	}
	if r.shard+1 < len(r.shards) {
		if err := r.begin(r.shard + 1); err != nil {
			r.shards = nil
			return background.Next{}, err
		}
		return background.Next{More: true}, nil
	}
	r.shards = nil
	return r.after(), nil
}

// begin starts the removal of the shard i: at the leader time of the shard,
// from the first record, with no record counted.
func (r *Removal) begin(i int) error {
	span, err := keyspace.IdempotencyKeySpan(keyspace.AllTenants())
	if err != nil {
		return err
	}
	sp := r.shards[i]
	r.shard, r.lower, r.upper = i, span.Start, span.End
	r.now = sp.adj.LeaderTime()
	r.n, r.bytes = 0, 0
	sp.records.begin()
	return nil
}

// after returns when the next removal starts, after the end of one. In the
// test-only build with faultRemovalTurn on, the test holds the leader there,
// and the removal starts when the test lets it go on.
func (r *Removal) after() background.Next {
	if testport.Enabled {
		// held comes before the hold, so that a test that lets the leader
		// go on at once finds it set, and clears it.
		r.held.Store(true)
		if testport.Hold(testport.Clock, faultRemovalTurn, r.goOn) {
			return background.Next{}
		}
		r.held.Store(false)
	}
	return background.Next{At: r.p.wall.Now().Add(removalInterval)}
}

// goOn starts the next removal, when the test lets the leader go on.
func (r *Removal) goOn() {
	r.held.Store(false)
	r.wake()
}

// readRecords reads up to removalChunk records from lower up to upper on a
// snapshot of the last committed state. It adds each record to the count n
// and to its size bytes, and returns the keys of the records that are not
// valid at the leader time now, and the key to read from next, or nil after
// the last record. The read is not a transaction, so its view is not a live
// snapshot.
func (p *Processor) readRecords(ctx context.Context, lower, upper []byte, now time.Time, n, bytes *int64) (expired [][]byte, next []byte, err error) {
	lsn, err := p.readLSN(ctx)
	if err != nil {
		return nil, nil, err
	}
	s, err := p.view(ctx, lsn)
	if err != nil {
		return nil, nil, err
	}
	read := 0
	err = s.Scan(lower, upper, func(key, value []byte) error {
		if read == removalChunk {
			next = append([]byte(nil), key...)
			return errChunkFull
		}
		read++
		r, err := decodeRecord(value)
		if err != nil {
			return err
		}
		*n++
		*bytes += int64(len(key) + len(value))
		if !r.valid(now) {
			expired = append(expired, append([]byte(nil), key...))
		}
		return nil
	})
	if errors.Is(err, errChunkFull) {
		err = nil
	}
	if cerr := s.Close(); err == nil {
		err = cerr
	}
	return expired, next, err
}

// removeRecords removes the records at keys that are not valid at the leader
// time now, in one entry. It holds each key that no transaction holds, so
// that no transaction with the key reads the record or writes a new one
// meanwhile, and skips the others: their transactions write new records.
// It reads each held record again, on a snapshot after its holder ended, and
// removes it when it is still the expired record. The entry reads and writes
// each key that it removes, so it conflicts with a commit of the key after
// its snapshot, and then removes nothing: the next removal reads the key
// again.
func (p *Processor) removeRecords(ctx context.Context, keys [][]byte, now time.Time) error {
	if len(keys) == 0 {
		return nil
	}
	var held [][]byte
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for _, key := range keys {
		if release, _ := p.inProgress.try(key); release != nil {
			releases = append(releases, release)
			held = append(held, key)
		}
	}
	lsn, err := p.readLSN(ctx)
	if err != nil {
		return err
	}
	s, err := p.view(ctx, lsn)
	if err != nil {
		return err
	}
	req := commitrequest.Request{Snapshot: s.LSN(), BaseCatalogVersion: ids.CatalogVersion(s.CatalogVersion())}
	var bytes int64
	for _, key := range held {
		value, found, err := s.Get(key)
		if err == nil && found {
			var r record
			if r, err = decodeRecord(value); err == nil && !r.valid(now) {
				bytes += int64(len(key) + len(value))
				req.Reads = append(req.Reads, commitrequest.Point(key))
				req.Mutations = append(req.Mutations, logentry.TableDelete{Key: key})
			}
		}
		if err != nil {
			return abortRead(s, err)
		}
	}
	if err := s.Close(); err != nil {
		return err
	}
	if len(req.Mutations) == 0 {
		return nil
	}
	req.Writes = req.Reads
	for {
		ans, err := p.adj.Commit(ctx, req)
		if err != nil {
			return err
		}
		switch ans.Kind {
		case commitrequest.Aborted:
			return nil
		case commitrequest.BuildAgain:
			// The deletes do not depend on the catalog.
			req.BaseCatalogVersion = ids.CatalogVersion(ans.Catalog)
			continue
		case commitrequest.Unknown:
			return ans.Err
		case commitrequest.Committed:
		}
		p.records.change(-int64(len(req.Mutations)), -bytes)
		return p.applied(ctx, ans.Ticket)
	}
}

// abortRead closes the view s, after a read of s that failed with err, and
// returns err.
func abortRead(s View, err error) error {
	if cerr := s.Close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}

// keyOfInteractive is the idempotency key of an interactive transaction that
// Transaction runs, which the transaction holds.
type keyOfInteractive struct {
	InteractiveKey
	// record is the key of the record.
	record []byte
	// release releases the key.
	release func()
	// fence is the digest of the fence_token of the transaction.
	fence fencetoken.Digest
	// replaced is the size of the expired record that the transaction read
	// at the key, or 0 when it read none.
	replaced int64
	// size is the size of the record that the commit writes.
	size int64
}

// holdKey holds the key k of an interactive transaction with the tenant ID
// tn, after it waits until no other transaction holds it. The wait lasts at
// most snapshotHoldMax: the begin waits to answer only after the commit in
// progress succeeded or failed, and that commit ends within the limit of
// its snapshot. When the wait passes its limit, holdKey fails with
// TX_CONFLICT, and the client begins again.
func (p *Processor) holdKey(ctx context.Context, tn tenant.Key, k *InteractiveKey) (*keyOfInteractive, error) {
	key, err := recordKey(tn, k.Key)
	if err != nil {
		return nil, err
	}
	limit := clock.NewTimer(p.wall, snapshotHoldMax)
	defer limit.Stop()
	release, err := p.inProgress.acquire(ctx, key, limit.C())
	if errors.Is(err, errKeyWaitLimit) {
		return nil, dberr.New(reasons.TxConflict, fmt.Sprintf("the transaction did not begin, because another transaction with its idempotency key was still in progress after a wait of %s, the limit of the wait of a begin; begin the transaction again", snapshotHoldMax))
	}
	if err != nil {
		return nil, err
	}
	return &keyOfInteractive{InteractiveKey: *k, record: key, release: release}, nil
}

// recorded reads the record of the key of it on its snapshot, as a read of
// the transaction, so that its commit conflicts with a commit of the key
// after its snapshot. When the record is valid, and an interactive
// transaction with the same begin wrote it, recorded gives the first
// response to Replay, ends the transaction with no effect, and reports true.
// When another request wrote the valid record, it ends the transaction with
// IDEMPOTENCY_KEY_REUSED. When the read fails, it ends the transaction with
// the failure. Otherwise
// it reports false, and the transaction runs.
func (it *Interactive) recorded() (bool, error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	k := it.key
	value, found, err := it.tx.Get(nil, k.record)
	if err == nil && found {
		var r record
		if r, err = decodeRecord(value); err == nil {
			switch {
			case !r.valid(it.p.adj.LeaderTime()):
				k.replaced = int64(len(k.record) + len(value))
			case r.kind != recordOfTransaction || r.hash != k.Hash:
				err = keyReused(r, recordOfTransaction)
			default:
				if err = k.Replay(r.response, it.catalog); err == nil {
					err = errEnded
				}
			}
		}
	}
	if err == nil {
		return false, nil
	}
	it.end(err)
	if errors.Is(it.err, errEnded) {
		return true, nil
	}
	return true, it.err
}

// finalizeRecordResponse computes the final response bytes of an idempotency
// record after stream emits receive their commit-assigned fields, charges any
// byte delta against txAcct, and records the exact KV byte length in size.
func finalizeRecordResponse(txAcct *account.Transaction, key []byte, fence fencetoken.Digest, accounted *int, size *int64, next func() ([]byte, error)) ([]byte, error) {
	final, err := next()
	if err != nil {
		return nil, err
	}
	if delta := len(final) - *accounted; delta > 0 {
		if err := txAcct.WriteOfSize(nil, delta); err != nil {
			return nil, err
		}
	} else if delta < 0 {
		txAcct.UnwriteOfSize(nil, -delta)
	}
	*accounted = len(final)
	*size = recordSize(key, final, fence)
	return final, nil
}

// writeRecord makes the commit of it write the record of its key, with the
// response of Response, when it has a key. The caller holds mu.
func (it *Interactive) writeRecord() error {
	k := it.key
	if k == nil {
		return nil
	}
	response, err := k.Response()
	if err != nil {
		return err
	}
	txAcct := it.tx.Account()
	accounted := len(response)
	completed := func() ([]byte, error) {
		return finalizeRecordResponse(txAcct, k.record, k.fence, &accounted, &k.size, k.Response)
	}
	if err := it.tx.Record(recordMark(k.record, recordOfTransaction, k.fence, k.Hash, k.TTL, response), completed); err != nil {
		return err
	}
	k.size = recordSize(k.record, response, k.fence)
	return nil
}

// committed counts in c the record that the commit of the transaction of k
// wrote, in place of the expired record that it replaced. A nil k counts
// nothing.
func (k *keyOfInteractive) committed(c *recordCount) {
	if k == nil {
		return
	}
	c.change(1, k.size)
	if k.replaced > 0 {
		c.change(-1, -k.replaced)
	}
}
