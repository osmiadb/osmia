// Package idempotency owns the idempotency record codec, in-progress key wait
// registry, live record counter, response finalization accounting, and
// background expired-record removal state machine.
//
// # Invariants
//
//   - Record wire format begins with a RecordKind tag optionally OR'd with
//     recordFencedBit (0x80), recordPrivilegesBit (0x40), and/or
//     recordCommitPosBit (0x20), followed by the fence digest when fenced, the
//     request hash, commit and expiry leader times, the fixed-size
//     commitrequest.CommitPos when recordCommitPosBit is set (always set on
//     newly written records), the canonical privilege list when
//     recordPrivilegesBit is set (always set on newly written records, encoding
//     uvarint(0) for zero privileges; legacy records without it fail closed to
//     unscoped admin), and raw response bytes.
//   - Keys.Try grants exclusive ownership of a key until its returned release
//     function runs and closes the waiter channel under Keys.mu.
//   - Counter.onUpdate is non-nil (enforced as a constructor precondition of
//     NewCounter); Invalidate voids only the currently active removal scan pass.
//   - removeRecords acquires each candidate key with Keys.Try, re-reads the
//     record on a fresh view, and deletes only records that are still present
//     and expired at now.
//   - Removal leaves records in place when a commit answers Aborted or fails
//     with a *dberr.Error, and returns non-DB errors directly.
package idempotency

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
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// RecordKind identifies the RPC kind that wrote an idempotency record.
type RecordKind byte

// Record kind tags stored in the first byte of an idempotency record value.
const (
	RecordOfExecuteTx        RecordKind = 1
	RecordOfTransaction      RecordKind = 2
	RecordOfExecuteCatalogTx RecordKind = 3
	RecordOfStartJob         RecordKind = 4

	recordFencedBit    byte = 0x80
	recordCommitPosBit byte = 0x20
)

// recordHeader is the fixed byte length before the response when
// recordFencedBit is clear; recordFenceBytes is the additional digest length
// when recordFencedBit is set.
const (
	recordHeader     = 1 + sha256.Size + 2*commitrequest.LeaderTimeBytes
	recordFenceBytes = sha256.Size
)

// defectRecordIgnored makes every decoded record appear expired so a duplicate
// request runs again.
const defectRecordIgnored = "idempotency_record_ignored"

// faultKeyWait stalls a request that arrives while another transaction holds
// the same idempotency key.
const faultKeyWait = "idempotency_key_wait"

// faultRemovalTurn holds the background removal task between passes until the
// test releases it.
const faultRemovalTurn = "idempotency_removal_turn"

// removalInterval is the leader time between consecutive removal passes.
const removalInterval = 30 * time.Minute

// removalChunk is the maximum number of records scanned and deleted in one
// removal step.
const removalChunk = 1000

// ErrWaitLimit is returned by Keys.Acquire when the caller's wait timer fires
// before the key is released.
var ErrWaitLimit = errors.New("the wait for the key passed its limit")

var errChunkFull = errors.New("the chunk of the scan is full")

// ClockSource provides monotonic leader time.
type ClockSource interface {
	LeaderTime() time.Time
}

// Committer decides one commit request.
type Committer interface {
	Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
}

// PrivilegeList holds either the recorded privilege list of an idempotency
// record (including an empty list) or the zero legacy state when the record
// has no recordPrivilegesBit.
type PrivilegeList struct {
	recorded bool
	entries  []PrivilegeEntry
}

// LegacyPrivileges returns the PrivilegeList representing a legacy record
// written without recordPrivilegesBit.
func LegacyPrivileges() PrivilegeList { return PrivilegeList{} }

// RecordedPrivileges returns a recorded PrivilegeList carrying entries.
func RecordedPrivileges(entries []PrivilegeEntry) PrivilegeList {
	return PrivilegeList{recorded: true, entries: entries}
}

// Get returns the recorded privilege entries and true, or (nil, false) for a
// legacy record without recordPrivilegesBit.
func (p PrivilegeList) Get() ([]PrivilegeEntry, bool) {
	if !p.recorded {
		return nil, false
	}
	return p.entries, true
}

// Record is a decoded idempotency record.
type Record struct {
	Kind       RecordKind
	Fenced     bool
	Privileges PrivilegeList
	CommitPos  opt.Val[commitrequest.CommitPos]
	Fence      [sha256.Size]byte
	Hash       [sha256.Size]byte
	Committed  time.Time
	Expires    time.Time
	Response   []byte
}

// DecodeRecord parses value into a Record referencing value's response slice.
func DecodeRecord(value []byte) (Record, error) {
	if len(value) == 0 {
		return Record{}, errors.New("decode the record of an idempotency key: the value is empty")
	}
	hasCommitPos := value[0]&recordCommitPosBit != 0
	hasPrivs := value[0]&recordPrivilegesBit != 0
	r := Record{
		Kind:   RecordKind(value[0] &^ (recordFencedBit | recordPrivilegesBit | recordCommitPosBit)),
		Fenced: value[0]&recordFencedBit != 0,
	}
	header := recordHeader
	if r.Fenced {
		header += recordFenceBytes
	}
	if hasCommitPos {
		header += commitrequest.CommitPosBytes
	}
	if len(value) < header {
		return Record{}, fmt.Errorf("decode the record of an idempotency key: the value has %d bytes, fewer than the %d bytes before the response", len(value), header)
	}
	if r.Kind != RecordOfExecuteTx && r.Kind != RecordOfTransaction && r.Kind != RecordOfExecuteCatalogTx && r.Kind != RecordOfStartJob {
		return Record{}, fmt.Errorf("decode the record of an idempotency key: the record has the kind %d, which no transaction writes", r.Kind)
	}
	at := 1
	if r.Fenced {
		copy(r.Fence[:], value[at:])
		at += recordFenceBytes
	}
	copy(r.Hash[:], value[at:])
	at += sha256.Size
	r.Committed = commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(value[at:]))
	at += commitrequest.LeaderTimeBytes
	r.expiresFrom(value[at:])
	at += commitrequest.LeaderTimeBytes
	if hasCommitPos {
		pos, err := commitrequest.DecodeCommitPos([commitrequest.CommitPosBytes]byte(value[at:]))
		if err != nil {
			return Record{}, fmt.Errorf("decode the record of an idempotency key: %w", err)
		}
		r.CommitPos = opt.Some(pos)
		at += commitrequest.CommitPosBytes
	}
	if hasPrivs {
		privs, consumed, err := decodePrivileges(value[at:])
		if err != nil {
			return Record{}, err
		}
		r.Privileges = RecordedPrivileges(privs)
		at += consumed
	}
	r.Response = value[at:]
	return r, nil
}

func (r *Record) expiresFrom(b []byte) {
	r.Expires = commitrequest.DecodeLeaderTime([commitrequest.LeaderTimeBytes]byte(b))
}

// FencedBy reports whether a request carrying token wrote r.
func (r Record) FencedBy(token fencetoken.Digest) bool {
	return r.Fenced && token.Has() && r.Fence == token.Sum()
}

// Valid reports whether r is valid at leader time now.
func (r Record) Valid(now time.Time) bool {
	if testport.Enabled && testport.Defect(defectRecordIgnored) {
		return false
	}
	return now.Before(r.Expires)
}

// RecordKey returns the KV key storing the idempotency record name for tenant
// tn.
func RecordKey(tn tenant.Key, name string) ([]byte, error) {
	kt := keyspace.NoTenant()
	if s, ok := tn.Get(); ok {
		kt = keyspace.ForTenant(tn.TypeID(), s)
	}
	prefix, err := keyspace.IdempotencyKeyPrefix(kt)
	if err != nil {
		return nil, err
	}
	return append(prefix, name...), nil
}

// RecordMark constructs the commit mark that writes an idempotency record with
// commit-time-stamped commit and expiry timestamps, the causal CommitPos, and
// an encoded privilege list (always setting recordCommitPosBit and
// recordPrivilegesBit).
func RecordMark(key []byte, kind RecordKind, fence fencetoken.Digest, hash [sha256.Size]byte, ttl time.Duration, privBytes, response []byte) commitrequest.Mark {
	return recordMarkWithSum(key, kind, fence.Has(), fence.Sum(), hash, ttl, privBytes, response)
}

func recordMarkWithSum(key []byte, kind RecordKind, fenced bool, fenceSum, hash [sha256.Size]byte, ttl time.Duration, privBytes, response []byte) commitrequest.Mark {
	if len(privBytes) == 0 {
		privBytes = []byte{0}
	}
	tag := byte(kind) | recordPrivilegesBit | recordCommitPosBit
	prefix := make([]byte, 0, 1+recordFenceBytes+sha256.Size)
	if fenced {
		prefix = append(append(prefix, tag|recordFencedBit), fenceSum[:]...)
	} else {
		prefix = append(prefix, tag)
	}
	prefix = append(prefix, hash[:]...)
	suffix := make([]byte, len(privBytes)+len(response))
	copy(suffix, privBytes)
	copy(suffix[len(privBytes):], response)
	return commitrequest.Mark{Key: key, Prefix: prefix, Value: commitrequest.MarkCommitPos, Plus: []uint64{uint64(ttl)}, Suffix: suffix}
}

// RecordSize returns the encoded KV byte size of an idempotency record,
// including the fixed CommitPos bytes and encoded privilege list bytes.
func RecordSize(key, response []byte, fence fencetoken.Digest, privBytes []byte) int64 {
	privLen := len(privBytes)
	if privLen == 0 {
		privLen = 1
	}
	n := len(key) + recordHeader + commitrequest.CommitPosBytes + privLen + len(response)
	if fence.Has() {
		n += recordFenceBytes
	}
	return int64(n)
}

// KeyReused builds the IDEMPOTENCY_KEY_REUSED error for a request of kind
// colliding with valid record r.
func KeyReused(r Record, kind RecordKind) error {
	of := dberr.Sprintf("a request of %s", recordRPCMsg(r.Kind))
	if r.Kind == kind {
		of = dberr.Sprintf("a request of %s with other content", recordRPCMsg(r.Kind))
	}
	return dberr.NewMsg(reasons.IdempotencyKeyReused, dberr.Sprintf("the idempotency key has the record of %s, which is valid until %s; a different request needs a new key", of, dberr.RFC3339NanoMsg(r.Expires)))
}

func recordRPCMsg(kind RecordKind) dberr.Msg {
	switch kind {
	case RecordOfExecuteTx:
		return dberr.Sprintf("ExecuteTx")
	case RecordOfTransaction:
		return dberr.Sprintf("Transaction")
	case RecordOfExecuteCatalogTx:
		return dberr.Sprintf("ExecuteCatalogTx")
	case RecordOfStartJob:
		return dberr.Sprintf("StartJob")
	default:
		return dberr.Sprintf("ExecuteTx")
	}
}

// FinalizeResponse computes final response bytes after commit-time fields are
// assigned, prepends privBytes, adjusts txAcct by the byte delta from
// *accounted, and records the resulting KV byte size in *size.
func FinalizeResponse(txAcct *account.Transaction, key []byte, fence fencetoken.Digest, privBytes []byte, accounted *int, size *int64, next func() ([]byte, error)) ([]byte, error) {
	if len(privBytes) == 0 {
		privBytes = []byte{0}
	}
	final, err := next()
	if err != nil {
		return nil, err
	}
	suffixLen := len(privBytes) + len(final)
	if delta := suffixLen - *accounted; delta > 0 {
		if err := txAcct.WriteOfSize(nil, delta); err != nil {
			return nil, err
		}
	} else if delta < 0 {
		txAcct.UnwriteOfSize(nil, -delta)
	}
	*accounted = suffixLen
	*size = RecordSize(key, final, fence, privBytes)
	suffix := make([]byte, suffixLen)
	copy(suffix, privBytes)
	copy(suffix[len(privBytes):], final)
	return suffix, nil
}

// Keys tracks idempotency record keys currently held by in-progress
// transactions or removal steps. Its methods are safe for concurrent use.
type Keys struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

// Acquire waits until key is unheld, acquires it, and returns its release
// function. It fails with ctx.Err() if ctx ends first, or ErrWaitLimit if
// limit (which may be nil) fires first.
func (k *Keys) Acquire(ctx context.Context, key []byte, limit <-chan time.Time) (func(), error) {
	for {
		release, done := k.Try(key)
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
			return nil, ErrWaitLimit
		}
	}
}

// Try acquires key when unheld and returns its release function. Otherwise it
// returns a nil release function and a channel that closes on release.
func (k *Keys) Try(key []byte) (release func(), done <-chan struct{}) {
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

// Counter tracks the count and byte size of idempotency records on one shard.
// Its methods are safe for concurrent use.
type Counter struct {
	onUpdate func(n, bytes int64)

	mu             sync.Mutex
	n, bytes       int64
	counting       bool
	sinceN, sinceB int64
	void           bool
}

// NewCounter returns a Counter reporting updates to onUpdate, which must be
// non-nil.
func NewCounter(onUpdate func(n, bytes int64)) *Counter {
	return &Counter{onUpdate: onUpdate}
}

// Change adds n records of bytes bytes (which may be negative).
func (c *Counter) Change(n, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n += n
	c.bytes += bytes
	if c.counting {
		c.sinceN += n
		c.sinceB += bytes
	}
	c.onUpdate(c.n, c.bytes)
}

// Begin starts accumulating deltas for a removal scan pass.
func (c *Counter) Begin() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counting, c.sinceN, c.sinceB, c.void = true, 0, 0, false
}

// Invalidate marks the current removal scan pass invalid so its final count is
// ignored until a subsequent pass completes cleanly.
func (c *Counter) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.void = c.counting
}

// Counted finishes a removal scan that observed n records of bytes bytes.
func (c *Counter) Counted(n, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.void {
		c.n, c.bytes = n+c.sinceN, bytes+c.sinceB
	}
	c.counting, c.void = false, false
	c.onUpdate(c.n, c.bytes)
}

// Discard ends an incomplete removal scan without replacing the current count.
func (c *Counter) Discard() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counting, c.void = false, false
}

// RemovalShard holds the narrow per-shard capabilities needed by Removal to
// scan, delete, and count expired idempotency records.
//
//exhaustruct:enforce
type RemovalShard struct {
	Clock     ClockSource
	Committer Committer
	Keys      *Keys
	Records   *Counter
	ReadLSN   func(ctx context.Context) (logentry.LSN, error)
	ViewAt    func(ctx context.Context, lsn logentry.LSN) (snapshots.View, error)
	Applied   func(ctx context.Context, ticket logentry.Ticket) error
}

// RemovalDeps supplies the shard list, wall clock, and wakeup callback for a
// Removal background task.
//
//exhaustruct:enforce
type RemovalDeps struct {
	Shards func() []RemovalShard
	Now    func() time.Time
	Wake   func()
}

// Removal scans and deletes expired idempotency records across all shards one
// chunk per Step.
type Removal struct {
	deps RemovalDeps
	held atomic.Bool

	shards       []RemovalShard
	shard        int
	lower, upper []byte
	now          time.Time
	n, bytes     int64
}

// NewRemoval constructs a Removal task driven by deps.
func NewRemoval(deps RemovalDeps) *Removal {
	return &Removal{deps: deps}
}

// Step executes one removal chunk and reports when Step should run next.
func (r *Removal) Step(ctx context.Context) (background.Next, error) {
	if r.held.Load() {
		return background.Next{}, nil
	}
	if r.shards == nil {
		r.shards = r.deps.Shards()
		if err := r.begin(0); err != nil {
			r.shards = nil
			return background.Next{}, err
		}
	}
	sp := r.shards[r.shard]
	expired, next, err := readRecords(ctx, sp, r.lower, r.upper, r.now, &r.n, &r.bytes)
	if err == nil {
		err = removeRecords(ctx, sp, expired, r.now)
	}
	if err == nil && next != nil {
		r.lower = next
		return background.Next{More: true}, nil
	}
	if err == nil {
		sp.Records.Counted(r.n, r.bytes)
	} else {
		sp.Records.Discard()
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

func (r *Removal) begin(i int) error {
	span, err := keyspace.IdempotencyKeySpan(keyspace.AllTenants())
	if err != nil {
		return err
	}
	sp := r.shards[i]
	r.shard, r.lower, r.upper = i, span.Start, span.End
	r.now = sp.Clock.LeaderTime()
	r.n, r.bytes = 0, 0
	sp.Records.Begin()
	return nil
}

func (r *Removal) after() background.Next {
	if testport.Enabled {
		r.held.Store(true)
		if testport.Hold(testport.Clock, faultRemovalTurn, r.goOn) {
			return background.Next{}
		}
		r.held.Store(false)
	}
	return background.Next{At: r.deps.Now().Add(removalInterval)}
}

func (r *Removal) goOn() {
	r.held.Store(false)
	r.deps.Wake()
}

func readRecords(ctx context.Context, sp RemovalShard, lower, upper []byte, now time.Time, n, bytes *int64) (expired [][]byte, next []byte, err error) {
	lsn, err := sp.ReadLSN(ctx)
	if err != nil {
		return nil, nil, err
	}
	s, err := sp.ViewAt(ctx, lsn)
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
		r, err := DecodeRecord(value)
		if err != nil {
			return err
		}
		*n++
		*bytes += int64(len(key) + len(value))
		if !r.Valid(now) {
			expired = append(expired, append([]byte(nil), key...))
		}
		return nil
	})
	if errors.Is(err, errChunkFull) {
		err = nil
	}
	err = errors.Join(err, s.Close())
	return expired, next, err
}

func removeRecords(ctx context.Context, sp RemovalShard, keys [][]byte, now time.Time) error {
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
		if release, _ := sp.Keys.Try(key); release != nil {
			releases = append(releases, release)
			held = append(held, key)
		}
	}
	lsn, err := sp.ReadLSN(ctx)
	if err != nil {
		return err
	}
	s, err := sp.ViewAt(ctx, lsn)
	if err != nil {
		return err
	}
	req := commitrequest.Request{Snapshot: s.LSN(), BaseCatalogVersion: ids.CatalogVersion(s.CatalogVersion()), DiskFullPolicy: commitrequest.DiskFullAllowInternal}
	var bytes int64
	for _, key := range held {
		value, found, err := s.Get(key)
		if err == nil && found {
			var r Record
			if r, err = DecodeRecord(value); err == nil && !r.Valid(now) {
				bytes += int64(len(key) + len(value))
				req.Reads = append(req.Reads, commitrequest.Point(key))
				req.Mutations = append(req.Mutations, logentry.TableDelete{Key: key})
			}
		}
		if err != nil {
			return errors.Join(err, s.Close())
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
		ans, err := sp.Committer.Commit(ctx, req)
		if err != nil {
			return err
		}
		switch ans.Kind {
		case commitrequest.Aborted:
			return nil
		case commitrequest.BuildAgain:
			req.BaseCatalogVersion = ids.CatalogVersion(ans.Catalog)
			continue
		case commitrequest.Unknown:
			return ans.Err
		case commitrequest.Committed:
		}
		sp.Records.Change(-int64(len(req.Mutations)), -bytes)
		return sp.Applied(ctx, ans.Ticket)
	}
}
