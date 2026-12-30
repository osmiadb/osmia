package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
)

func TestKeysAcquireWaitAndCancel(t *testing.T) {
	var keys Keys
	release, done := keys.Try([]byte("k"))
	if release == nil || done != nil {
		t.Fatal("first Try must acquire key")
	}
	rel2, done2 := keys.Try([]byte("k"))
	if rel2 != nil || done2 == nil {
		t.Fatal("second Try while held must return wait channel")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := keys.Acquire(ctx, []byte("k"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire after cancel = %v, want context.Canceled", err)
	}
	expired := make(chan time.Time)
	close(expired)
	if _, err := keys.Acquire(t.Context(), []byte("k"), expired); !errors.Is(err, ErrWaitLimit) {
		t.Fatalf("Acquire past limit = %v, want ErrWaitLimit", err)
	}
	release()
	select {
	case <-done2:
	default:
		t.Fatal("release must close wait channel")
	}
	rel3, err := keys.Acquire(t.Context(), []byte("k"), nil)
	if err != nil {
		t.Fatalf("Acquire after release = %v", err)
	}
	rel3()
}

func TestCounterInvalidateAndCounted(t *testing.T) {
	var gotN, gotB int64
	c := NewCounter(func(n, bytes int64) { gotN, gotB = n, bytes })
	c.Change(2, 20)
	c.Begin()
	c.Change(1, 10)
	c.Counted(2, 20)
	if gotN != 3 || gotB != 30 {
		t.Fatalf("counted = (%d,%d), want (3,30)", gotN, gotB)
	}
	c.Begin()
	c.Invalidate()
	c.Counted(99, 999)
	if gotN != 3 || gotB != 30 {
		t.Fatalf("invalidated pass replaced count with (%d,%d), want (3,30)", gotN, gotB)
	}
	c.Begin()
	c.Change(1, 5)
	c.Discard()
	if gotN != 4 || gotB != 35 {
		t.Fatalf("discard changed count to (%d,%d), want (4,35)", gotN, gotB)
	}
}

func encodeTestRecord(kind RecordKind, committed, expires time.Time, response string) []byte {
	buf := make([]byte, recordHeader+len(response))
	buf[0] = byte(kind)
	binary.BigEndian.PutUint64(buf[1+sha256.Size:], uint64(committed.UnixNano()))
	binary.BigEndian.PutUint64(buf[1+sha256.Size+commitrequest.LeaderTimeBytes:], uint64(expires.UnixNano()))
	copy(buf[recordHeader:], response)
	return buf
}

func TestDecodeRecordRejectsBadKindAndShortInput(t *testing.T) {
	if _, err := DecodeRecord(nil); err == nil {
		t.Fatal("empty record must fail decode")
	}
	if _, err := DecodeRecord([]byte{byte(RecordOfExecuteTx)}); err == nil {
		t.Fatal("truncated record must fail decode")
	}
	bad := make([]byte, recordHeader)
	bad[0] = 99
	if _, err := DecodeRecord(bad); err == nil {
		t.Fatal("unknown kind must fail decode")
	}
	t0 := time.Unix(10, 0).UTC()
	exp := t0.Add(time.Minute)
	buf := encodeTestRecord(RecordOfExecuteTx, t0, exp, "ok")
	r, err := DecodeRecord(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Valid(t0) || r.Valid(exp) || string(r.Response) != "ok" {
		t.Fatalf("decoded record mismatch: %+v", r)
	}
	if got := RecordSize([]byte("k"), []byte("ok"), fencetoken.Digest{}, nil); got != int64(1+recordHeader+commitrequest.CommitPosBytes+1+2) {
		t.Fatalf("RecordSize = %d, want %d", got, 1+recordHeader+commitrequest.CommitPosBytes+1+2)
	}
}

func TestPrivilegeCodecValidationAndAlwaysSetBit(t *testing.T) {
	t0 := time.Unix(20, 0).UTC()
	var hash [sha256.Size]byte
	hash[0] = 3
	pos := commitrequest.CommitPos{LSN: 9, RefLSN: opt.Some(logentry.LSN(4)), CatalogVersion: 3, ShardMapEpoch: 2}

	// Empty privilege list still sets 0x40 and 0x20, encodes CommitPos and uvarint(0).
	m := RecordMark([]byte("k"), RecordOfExecuteTx, fencetoken.Digest{}, hash, time.Minute, nil, []byte("r"))
	raw := m.FillCommitPos(t0, pos, opt.None[[]byte]())
	if raw[0]&recordPrivilegesBit == 0 || raw[0]&recordCommitPosBit == 0 {
		t.Fatalf("new record byte 0 = 0x%02x, want 0x40 and 0x20 bits set", raw[0])
	}
	if raw[recordHeader+commitrequest.CommitPosBytes] != 0 {
		t.Fatalf("empty privilege list byte = 0x%02x, want 0x00", raw[recordHeader+commitrequest.CommitPosBytes])
	}
	if got := RecordSize([]byte("k"), []byte("r"), fencetoken.Digest{}, nil); got != int64(1+len(raw)) {
		t.Fatalf("RecordSize = %d, want %d", got, 1+len(raw))
	}
	dec, err := DecodeRecord(raw)
	decPrivs, decRecorded := dec.Privileges.Get()
	decPos, decHasPos := dec.CommitPos.Get()
	if err != nil || !decRecorded || len(decPrivs) != 0 || !decHasPos || decPos != pos || string(dec.Response) != "r" {
		t.Fatalf("DecodeRecord(0-priv) = (%+v, %v)", dec, err)
	}

	// Legacy record without 0x40 or 0x20 decodes with unrecorded PrivilegeList and no CommitPos.
	legacy := encodeTestRecord(RecordOfExecuteTx, t0, t0.Add(time.Minute), "old")
	ldec, err := DecodeRecord(legacy)
	_, lRecorded := ldec.Privileges.Get()
	if err != nil || lRecorded || ldec.CommitPos.IsSome() || string(ldec.Response) != "old" {
		t.Fatalf("DecodeRecord(legacy) = (%+v, %v)", ldec, err)
	}

	wrap := func(privPayload []byte) []byte {
		buf := make([]byte, recordHeader+len(privPayload)+1)
		buf[0] = byte(RecordOfExecuteTx) | recordPrivilegesBit
		binary.BigEndian.PutUint64(buf[1+sha256.Size:], uint64(t0.UnixNano()))
		binary.BigEndian.PutUint64(buf[1+sha256.Size+commitrequest.LeaderTimeBytes:], uint64(t0.Add(time.Minute).UnixNano()))
		copy(buf[recordHeader:], privPayload)
		buf[len(buf)-1] = 'x'
		return buf
	}
	// Reject non-canonical varint count (0x80 0x00 == 0).
	if _, err := DecodeRecord(wrap([]byte{0x80, 0x00})); err == nil {
		t.Fatal("non-canonical varint count must fail")
	}
	// Reject duplicate entries.
	if _, err := DecodeRecord(wrap([]byte{2, byte(PrivTargetAdmin), 0, byte(PrivTargetAdmin), 0})); err == nil {
		t.Fatal("duplicate privilege entries must fail")
	}
	// Reject unsorted entries.
	if _, err := DecodeRecord(wrap([]byte{2, byte(PrivTargetInstance), byte(authz.PrivCreateSchema), byte(PrivTargetAdmin), 0})); err == nil {
		t.Fatal("unsorted privilege entries must fail")
	}
	// Reject invalid target kind.
	if _, err := DecodeRecord(wrap([]byte{1, 99, 0})); err == nil {
		t.Fatal("invalid target kind must fail")
	}
	// Reject non-zero privilege on admin entry.
	if _, err := DecodeRecord(wrap([]byte{1, byte(PrivTargetAdmin), 1})); err == nil {
		t.Fatal("admin entry with non-zero privilege must fail")
	}
	// Reject unknown privilege on instance entry.
	if _, err := DecodeRecord(wrap([]byte{1, byte(PrivTargetInstance), 250})); err == nil {
		t.Fatal("invalid privilege on instance entry must fail")
	}
	// Reject non-canonical schema ID varint.
	if _, err := DecodeRecord(wrap([]byte{1, byte(PrivTargetSchema), byte(authz.PrivCreate), 0x81, 0x00})); err == nil {
		t.Fatal("non-canonical schema ID varint must fail")
	}
	// Exact decode boundary: maxDecodePrivilegeListBytes succeeds and +1 fails
	// specifically with the internal size-bound error.
	// Use 3-byte varint schema IDs (16384..2097151; 5 bytes per entry) with a
	// 3-byte leading count varint, adjusting the final 1..4 bytes with smaller
	// valid entries.
	makeBoundary := func(targetLen int) []PrivilegeEntry {
		var entries []PrivilegeEntry
		rem := targetLen - 3
		for i := 0; rem >= 5; i++ {
			id := ids.ObjectID(16384 + i)
			entries = append(entries, SchemaPrivilege(authz.PrivCreate, id))
			rem -= 5
		}
		switch rem {
		case 1:
			// Replace last 5-byte entry with two 3-byte entries (total +1).
			entries = entries[:len(entries)-1]
			entries = append(entries, SchemaPrivilege(authz.PrivCreate, 1), SchemaPrivilege(authz.PrivCreate, 2))
		case 2:
			entries = append(entries, AdminPrivilege())
		case 3:
			entries = append(entries, SchemaPrivilege(authz.PrivCreate, 1))
		case 4:
			entries = append(entries, SchemaPrivilege(authz.PrivCreate, 128))
		}
		return entries
	}
	exactEntries := makeBoundary(maxDecodePrivilegeListBytes)
	exactBytes, err := EncodePrivileges(exactEntries)
	if err != nil {
		t.Fatalf("EncodePrivileges(exact): %v", err)
	}
	if len(exactBytes) != maxDecodePrivilegeListBytes {
		t.Fatalf("len(exactBytes) = %d, want %d", len(exactBytes), maxDecodePrivilegeListBytes)
	}
	if d, derr := DecodeRecord(wrap(exactBytes)); derr != nil {
		t.Fatalf("DecodeRecord(exact %d bytes) failed: %v", maxDecodePrivilegeListBytes, derr)
	} else if got, ok := d.Privileges.Get(); !ok || len(got) != len(exactEntries) {
		t.Fatalf("DecodeRecord(exact) got (%d, %v), want (%d, true)", len(got), ok, len(exactEntries))
	}
	// Encode does not enforce a client-visible 1 MiB idempotency_privileges error.
	overEntries := makeBoundary(maxDecodePrivilegeListBytes + 1)
	overBytes, err := EncodePrivileges(overEntries)
	if err != nil {
		t.Fatalf("EncodePrivileges(over 1 MiB) failed unexpectedly: %v", err)
	}
	if len(overBytes) != maxDecodePrivilegeListBytes+1 {
		t.Fatalf("len(overBytes) = %d, want %d", len(overBytes), maxDecodePrivilegeListBytes+1)
	}
	if _, derr := DecodeRecord(wrap(overBytes)); derr == nil || !strings.Contains(derr.Error(), "exceeds") {
		t.Fatalf("DecodeRecord(over %d bytes) = %v, want size bound error", maxDecodePrivilegeListBytes+1, derr)
	}
	// Encode deduplicates and sorts, and RecordSize includes encoded length.
	privBytes, err := EncodePrivileges([]PrivilegeEntry{
		ObjectPrivilege(PrivTargetTable, authz.PrivSelect, 10, 20),
		AdminPrivilege(),
		ObjectPrivilege(PrivTargetTable, authz.PrivSelect, 10, 20),
	})
	if err != nil {
		t.Fatal(err)
	}
	m2 := RecordMark([]byte("k"), RecordOfExecuteTx, fencetoken.Digest{}, hash, time.Minute, privBytes, []byte("ok"))
	raw2 := m2.FillCommitPos(t0, pos, opt.None[[]byte]())
	if got := RecordSize([]byte("k"), []byte("ok"), fencetoken.Digest{}, privBytes); got != int64(1+len(raw2)) {
		t.Fatalf("RecordSize(with privs) = %d, want %d", got, 1+len(raw2))
	}
	dec2, err := DecodeRecord(raw2)
	dec2Privs, _ := dec2.Privileges.Get()
	dec2Pos, dec2HasPos := dec2.CommitPos.Get()
	if err != nil || len(dec2Privs) != 2 || !dec2HasPos || dec2Pos != pos || string(dec2.Response) != "ok" {
		t.Fatalf("DecodeRecord(sorted/dedup) = (%+v, %v), want 2 entries", dec2, err)
	}
}

func TestDecodeRecordAllFlagBitCombinations(t *testing.T) {
	t0 := time.Unix(40, 0).UTC()
	exp := t0.Add(5 * time.Minute)
	var fence, hash [sha256.Size]byte
	for i := range fence {
		fence[i] = byte(i + 1)
		hash[i] = byte(i + 33)
	}
	privs := []PrivilegeEntry{AdminPrivilege(), SchemaPrivilege(authz.PrivCreate, 7)}
	privBytes, err := EncodePrivileges(privs)
	if err != nil {
		t.Fatal(err)
	}
	pos := commitrequest.CommitPos{LSN: 17, RefLSN: opt.Some(logentry.LSN(0)), CatalogVersion: 11, ShardMapEpoch: 3}
	for mask := range 8 {
		fenced := mask&1 != 0
		hasPrivs := mask&2 != 0
		hasPos := mask&4 != 0
		tag := byte(RecordOfTransaction)
		if fenced {
			tag |= recordFencedBit
		}
		if hasPrivs {
			tag |= recordPrivilegesBit
		}
		if hasPos {
			tag |= recordCommitPosBit
		}
		buf := []byte{tag}
		if fenced {
			buf = append(buf, fence[:]...)
		}
		buf = append(buf, hash[:]...)
		buf = binary.BigEndian.AppendUint64(buf, uint64(t0.UnixNano()))
		buf = binary.BigEndian.AppendUint64(buf, uint64(exp.UnixNano()))
		if hasPos {
			buf = commitrequest.AppendCommitPos(buf, pos)
		}
		if hasPrivs {
			buf = append(buf, privBytes...)
		}
		buf = append(buf, "payload"...)

		r, err := DecodeRecord(buf)
		if err != nil {
			t.Fatalf("mask=%03b (tag=0x%02x): DecodeRecord failed: %v", mask, tag, err)
		}
		if r.Kind != RecordOfTransaction || r.Fenced != fenced || r.Hash != hash || !r.Committed.Equal(t0) || !r.Expires.Equal(exp) || string(r.Response) != "payload" {
			t.Fatalf("mask=%03b: unexpected record %+v", mask, r)
		}
		if fenced && r.Fence != fence {
			t.Fatalf("mask=%03b: fence mismatch", mask)
		}
		gotPrivs, gotHasPrivs := r.Privileges.Get()
		if gotHasPrivs != hasPrivs || (hasPrivs && len(gotPrivs) != len(privs)) {
			t.Fatalf("mask=%03b: privs = (%d, %v), want (%d, %v)", mask, len(gotPrivs), gotHasPrivs, len(privs), hasPrivs)
		}
		gotPos, gotHasPos := r.CommitPos.Get()
		if gotHasPos != hasPos || (hasPos && gotPos != pos) {
			t.Fatalf("mask=%03b: pos = (%+v, %v), want (%+v, %v)", mask, gotPos, gotHasPos, pos, hasPos)
		}
		if hasPos {
			bad := append([]byte(nil), buf...)
			posOff := 1 + sha256.Size + 2*commitrequest.LeaderTimeBytes
			if fenced {
				posOff += recordFenceBytes
			}
			bad[posOff+8] = 2 // invalid has_ref flag
			if _, err := DecodeRecord(bad); err == nil {
				t.Fatalf("mask=%03b: invalid CommitPos flag unexpectedly decoded", mask)
			}
		}
	}
}

type fakeRemovalCommitter struct {
	calls int
	ans   commitrequest.Answer
	err   error
}

func (c *fakeRemovalCommitter) Commit(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
	c.calls++
	return c.ans, c.err
}

type fakeRemovalView struct {
	snapshots.View
	data map[string][]byte
}

func (v *fakeRemovalView) LSN() logentry.LSN            { return 1 }
func (v *fakeRemovalView) CatalogVersion() logentry.LSN { return 1 }
func (v *fakeRemovalView) Close() error                 { return nil }

func (v *fakeRemovalView) Get(key []byte) ([]byte, bool, error) {
	val, ok := v.data[string(key)]
	return val, ok, nil
}

func (v *fakeRemovalView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for k, val := range v.data {
		kb := []byte(k)
		if string(kb) < string(lower) || (upper != nil && string(kb) >= string(upper)) {
			continue
		}
		if err := fn(kb, val); err != nil {
			return err
		}
	}
	return nil
}

func TestRemoveRecordsKeepsValidOverwrittenRecord(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	key := append(prefix, "k"...)
	validVal := encodeTestRecord(RecordOfExecuteTx, now, now.Add(time.Hour), "new")
	committer := &fakeRemovalCommitter{}
	var changes int
	var keys Keys
	sp := RemovalShard{
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(now) },
		Committer:     committer,
		Keys:          &keys,
		Records:       NewCounter(func(int64, int64) { changes++ }),
		ReadLSN:       func(context.Context) (logentry.LSN, error) { return 1, nil },
		ViewAt: func(context.Context, logentry.LSN) (snapshots.View, error) {
			return &fakeRemovalView{data: map[string][]byte{string(key): validVal}}, nil
		},
		Applied: func(context.Context, logentry.Ticket) error {
			t.Fatal("Applied must not be called when overwritten record is valid")
			return nil
		},
	}
	if err := removeRecords(t.Context(), sp, [][]byte{key}, now); err != nil {
		t.Fatalf("removeRecords = %v, want nil", err)
	}
	if committer.calls != 0 {
		t.Fatalf("removeRecords issued %d commit(s) for a valid overwritten record, want 0", committer.calls)
	}
	if changes != 0 {
		t.Fatalf("removeRecords updated record counter %d time(s), want 0", changes)
	}
}

func TestRemovalAbortedCommitLeavesCountUnchanged(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	key := append(prefix, "expired"...)
	expiredVal := encodeTestRecord(RecordOfExecuteTx, now.Add(-2*time.Hour), now.Add(-time.Hour), "old")
	committer := &fakeRemovalCommitter{
		ans: commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict},
	}
	var gotN, gotB int64
	var keys Keys
	records := NewCounter(func(n, bytes int64) { gotN, gotB = n, bytes })
	records.Change(1, int64(len(key)+len(expiredVal)))
	applied := false
	sp := RemovalShard{
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(now) },
		Committer:     committer,
		Keys:          &keys,
		Records:       records,
		ReadLSN:       func(context.Context) (logentry.LSN, error) { return 1, nil },
		ViewAt: func(context.Context, logentry.LSN) (snapshots.View, error) {
			return &fakeRemovalView{data: map[string][]byte{string(key): expiredVal}}, nil
		},
		Applied: func(context.Context, logentry.Ticket) error {
			applied = true
			return nil
		},
	}
	r := NewRemoval(RemovalDeps{
		Shards: func() []RemovalShard { return []RemovalShard{sp} },
		Wake:   func() {},
	})
	next, err := r.Step(t.Context())
	if err != nil || next == background.Now() {
		t.Fatalf("Removal.Step on Aborted = (%+v, %v), want not Now()", next, err)
	}
	if committer.calls != 1 {
		t.Fatalf("Commit calls = %d, want 1", committer.calls)
	}
	if applied {
		t.Fatal("Applied must not run when Commit answered Aborted")
	}
	wantBytes := int64(len(key) + len(expiredVal))
	if gotN != 1 || gotB != wantBytes {
		t.Fatalf("counter after Aborted = (%d, %d), want (1, %d)", gotN, gotB, wantBytes)
	}
}

func TestRemovalRespectsDeletableUpToBehindWallClock(t *testing.T) {
	now := time.Unix(10_000, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	key := append(prefix, "k-delayed"...)
	expires := now.Add(-time.Hour)
	recVal := encodeTestRecord(RecordOfExecuteTx, expires.Add(-time.Hour), expires, "resp")
	committer := &fakeRemovalCommitter{
		ans: commitrequest.Answer{Kind: commitrequest.Committed},
	}
	var gotN, gotB int64
	var keys Keys
	records := NewCounter(func(n, bytes int64) { gotN, gotB = n, bytes })
	records.Change(1, int64(len(key)+len(recVal)))
	// DeletableUpTo lags 2 hours behind wall clock now (1 hour before expires).
	cutoff := expires.Add(-time.Hour)
	applied := 0
	sp := RemovalShard{
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(cutoff) },
		Committer:     committer,
		Keys:          &keys,
		Records:       records,
		ReadLSN:       func(context.Context) (logentry.LSN, error) { return 1, nil },
		ViewAt: func(context.Context, logentry.LSN) (snapshots.View, error) {
			return &fakeRemovalView{data: map[string][]byte{string(key): recVal}}, nil
		},
		Applied: func(context.Context, logentry.Ticket) error {
			applied++
			return nil
		},
	}
	r := NewRemoval(RemovalDeps{
		Shards: func() []RemovalShard { return []RemovalShard{sp} },
		Wake:   func() {},
	})
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatalf("Removal.Step with D < expires: %v", err)
	}
	if committer.calls != 0 || applied != 0 || gotN != 1 {
		t.Fatalf("Removal deleted record while D < expires: calls=%d applied=%d count=%d", committer.calls, applied, gotN)
	}

	// Once DeletableUpTo reaches expires, Removal deletes the record.
	cutoff = expires
	if _, err := r.Step(t.Context()); err != nil {
		t.Fatalf("Removal.Step with D == expires: %v", err)
	}
	if committer.calls != 1 || applied != 1 || gotN != 0 || gotB != 0 {
		t.Fatalf("Removal did not delete record once D == expires: calls=%d applied=%d count=%d bytes=%d", committer.calls, applied, gotN, gotB)
	}
}

func TestRemovalAfterIgnoresWallClock(t *testing.T) {
	r := NewRemoval(RemovalDeps{
		Shards: func() []RemovalShard { return nil },
		Wake:   func() {},
	})
	next := r.after()
	if next != background.After(removalInterval) {
		t.Fatalf("Removal.after() = %+v, want After(%s)", next, removalInterval)
	}
}
