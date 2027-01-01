package queryprocessor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// keyedRun is a batch with an idempotency key that a test sends: its tenant
// ID, its key, its TTL, the byte of its hash, and the response that it
// records. The zero TTL is one hour.
type keyedRun struct {
	tn       tenant.Key
	key      string
	ttl      time.Duration
	hash     byte
	response string
	// fit, when not nil, runs after the steps of each run, before the
	// commit.
	fit func()
	// responses counts the calls of Response.
	responses int
}

// send runs steps as the batch k. It returns the response that Replay got,
// or nil when the batch ran and committed.
func (k *keyedRun) send(t testing.TB, l *Processor, steps ...Step) ([]byte, error) {
	t.Helper()
	ttl := k.ttl
	if ttl == 0 {
		ttl = time.Hour
	}
	var replay []byte
	key := &Idempotency{
		Key:  k.key,
		TTL:  ttl,
		Hash: [sha256.Size]byte{k.hash},
		Response: func() ([]byte, error) {
			k.responses++
			return []byte(k.response), nil
		},
		Replay: func(response []byte) error {
			replay = bytes.Clone(response)
			return nil
		},
	}
	var fit func([]exec.Result) error
	if k.fit != nil {
		fit = func([]exec.Result) error {
			k.fit()
			return nil
		}
	}
	_, err := executeTx(l, t.Context(), k.tn, steps, fit, key)
	return replay, err
}

// ran runs steps as the batch k, and fails the test unless the batch ran and
// committed.
func (k *keyedRun) ran(t testing.TB, l *Processor, steps ...Step) {
	t.Helper()
	if replay, err := k.send(t, l, steps...); err != nil || replay != nil {
		t.Fatalf("the batch with the key %q = %q, %v, want a run that commits", k.key, replay, err)
	}
}

// replayed runs steps as the batch k, and fails the test unless the batch
// got the first response want.
func (k *keyedRun) replayed(t testing.TB, l *Processor, want string, steps ...Step) {
	t.Helper()
	if replay, err := k.send(t, l, steps...); err != nil || string(replay) != want {
		t.Fatalf("the batch with the key %q = %q, %v, want the first response %q", k.key, replay, err, want)
	}
}

// count returns the number of the rows of the table t.
func count(t *testing.T, l *Processor) int {
	t.Helper()
	return len(query(t, l, "SELECT id FROM t").Rows)
}

// readRecord returns the record of the key name with no tenant ID in the last
// state of e, and false when the state has none.
func readRecord(t *testing.T, e *env, name string) (idempotency.Record, bool) {
	t.Helper()
	key, err := idempotency.RecordKey(tenant.Key{}, name)
	if err != nil {
		t.Fatal(err)
	}
	value, found, err := lastState(t, e).Get(key)
	if err != nil || !found {
		return idempotency.Record{}, false
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		t.Fatal(err)
	}
	return r, true
}

func objectPrivBytes(t *testing.T, e *env, objName string, targetKind idempotency.PrivilegeTargetKind, privs ...authz.Privilege) []byte {
	t.Helper()
	target, found, err := catalog.Get(lastState(t, e).Get).Name(catalog.PublicID, objName)
	if err != nil || !found {
		t.Fatalf("object %q = (%+v, %t, %v), want found", objName, target, found, err)
	}
	entries := make([]idempotency.PrivilegeEntry, 0, len(privs))
	for _, priv := range privs {
		entries = append(entries, idempotency.ObjectPrivilege(targetKind, priv, catalog.PublicID, target.ID))
	}
	b, err := idempotency.EncodePrivileges(entries)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

const (
	createIDs     = "CREATE TABLE t (id INT64, PRIMARY KEY (id))"
	insert1       = "INSERT INTO t (id) VALUES (1)"
	insert2       = "INSERT INTO t (id) VALUES (2)"
	deleteNoMatch = "DELETE FROM t WHERE id = 999"
)

// A batch with a recorded key and the same hash runs nothing, and gets the
// first response. Another hash gets IDEMPOTENCY_KEY_REUSED. The same key of
// another tenant ID is another record, so its batch runs.
func TestARecordedKeyReplaysTheFirstResponseOfTheSameRequest(t *testing.T) {
	metrics := newRecordedMetrics()
	l := startWith(t, metrics)
	batch(t, l, step(createIDs), step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE u (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	first := &keyedRun{key: "order-1", hash: 1, response: "first"}
	first.ran(t, l, step(insert1))

	again := &keyedRun{key: "order-1", hash: 1, response: "second"}
	again.replayed(t, l, "first", step(insert2))
	if n := count(t, l); n != 1 {
		t.Fatalf("after the resend, t has %d rows, want 1", n)
	}
	other := &keyedRun{key: "order-1", hash: 2, response: "other"}
	_, err := other.send(t, l, step(insert2))
	wantReason(t, "a batch with the recorded key and another hash", err, reasons.IdempotencyKeyReused)

	tenantA, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	ofTenant := &keyedRun{tn: tenantA, key: "order-1", hash: 1, response: "tenant"}
	ofTenant.ran(t, l, step("INSERT INTO u (id) VALUES (2)"))
	if n := len(query(t, l, "CROSS TENANT SELECT id FROM u").Rows); n != 1 {
		t.Fatalf("after the batch of another tenant ID, u has %d rows, want 1", n)
	}
	if again.responses != 0 || other.responses != 0 {
		t.Errorf("the batches that did not run asked for their responses %d and %d times, want 0", again.responses, other.responses)
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.commits[kindBatch] != 3 || metrics.records != 2 {
		t.Errorf("the leader counted %d commits and %d records, want 3 commits (CREATE TABLE and two keyed batches) and 2 records", metrics.commits[kindBatch], metrics.records)
	}
}

// The record holds the kind, the hash, the leader time of the entry of the
// commit, that time plus the TTL, and the response.
func TestTheRecordHoldsTheLeaderTimeOfItsEntry(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	k := &keyedRun{key: "k", ttl: 90 * time.Minute, hash: 7, response: "response"}
	k.ran(t, l, step(deleteNoMatch))
	r, ok := readRecord(t, e, "k")
	if !ok {
		t.Fatal("the state has no record of the key")
	}
	at := lastEntry(t, e).EntryDate().Time()
	if r.Kind != idempotency.RecordOfExecuteTx || r.Hash != [sha256.Size]byte{7} || !r.Committed.Equal(at) || !r.Expires.Equal(at.Add(90*time.Minute)) || string(r.Response) != "response" {
		t.Fatalf("the record is %+v, want a batch with the hash 7, the commit time %v, the expiry %v, and the response \"response\"", r, at, at.Add(90*time.Minute))
	}
}

// A batch with a key that fails records nothing, so the same request runs
// again.
func TestAKeyedBatchThatFailsRecordsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	batch(t, l, step(insert1))
	k := &keyedRun{key: "k", hash: 1, response: "r"}
	_, err := k.send(t, l, step(insert1))
	wantReason(t, "a keyed batch that inserts a row that exists", err, reasons.UniqueViolation)
	if _, ok := readRecord(t, e, "k"); ok {
		t.Fatal("the batch that failed recorded its key")
	}
	k.ran(t, l, step(insert2))
}

// A record is valid until its expiry time. From then on, the same request
// runs as a new transaction, and records a new first response.
func TestARequestAtTheExpiryTimeRunsAgain(t *testing.T) {
	c := &setClock{now: t0}
	e := newEnv(t, true)
	l := e.start(t, c)
	batch(t, l, step(createIDs))
	first := &keyedRun{key: "k", ttl: time.Hour, hash: 1, response: "first"}
	first.ran(t, l, step(insert1))
	exp := lastEntry(t, e).EntryDate().Time().Add(time.Hour)
	c.set(exp.Add(-time.Nanosecond))
	(&keyedRun{key: "k", ttl: time.Hour, hash: 1, response: "x"}).replayed(t, l, "first", step(insert2))
	c.set(exp)
	(&keyedRun{key: "k", ttl: time.Hour, hash: 1, response: "second"}).ran(t, l, step(insert2))
	(&keyedRun{key: "k", ttl: time.Hour, hash: 1, response: "y"}).replayed(t, l, "second", step(insert2))
	if n := count(t, l); n != 2 {
		t.Fatalf("t has %d rows, want 2", n)
	}
}

// A batch whose statements all only read (SELECT or EXPLAIN) rejects an
// idempotency key with INVALID_REQUEST before executing, before checking any
// recorded key, and without writing a record. A batch with a writing step
// keeps its record and replay even when that step matches no row. An all-read
// batch without a key still succeeds and records nothing.
func TestAKeyedBatchThatOnlyReadsFailsBeforeRunning(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createIDs))
	// Seed an existing record to verify the pre-execution guard fires before
	// recorded-key lookup (returns INVALID_REQUEST, not IDEMPOTENCY_KEY_REUSED).
	(&keyedRun{key: "existing", hash: 9, response: "seed"}).ran(t, l, step(deleteNoMatch))

	for _, tc := range []struct {
		name        string
		key         string
		steps       []Step
		wantGuide   string
		forbidGuide string
	}{
		{"single SELECT", "ro-select", []Step{step("SELECT 1")}, "read_only", "Query"},
		{"SELECT from table", "ro-table", []Step{step("SELECT id FROM t")}, "read_only", "Query"},
		{"EXPLAIN SELECT", "ro-explain-select", []Step{step("EXPLAIN SELECT id FROM t")}, "read_only", "Query"},
		{"EXPLAIN INSERT", "ro-explain-insert", []Step{step("EXPLAIN INSERT INTO t (id) VALUES (1)")}, "Query", "read_only"},
		{"SELECT plus EXPLAIN DELETE", "ro-sel-explain-del", []Step{step("SELECT id FROM t"), step("EXPLAIN DELETE FROM t WHERE id = 1")}, "Query", "read_only"},
		{"multiple read steps", "ro-multi", []Step{step("SELECT id FROM t"), step("EXPLAIN SELECT 1")}, "read_only", "Query"},
		{"recorded key with SELECT", "existing", []Step{step("SELECT 1")}, "read_only", "Query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := &keyedRun{key: tc.key, hash: 1, response: "read"}
			_, err := k.send(t, l, tc.steps...)
			wantReason(t, tc.name, err, reasons.InvalidRequest)
			if err != nil {
				msg := err.Error()
				if !strings.Contains(msg, tc.wantGuide) {
					t.Errorf("%s: error %q does not guide caller to %s", tc.name, msg, tc.wantGuide)
				}
				if strings.Contains(msg, tc.forbidGuide) {
					t.Errorf("%s: error %q should not mention %s", tc.name, msg, tc.forbidGuide)
				}
				if strings.Contains(msg, "TTL") || strings.Contains(msg, "idempotency_ttl") {
					t.Errorf("%s: error %q should not mention TTL or idempotency_ttl", tc.name, msg)
				}
				if strings.HasSuffix(msg, ".") {
					t.Errorf("%s: error %q ends with a period", tc.name, msg)
				}
			}
			if k.responses != 0 {
				t.Errorf("%s: Response callback ran %d times, want 0", tc.name, k.responses)
			}
			if tc.key != "existing" {
				if _, ok := readRecord(t, e, tc.key); ok {
					t.Errorf("%s: wrote an idempotency record for key %q", tc.name, tc.key)
				}
			}
		})
	}
	wantRecords(t, metrics, 1, -1)

	// Unkeyed all-read batch still succeeds and records nothing.
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("SELECT id FROM t")}, nil, nil); err != nil {
		t.Fatalf("unkeyed all-read batch = %v, want nil", err)
	}
	wantRecords(t, metrics, 1, -1)

	// Zero-row writing steps (and mixed SELECT + zero-row write) keep their
	// record and replay.
	for _, tc := range []struct {
		name  string
		key   string
		steps []Step
	}{
		{"DELETE 0 rows", "wr-del-0", []Step{step(deleteNoMatch)}},
		{"INSERT SELECT 0 rows", "wr-ins-0", []Step{step("INSERT INTO t (id) SELECT id FROM t WHERE id = 999")}},
		{"SELECT plus DELETE 0 rows", "wr-mix-0", []Step{step("SELECT id FROM t"), step(deleteNoMatch)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := &keyedRun{key: tc.key, hash: 1, response: "ok-" + tc.key}
			k.ran(t, l, tc.steps...)
			k.replayed(t, l, "ok-"+tc.key, tc.steps...)
			if _, ok := readRecord(t, e, tc.key); !ok {
				t.Errorf("%s: missing idempotency record for key %q", tc.name, tc.key)
			}
		})
	}
}

// A keyed batch that writes no table rows (a SELECT paired with a zero-row
// DELETE) records only its key. A commit of another transaction into what it
// read, after its snapshot, does not make it conflict: it conflicts on the
// key of its record alone.
func TestAKeyedBatchWithNoTableWritesConflictsOnItsKeyAlone(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createIDs))
	k := &keyedRun{key: "k", hash: 1, response: "read"}
	k.fit = func() {
		if k.responses == 0 {
			batch(t, l, step(insert1))
		}
	}
	k.ran(t, l, step("SELECT id FROM t"), step(deleteNoMatch))
	if k.responses != 1 {
		t.Errorf("the batch ran %d times, want 1", k.responses)
	}
	if _, ok := readRecord(t, e, "k"); !ok {
		t.Error("the batch with no table writes did not record its key")
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if n := metrics.conflicts[kindBatch]; n != 0 {
		t.Errorf("the leader counted %d conflicts, want 0", n)
	}
}

// A read_only=false interactive transaction with an idempotency key that only
// reads (or runs 0 steps) commits and leaves an empty-response record with no
// rows, because BeginTx cannot know later statements and callers may commit
// without writing after reading.
func TestAKeyedInteractiveTransactionWithOnlyReadsLeavesEmptyRecord(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	for _, tc := range []struct {
		name  string
		key   string
		steps []Step
	}{
		{"only SELECT", "it-ro", []Step{step("SELECT 1")}},
		{"zero steps", "it-empty", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, replayed := interactiveKey(tc.key, "")
			if err := commitWith(t, l, k, tc.steps...); err != nil {
				t.Fatalf("commit %s = %v, want nil", tc.name, err)
			}
			r, ok := readRecord(t, e, tc.key)
			if !ok {
				t.Fatalf("%s: expected idempotency record at commit", tc.name)
			}
			if r.Kind != idempotency.RecordOfTransaction || len(r.Response) != 0 {
				t.Fatalf("%s: record = (kind=%d, responseLen=%d), want (RecordOfTransaction, 0)", tc.name, r.Kind, len(r.Response))
			}
			k2, replayed2 := interactiveKey(tc.key, "ignored")
			if err := commitWith(t, l, k2, tc.steps...); err != nil {
				t.Fatalf("replay %s = %v, want nil", tc.name, err)
			}
			if !replayed2.got || replayed.got {
				t.Fatalf("%s: replayed=(first=%v, second=%v), want (false, true)", tc.name, replayed.got, replayed2.got)
			}
		})
	}
}

// Two batches with one key at the same time run once. The second waits
// while the first is in progress, and then gets its response. A third one
// with another request gets IDEMPOTENCY_KEY_REUSED after the first ended.
func TestBatchesWithOneKeyAtTheSameTimeRunOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l, step(createIDs))
		inFit, resume := make(chan struct{}), make(chan struct{})
		first := &keyedRun{key: "k", hash: 1, response: "first"}
		first.fit = func() {
			close(inFit)
			<-resume
		}
		type result struct {
			replay []byte
			err    error
		}
		firstDone := make(chan result, 1)
		go func() {
			replay, err := first.send(t, l, step(insert1))
			firstDone <- result{replay, err}
		}()
		<-inFit
		second := &keyedRun{key: "k", hash: 1, response: "second"}
		third := &keyedRun{key: "k", hash: 2, response: "third"}
		secondDone, thirdDone := make(chan result, 1), make(chan result, 1)
		go func() {
			replay, err := second.send(t, l, step(insert1))
			secondDone <- result{replay, err}
		}()
		go func() {
			replay, err := third.send(t, l, step(insert2))
			thirdDone <- result{replay, err}
		}()
		synctest.Wait()
		if len(secondDone) != 0 || len(thirdDone) != 0 {
			t.Fatal("a batch with the key ended while the first one was in progress")
		}
		close(resume)
		if r := <-firstDone; r.err != nil || r.replay != nil {
			t.Fatalf("the first batch = %q, %v, want a run that commits", r.replay, r.err)
		}
		if r := <-secondDone; r.err != nil || string(r.replay) != "first" {
			t.Fatalf("the second batch = %q, %v, want the first response", r.replay, r.err)
		}
		r := <-thirdDone
		wantReason(t, "the batch of another request", r.err, reasons.IdempotencyKeyReused)
		if second.responses != 0 || third.responses != 0 {
			t.Errorf("the batches that waited ran %d and %d times, want 0", second.responses, third.responses)
		}
		if n := count(t, l); n != 1 {
			t.Fatalf("t has %d rows, want 1", n)
		}
	})
}

// The record counts toward the write limit of its transaction, by the bytes
// of its key and its value. A batch whose record fills the limit exactly
// commits, and one byte more fails with TX_TOO_LARGE.
func TestTheRecordCountsTowardTheWriteLimit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	key, err := idempotency.RecordKey(tenant.Key{}, "k")
	if err != nil {
		t.Fatal(err)
	}
	privBytes := objectPrivBytes(t, e, "t", idempotency.PrivTargetTable, authz.PrivDelete, authz.PrivSelect)
	fits := account.WritesMax - int(idempotency.RecordSize(key, nil, fencetoken.Digest{}, privBytes))
	over := &keyedRun{key: "k", hash: 1, response: strings.Repeat("r", fits+1)}
	_, err = over.send(t, l, step(deleteNoMatch))
	wantLimit(t, "a batch whose record is one byte over the limit", err, reasons.TxTooLarge, "writes")
	(&keyedRun{key: "k", hash: 1, response: strings.Repeat("r", fits)}).ran(t, l, step(deleteNoMatch))
}

// A removal removes the records whose expiry time passed, and keeps the
// others. The leader then counts the records that remain.
func TestARemovalRemovesTheExpiredRecords(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	c := &setClock{now: t0}
	l, err := startOn(t.Context(), e.log, e.machine.Views(), c, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createIDs))
	(&keyedRun{key: "short", ttl: time.Second, hash: 1, response: "s"}).ran(t, l, step(deleteNoMatch))
	shortExp := lastEntry(t, e).LeaderTime.Time().Add(time.Second)
	(&keyedRun{key: "long", ttl: time.Hour, hash: 1, response: "long"}).ran(t, l, step(deleteNoMatch))
	longKey, err := idempotency.RecordKey(tenant.Key{}, "long")
	if err != nil {
		t.Fatal(err)
	}
	wantRecords(t, metrics, 2, -1)
	c.set(shortExp)
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	if _, ok := readRecord(t, e, "short"); ok {
		t.Error("the removal kept the expired record")
	}
	if _, ok := readRecord(t, e, "long"); !ok {
		t.Error("the removal removed the valid record")
	}
	privBytes := objectPrivBytes(t, e, "t", idempotency.PrivTargetTable, authz.PrivDelete, authz.PrivSelect)
	wantRecords(t, metrics, 1, idempotency.RecordSize(longKey, []byte("long"), fencetoken.Digest{}, privBytes))
}

// wantRecords fails the test unless the leader counted n records of bytes
// bytes. A negative bytes is not checked.
func wantRecords(t *testing.T, m *recordedMetrics, n, bytes int64) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.records != n || bytes >= 0 && m.recordBytes != bytes {
		t.Fatalf("the leader counts %d records of %d bytes, want %d records of %d bytes", m.records, m.recordBytes, n, bytes)
	}
}

// A removal leaves the record of a key that a transaction holds: that
// transaction reads the record, or writes a new one.
func TestARemovalLeavesTheKeyOfATransactionInProgress(t *testing.T) {
	e := newEnv(t, true)
	c := &setClock{now: t0}
	l := e.start(t, c)
	batch(t, l, step(createIDs))
	(&keyedRun{key: "k", ttl: time.Second, hash: 1, response: "r"}).ran(t, l, step(deleteNoMatch))
	c.set(t0.Add(time.Hour))
	key, err := idempotency.RecordKey(tenant.Key{}, "k")
	if err != nil {
		t.Fatal(err)
	}
	release, _ := l.inProgress.Try(key)
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	if _, ok := readRecord(t, e, "k"); !ok {
		t.Fatal("the removal removed the record of a key in progress")
	}
	release()
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	if _, ok := readRecord(t, e, "k"); ok {
		t.Fatal("the removal kept the expired record after its key was released")
	}
}

// A removal reads each record again before it removes it. A new record that
// a commit wrote at the key after the removal found the expired one stays.
func TestARemovalKeepsTheNewRecordOfAnExpiredKey(t *testing.T) {
	e := newEnv(t, true)
	c := &setClock{now: t0}
	l := e.start(t, c)
	batch(t, l, step(createIDs))
	(&keyedRun{key: "k", ttl: time.Second, hash: 1, response: "old"}).ran(t, l, step(deleteNoMatch))
	c.set(t0.Add(time.Hour))
	(&keyedRun{key: "k", ttl: time.Hour, hash: 1, response: "new"}).ran(t, l, step(deleteNoMatch))
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	r, ok := readRecord(t, e, "k")
	if !ok || string(r.Response) != "new" {
		t.Fatalf("after the removal, the key has the record %+v, %v, want the new record", r, ok)
	}
}

// removeAll runs the steps of a removal of the expired records of l until
// the removal ended, and returns the error of a step that failed.
func removeAll(ctx context.Context, l *Processor) error {
	r := l.Removal(func() {})
	for {
		next, err := r.Step(ctx)
		if err != nil || next != background.Now() {
			return err
		}
	}
}

// A record whose value does not decode is committed data that the leader
// cannot read correctly. A batch with its key fails, and the step of the
// removal returns the error to its owner, which stops the leader.
func TestARecordThatDoesNotDecodeFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		key, err := idempotency.RecordKey(tenant.Key{}, "k")
		if err != nil {
			t.Fatal(err)
		}
		tx := begin(t, l)
		if err := tx.Put(key, []byte{byte(idempotency.RecordOfExecuteTx)}); err != nil {
			t.Fatal(err)
		}
		if err := commitTx(t.Context(), l, tx, l.adj.Commit); err != nil {
			t.Fatal(err)
		}
		batch(t, l, step(createIDs))
		if _, err := (&keyedRun{key: "k", hash: 1}).send(t, l, step(deleteNoMatch)); err == nil {
			t.Error("a batch with the key of a record that does not decode ran")
		}
		if err := removeAll(t.Context(), l); err == nil {
			t.Error("the removal of a record that does not decode returned nil")
		}
	})
}

// A removal whose commit fails with an error of the DB, such as a Journal
// that is closed, ends, and removes the records at the next removal. A
// removal whose commit fails with another error returns it.
func TestARemovalThatFailsToCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, true)
		c := &setClock{now: t0}
		l := e.start(t, c)
		batch(t, l, step(createIDs))
		(&keyedRun{key: "k", ttl: time.Second, hash: 1, response: "r"}).ran(t, l, step(deleteNoMatch))
		c.set(t0.Add(time.Hour))
		e.log.appendErr = journal.ErrClosed
		if err := removeAll(t.Context(), l); err != nil {
			t.Fatalf("the removal returned %v after a commit that the closed Journal refused, want its end", err)
		}
		if _, ok := readRecord(t, e, "k"); !ok {
			t.Fatal("the removal that failed removed the record")
		}

		e.log.appendErr = errors.New("the disk failed")
		if err := removeAll(t.Context(), l); err == nil {
			t.Fatal("the removal returned nil after a commit that failed with an error outside the DB")
		}
	})
}

// A request that waits for a key in progress stops waiting when its context
// ends, and fails with the error of the context.
func TestAWaitForAKeyEndsWithItsContext(t *testing.T) {
	var keys idempotency.Keys
	release, _ := keys.Try([]byte("k"))
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := keys.Acquire(ctx, []byte("k"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire after the end of its context = %v, want the error of the context", err)
	}
}

// interactiveKey returns the idempotency key key of an interactive
// transaction, with a TTL of one hour, the hash of a begin with the first
// byte 1, and the response response. Its Replay keeps the first response
// that it got.
func interactiveKey(key, response string) (*InteractiveKey, *replayed) {
	r := &replayed{}
	return &InteractiveKey{
		Key:      key,
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{1},
		Response: func() ([]byte, error) { return []byte(response), nil },
		Replay: func(response []byte, _ logentry.LSN) error {
			r.got, r.response = true, string(response)
			return nil
		},
	}, r
}

// replayed is what Replay of an interactive key got.
type replayed struct {
	got      bool
	response string
}

// commitWith runs the steps in an interactive transaction with the key k,
// and commits it.
func commitWith(t *testing.T, l *Processor, k *InteractiveKey, steps ...Step) error {
	t.Helper()
	return l.Transaction(t.Context(), Begin{Key: k, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		for _, s := range steps {
			if _, err := tx.Execute(s); err != nil {
				return Rollback, err
			}
		}
		return Commit, nil
	})
}

// An interactive transaction with a recorded key and the same begin runs
// nothing, and gets the first response of the commit. Its statements are
// not compared. A begin with another hash, a batch with a key that an
// interactive transaction recorded, and an interactive transaction with a
// key that a batch recorded get IDEMPOTENCY_KEY_REUSED: a record replays
// only to the kind of RPC that wrote it.
func TestAnInteractiveTransactionWithARecordedKeyReplays(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createIDs))
	first, _ := interactiveKey("k", "commit")
	if err := commitWith(t, l, first, step(insert1)); err != nil {
		t.Fatal(err)
	}
	r, ok := readRecord(t, e, "k")
	if !ok || r.Kind != idempotency.RecordOfTransaction || r.Hash != ([sha256.Size]byte{1}) || string(r.Response) != "commit" {
		t.Fatalf("the record is %+v, %v, want an interactive record with the hash of its begin and the response \"commit\"", r, ok)
	}
	again, got := interactiveKey("k", "x")
	ran := false
	err := l.Transaction(t.Context(), Begin{Key: again, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		ran = true
		return Commit, nil
	})
	if err != nil || ran || !got.got || got.response != "commit" {
		t.Fatalf("the transaction with the recorded key = %v, ran %v, replayed %+v, want the first response of the commit and no run", err, ran, got)
	}
	other, got := interactiveKey("k", "x")
	other.Hash = [sha256.Size]byte{2}
	err = commitWith(t, l, other, step(insert2))
	wantReason(t, "a begin with another hash and a recorded key", err, reasons.IdempotencyKeyReused)
	if got.got {
		t.Fatalf("the begin with another hash replayed %+v, want no replay", got)
	}
	_, err = (&keyedRun{key: "k", hash: 1}).send(t, l, step(insert2))
	wantReason(t, "a batch with the key of an interactive transaction", err, reasons.IdempotencyKeyReused)

	(&keyedRun{key: "b", hash: 1, response: "batch"}).ran(t, l, step(insert2))
	fromBatch, got := interactiveKey("b", "x")
	err = commitWith(t, l, fromBatch, step("INSERT INTO t (id) VALUES (3)"))
	wantReason(t, "an interactive transaction with the key of a batch", err, reasons.IdempotencyKeyReused)
	if got.got {
		t.Fatalf("the transaction with the key of a batch replayed %+v, want no replay", got)
	}
	if n := count(t, l); n != 2 {
		t.Fatalf("t has %d rows, want 2", n)
	}
	wantEnded(t, "after the replays", l, newRecordedMetrics())
}

// A begin with a key in progress waits for that transaction. When the wait
// reaches snapshots.HoldMax, the begin fails with TX_CONFLICT, and counts
// nothing in progress.
func TestABeginWaitsForAKeyInProgressUpToTheLimitOfASnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		metrics := newRecordedMetrics()
		e := newEnv(t, true)
		l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
		if err != nil {
			t.Fatal(err)
		}
		key, err := idempotency.RecordKey(tenant.Key{}, "k")
		if err != nil {
			t.Fatal(err)
		}
		release, _ := l.inProgress.Try(key)
		k, _ := interactiveKey("k", "r")
		done := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			done <- l.Transaction(t.Context(), Begin{Key: k, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) { return Commit, nil })
		})
		sleep(t, snapshots.HoldMax-time.Nanosecond)
		synctest.Wait()
		if len(done) != 0 {
			t.Fatalf("the begin ended with %v before the limit of its wait", <-done)
		}
		sleep(t, time.Nanosecond)
		wg.Wait()
		wantReason(t, "a begin that waited past the limit", <-done, reasons.TxConflict)
		release()
		wantEnded(t, "after the wait", l, metrics)
	})
}

// A keyed interactive transaction that commits counts its record, and one
// that rolls back records nothing.
func TestAKeyedInteractiveTransactionCountsItsRecord(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createIDs))
	k, _ := interactiveKey("rolled-back", "r")
	err = l.Transaction(t.Context(), Begin{Key: k, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		_, err := tx.Execute(step(insert1))
		return Rollback, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := readRecord(t, e, "rolled-back"); ok {
		t.Fatal("a transaction that rolled back recorded its key")
	}
	k, _ = interactiveKey("k", "r")
	if err := commitWith(t, l, k, step(insert1)); err != nil {
		t.Fatal(err)
	}
	key, err := idempotency.RecordKey(tenant.Key{}, "k")
	if err != nil {
		t.Fatal(err)
	}
	privBytes := objectPrivBytes(t, e, "t", idempotency.PrivTargetTable, authz.PrivInsert)
	wantRecords(t, metrics, 1, idempotency.RecordSize(key, []byte("r"), fencetoken.Digest{}, privBytes))
}

// A removal is not a transaction or a query, so the views that it reads
// are not live snapshots: the metric of the oldest snapshot stays 0 while
// the removal reads.
func TestARemovalHoldsNoLiveSnapshot(t *testing.T) {
	e := newEnv(t, true)
	c := &setClock{now: t0}
	l := e.start(t, c)
	batch(t, l, step(createIDs))
	(&keyedRun{key: "k", ttl: time.Second, hash: 1, response: "r"}).ran(t, l, step(deleteNoMatch))
	c.set(t0.Add(time.Hour))
	reads := &snapshotsAtReads{Storage: l.storage, l: l}
	l.storage = reads
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	if _, ok := readRecord(t, e, "k"); ok {
		t.Fatal("the removal kept the expired record")
	}
	if reads.scans == 0 || reads.gets == 0 {
		t.Fatalf("the removal scanned %d times and read %d keys, want both", reads.scans, reads.gets)
	}
	if reads.live != 0 {
		t.Errorf("the removal read with %d live snapshots, want none", reads.live)
	}
}

// snapshotsAtReads is the State Machine as the Query Processor l asks it,
// which counts the reads of its views, and the live snapshots of l at each
// read.
type snapshotsAtReads struct {
	Storage
	l                 *Processor
	scans, gets, live int
}

func (s *snapshotsAtReads) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return snapshotsAtReadsView{View: v, s: s}, nil
}

// snapshotsAtReadsView is a view of a snapshotsAtReads.
type snapshotsAtReadsView struct {
	View
	s *snapshotsAtReads
}

func (v snapshotsAtReadsView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	v.s.scans++
	v.s.live += v.s.l.Snapshots().Len()
	return v.View.Scan(lower, upper, fn)
}

func (v snapshotsAtReadsView) Get(key []byte) ([]byte, bool, error) {
	v.s.gets++
	v.s.live += v.s.l.Snapshots().Len()
	return v.View.Get(key)
}

// When a batch emits events with deferred RETURNING, the final serialized
// response of its idempotency record is larger than the pre-commit
// placeholder. ExecuteBatch charges that final response against
// account.WritesMax: one byte over fails with TX_TOO_LARGE (limit="writes")
// and commits nothing, while the exact limit commits.
func TestFinalizedIdempotencyRecordEnforcesWritesMaxOnEmit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))

	// Batch + EMIT at exact WritesMax and WritesMax+1.
	batchKeyBytes, err := idempotency.RecordKey(tenant.Key{}, "batch-emit")
	if err != nil {
		t.Fatal(err)
	}
	// Measure the exact write charge of the EMIT once.
	var batchEmitWrites int64
	tx := begin(t, l)
	emitSteps := []Step{step("EMIT INTO s (type, payload) VALUES ('e', X'00')")}
	if _, err := run(t.Context(), authorizer{}, l.router, tx, &batchRun{plans: &plancache.Cache{}, parsed: parseSteps(t, emitSteps), steps: emitSteps, auth: DataBatch(internalcap.MintLoopbackDataTx())}, l.lead, nil, firstStepAuth{}, false, stmtStats{}); err != nil {
		t.Fatal(err)
	}
	batchEmitWrites = tx.Account().Writes()
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	runBatch := func(over int) error {
		var finalized bool
		_, _, err := l.ExecuteBatch(t.Context(), Batch{
			Steps: []Step{step("EMIT INTO s (type, payload) VALUES ('e', X'00') RETURNING _seq")},
			Fit: func(r []exec.Result) error {
				if len(r[0].Rows) == 1 && !r[0].Rows[0][0].IsNull() {
					finalized = true
				}
				return nil
			},
			Key: &Idempotency{
				Key:  "batch-emit",
				TTL:  time.Hour,
				Hash: [sha256.Size]byte{1},
				Response: func() ([]byte, error) {
					if !finalized {
						return []byte("small"), nil
					}
					privBytes := objectPrivBytes(t, e, "s", idempotency.PrivTargetStream, authz.PrivEmit)
					fits := account.WritesMax - int(batchEmitWrites) - int(idempotency.RecordSize(batchKeyBytes, nil, fencetoken.Digest{}, privBytes))
					return bytes.Repeat([]byte("b"), fits+over), nil
				},
				Replay: func([]byte) error { return nil },
			},
			Auth: DataBatch(internalcap.MintLoopbackDataTx())})
		return err
	}
	wantLimit(t, "batch EMIT with finalized record 1 byte over WritesMax", runBatch(1), reasons.TxTooLarge, "writes")
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s"); n != 0 {
		t.Fatalf("stream has %d events after TX_TOO_LARGE batch commit, want 0", n)
	}
	if _, ok := readRecord(t, e, "batch-emit"); ok {
		t.Fatal("failed batch commit wrote an idempotency record")
	}
	if err := runBatch(0); err != nil {
		t.Fatalf("batch EMIT at exact WritesMax failed: %v", err)
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s"); n != 1 {
		t.Fatalf("stream has %d events after exact-limit batch commit, want 1", n)
	}
}

// When Interactive or Batch transactions emit events, the recorded metric
// osmia_idempotency_record_bytes matches the exact KV key+value length of the
// finalized record, so expired-key replacement and TTL removal return the
// metric to 0 with zero drift.
func TestFinalizedIdempotencyRecordBytesMetricHasZeroDrift(t *testing.T) {
	metrics := newRecordedMetrics()
	e := newEnv(t, true)
	c := &setClock{now: t0}
	l, err := startOn(t.Context(), e.log, e.machine.Views(), c, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))

	kvRecordBytes := func(name string) int64 {
		t.Helper()
		key, err := idempotency.RecordKey(tenant.Key{}, name)
		if err != nil {
			t.Fatal(err)
		}
		val, found, err := lastState(t, e).Get(key)
		if err != nil || !found {
			t.Fatalf("record %q not found: found=%v err=%v", name, found, err)
		}
		return int64(len(key) + len(val))
	}

	// 1. Interactive + EMIT with a response of 256 bytes.
	itKey, _ := interactiveKey("it-metric", strings.Repeat("i", 256))
	itKey.TTL = time.Second
	if err := commitWith(t, l, itKey, step("EMIT INTO s (type, payload) VALUES ('e', X'01')")); err != nil {
		t.Fatal(err)
	}
	itKV := kvRecordBytes("it-metric")
	wantRecords(t, metrics, 1, itKV)

	// 2. Batch + EMIT where pre-commit response is 8 bytes and post-emit is 384 bytes.
	var batchFinalized bool
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("EMIT INTO s (type, payload) VALUES ('e', X'02') RETURNING _seq")},
		Fit: func(r []exec.Result) error {
			if len(r[0].Rows) == 1 && !r[0].Rows[0][0].IsNull() {
				batchFinalized = true
			}
			return nil
		},
		Key: &Idempotency{
			Key:  "batch-metric",
			TTL:  time.Second,
			Hash: [sha256.Size]byte{3},
			Response: func() ([]byte, error) {
				if !batchFinalized {
					return []byte("pre-emit"), nil
				}
				return bytes.Repeat([]byte("b"), 384), nil
			},
			Replay: func([]byte) error { return nil },
		},
		Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatal(err)
	}
	batchKV := kvRecordBytes("batch-metric")
	wantRecords(t, metrics, 2, itKV+batchKV)

	// 3. Expire both records. Overwrite "it-metric" (without a removal)
	// and verify exact zero-drift replacement, then remove both via removeRecords
	// and verify the byte metric returns to exact 0.
	c.set(t0.Add(2 * time.Second))
	replaceKey, _ := interactiveKey("it-metric", "x")
	replaceKey.TTL = time.Second
	if err := commitWith(t, l, replaceKey, step("SELECT 1")); err != nil {
		t.Fatal(err)
	}
	replacedKV := kvRecordBytes("it-metric")
	wantRecords(t, metrics, 2, replacedKV+batchKV)

	// Delete the expired batch-metric via Removal.
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	wantRecords(t, metrics, 1, replacedKV)

	// Expire the replacement and run full removeExpired.
	c.set(t0.Add(5 * time.Second))
	if err := removeAll(t.Context(), l); err != nil {
		t.Fatal(err)
	}
	wantRecords(t, metrics, 0, 0)
}
