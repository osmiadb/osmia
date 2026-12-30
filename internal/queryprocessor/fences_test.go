package queryprocessor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// testFenceToken returns the digest of the fence token made of 32 bytes of
// b.
func testFenceToken(t testing.TB, b byte) fencetoken.Digest {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{b}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// fenceTest is a leader with the TENANT KEY table r of the tenant type
// tk_string, and the tenant a.
type fenceTest struct {
	t  *testing.T
	l  *Processor
	tn tenant.Key
}

func newFenceTest(t *testing.T) *fenceTest {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TENANT TYPE tk_string AS STRING"), step("CREATE TABLE r (tn tk_string, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)"))
	tn, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	return &fenceTest{t: t, l: l, tn: tn}
}

// run runs the steps as one batch of the tenant of f with the token token.
func (f *fenceTest) run(token fencetoken.Digest, steps ...Step) error {
	_, _, err := f.l.ExecuteBatch(f.t.Context(), Batch{Tenant: f.tn, Steps: steps, Fence: token, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	return err
}

// ok runs the steps as run does, and fails the test on an error.
func (f *fenceTest) ok(what string, token fencetoken.Digest, steps ...Step) {
	f.t.Helper()
	if err := f.run(token, steps...); err != nil {
		f.t.Fatalf("%s: %v", what, err)
	}
}

// send runs the steps as one batch of the tenant of f with the token token
// and the idempotency key key, whose request has a hash with the first byte
// hash and the first response "first". It returns the response that the
// batch replayed, or nil when it replayed none.
func (f *fenceTest) send(key string, token fencetoken.Digest, hash byte, steps ...Step) ([]byte, error) {
	var replay []byte
	k := &Idempotency{Key: key, TTL: time.Hour, Hash: [sha256.Size]byte{hash},
		Response: func() ([]byte, error) { return []byte("first"), nil },
		Replay:   func(r []byte) error { replay = bytes.Clone(r); return nil }}
	_, _, err := f.l.ExecuteBatch(f.t.Context(), Batch{Tenant: f.tn, Steps: steps, Key: k, Fence: token, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	return replay, err
}

// fences returns the fence ID of each row of system.tenant_fences.
func (f *fenceTest) fences() []string {
	f.t.Helper()
	res := query(f.t, f.l, "CROSS TENANT SELECT tenant_type, tenant, fence_id FROM system.tenant_fences")
	var out []string
	for _, r := range res.Rows {
		if r[0].AsString() != "public.tk_string" || r[1].AsString() != "a" {
			f.t.Fatalf("system.tenant_fences has the row %v, want the tenant public.tk_string a", r)
		}
		out = append(out, r[2].AsUUID().String())
	}
	return out
}

// wantFenced fails the test unless err is TENANT_FENCED of the tenant of f,
// with the fence ID fenceID in its metadata, or with none for "".
func (f *fenceTest) wantFenced(what string, err error, fenceID string) {
	f.t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.TenantFenced {
		f.t.Fatalf("%s: got %v, want TENANT_FENCED", what, err)
	}
	m := metadataOf(f.t, e)
	if m["tenantType"] != "public.tk_string" || m["tenant"] != "a" || m["fenceId"] != fenceID {
		f.t.Fatalf("%s: the metadata is %v, want the tenant public.tk_string a and the fence ID %q", what, m, fenceID)
	}
}

// FENCE TENANT and UNFENCE TENANT change the fence of the tenant of the
// request, and each request of the tenant passes the fence: a request runs
// only while the tenant is not fenced and the request has no fence_token,
// or the tenant is fenced with the token of the request.
func TestTheFenceOfATenantGatesItsRequests(t *testing.T) {
	f := newFenceTest(t)
	ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
	var none fencetoken.Digest
	insert := func(k int64) Step { return step("INSERT INTO r (k) VALUES ($p1)", types.Int64Value(k)) }

	wantReason(t, "FENCE TENANT without a token", f.run(none, step("FENCE TENANT")), reasons.InvalidRequest)
	wantReason(t, "EXPLAIN FENCE TENANT", f.run(none, step("EXPLAIN FENCE TENANT")), reasons.InvalidRequest)
	_, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("FENCE TENANT")}, Fence: ta, ReadOnly: true, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	wantReason(t, "FENCE TENANT in a read-only batch", err, reasons.InvalidRequest)
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("UNFENCE TENANT")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	wantReason(t, "UNFENCE TENANT without a tenant", err, reasons.InvalidRequest)
	wantReason(t, "FENCE TENANT after another statement", f.run(ta, insert(1), step("FENCE TENANT")), reasons.InvalidRequest)
	wantReason(t, "UNFENCE TENANT of a tenant that is not fenced", f.run(none, step("UNFENCE TENANT FORCE")), reasons.InvalidState)
	f.wantFenced("a write with a token of a tenant that is not fenced", f.run(ta, insert(1)), "")
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("FENCE TENANT")}, Fence: ta, DryRun: true, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil || len(f.fences()) != 0 {
		t.Fatalf("a dry run of FENCE TENANT got %v, and fenced the tenant: %v", err, f.fences())
	}

	f.ok("FENCE TENANT and a write", ta, step("FENCE TENANT"), insert(1))
	first := f.fences()
	if len(first) != 1 {
		t.Fatalf("system.tenant_fences has %v after FENCE TENANT, want one fence", first)
	}
	f.ok("FENCE TENANT with the token of the fence", ta, step("FENCE TENANT"))
	if again := f.fences(); again[0] != first[0] {
		t.Fatalf("FENCE TENANT with the token of the fence changed the fence ID from %s to %s", first[0], again[0])
	}
	f.wantFenced("a write without a token", f.run(none, insert(2)), first[0])
	f.wantFenced("a write with another token", f.run(tb, insert(2)), first[0])
	f.ok("a write with the token of the fence", ta, insert(2))
	other, err := tkString(f.l, "b")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = f.l.ExecuteBatch(t.Context(), Batch{Tenant: other, Steps: []Step{insert(3)}, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatalf("a write of another tenant: %v", err)
	}
	read := func(token fencetoken.Digest) error {
		_, err := f.l.FencedQueryPage(t.Context(), f.tn, token, "SELECT k FROM r", nil, 0, "", &queryRows{}, internalcap.MintLoopbackQuery())
		return err
	}
	f.wantFenced("a Query without a token", read(none), first[0])
	if err := read(ta); err != nil {
		t.Fatalf("a Query with the token of the fence: %v", err)
	}
	_, _, err = f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("SELECT k FROM r")}, ReadOnly: true, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	f.wantFenced("a read-only batch without a token", err, first[0])
	_, _, unfencedJobErr := f.l.StartJob(t.Context(), StartJobRequest{Tenant: f.tn, Fence: none, SQL: "START JOB DELETE FROM r", Cap: internalcap.MintLoopbackJob()}, nil)
	f.wantFenced("StartJob without a token", unfencedJobErr, first[0])
	_, _, fencedJobErr := f.l.StartJob(t.Context(), StartJobRequest{Tenant: f.tn, Fence: ta, SQL: "START JOB DELETE FROM r", Cap: internalcap.MintLoopbackJob()}, nil)
	if fencedJobErr != nil {
		t.Fatalf("StartJob with the token of the fence: %v", fencedJobErr)
	}
	_, cjErr := f.l.ControlJob(t.Context(), f.tn, none, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "PAUSE JOB without a token", cjErr, reasons.ObjectNotFound)
	_, cjErr = f.l.ControlJob(t.Context(), f.tn, tb, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	f.wantFenced("PAUSE JOB with another token", cjErr, first[0])
	_, cjErr = f.l.ControlJob(t.Context(), f.tn, none, "RESUME JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	f.wantFenced("RESUME JOB without a token", cjErr, first[0])

	f.wantFenced("FENCE TENANT with another token", f.run(tb, step("FENCE TENANT")), first[0])
	f.wantFenced("FENCE TENANT REPLACE of another fence ID", f.run(tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.Max()))), first[0])
	wantReason(t, "FENCE TENANT REPLACE NULL", f.run(tb, step("FENCE TENANT REPLACE NULL")), reasons.InvalidValue)
	wantReason(t, "FENCE TENANT REPLACE of an INT64", f.run(tb, step("FENCE TENANT REPLACE 1")), reasons.TypeMismatch)
	f.ok("FENCE TENANT REPLACE of the fence ID", tb, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(first[0]))))
	second := f.fences()
	if second[0] == first[0] {
		t.Fatalf("FENCE TENANT REPLACE kept the fence ID %s", first[0])
	}
	f.wantFenced("a write with the token of the fence before the take over", f.run(ta, insert(4)), second[0])

	wantReason(t, "a statement after UNFENCE TENANT", f.run(tb, step("UNFENCE TENANT"), insert(4)), reasons.InvalidRequest)
	f.wantFenced("UNFENCE TENANT without a token", f.run(none, step("UNFENCE TENANT")), second[0])
	f.ok("UNFENCE TENANT with the token of the fence", tb, step("UNFENCE TENANT"))
	if fences := f.fences(); len(fences) != 0 {
		t.Fatalf("system.tenant_fences has %v after UNFENCE TENANT", fences)
	}
	f.wantFenced("a write with the token of the fence after UNFENCE TENANT", f.run(tb, insert(4)), "")
	f.wantFenced("a Query with a token of a tenant that is not fenced", read(tb), "")
	f.ok("a write without a token after UNFENCE TENANT", none, insert(4))

	f.ok("FENCE TENANT FORCE, a write, and UNFENCE TENANT", ta, step("FENCE TENANT FORCE"), insert(5), step("UNFENCE TENANT"))
	if fences := f.fences(); len(fences) != 0 {
		t.Fatalf("system.tenant_fences has %v after a transaction that fenced and unfenced", fences)
	}
	f.ok("FENCE TENANT and PURGE TENANT", ta, step("FENCE TENANT"), step("PURGE TENANT"))
	if fences := f.fences(); len(fences) != 1 {
		t.Fatalf("PURGE TENANT in the transaction of FENCE TENANT left the fences %v, want the fence", fences)
	}
	rows := &queryRows{}
	if _, err := f.l.FencedQueryPage(t.Context(), f.tn, ta, "SELECT k FROM r", nil, 0, "", rows, internalcap.MintLoopbackQuery()); err != nil || len(rows.Rows) != 0 {
		t.Fatalf("the rows of the tenant after PURGE TENANT: %v, %v, want none", rows.Rows, err)
	}
	f.ok("UNFENCE TENANT FORCE alone without a token", none, step("UNFENCE TENANT FORCE"))
	if fences := f.fences(); len(fences) != 0 {
		t.Fatalf("system.tenant_fences has %v after UNFENCE TENANT FORCE", fences)
	}
}

// A batch with a fence_token and an idempotency key that committed before
// UNFENCE TENANT gets its first response again: the record of a request
// with the same token replays, though the fence refuses the token. A batch
// whose REPLACE does not take the fence over fails with the fence, and does
// not replay the record of its key.
func TestARecordOfAFencedRequestReplaysAfterTheUnfence(t *testing.T) {
	f := newFenceTest(t)
	ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
	send := func(token fencetoken.Digest, hash byte, steps ...Step) ([]byte, error) {
		return f.send("k", token, hash, steps...)
	}
	fenceAndWrite := []Step{step("FENCE TENANT"), step("INSERT INTO r (k) VALUES (1)")}
	if replay, err := send(ta, 1, fenceAndWrite...); err != nil || replay != nil {
		t.Fatalf("the first batch = %q, %v, want a commit", replay, err)
	}
	f.ok("UNFENCE TENANT", ta, step("UNFENCE TENANT"))
	if replay, err := send(ta, 1, fenceAndWrite...); err != nil || string(replay) != "first" {
		t.Fatalf("the batch again after UNFENCE TENANT = %q, %v, want the first response", replay, err)
	}
	if replay, err := send(ta, 1, step("INSERT INTO r (k) VALUES (1)")); err != nil || string(replay) != "first" {
		t.Fatalf("a write with the token after UNFENCE TENANT = %q, %v, want the first response", replay, err)
	}
	_, err := send(ta, 2, step("INSERT INTO r (k) VALUES (1)"))
	wantReason(t, "another request with the key and the token", err, reasons.IdempotencyKeyReused)
	_, err = send(tb, 3, step("INSERT INTO r (k) VALUES (1)"))
	f.wantFenced("a request with the key and another token", err, "")

	f.ok("FENCE TENANT with the token b", tb, step("FENCE TENANT"))
	fenceID := f.fences()[0]
	replay, err := send(ta, 1, step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.Max())))
	if replay != nil {
		t.Fatalf("a REPLACE of another fence ID replayed %q", replay)
	}
	f.wantFenced("a REPLACE of another fence ID with the key", err, fenceID)
}

// A batch that committed replays when it comes again, also when the fence
// that its commit made refuses its own statements: a FENCE TENANT REPLACE
// of the fence ID that it replaced, or an UNFENCE TENANT FORCE of a tenant
// that it unfenced.
func TestABatchThatChangedTheFenceReplaysWhenItComesAgain(t *testing.T) {
	f := newFenceTest(t)
	ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
	var none fencetoken.Digest
	f.ok("FENCE TENANT with the token a", ta, step("FENCE TENANT"))
	old := f.fences()[0]
	replace := []Step{step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.MustParse(old))), step("PURGE TENANT")}
	if replay, err := f.send("replace-1", tb, 1, replace...); err != nil || replay != nil {
		t.Fatalf("the REPLACE = %q, %v, want a commit", replay, err)
	}
	if fences := f.fences(); len(fences) != 1 || fences[0] == old {
		t.Fatalf("the fences after the REPLACE are %v, want a new fence in place of %s", fences, old)
	}
	if replay, err := f.send("replace-1", tb, 1, replace...); err != nil || string(replay) != "first" {
		t.Fatalf("the REPLACE again = %q, %v, want the first response", replay, err)
	}

	if replay, err := f.send("uf-1", none, 2, step("UNFENCE TENANT FORCE")); err != nil || replay != nil {
		t.Fatalf("UNFENCE TENANT FORCE = %q, %v, want a commit", replay, err)
	}
	if replay, err := f.send("uf-1", none, 2, step("UNFENCE TENANT FORCE")); err != nil || string(replay) != "first" {
		t.Fatalf("UNFENCE TENANT FORCE again = %q, %v, want the first response", replay, err)
	}
	_, err := f.send("uf-2", none, 3, step("UNFENCE TENANT FORCE"))
	wantReason(t, "UNFENCE TENANT FORCE with a new key", err, reasons.InvalidState)
}

// An interactive transaction with a token of a tenant that is not fenced
// reads the record of its key at its begin only when a request with the
// same token wrote it. The record of another request fails it with
// IDEMPOTENCY_KEY_REUSED only after its first statement FENCE TENANT, and
// a transaction whose first statement is not FENCE TENANT fails with
// TENANT_FENCED.
func TestAnInteractiveTransactionWithATokenReadsOnlyTheRecordOfItsToken(t *testing.T) {
	f := newFenceTest(t)
	ta, tb := testFenceToken(t, 1), testFenceToken(t, 2)
	var none fencetoken.Digest
	begin := func(name string, token fencetoken.Digest, hash byte) (Begin, *replayed) {
		k, r := interactiveKey(name, "first")
		k.Hash = [sha256.Size]byte{hash}
		return Begin{Tenant: f.tn, Key: k, Fence: token, Cap: internalcap.MintLoopbackDataTx()}, r
	}
	b, _ := begin("k1", none, 1)
	if err := f.l.Transaction(t.Context(), b, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("INSERT INTO r (k) VALUES (1)"))
		return Commit, err
	}); err != nil {
		t.Fatalf("the transaction without a token: %v", err)
	}
	f.ok("FENCE TENANT of the token b", tb, step("FENCE TENANT"))
	if replay, err := f.send("k2", tb, 2, step("INSERT INTO r (k) VALUES (2)")); err != nil || replay != nil {
		t.Fatalf("the batch of the token b = %q, %v, want a commit", replay, err)
	}
	f.ok("UNFENCE TENANT", tb, step("UNFENCE TENANT"))

	for _, name := range []string{"k1", "k2"} {
		for what, first := range map[string]func(it *Interactive) (End, error){
			"SELECT": func(it *Interactive) (End, error) {
				_, err := it.Execute(step("SELECT 1"))
				return Rollback, err
			},
			"FENCE TENANT REPLACE": func(it *Interactive) (End, error) {
				_, err := it.Execute(step("FENCE TENANT REPLACE $p1", types.UUIDValue(uuid.Max())))
				return Rollback, err
			},
			"an empty commit": func(*Interactive) (End, error) { return Commit, nil },
		} {
			b, r := begin(name, ta, 3)
			f.wantFenced(name+": "+what+" with the token a", f.l.Transaction(t.Context(), b, first), "")
			if r.got {
				t.Fatalf("%s: %s with the token a replayed %q", name, what, r.response)
			}
		}
		b, _ := begin(name, ta, 3)
		err := f.l.Transaction(t.Context(), b, func(it *Interactive) (End, error) {
			_, err := it.Execute(step("FENCE TENANT"))
			return Commit, err
		})
		wantReason(t, name+": FENCE TENANT with the token a", err, reasons.IdempotencyKeyReused)
		if fences := f.fences(); len(fences) != 0 {
			t.Fatalf("%s: the fences after the FENCE TENANT that failed are %v", name, fences)
		}
	}

	b, _ = begin("k3", ta, 4)
	if err := f.l.Transaction(t.Context(), b, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("FENCE TENANT"))
		return Commit, err
	}); err != nil {
		t.Fatalf("FENCE TENANT with the token a: %v", err)
	}
	f.ok("UNFENCE TENANT", ta, step("UNFENCE TENANT"))
	b, r := begin("k3", ta, 4)
	if err := f.l.Transaction(t.Context(), b, func(*Interactive) (End, error) {
		t.Fatal("the transaction ran, and did not replay at its begin")
		return Rollback, nil
	}); err != nil || r.response != "first" {
		t.Fatalf("the transaction of the token a again = %q, %v, want the first response", r.response, err)
	}
	b, _ = begin("k3", ta, 5)
	err := f.l.Transaction(t.Context(), b, func(*Interactive) (End, error) {
		t.Fatal("the transaction ran, and did not fail at its begin")
		return Rollback, nil
	})
	wantReason(t, "another transaction of the token a", err, reasons.IdempotencyKeyReused)
}

// The checks of the fence of the last entry fail with the error of the
// Adjudicator when the node does not lead the shard, and not with
// TENANT_FENCED: ControlJob, and the statements of an interactive
// transaction.
func TestTheFenceOfTheLastEntryFailsWithoutTheLeadership(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	adj := f.l.adj.(*testAdjudicator)
	lost := dberr.New(reasons.LeaderUnavailable, "the test node does not lead the shard")
	err := f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO r (k) VALUES (1)")); err != nil {
			return Rollback, err
		}
		adj.fenceErr = lost
		_, err := it.Execute(step("SELECT k FROM r"))
		return Rollback, err
	})
	wantReason(t, "a statement without the leadership", err, reasons.LeaderUnavailable)
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) { return Commit, nil })
	wantReason(t, "a commit without the leadership", err, reasons.LeaderUnavailable)
	_, cjErr := f.l.ControlJob(t.Context(), f.tn, ta, "RESUME JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "RESUME JOB without the leadership", cjErr, reasons.LeaderUnavailable)
}

// An interactive transaction checks the fence of the last entry at each
// statement and at its commit: a FENCE TENANT that committed after its
// begin ends it with TENANT_FENCED.
func TestAFenceEndsTheInteractiveTransactionsOfTheTenant(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	var fenceID []string
	err := f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO r (k) VALUES (1)")); err != nil {
			return Rollback, err
		}
		f.ok("FENCE TENANT of another transaction", ta, step("FENCE TENANT"))
		fenceID = f.fences()
		_, err := it.Execute(step("SELECT k FROM r"))
		return Rollback, err
	})
	f.wantFenced("a statement after the fence", err, fenceID[0])

	f.ok("UNFENCE TENANT", ta, step("UNFENCE TENANT"))
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO r (k) VALUES (2)")); err != nil {
			return Rollback, err
		}
		f.ok("FENCE TENANT of another transaction", ta, step("FENCE TENANT"))
		fenceID = f.fences()
		return Commit, nil
	})
	f.wantFenced("the commit after the fence", err, fenceID[0])

	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Fence: testFenceToken(t, 2), Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("INSERT INTO r (k) VALUES (3)"))
		return Rollback, err
	})
	f.wantFenced("a first statement that does not take the fence over", err, fenceID[0])

	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("UNFENCE TENANT FORCE")); err != nil {
			return Rollback, err
		}
		_, err := it.Execute(step("SELECT k FROM r"))
		return Rollback, err
	})
	wantReason(t, "a statement after UNFENCE TENANT FORCE", err, reasons.InvalidRequest)
	err = f.l.Transaction(t.Context(), Begin{Tenant: f.tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("UNFENCE TENANT FORCE"))
		return Commit, err
	})
	if err != nil || len(f.fences()) != 0 {
		t.Fatalf("UNFENCE TENANT FORCE before the commit = %v, and the fences are %v", err, f.fences())
	}
}

// A batch whose tenant another transaction fences after the batch checked
// the fence of its snapshot fails at its commit with TENANT_FENCED, and not
// with a conflict, and commits nothing.
func TestABatchFailsWhenTheFenceMovesBeforeItsCommit(t *testing.T) {
	f := newFenceTest(t)
	ta := testFenceToken(t, 1)
	fenced := false
	fit := func([]exec.Result) error {
		if !fenced {
			fenced = true
			f.ok("FENCE TENANT of another transaction", ta, step("FENCE TENANT"))
		}
		return nil
	}
	_, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("SELECT k FROM r"), step("INSERT INTO r (k) VALUES (1)")}, Fit: fit, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	f.wantFenced("a batch fenced before its commit", err, f.fences()[0])
	rows := &queryRows{}
	if _, err := f.l.FencedQueryPage(t.Context(), f.tn, ta, "SELECT k FROM r", nil, 0, "", rows, internalcap.MintLoopbackQuery()); err != nil || len(rows.Rows) != 0 {
		t.Fatalf("the rows after the batch that failed: %v, %v, want none", rows.Rows, err)
	}
}

// The record of a request with a fence_token has the digest of the token,
// and the record of a request without one has none: each decodes to its
// kind, its hash, its times, and its response.
func TestTheRecordOfAKeyHoldsTheDigestOfTheFenceToken(t *testing.T) {
	token := testFenceToken(t, 1)
	for _, fence := range []fencetoken.Digest{{}, token} {
		m := idempotency.RecordMark([]byte("k"), idempotency.RecordOfTransaction, fence, [sha256.Size]byte{7}, time.Hour, nil, []byte("response"))
		pos := commitrequest.CommitPos{LSN: 5, RefLSN: opt.Some(logentry.LSN(3)), CatalogVersion: 2, ShardMapEpoch: 1}
		value := m.FillCommitPos(time.Unix(0, 1).UTC(), pos, opt.None[[]byte]())
		if got, want := idempotency.RecordSize([]byte("k"), []byte("response"), fence, nil), int64(1+len(value)); got != want {
			t.Errorf("recordSize = %d, want %d", got, want)
		}
		r, err := idempotency.DecodeRecord(value)
		if err != nil {
			t.Fatal(err)
		}
		gotPos, hasPos := r.CommitPos.Get()
		if r.Kind != idempotency.RecordOfTransaction || r.Hash != [sha256.Size]byte{7} || r.Committed.UnixNano() != 1 || r.Expires.UnixNano() != int64(time.Hour)+1 || !hasPos || gotPos != pos || string(r.Response) != "response" {
			t.Fatalf("the record with the fence %v decodes to %+v", fence.Has(), r)
		}
		if r.FencedBy(token) != fence.Has() || r.FencedBy(fencetoken.Digest{}) {
			t.Fatalf("the record with the fence %v is fenced by the token: %v", fence.Has(), r.FencedBy(token))
		}
	}
}

type fenceTestSnapshot struct {
	expired error
	gets    int
}

func (s *fenceTestSnapshot) Get([]byte) ([]byte, bool, error) {
	s.gets++
	return nil, false, nil
}
func (*fenceTestSnapshot) Scan(_, _ []byte, _ func(key, value []byte) error) error        { return nil }
func (*fenceTestSnapshot) ScanReverse(_, _ []byte, _ func(key, value []byte) error) error { return nil }
func (*fenceTestSnapshot) LSN() logentry.LSN                                              { return 1 }
func (*fenceTestSnapshot) Taken() time.Time                                               { return t0 }
func (*fenceTestSnapshot) Catalog() *catalog.Version                                      { return catalog.NewVersions().Take(0) }
func (s *fenceTestSnapshot) Check() error                                                 { return s.expired }
func (*fenceTestSnapshot) Cursor() (cursor.RangeCursor, error) {
	return nil, errors.New("unused")
}
func (*fenceTestSnapshot) StreamEvent(logentry.StreamID, uint64) ([]byte, error) {
	return nil, errors.New("unused")
}
func (*fenceTestSnapshot) Columnar() (txn.ColumnarReader, bool) { return nil, false }
func (*fenceTestSnapshot) Close() error                         { return nil }

// TestAdmitBatchRunFailsWhenSnapshotExpiredOrContextCanceled verifies that
// admitBatchRun reads the tenant fence through the live-checked path and fails
// without touching the snapshot when it expired or the request context ended.
func TestAdmitBatchRunFailsWhenSnapshotExpiredOrContextCanceled(t *testing.T) {
	f := newFenceTest(t)
	cases := []struct {
		name         string
		expired      error
		cancel       bool
		wantSnapshot bool
	}{
		{name: "snapshot expired", expired: dberr.New(reasons.SnapshotExpired, "snapshot expired"), wantSnapshot: true},
		{name: "context canceled", cancel: true},
	}
	parsed, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatal(perr)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			snap := &fenceTestSnapshot{expired: tc.expired}
			req := account.NewRequest(ctx, f.tn, account.User)
			tx := txn.New(snap, nil, req)
			defer func() { _ = tx.Close() }()
			_, err := f.l.admitBatchRun(ctx, tx, &batchRun{req: req, parsed: []*syntax.Parsed{parsed}, auth: DataBatch(internalcap.MintLoopbackDataTx())})
			if tc.wantSnapshot {
				wantReason(t, tc.name, err, reasons.SnapshotExpired)
			} else if !errors.Is(err, context.Canceled) {
				t.Fatalf("%s: got %v, want %v", tc.name, err, context.Canceled)
			}
			if snap.gets != 0 {
				t.Fatalf("%s: snapshot Get called %d times, want 0", tc.name, snap.gets)
			}
		})
	}
}

func staticTokenDataTxCap(t *testing.T, l *Processor, tn tenant.Key, name string, seed byte) auth.DataTxCap {
	t.Helper()
	var rawBytes [32]byte
	rawBytes[0] = seed
	raw := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(rawBytes[:])
	sum := sha256.Sum256([]byte(raw))
	batch(t, l, step("CREATE TOKEN "+name+" SET role = 'admin', sha256 = '"+hex.EncodeToString(sum[:])+"'"))
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s.Catalog().Auth(s.Scan)
	if cerr := s.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	snap = snap.WithAuthEnabled(true)
	p, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clock.WallOf(t0), snap, nil)
	if af != nil {
		t.Fatal(af)
	}
	lp, af := auth.VerifyLiveCredential(p, clock.WallOf(t0), snap)
	if af != nil {
		t.Fatal(af)
	}
	dc, err := auth.AuthorizeDataTx(lp, tn)
	if err != nil {
		t.Fatal(err)
	}
	return dc
}

func jwtDataTxCap(t *testing.T, l *Processor, tn tenant.Key, issuer, subject string) auth.DataTxCap {
	t.Helper()
	issName, err := authz.ParseIssuerName(issuer)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := authz.ParseSubject(subject)
	if err != nil {
		t.Fatal(err)
	}
	claim := "https://" + issuer + ".example"
	batch(t, l, step("CREATE TOKEN ISSUER "+issuer+" FOR '"+claim+"' SET jwks_url = 'https://"+issuer+".example/jwks', audience = 'osmia', roles = ARRAY['admin']"))
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s.Catalog().Auth(s.Scan)
	if cerr := s.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	list := snap.IssuersByClaim(claim)
	if len(list) != 1 {
		t.Fatalf("expected 1 issuer for %s, got %d", claim, len(list))
	}
	ent := list[0]
	cred, err := authz.NewJWTCredential(ent.ID, issName, ent.Generation, sub)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleAdmin()},
		ExpiresAt:  opt.Some(t0.Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	lp, af := auth.VerifyLiveCredential(p, clock.WallOf(t0), snap.WithAuthEnabled(true))
	if af != nil {
		t.Fatal(af)
	}
	dc, err := auth.AuthorizeDataTx(lp, tn)
	if err != nil {
		t.Fatal(err)
	}
	return dc
}

type fenceViewRow struct {
	fenceID    string
	tokenName  types.Value
	issuerName types.Value
	subject    types.Value
}

func (f *fenceTest) fenceRows() []fenceViewRow {
	f.t.Helper()
	res := query(f.t, f.l, "CROSS TENANT SELECT fence_id, token_name, token_issuer_name, subject FROM system.tenant_fences")
	out := make([]fenceViewRow, 0, len(res.Rows))
	for _, r := range res.Rows {
		out = append(out, fenceViewRow{
			fenceID:    r[0].AsUUID().String(),
			tokenName:  r[1],
			issuerName: r[2],
			subject:    r[3],
		})
	}
	return out
}

func (f *fenceTest) wantSingleFenceCaller(what, wantFenceID string, wantToken, wantIssuer, wantSubject opt.Val[string]) fenceViewRow {
	f.t.Helper()
	rows := f.fenceRows()
	if len(rows) != 1 {
		f.t.Fatalf("%s: got %d fence rows, want 1", what, len(rows))
	}
	row := rows[0]
	if wantFenceID != "" && row.fenceID != wantFenceID {
		f.t.Fatalf("%s: fence_id = %s, want %s", what, row.fenceID, wantFenceID)
	}
	check := func(col string, val types.Value, want opt.Val[string]) {
		f.t.Helper()
		if s, ok := want.Get(); ok {
			if val.IsNull() || val.AsString() != s {
				f.t.Fatalf("%s: %s = %v, want %q", what, col, val, s)
			}
			return
		}
		if !val.IsNull() {
			f.t.Fatalf("%s: %s = %v, want NULL", what, col, val)
		}
	}
	check("token_name", row.tokenName, wantToken)
	check("token_issuer_name", row.issuerName, wantIssuer)
	check("subject", row.subject, wantSubject)
	return row
}

func (f *fenceTest) execInteractive(dc auth.DataTxCap, token fencetoken.Digest, steps ...Step) error {
	return f.l.Transaction(f.t.Context(), Begin{Tenant: f.tn, Fence: token, Cap: dc}, func(it *Interactive) (End, error) {
		for _, s := range steps {
			if _, err := it.Execute(s); err != nil {
				return Rollback, err
			}
		}
		return Commit, nil
	})
}

func TestFenceCallerThreadedAcrossBatchAndInteractive(t *testing.T) {
	f := newFenceTest(t)
	ta, tb, tc, td := testFenceToken(t, 1), testFenceToken(t, 2), testFenceToken(t, 3), testFenceToken(t, 4)

	runBatch := func(what string, dc auth.DataTxCap, token fencetoken.Digest, sql string) {
		t.Helper()
		if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step(sql)}, Fence: token, Auth: DataBatch(dc)}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}

	noStr := opt.None[string]()

	// Batch path: static token recorded, same-token idempotent preserves, REPLACE/FORCE overwrite.
	runBatch("batch fence", staticTokenDataTxCap(t, f.l, f.tn, "ops_batch", 1), ta, "FENCE TENANT")
	first := f.wantSingleFenceCaller("batch fence", "", opt.Some("ops_batch"), noStr, noStr)

	runBatch("batch idempotent fence", staticTokenDataTxCap(t, f.l, f.tn, "ops_other", 2), ta, "FENCE TENANT")
	f.wantSingleFenceCaller("batch idempotent fence", first.fenceID, opt.Some("ops_batch"), noStr, noStr)

	runBatch("batch replace", staticTokenDataTxCap(t, f.l, f.tn, "ops_replace", 3), tb, "FENCE TENANT REPLACE '"+first.fenceID+"'")
	second := f.wantSingleFenceCaller("batch replace", "", opt.Some("ops_replace"), noStr, noStr)

	runBatch("batch force", staticTokenDataTxCap(t, f.l, f.tn, "ops_force", 4), tc, "FENCE TENANT FORCE")
	f.wantSingleFenceCaller("batch force", "", opt.Some("ops_force"), noStr, noStr)
	if second.fenceID == f.fenceRows()[0].fenceID {
		t.Fatal("batch force kept old fence_id")
	}

	runBatch("batch unfence", internalcap.MintLoopbackDataTx(), tc, "UNFENCE TENANT")
	if got := f.fenceRows(); len(got) != 0 {
		t.Fatalf("after batch unfence got %v, want empty", got)
	}

	// Loopback batch leaves all caller columns NULL.
	runBatch("batch loopback fence", internalcap.MintLoopbackDataTx(), ta, "FENCE TENANT")
	f.wantSingleFenceCaller("batch loopback fence", "", noStr, noStr, noStr)
	runBatch("batch loopback unfence", internalcap.MintLoopbackDataTx(), ta, "UNFENCE TENANT")

	// Interactive path: static token recorded, same-token idempotent preserves, REPLACE/FORCE overwrite.
	if err := f.execInteractive(staticTokenDataTxCap(t, f.l, f.tn, "ops_tx", 5), ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("interactive fence: %v", err)
	}
	txFirst := f.wantSingleFenceCaller("interactive fence", "", opt.Some("ops_tx"), noStr, noStr)

	if err := f.execInteractive(staticTokenDataTxCap(t, f.l, f.tn, "ops_tx_other", 6), ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("interactive idempotent fence: %v", err)
	}
	f.wantSingleFenceCaller("interactive idempotent fence", txFirst.fenceID, opt.Some("ops_tx"), noStr, noStr)

	if err := f.execInteractive(staticTokenDataTxCap(t, f.l, f.tn, "ops_tx_replace", 7), tb, step("FENCE TENANT REPLACE '"+txFirst.fenceID+"'")); err != nil {
		t.Fatalf("interactive replace: %v", err)
	}
	txSecond := f.wantSingleFenceCaller("interactive replace", "", opt.Some("ops_tx_replace"), noStr, noStr)

	if err := f.execInteractive(staticTokenDataTxCap(t, f.l, f.tn, "ops_tx_force", 8), td, step("FENCE TENANT FORCE")); err != nil {
		t.Fatalf("interactive force: %v", err)
	}
	txThird := f.wantSingleFenceCaller("interactive force", "", opt.Some("ops_tx_force"), noStr, noStr)
	if txThird.fenceID == txSecond.fenceID {
		t.Fatal("interactive force kept old fence_id")
	}
	runBatch("final unfence", internalcap.MintLoopbackDataTx(), td, "UNFENCE TENANT")

	// Interactive loopback leaves all caller columns NULL.
	if err := f.execInteractive(internalcap.MintLoopbackDataTx(), ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("interactive loopback fence: %v", err)
	}
	f.wantSingleFenceCaller("interactive loopback fence", "", noStr, noStr, noStr)
	runBatch("cleanup unfence", internalcap.MintLoopbackDataTx(), ta, "UNFENCE TENANT")

	// JWT principal succeeds on non-fence and fence operations on both batch
	// and interactive paths, canonically recording (token_issuer_name, subject).
	jwtCap := jwtDataTxCap(t, f.l, f.tn, "idp", "alice")
	jwtOtherCap := jwtDataTxCap(t, f.l, f.tn, "idp_other", "bob")
	var none fencetoken.Digest
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("SELECT 1")}, Auth: DataBatch(jwtCap)}); err != nil {
		t.Fatalf("batch SELECT 1 with JWT principal: %v", err)
	}
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("SELECT 1")}, ReadOnly: true, Auth: DataBatch(jwtCap)}); err != nil {
		t.Fatalf("read-only batch SELECT 1 with JWT principal: %v", err)
	}
	runBatch("fence before JWT batch unfence", internalcap.MintLoopbackDataTx(), ta, "FENCE TENANT")
	if _, _, err := f.l.ExecuteBatch(t.Context(), Batch{Tenant: f.tn, Steps: []Step{step("UNFENCE TENANT FORCE")}, Auth: DataBatch(jwtCap)}); err != nil {
		t.Fatalf("batch UNFENCE TENANT FORCE with JWT principal: %v", err)
	}
	if got := f.fenceRows(); len(got) != 0 {
		t.Fatalf("after JWT batch UNFENCE TENANT FORCE got %v, want empty", got)
	}
	if err := f.execInteractive(jwtCap, none, step("SELECT 1")); err != nil {
		t.Fatalf("interactive SELECT 1 with JWT principal: %v", err)
	}
	if err := f.execInteractive(jwtCap, none); err != nil {
		t.Fatalf("empty interactive transaction with JWT principal: %v", err)
	}
	runBatch("fence before JWT interactive unfence", internalcap.MintLoopbackDataTx(), ta, "FENCE TENANT")
	if err := f.execInteractive(jwtCap, none, step("UNFENCE TENANT FORCE")); err != nil {
		t.Fatalf("interactive UNFENCE TENANT FORCE with JWT principal: %v", err)
	}
	if got := f.fenceRows(); len(got) != 0 {
		t.Fatalf("after JWT interactive UNFENCE TENANT FORCE got %v, want empty", got)
	}

	runBatch("batch JWT fence", jwtCap, ta, "FENCE TENANT")
	jwtFirst := f.wantSingleFenceCaller("batch JWT fence", "", noStr, opt.Some("idp"), opt.Some("alice"))
	runBatch("batch JWT idempotent fence", jwtOtherCap, ta, "FENCE TENANT")
	f.wantSingleFenceCaller("batch JWT idempotent fence", jwtFirst.fenceID, noStr, opt.Some("idp"), opt.Some("alice"))
	runBatch("batch JWT replace", jwtOtherCap, tb, "FENCE TENANT REPLACE '"+jwtFirst.fenceID+"'")
	f.wantSingleFenceCaller("batch JWT replace", "", noStr, opt.Some("idp_other"), opt.Some("bob"))
	runBatch("batch JWT cleanup unfence", internalcap.MintLoopbackDataTx(), tb, "UNFENCE TENANT")

	if err := f.execInteractive(jwtCap, ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("interactive JWT fence: %v", err)
	}
	jwtTxFirst := f.wantSingleFenceCaller("interactive JWT fence", "", noStr, opt.Some("idp"), opt.Some("alice"))
	if err := f.execInteractive(jwtOtherCap, ta, step("FENCE TENANT")); err != nil {
		t.Fatalf("interactive JWT idempotent fence: %v", err)
	}
	f.wantSingleFenceCaller("interactive JWT idempotent fence", jwtTxFirst.fenceID, noStr, opt.Some("idp"), opt.Some("alice"))
	if err := f.execInteractive(jwtOtherCap, tb, step("FENCE TENANT REPLACE '"+jwtTxFirst.fenceID+"'")); err != nil {
		t.Fatalf("interactive JWT replace: %v", err)
	}
	f.wantSingleFenceCaller("interactive JWT replace", "", noStr, opt.Some("idp_other"), opt.Some("bob"))
	runBatch("interactive JWT cleanup unfence", internalcap.MintLoopbackDataTx(), tb, "UNFENCE TENANT")
}
