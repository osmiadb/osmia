package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node/internal/tokenuse"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type observedCatalog struct {
	snap authz.Snapshot
	ver  ids.CatalogVersion
	now  time.Time
}

type recordingObserver struct {
	mu     sync.Mutex
	events []observedCatalog
}

func (o *recordingObserver) OnCatalogApplied(snap authz.Snapshot, ver ids.CatalogVersion, now clock.Wall) {
	o.mu.Lock()
	o.events = append(o.events, observedCatalog{snap: snap, ver: ver, now: now.Time()})
	o.mu.Unlock()
}

func (o *recordingObserver) snapshot() []observedCatalog {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]observedCatalog, len(o.events))
	copy(out, o.events)
	return out
}

func findTokenIDByName(t *testing.T, n *Node, name string) ids.ObjectID {
	t.Helper()
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	var found ids.ObjectID
	span := catalog.TokenSpan()
	if err := mv.Scan(span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if rec.Name.String() == name {
			found = id
		}
		return nil
	}); err != nil {
		_ = mv.Close()
		t.Fatal(err)
	}
	if err := mv.Close(); err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatalf("expected token %q in catalog", name)
	}
	return found
}

func TestAuthDDLEndToEndLastAdminObserverAndTokenUsage(t *testing.T) {
	n, lead := openLead(t)
	obs := &recordingObserver{}
	n.RegisterCatalogObserver(obs)

	sum1 := sha256.Sum256([]byte("osmia_tok_1111111111111111111111111111111111111111111"))
	sum2 := sha256.Sum256([]byte("osmia_tok_2222222222222222222222222222222222222222222"))
	hex1 := hex.EncodeToString(sum1[:])
	hex2 := hex.EncodeToString(sum2[:])

	// Secret-safe error: accidentally pasting plaintext token into sha256 never echoes it.
	err := runSQL(t, lead, "CREATE TOKEN bad SET role = 'admin', sha256 = 'osmia_tok_SECRETVALUE12345678901234567890123456'")
	assertNodeReason(t, "bad sha256", err, reasons.InvalidValue)
	if strings.Contains(err.Error(), "osmia_tok_") {
		t.Fatalf("error message leaked secret prefix: %q", err.Error())
	}

	if err := runSQL(t, lead,
		"CREATE TABLE invoices (id INT64, PRIMARY KEY (id))",
		"CREATE ROLE ops",
		"GRANT admin TO ops",
		"GRANT SELECT ON TABLE public.invoices TO ops",
		"CREATE TOKEN t1 SET role = 'ops', sha256 = '"+hex1+"'",
	); err != nil {
		t.Fatalf("auth setup: %v", err)
	}

	// Dropping the last valid unbound admin token fails with INVALID_STATE.
	assertNodeReason(t, "DROP last admin token", runSQL(t, lead, "DROP TOKEN t1"), reasons.InvalidState)
	// Revoking admin from ops while t1 is the only admin token fails with INVALID_STATE.
	assertNodeReason(t, "REVOKE last admin inheritance", runSQL(t, lead, "REVOKE admin FROM ops"), reasons.InvalidState)
	// Altering the last admin token to a non-admin role fails with INVALID_STATE.
	assertNodeReason(t, "ALTER last admin token role", runSQL(t, lead, "ALTER TOKEN t1 SET role = 'read_all'"), reasons.InvalidState)
	// Expiring the last active unscoped admin token via expires_at <= now fails with INVALID_STATE.
	past := n.o.Clock.WallNow().Time().UTC().Add(-time.Minute).Format(time.RFC3339)
	assertNodeReason(t, "ALTER last admin token expires_at <= now", runSQL(t, lead, "ALTER TOKEN t1 SET expires_at = '"+past+"'"), reasons.InvalidState)
	// Replacing the last admin token with an already-expired admin token in the same tx fails with INVALID_STATE.
	assertNodeReason(t, "replace last admin with expired token", runSQL(t, lead,
		"DROP TOKEN t1",
		"CREATE TOKEN t2 SET role = 'admin', sha256 = '"+hex2+"', expires_at = '"+past+"'",
	), reasons.InvalidState)
	// Replacing the last admin token atomically in the same transaction succeeds.
	if err := runSQL(t, lead,
		"DROP TOKEN t1",
		"CREATE TOKEN t2 SET role = 'admin', sha256 = '"+hex2+"'",
	); err != nil {
		t.Fatalf("atomic replace admin token: %v", err)
	}

	// Record token usage via the narrow UsageRecorder method on Node and confirm it appears in system.tokens.
	t2ID := findTokenIDByName(t, n, "t2")
	usedAt := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	n.RecordTokenUse(t2ID, usedAt)

	query := func(sql string) [][]string {
		t.Helper()
		var collected collectRows
		if err := lead.Query(t.Context(), tenant.Key{}, sql, nil, &collected); err != nil {
			t.Fatalf("Query(%q): %v", sql, err)
		}
		rows := make([][]string, len(collected.rows))
		for i, vals := range collected.rows {
			row := make([]string, len(vals))
			for j, v := range vals {
				switch {
				case v.Kind() == 0:
					row[j] = "NULL"
				case v.Kind() == types.String:
					row[j] = v.AsString()
				default:
					row[j] = "NON_NULL"
				}
			}
			rows[i] = row
		}
		return rows
	}

	tokRows := query("SELECT name, role, sha256, last_used_at FROM system.tokens")
	if len(tokRows) != 1 || tokRows[0][0] != "t2" || tokRows[0][1] != "admin" || tokRows[0][2] != hex2 {
		t.Fatalf("system.tokens = %v", tokRows)
	}
	if tokRows[0][3] == "NULL" {
		t.Fatalf("expected non-NULL last_used_at in system.tokens, got %v", tokRows)
	}
	roleRows := query("SELECT name, built_in FROM system.roles ORDER BY name")
	if len(roleRows) != 4 {
		t.Fatalf("system.roles = %v, want 4 roles", roleRows)
	}
	grantRows := query("SELECT role_name, privilege, object_type, schema_name, object_name FROM system.grants")
	if len(grantRows) != 1 || grantRows[0][0] != "ops" || grantRows[0][1] != "SELECT" {
		t.Fatalf("system.grants = %v", grantRows)
	}

	// Verify catsync replicated 0x0d, 0x0e, 0x0f, and 0x11 records physically onto
	// Global and Data Shards using a fresh catalog.Versions cache.
	metaVer, err := n.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), metaVer); err != nil {
		t.Fatal(err)
	}
	opsRole, err := authz.ParseRoleName("ops")
	if err != nil {
		t.Fatal(err)
	}
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	invTable, err := types.ParseName("table", "invoices")
	if err != nil {
		t.Fatal(err)
	}
	for _, sh := range []*shardUnit{n.global, n.byID["shard_1"]} {
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		fresh := catalog.NewVersions().Take(v.CatalogVersion())
		snap, serr := fresh.Auth(v.Scan)
		cerr := v.Close()
		if serr != nil || cerr != nil {
			t.Fatalf("shard %q Auth: (%v, %v)", sh.id, serr, cerr)
		}
		tok, ok := snap.LookupTokenByDigest(authz.NewTokenDigest(sum2))
		if !ok || tok.ID != t2ID || tok.Name.String() != "t2" {
			t.Errorf("shard %q missing replicated token t2: (%+v, %v)", sh.id, tok, ok)
		}
		expanded := snap.ExpandRoles([]authz.RoleName{opsRole})
		if !snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(pubSchema, invTable)}) {
			t.Errorf("shard %q missing replicated role/grant SELECT on public.invoices for ops (expanded=%v)", sh.id, expanded)
		}
	}

	// Dropping public.invoices automatically deletes its grant.
	if err := runSQL(t, lead, "DROP TABLE public.invoices"); err != nil {
		t.Fatal(err)
	}
	if after := query("SELECT role_name FROM system.grants"); len(after) != 0 {
		t.Fatalf("expected grants cleaned up after DROP TABLE, got %v", after)
	}
	// Observer received strictly increasing catalog versions with snapshots and timestamps.
	events := obs.snapshot()
	if len(events) == 0 {
		t.Fatal("expected catalog observer notifications")
	}
	for i, ev := range events {
		if ev.snap == nil || ev.now.IsZero() {
			t.Fatalf("event %d missing snap or now: %+v", i, ev)
		}
		if i > 0 && ev.ver <= events[i-1].ver {
			t.Fatalf("non-monotonic observer versions: %+v", events)
		}
	}
	last := events[len(events)-1]
	if tok, ok := last.snap.TokenByID(t2ID); !ok || tok.Name.String() != "t2" {
		t.Fatalf("last observer snapshot missing t2 (%d): (%+v, %v)", t2ID, tok, ok)
	}
}

func TestAlterLastAdminExpiresAtBoundaryAndCrashReplayPreservesLastUsedAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		n, lead, codes, _ := openMemNode(t, mem)
		sum1 := sha256.Sum256([]byte("osmia_tok_crash_1111111111111111111111111111111111"))
		sum2 := sha256.Sum256([]byte("osmia_tok_crash_2222222222222222222222222222222222"))
		hex1 := hex.EncodeToString(sum1[:])
		hex2 := hex.EncodeToString(sum2[:])

		// Create an earlier catalog object so WAL replay applies intermediate
		// catalog versions that omit token t1.
		execSQLTenant(t, lead, "",
			"CREATE TABLE pad (id INT64, PRIMARY KEY (id))",
			"CREATE ROLE ops",
			"CREATE TOKEN t0 SET role = 'ops', sha256 = '"+hex2+"'",
			"CREATE TOKEN t1 SET role = 'admin', sha256 = '"+hex1+"'",
		)

		// Exact boundary expires_at == now fails with INVALID_STATE.
		nowText := n.o.Clock.WallNow().Time().UTC().Format(time.RFC3339)
		assertNodeReason(t, "ALTER last admin expires_at == now", runSQL(t, lead, "ALTER TOKEN t1 SET expires_at = '"+nowText+"'"), reasons.InvalidState)

		<-n.meta.run.caughtUp()
		t0ID := findTokenIDByName(t, n, "t0")
		t1ID := findTokenIDByName(t, n, "t1")
		usedAt := n.o.Clock.WallNow().Time().UTC().Truncate(time.Microsecond)
		n.RecordTokenUse(t0ID, usedAt)
		n.RecordTokenUse(t1ID, usedAt)
		if err := n.tokenUsage.Flush(); err != nil {
			t.Fatal(err)
		}
		// Drop t0 after flushing token-usage so replay sees both live t1 and dropped t0.
		execSQLTenant(t, lead, "", "DROP TOKEN t0")

		// Simulate crash before Meta checkpoints (WAL holds all entries from LSN 0).
		crashed := mem.Clone()
		if err := n.Close(context.Background(), false); err != nil {
			t.Fatalf("Close crashed source: %v", err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt exit codes: %v", *codes)
		}

		n2, lead2, codes2, _ := openMemNode(t, crashed)
		defer func() {
			if err := n2.Close(context.Background(), false); err != nil {
				t.Errorf("Close reopened: %v", err)
			}
			if len(*codes2) != 0 {
				t.Errorf("unexpected reopen halt exit codes: %v", *codes2)
			}
		}()

		if got, ok := n2.tokenUsage.LastUsed(t1ID); !ok || !got.Equal(usedAt) {
			t.Fatalf("live token t1 last_used_at after crash replay = (%v, %v), want (%v, true)", got, ok, usedAt)
		}
		if got, ok := n2.tokenUsage.LastUsed(t0ID); ok {
			t.Fatalf("dropped token t0 last_used_at survived crash replay: %v", got)
		}
		var collected collectRows
		if err := lead2.Query(t.Context(), tenant.Key{}, "SELECT name, last_used_at FROM system.tokens", nil, &collected); err != nil {
			t.Fatal(err)
		}
		if len(collected.rows) != 1 || collected.rows[0][0].AsString() != "t1" || collected.rows[0][1].Kind() == 0 {
			t.Fatalf("system.tokens after crash replay = %v, want 1 row for t1 with non-NULL last_used_at", collected.rows)
		}
	})
}

// stepCommitLog simulates a restarted replica that learns CommittedLSN one
// entry at a time (CommittedLSN() == lsn during each Apply call).
type stepCommitLog struct {
	journal.Log
	target    logentry.LSN
	committed atomic.Uint64
	steps     atomic.Uint64
	once      sync.Once
	done      chan struct{}
}

func (l *stepCommitLog) CommittedLSN() logentry.LSN {
	return logentry.LSN(l.committed.Load())
}

func (l *stepCommitLog) Run(ctx context.Context, sm journal.StateMachine) error {
	return l.Log.Run(ctx, stepCommitSM{StateMachine: sm, log: l})
}

type stepCommitSM struct {
	journal.StateMachine
	log *stepCommitLog
}

func (m stepCommitSM) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	m.log.committed.Store(uint64(lsn))
	m.log.steps.Add(1)
	err := m.StateMachine.Apply(ticket, data)
	if err == nil && lsn >= m.log.target {
		m.log.once.Do(func() { close(m.log.done) })
	}
	return err
}

func TestStepByStepCommittedLSNReplayPreservesLastUsedAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		n, lead, codes, _ := openMemNode(t, mem)
		sum1 := sha256.Sum256([]byte("osmia_tok_step_11111111111111111111111111111111111"))
		sum2 := sha256.Sum256([]byte("osmia_tok_step_22222222222222222222222222222222222"))
		execSQLTenant(t, lead, "", "CREATE TABLE pad (id INT64, PRIMARY KEY (id))")
		execSQLTenant(t, lead, "", "CREATE ROLE ops")
		execSQLTenant(t, lead, "", "CREATE TOKEN t0 SET role = 'ops', sha256 = '"+hex.EncodeToString(sum2[:])+"'")
		execSQLTenant(t, lead, "", "CREATE TOKEN t1 SET role = 'admin', sha256 = '"+hex.EncodeToString(sum1[:])+"'")
		// In production, observers only see t1 (and can call RecordTokenUse) after
		// journalRun finishes notifyMetaCatalog and advances tokenUsage's watermark.
		<-n.meta.run.caughtUp()
		wantVer := ids.CatalogVersion(n.meta.catalogVersion())
		if wantVer < 4 {
			t.Fatalf("expected at least 4 catalog versions so intermediate replay entries omit t1, got %d", wantVer)
		}
		t0ID := findTokenIDByName(t, n, "t0")
		t1ID := findTokenIDByName(t, n, "t1")
		usedAt := n.o.Clock.WallNow().Time().UTC().Truncate(time.Microsecond)
		n.RecordTokenUse(t0ID, usedAt)
		n.RecordTokenUse(t1ID, usedAt)
		if err := n.tokenUsage.Flush(); err != nil {
			t.Fatal(err)
		}
		raw, err := vfs.ReadFile(mem, filepath.Join("data", tokenuse.FileName))
		if err != nil {
			t.Fatal(err)
		}
		if gotVer, _, err := tokenuse.Decode(raw); err != nil || gotVer != wantVer {
			t.Fatalf("persisted token-usage catalogVersion = (%d, %v), want (%d, nil)", gotVer, err, wantVer)
		}
		// Drop t0 after flushing token-usage so replay sees live t1 and dropped t0.
		execSQLTenant(t, lead, "", "DROP TOKEN t0")

		crashed := mem.Clone()
		if err := n.Close(context.Background(), false); err != nil {
			t.Fatalf("Close crashed source: %v", err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt exit codes: %v", *codes)
		}

		var buf bytes.Buffer
		var codes2 []int
		h := halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes2 = append(codes2, code) })
		opts := withExecutor(t, Options{
			FS:    crashed,
			Dir:   "data",
			Clock: clock.Real{},
			Stop:  h.Stop,
		})
		cl, err := commitlog.Open(crashed, filepath.Join("data", WALDir), commitlog.Options{
			Clock:    opts.Clock,
			Executor: opts.Executor,
			Gate:     gate.New(gate.Config{}),
		})
		if err != nil {
			t.Fatalf("commitlog.Open: %v", err)
		}
		defer func() {
			if err := cl.Close(); err != nil {
				t.Errorf("close commitlog: %v", err)
			}
		}()
		logs := make(map[ids.ShardID]journal.Log, len(AllShardIDs()))
		var stepMeta *stepCommitLog
		for _, id := range AllShardIDs() {
			l, err := cl.Shard(id)
			if err != nil {
				t.Fatalf("cl.Shard(%q): %v", id, err)
			}
			if id == shardmap.MetaID {
				stepMeta = &stepCommitLog{
					Log:    l,
					target: l.CommittedLSN(),
					done:   make(chan struct{}),
				}
				logs[id] = stepMeta
				continue
			}
			logs[id] = l
		}
		opts.Journals = logs
		n2, err := Open(opts)
		if err != nil {
			t.Fatalf("Open with stepCommitLog: %v", err)
		}
		defer func() {
			if err := n2.Close(context.Background(), false); err != nil {
				t.Errorf("Close reopened: %v", err)
			}
			if len(codes2) != 0 {
				t.Errorf("unexpected reopen halt exit codes: %v", codes2)
			}
		}()
		<-stepMeta.done
		if stepMeta.steps.Load() < 2 {
			t.Fatalf("expected step-by-step replay of at least 2 Meta entries, got %d", stepMeta.steps.Load())
		}
		if got, ok := n2.tokenUsage.LastUsed(t1ID); !ok || !got.Equal(usedAt) {
			t.Fatalf("live token t1 last_used_at after step-by-step replay = (%v, %v), want (%v, true)", got, ok, usedAt)
		}
		if got, ok := n2.tokenUsage.LastUsed(t0ID); ok {
			t.Fatalf("dropped token t0 last_used_at survived step-by-step replay: %v", got)
		}
	})
}

func TestMetaSnapshotInstallNotifiesObserverAndPrunesDroppedTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, srcLead, srcCodes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := src.Close(context.Background(), false); err != nil {
				t.Errorf("Close src: %v", err)
			}
			if len(*srcCodes) != 0 {
				t.Errorf("src halt codes: %v", *srcCodes)
			}
		}()
		sum := sha256.Sum256([]byte("osmia_tok_snap_11111111111111111111111111111111111"))
		execSQLTenant(t, srcLead, "",
			"CREATE ROLE ops",
			"CREATE TOKEN t1 SET role = 'ops', sha256 = '"+hex.EncodeToString(sum[:])+"'",
		)
		t1ID := findTokenIDByName(t, src, "t1")
		srcVer := ids.CatalogVersion(src.meta.catalogVersion())
		snap, err := shardApplier{n: src, sh: src.meta}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
		}()

		dst, _, dstCodes, _ := openMemNode(t, vfs.NewMem())
		defer func() {
			if err := dst.Close(context.Background(), false); err != nil {
				t.Errorf("Close dst: %v", err)
			}
			if len(*dstCodes) != 0 {
				t.Errorf("dst halt codes: %v", *dstCodes)
			}
		}()
		obs := &recordingObserver{}
		dst.RegisterCatalogObserver(obs)
		usedAt := dst.o.Clock.WallNow().Time().UTC().Truncate(time.Microsecond)
		const staleID = ids.ObjectID(999999)
		dst.RecordTokenUse(t1ID, usedAt)
		dst.RecordTokenUse(staleID, usedAt)

		if err := (shardApplier{n: dst, sh: dst.meta}).InstallSnapshot(snap); err != nil {
			t.Fatalf("InstallSnapshot: %v", err)
		}
		events := obs.snapshot()
		if len(events) != 1 {
			t.Fatalf("observer events = %d, want 1", len(events))
		}
		ev := events[0]
		if ev.ver != srcVer || !ev.now.Equal(dst.o.Clock.WallNow().Time()) {
			t.Fatalf("observer event = (%v, %v), want (%v, %v)", ev.ver, ev.now, srcVer, dst.o.Clock.WallNow().Time())
		}
		if tok, ok := ev.snap.TokenByID(t1ID); !ok || tok.Name.String() != "t1" {
			t.Fatalf("snapshot observer missing t1 (%d): (%+v, %v)", t1ID, tok, ok)
		}
		if _, ok := ev.snap.TokenByID(staleID); ok {
			t.Fatalf("snapshot observer unexpectedly contains staleID %d", staleID)
		}
		if got, ok := dst.tokenUsage.LastUsed(t1ID); !ok || !got.Equal(usedAt) {
			t.Fatalf("live token t1 was pruned on snapshot install: (%v, %v)", got, ok)
		}
		if _, ok := dst.tokenUsage.LastUsed(staleID); ok {
			t.Fatalf("stale token %d survived snapshot install", staleID)
		}
		dst.catObservers.Notify(ev.snap, srcVer, dst.o.Clock.WallNow())
		if got := obs.snapshot(); len(got) != 1 {
			t.Fatalf("duplicate version after snapshot install notified observers: got %d events, want 1", len(got))
		}
	})
}

func TestTokenUsageMaxEntriesCoversCatalogMaxBytes(t *testing.T) {
	name, err := authz.ParseTokenName("a")
	if err != nil {
		t.Fatal(err)
	}
	role, err := authz.ParseRoleName("r")
	if err != nil {
		t.Fatal(err)
	}
	tokBytes, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       name,
		Role:       role,
		Digest:     authz.NewTokenDigest([sha256.Size]byte{1}),
		CreatedAt:  time.Unix(0, 0).UTC(),
		Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	hashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: 1})
	if err != nil {
		t.Fatal(err)
	}
	minBytes := int64(len(tokBytes) + len(hashBytes))
	if minBytes < tokenuse.MinTokenCatalogBytes {
		t.Fatalf("minimal encoded token + hash = %d bytes, less than MinTokenCatalogBytes %d", minBytes, tokenuse.MinTokenCatalogBytes)
	}
	if int64(tokenuse.MaxEntries)*int64(tokenuse.MinTokenCatalogBytes) > catalog.MaxBytes {
		t.Fatalf("MaxEntries (%d) * MinTokenCatalogBytes (%d) exceeds catalog.MaxBytes (%d)", tokenuse.MaxEntries, tokenuse.MinTokenCatalogBytes, catalog.MaxBytes)
	}
	if int64(tokenuse.MaxEntries+1)*tokenuse.MinTokenCatalogBytes <= catalog.MaxBytes {
		t.Fatalf("MaxEntries (%d) does not cover catalog.MaxBytes (%d) at %d bytes/token", tokenuse.MaxEntries, catalog.MaxBytes, tokenuse.MinTokenCatalogBytes)
	}
}

func assertNodeReason(t *testing.T, what string, err error, want reasons.Error) {
	t.Helper()
	if got := reasonOf(err); got != want {
		t.Fatalf("%s = %v, want %v", what, err, want)
	}
}

func TestWriteAdminTokenFileOrderAndFailurePropagation(t *testing.T) {
	const (
		dir   = "data"
		raw   = "osmia_tok_SECRET_VALUE_MUST_NOT_APPEAR_IN_ANY_ERROR"
		token = raw
	)
	path := filepath.Join(dir, AdminTokenFileName)
	tmpPath := path + ".tmp"

	// Verify exact atomic-write sequence and stale .tmp removal.
	mem := vfs.NewMem()
	if err := mem.Mkdir(dir); err != nil {
		t.Fatal(err)
	}
	stale, err := mem.Create(tmpPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	var ops []string
	rec := &vfstest.HookFS{
		Base: mem,
		OnRemove: func(base vfs.FS, name string) error {
			ops = append(ops, "remove:"+name)
			return base.Remove(name)
		},
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			ops = append(ops, "create:"+name)
			f, err := base.Create(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookFile{
				Base: f,
				OnWrite: func(bf vfs.File, p []byte) (int, error) {
					ops = append(ops, "write:"+name)
					return bf.Write(p)
				},
				OnSync: func(bf vfs.File) error {
					ops = append(ops, "file.sync:"+name)
					return bf.Sync()
				},
				OnClose: func(bf vfs.File) error {
					ops = append(ops, "file.close:"+name)
					return bf.Close()
				},
			}, nil
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			ops = append(ops, "rename:"+oldname+"->"+newname)
			return base.Rename(oldname, newname)
		},
		OnOpenDir: func(base vfs.FS, name string) (vfs.Dir, error) {
			ops = append(ops, "opendir:"+name)
			d, err := base.OpenDir(name)
			if err != nil {
				return nil, err
			}
			return &vfstest.HookDir{
				Base: d,
				OnSync: func(bd vfs.Dir) error {
					ops = append(ops, "dir.sync:"+name)
					return bd.Sync()
				},
				OnClose: func(bd vfs.Dir) error {
					ops = append(ops, "dir.close:"+name)
					return bd.Close()
				},
			}, nil
		},
	}
	if err := writeAdminTokenFile(rec, dir, path, token); err != nil {
		t.Fatalf("writeAdminTokenFile: %v", err)
	}
	parent := filepath.Dir(dir)
	wantOps := []string{
		"opendir:" + parent,
		"dir.sync:" + parent,
		"dir.close:" + parent,
		"remove:" + tmpPath,
		"create:" + tmpPath,
		"write:" + tmpPath,
		"file.sync:" + tmpPath,
		"file.close:" + tmpPath,
		"rename:" + tmpPath + "->" + path,
		"opendir:" + dir,
		"dir.sync:" + dir,
		"dir.close:" + dir,
	}
	if !slices.Equal(ops, wantOps) {
		t.Fatalf("writeAdminTokenFile ops =\n%v\nwant\n%v", ops, wantOps)
	}
	gotBytes, err := vfs.ReadFile(mem, path)
	if err != nil || string(gotBytes) != token {
		t.Fatalf("written admin token = (%q, %v), want (%q, nil)", string(gotBytes), err, token)
	}

	// Verify failure propagation at every atomic-write step and .tmp cleanup on
	// write/sync/close/rename failures.
	for _, failAt := range []string{"remove", "create", "write", "file.sync", "file.close", "rename", "opendir", "dir.sync", "dir.close"} {
		t.Run("fail_"+failAt, func(t *testing.T) {
			base := vfs.NewMem()
			if err := base.Mkdir(dir); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected " + failAt + " error")
			hook := &vfstest.HookFS{
				Base: base,
				OnRemove: func(b vfs.FS, name string) error {
					if failAt == "remove" {
						return injected
					}
					return b.Remove(name)
				},
				OnCreate: func(b vfs.FS, name string) (vfs.File, error) {
					if failAt == "create" {
						return nil, injected
					}
					f, err := b.Create(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookFile{
						Base: f,
						OnWrite: func(bf vfs.File, p []byte) (int, error) {
							if failAt == "write" {
								return 0, injected
							}
							return bf.Write(p)
						},
						OnSync: func(bf vfs.File) error {
							if failAt == "file.sync" {
								return injected
							}
							return bf.Sync()
						},
						OnClose: func(bf vfs.File) error {
							cerr := bf.Close()
							if failAt == "file.close" {
								return errors.Join(injected, cerr)
							}
							return cerr
						},
					}, nil
				},
				OnRename: func(b vfs.FS, oldname, newname string) error {
					if failAt == "rename" {
						return injected
					}
					return b.Rename(oldname, newname)
				},
				OnOpenDir: func(b vfs.FS, name string) (vfs.Dir, error) {
					if name != dir {
						return b.OpenDir(name)
					}
					if failAt == "opendir" {
						return nil, injected
					}
					d, err := b.OpenDir(name)
					if err != nil {
						return nil, err
					}
					return &vfstest.HookDir{
						Base: d,
						OnSync: func(bd vfs.Dir) error {
							if failAt == "dir.sync" {
								return injected
							}
							return bd.Sync()
						},
						OnClose: func(bd vfs.Dir) error {
							cerr := bd.Close()
							if failAt == "dir.close" {
								return errors.Join(injected, cerr)
							}
							return cerr
						},
					}, nil
				},
			}
			err := writeAdminTokenFile(hook, dir, path, token)
			if !errors.Is(err, injected) {
				t.Fatalf("writeAdminTokenFile(%s failure) = %v, want %v", failAt, err, injected)
			}
			if strings.Contains(err.Error(), token) {
				t.Fatalf("error leaked token value: %v", err)
			}
			if failAt == "write" || failAt == "file.sync" || failAt == "file.close" || failAt == "rename" {
				if _, serr := base.Stat(tmpPath); serr == nil {
					t.Fatalf("stale temp file %s remained after %s failure", tmpPath, failAt)
				}
			}
		})
	}
}
