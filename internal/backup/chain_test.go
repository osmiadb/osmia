package backup

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

var tenant = shardmap.DataShardID(1)

func (h *fakeHost) put(t *testing.T, shard ids.ShardID, k, v string) {
	t.Helper()
	h.clk.Advance(time.Millisecond)
	h.commit(t, shard, logentry.TablePut{Key: []byte(k), Value: []byte(v)})
}

func (h *fakeHost) commit(t *testing.T, shard ids.ShardID, muts ...logentry.Mutation) {
	t.Helper()
	lsn := h.appendEntry(shard, h.clk.WallNow().Time(), nil)
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(h.clk.WallNow().Time()), ShardMapEpoch: 1, Mutations: muts})
	if err != nil {
		t.Fatal(err)
	}
	h.entries[shard][lsn-1].data = data
}

func (h *fakeHost) checkpoint(t *testing.T, shards ...ids.ShardID) {
	t.Helper()
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	for _, shard := range shards {
		m, err := statemachine.Open(vfs.NewMem(), string(shard), statemachine.Options{CatalogOnly: shard == shardmap.MetaID, Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range h.entries[shard] {
			if err := m.Apply(e.lsn, e.data); err != nil {
				t.Fatal(err)
			}
		}
		snap, err := m.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		files := map[string][]byte{}
		for _, f := range snap.Files() {
			r, err := snap.Open(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			if files[f.Path], err = io.ReadAll(r); err != nil {
				t.Fatal(err)
			}
		}
		if err := errors.Join(snap.Close(), m.Close()); err != nil {
			t.Fatal(err)
		}
		h.heldFiles[shard] = files
		h.heldLSN[shard] = logentry.LSN(len(h.entries[shard]))
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

func realHost(t *testing.T) *fakeHost {
	t.Helper()
	h := newFakeHost(mustDBHistory(t), newFakeClock(historyT0), shardmap.MetaID, shardmap.GlobalID, tenant)
	sm, err := shardmap.Marshal(makeShardMap(1, 1))
	if err != nil {
		t.Fatal(err)
	}
	raw := h.history.Bytes()
	sk, err := stamp.GenerateSigningKey(rand.Reader, opt.None[stamp.SigningKey]())
	if err != nil {
		t.Fatal(err)
	}
	rawKey := sk.Bytes()
	h.clk.Advance(time.Millisecond)
	h.commit(t, shardmap.MetaID, logentry.TablePut{Key: keyspace.ShardMapKey(), Value: sm}, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]}, logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]})
	h.checkpoint(t, h.shards...)
	return h
}

func restored(t *testing.T, store objstore.Reader) map[string]string {
	t.Helper()
	fs := vfs.NewMem()
	if _, err := Restore(t.Context(), RestoreOptions{FS: fs, Store: store, DataDir: "/out"}); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	return readRestored(t, fs)
}

func readRestored(t *testing.T, fs *vfs.Mem) map[string]string {
	t.Helper()
	out := map[string]string{}
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	for shard, keys := range map[ids.ShardID][]string{tenant: {"x", "y"}, shardmap.GlobalID: {"g"}} {
		m, err := statemachine.Open(fs, "/out/shards/"+string(shard), statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
		if err != nil {
			t.Fatal(err)
		}
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			raw, ok, err := v.Get([]byte(k))
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				out[k] = string(raw)
			}
		}
		if err := errors.Join(v.Close(), m.Close()); err != nil {
			t.Fatal(err)
		}
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
	return out
}

func wantRestored(t *testing.T, store objstore.Reader, want map[string]string) {
	t.Helper()
	if got := restored(t, store); !maps.Equal(got, want) {
		t.Errorf("restored database has %v, want %v", got, want)
	}
}

func TestABackupRestores(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	h.put(t, shardmap.GlobalID, "g", "1")
	l.pass(t)
	h.put(t, tenant, "y", string(make([]byte, 3*inlineWALBytes)))
	l.pass(t)
	h.checkpoint(t, h.shards...)
	l.enqueueBase(tenant)
	l.pass(t)
	h.put(t, tenant, "y", "2")
	l.pass(t)
	wantRestored(t, store, map[string]string{"x": "1", "y": "2", "g": "1"})
	if marked := h.markedShipped[tenant]; marked != 3 {
		t.Errorf("CommitLog can drop up to LSN %d, want 3", marked)
	}
}

func TestForksWithEqualTimesDoNotMix(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	a := startLife(t, store, h)
	b := h.dataDirCopy()
	h.put(t, tenant, "x", "A")
	a.pass(t)
	b.put(t, tenant, "x", "B")
	b.put(t, tenant, "y", "B")
	l := newLife(t, store, b)
	err := l.VerifyDestinationAtBoot(t.Context())
	if _, ok := errors.AsType[*DestinationError](err); !ok {
		t.Errorf("start of copy = %v, want *DestinationError", err)
	}
	wantRestored(t, store, map[string]string{"x": "A"})
}

func TestABaseThatNoCommitNamesIsNothing(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	a := startLife(t, store, h)
	back := h.dataDirCopy()
	h.put(t, tenant, "x", "A")
	h.checkpoint(t, tenant)
	a.enqueueBase(tenant)
	for len(a.uploaded) == 0 {
		if _, err := a.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	back.clk.Advance(time.Second)
	back.put(t, tenant, "x", "B")
	back.put(t, tenant, "y", "B")
	if b := startLife(t, store, back); b.stopped() {
		t.Error("the only server stopped")
	}
	wantRestored(t, store, map[string]string{"x": "B", "y": "B"})
}

func TestTwoServersMakeOneChain(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	a := startLife(t, store, h)
	other := h.dataDirCopy()
	b := startLife(t, store, other)
	if b.stopped() || a.stopped() {
		t.Fatal("a server stopped before either wrote")
	}
	h.put(t, tenant, "x", "A")
	other.put(t, shardmap.GlobalID, "g", "B")
	for _, l := range []life{a, b} {
		cut, date, err := l.host.CloseCut(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		l.startPass(cut, date, false)
	}
	driveUntilIdle(t, a.Shipper, 128)
	driveUntilIdle(t, b.Shipper, 128)
	a.pass(t)
	b.pass(t)
	if a.stopped() == b.stopped() {
		t.Fatalf("A stopped = %t, B stopped = %t, want exactly one stopped", a.stopped(), b.stopped())
	}
	want := map[string]string{"x": "A"}
	loser, loserLife := other, b
	if a.stopped() {
		want, loser, loserLife = map[string]string{"g": "B"}, h, a
	}
	if loserLife.haltedWith() != opt.Some(HaltHistoryConflict) {
		t.Errorf("loser halt reason = %v, want HaltHistoryConflict", loserLife.haltedWith())
	}
	if countEvent(loserLife.logs.String(), "backup_history_conflict") != 1 {
		t.Errorf("expected 1 backup_history_conflict event, logs:\n%s", loserLife.logs)
	}
	wantRestored(t, store, want)
	if m := loser.markedShipped; m[tenant] != 0 || m[shardmap.GlobalID] != 0 {
		t.Errorf("losing server released WAL %v", m)
	}
}

func TestAnUncertainCommitSettles(t *testing.T) {
	for _, late := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			store, h := objstore.NewMem(), realHost(t)
			l := startLife(t, store, h)
			u := &uncertainStore{Store: store, late: late}
			l.store = u
			l.led = ledger.New(u, l.records, urlOf(store))
			if err := l.check(t.Context()); err != nil {
				t.Fatal(err)
			}
			h.put(t, tenant, "x", "1")
			u.armed = true
			l.nextWAL = clock.Mono{}
			for u.armed {
				if _, err := l.Step(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			h.put(t, tenant, "y", "2")
			if restart {
				l = startLife(t, store, h)
			}
			l.pass(t)
			l.pass(t)
			if u.held != nil {
				if err := store.PutExclusive(t.Context(), u.key, u.held); !errors.Is(err, objstore.ErrAlreadyExists) {
					t.Errorf("late request = %v, want ErrAlreadyExists", err)
				}
			}
			if l.stopped() {
				t.Fatalf("late = %t, restart = %t: the only server stopped:\n%s", late, restart, l.logs)
			}
			wantRestored(t, store, map[string]string{"x": "1", "y": "2"})
			if marked := h.markedShipped[tenant]; marked != 2 {
				t.Errorf("late = %t, restart = %t: CommitLog can drop up to LSN %d, want 2", late, restart, marked)
			}
		}
	}
}

type uncertainStore struct {
	objstore.Store
	armed bool
	late  bool
	key   backupfmt.ObjectKey
	held  []byte
}

func (u *uncertainStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if !isCommit(key) || !u.armed {
		return u.Store.PutExclusive(ctx, key, data)
	}
	u.armed = false
	if u.late {
		u.key, u.held = key, slices.Clone(data)
	} else if err := u.Store.PutExclusive(ctx, key, data); err != nil {
		return err
	}
	return objstore.ErrUnreachable
}

func TestAnEntryAfterTheCutIsStillDue(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	cut, date, err := h.CloseCut(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	h.put(t, tenant, "x", "last")
	l.startPass(cut, date, false)
	driveUntilIdle(t, l.Shipper, 128)
	l.nextLook = clock.Mono{}
	if _, err := l.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	if marked := h.markedShipped[tenant]; marked != 0 {
		t.Errorf("CommitLog can drop LSN %d, which no cut covers", marked)
	}
	h.clk.Advance(5 * time.Second)
	l.pass(t)
	if marked := h.markedShipped[tenant]; marked != 1 {
		t.Errorf("after next pass CommitLog can drop LSN %d, want 1", marked)
	}
	wantRestored(t, store, map[string]string{"x": "last"})
}

func TestRetentionFollowsTheLog(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	other := h.dataDirCopy()
	for i := range 6 {
		h.clk.Advance(80 * time.Hour)
		h.put(t, tenant, "x", string(rune('0'+i)))
		h.checkpoint(t, h.shards...)
		l.pass(t)
		l.pass(t)
	}
	known, _ := l.led.Item()
	floor, hasFloor := known.Item.ItemFloor().Get()
	if !hasFloor || floor.Closed.Seq == 0 {
		t.Fatalf("retention closed nothing: %+v", known)
	}
	wantRestored(t, store, map[string]string{"x": "5"})
	lh, err := ledger.ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{}
	for _, c := range commits(t, store) {
		if c.Commit.Place.Before(floor.Oldest) {
			continue
		}
		st, err := lh.State(t.Context(), ledger.At{Segment: 0, Commit: c})
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range st.Bases {
			named[b.Manifest.String()] = true
			m, err := readManifest(t.Context(), store, lh.Destination, b.Manifest)
			if err != nil {
				t.Errorf("open commit names missing base: %v", err)
			}
			for _, f := range m.Files {
				if obj, ok := f.Object.Get(); ok {
					named[obj.String()] = true
					if _, err := store.Get(t.Context(), obj); err != nil {
						t.Errorf("open commit names missing file: %v", err)
					}
				}
			}
		}
	}
	h.clk.Advance(2 * time.Hour)
	l.pass(t)
	l.pass(t)
	for name := range allObjects(t, store) {
		key, err := backupfmt.ParseObjectKey(name)
		if err != nil {
			t.Fatal(err)
		}
		parsed, ok := backupfmt.ParseHistoryObject(key)
		if !ok {
			continue
		}
		switch o := parsed.(type) {
		case backupfmt.CommitObject:
			if o.Seq < floor.Closed.Seq {
				t.Errorf("retention left closed commit %s", name)
			}
		case backupfmt.WALObject:
			if o.Seq < floor.Closed.Seq {
				t.Errorf("retention left closed WAL %s", name)
			}
		}
	}
	before := allObjects(t, store)
	other.clk.Advance(700 * time.Hour)
	other.put(t, tenant, "x", "copy")
	if err := newLife(t, store, other).VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Error("old copy started")
	}
	if !maps.Equal(before, allObjects(t, store)) {
		t.Error("old copy changed destination")
	}
	wantRestored(t, store, map[string]string{"x": "5"})
}

func TestABrokenCommitIsAnError(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	l.pass(t)
	lh, err := l.led.History()
	if err != nil {
		t.Fatal(err)
	}
	made, _ := l.led.Made()
	key, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, made)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), key, raw[:len(raw)/2]); err != nil {
		t.Fatal(err)
	}
	before := allObjects(t, store)
	again := newLife(t, store, h)
	if err := again.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("VerifyDestinationAtBoot: %v", err)
	}
	if again.led.Ready() || again.stopped() || countEvent(again.logs.String(), "backup_failing") != 1 {
		t.Errorf("ready = %t, stopped = %t:\n%s", again.led.Ready(), again.stopped(), again.logs)
	}
	after := allObjects(t, store)
	if !maps.Equal(before, after) {
		t.Error("server changed destination")
	}
}

func TestTheRecordNamesItsDestinations(t *testing.T) {
	x, y := objstore.NewMem(), objstore.NewMem()
	h := realHost(t)
	startLife(t, x, h)
	visit := func(store objstore.Store, k, v string) life {
		t.Helper()
		h.put(t, tenant, k, v)
		h.checkpoint(t, h.shards...)
		l := startLife(t, store, h)
		h.clk.Advance(time.Second)
		l.pass(t)
		h.clk.Advance(time.Second)
		l.pass(t)
		h.clk.Advance(time.Second)
		l.pass(t)
		if l.stopped() || !l.led.Ready() {
			t.Fatalf("server stopped:\n%s", l.logs)
		}
		if last, ok := l.led.Last().Get(); ok && !last.Commit.Restorable {
			t.Logf("visit(%s) unrestorable: state=%+v holes=%+v uploaded=%d ends=%+v", k, l.led.State(), l.holes, len(l.uploaded), l.ends)
		}
		for _, shard := range h.shards {
			h.reclaimedBelow[shard] = logentry.LSN(len(h.entries[shard]) + 1)
		}
		return l
	}
	lx := visit(x, "x", "1")
	if countEvent(lx.logs.String(), "backup_destination_changed") != 0 {
		t.Errorf("initial destination emitted backup_destination_changed:\n%s", lx.logs)
	}
	ly := visit(y, "x", "2")
	if countEvent(ly.logs.String(), "backup_destination_changed") != 1 {
		t.Errorf("switching A -> B did not emit backup_destination_changed once:\n%s", ly.logs)
	}
	wantRestored(t, y, map[string]string{"x": "2"})
	wantRestored(t, x, map[string]string{"x": "1"})
	lx2 := visit(x, "y", "3")
	if countEvent(lx2.logs.String(), "backup_destination_changed") != 0 {
		t.Errorf("returning B -> A emitted backup_destination_changed:\n%s", lx2.logs)
	}
	wantRestored(t, x, map[string]string{"x": "2", "y": "3"})
	wantRestored(t, y, map[string]string{"x": "2"})
}

func TestACommitWithABaseSettlesAfterARestart(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	for _, shard := range h.shards {
		h.reclaimedBelow[shard] = logentry.LSN(len(h.entries[shard]) + 1)
	}
	l := newLife(t, store, h)
	if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	u := &uncertainStore{Store: store}
	l.led, l.store = ledger.New(u, l.records, urlOf(store)), u
	if err := l.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	u.armed = true
	for range 200 {
		l.nextWAL = clock.Mono{}
		if _, err := l.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !u.armed {
			u.armed = len(l.uploaded) < len(h.shards)
		}
		if !u.armed {
			break
		}
	}
	again := startLife(t, store, h)
	h.clk.Advance(time.Second)
	again.pass(t)
	h.clk.Advance(time.Second)
	again.pass(t)
	h.clk.Advance(time.Second)
	again.pass(t)
	if again.stopped() {
		t.Fatalf("the only server stopped:\n%s", again.logs)
	}
	wantRestored(t, store, map[string]string{"x": "1"})
}

func TestADataDirectoryThatWentBackDuringASendStops(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	var back *fakeHost
	snap := &snapshotStore{Store: store, before: func() { back = h.dataDirCopy() }}
	l.led, l.store = ledger.New(snap, l.records, urlOf(store)), snap
	if err := l.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	snap.armed = true
	l.pass(t)
	h.put(t, tenant, "y", "2")
	l.pass(t)
	if err := newLife(t, store, back).VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Error("data directory that went back started despite later commit")
	}
	wantRestored(t, store, map[string]string{"x": "1", "y": "2"})
}

type snapshotStore struct {
	objstore.Store
	armed  bool
	before func()
}

func (s *snapshotStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if isCommit(key) && s.armed {
		s.armed = false
		s.before()
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func TestAHoleEndsWithTheNextBase(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "0")
	before := h.clk.WallNow().Time()
	l.pass(t)
	h.clk.Advance(time.Second)
	h.put(t, tenant, "x", "1")
	inside := h.clk.WallNow().Time()
	h.put(t, tenant, "x", "2")
	h.put(t, tenant, "y", "3")
	h.reclaimedBelow[tenant] = logentry.LSN(len(h.entries[tenant]))
	h.checkpoint(t, tenant)
	h.put(t, shardmap.GlobalID, "g", "1")
	cut, date, err := h.CloseCut(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	l.startPass(cut, date, true)
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	last, _ := l.led.Last().Get()
	if last.Commit.Restorable || l.ends[tenant] != logentry.LSN(len(h.entries[tenant])) {
		t.Errorf("restorable = %t, end = %d, want unrestorable commit with WAL after hole", last.Commit.Restorable, l.ends[tenant])
	}
	if !l.Stats().Unrestorable {
		t.Error("expected Unrestorable=true during gap")
	}
	if countEvent(l.logs.String(), "backup_unrestorable_started") != 1 {
		t.Errorf("expected 1 backup_unrestorable_started event, logs:\n%s", l.logs)
	}
	wantRestored(t, store, map[string]string{"x": "0"})

	// Upload the healing base at the current cut time, then commit at the
	// exact previous cut time: the base enters, yet Rule 3 keeps the commit
	// unrestorable until cut time advances strictly past prevLast.CutTime.
	l.enqueueBase(tenant)
	for len(l.uploaded) == 0 {
		if _, err := l.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	prevLast, _ := l.led.Last().Get()
	if prevLast.Commit.Restorable {
		t.Fatal("expected still unrestorable before base enters")
	}
	// First commit brings s.ends[tenant] >= ref.CheckpointLSN while ref.CutTime > prevLast.CutTime
	// only if the checkpoint had a newer leader time; here make sure eqCut keeps Restorable=false.
	eqCut := time.Unix(0, int64(prevLast.Commit.CutTime)).UTC()
	l.startPass(ids.StampOf(eqCut), ids.EpochMicrosOf(eqCut), true)
	for l.Shipper.pass != nil {
		if err := l.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	eqLast, _ := l.led.Last().Get()
	if eqLast.Commit.Restorable {
		t.Error("equal-cut commit after gap became restorable; Rule 3 requires strictly later cut time")
	}
	if !l.Stats().Unrestorable {
		t.Error("Unrestorable cleared on equal-cut commit")
	}
	if countEvent(l.logs.String(), "backup_unrestorable_recovered") != 0 {
		t.Error("backup_unrestorable_recovered fired on equal-cut commit")
	}

	for range 3 {
		h.clk.Advance(time.Second)
		l.pass(t)
	}
	if l.Stats().Unrestorable {
		t.Error("Unrestorable still true after strictly later restorable commit")
	}
	if countEvent(l.logs.String(), "backup_unrestorable_recovered") != 1 {
		t.Errorf("expected 1 backup_unrestorable_recovered event, logs:\n%s", l.logs)
	}
	wantRestored(t, store, map[string]string{"x": "2", "y": "3", "g": "1"})
	at := func(when time.Time) error {
		_, err := Restore(t.Context(), RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out", ToTime: opt.Some(when)})
		return err
	}
	if err := at(before); err != nil {
		t.Errorf("restore before hole: %v", err)
	}
	if _, ok := errors.AsType[*GapError](at(inside)); !ok {
		t.Errorf("restore inside hole = %v, want *GapError", at(inside))
	}
}

func TestABaseKeepsOnlyTheCommitsAfterIt(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	var want backupfmt.CommitSeq
	behind := logentry.LSN(0)
	for i := range 9 {
		h.put(t, tenant, "x", string(rune('0'+i)))
		l.pass(t)
		if i == 5 {
			h.checkpoint(t, tenant)
			behind = h.heldLSN[tenant]
			made, _ := l.led.Made()
			want = made + 1
		}
	}
	h.heldLSN[tenant] = behind
	l.enqueueBase(tenant)
	l.pass(t)
	l.pass(t)
	last, ok := baseOf(l.led.State(), tenant).Get()
	if !ok {
		t.Fatal("missing tenant base")
	}
	if last.WalFrom.Seq != want {
		t.Errorf("base keeps commits from %d, want %d", last.WalFrom.Seq, want)
	}
	wantRestored(t, store, map[string]string{"x": "8"})
}

func TestANewBaseOfTheSameEntryReplacesTheOldOne(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	h.put(t, tenant, "x", "1")
	h.checkpoint(t, h.shards...)
	l.pass(t)
	l.pass(t)
	oldBase, ok := baseOf(l.led.State(), tenant).Get()
	if !ok {
		t.Fatal("missing tenant base")
	}
	old := oldBase.Manifest.String()
	for range 10 {
		h.clk.Advance(40 * time.Hour)
		l.pass(t)
		l.pass(t)
	}
	if _, there := allObjects(t, store)[old]; there {
		t.Error("old base manifest stayed")
	}
	wantRestored(t, store, map[string]string{"x": "1"})
}
