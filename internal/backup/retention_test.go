package backup

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

type write struct {
	at    time.Time
	value string
}

type story struct {
	life
	store  objstore.Store
	writes []write
	n      int
}

func (s *story) put(t *testing.T) {
	t.Helper()
	s.n++
	v := strconv.Itoa(s.n)
	s.host.put(t, tenant, "x", v)
	s.writes = append(s.writes, write{s.host.clk.WallNow().Time(), v})
}

func (s *story) valueAt(at time.Time) string {
	v := ""
	for _, w := range s.writes {
		if !w.at.After(at) {
			v = w.value
		}
	}
	return v
}

func (s *story) base(t *testing.T, shard ids.ShardID) {
	t.Helper()
	s.host.checkpoint(t, shard)
	s.enqueueBase(shard)
	for s.Shipper.base != nil || len(s.baseQueue) > 0 {
		if _, err := s.stepBase(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func (s *story) check(t *testing.T, begin time.Time) (inside int) {
	t.Helper()
	now := s.host.clk.WallNow().Time()
	var times []time.Time
	for _, w := range s.writes {
		times = append(times, w.at.Add(-time.Nanosecond), w.at, w.at.Add(time.Millisecond/2), w.at.Add(time.Minute))
	}
	for _, at := range times {
		if at.Before(begin) || !at.Before(now) {
			continue
		}
		got, err := restoredAt(t, s.store, at)
		_, outside := errors.AsType[*RangeError](err)
		if at.Before(now.Add(-s.retention)) && outside {
			continue
		}
		inside++
		if err != nil || got["x"] != s.valueAt(at) {
			t.Errorf("now %s: restore to %s gives %q (%v), want %q", now.Sub(historyT0), at.Sub(historyT0), got["x"], err, s.valueAt(at))
		}
	}
	return inside
}

func TestEachTimeInTheRetentionRestores(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := &story{life: startLife(t, store, h), store: store}
	s.retention = 3 * time.Hour
	s.pass(t)
	s.put(t)
	s.pass(t)
	begin := h.clk.WallNow().Time()
	checked := 0
	for i := range 60 {
		s.host.clk.Advance(7 * time.Minute)
		s.put(t)
		s.host.clk.Advance(20 * time.Second)
		if i%3 == 1 {
			s.base(t, tenant)
		}
		s.put(t)
		if i%5 == 2 {
			s.base(t, h.shards[i%2])
		}
		s.nextGC = clock.Mono{}
		s.pass(t)
		s.host.clk.Advance(time.Minute)
		s.pass(t)
		if i%4 == 3 {
			checked += s.check(t, begin)
		}
	}
	if checked < 200 {
		t.Fatalf("compared only %d restores", checked)
	}
	known, _ := s.led.Item()
	floor, ok := known.Item.ItemFloor().Get()
	if !ok || floor.Closed.Seq <= 1 {
		t.Errorf("retention did not advance closed floor: %+v", known)
	}
}

func TestRetentionWaitsForReadersAndForAProof(t *testing.T) {
	store, h := newRecordingStore(objstore.NewMem()), realHost(t)
	s := &story{life: startLife(t, store, h), store: store}
	closed := func() backupfmt.CommitSeq {
		known, _ := s.led.Item()
		fl, ok := known.Item.ItemFloor().Get()
		if !ok {
			return 0
		}
		return fl.Closed.Seq
	}
	for i := 0; closed() == 0; i++ {
		if i > 20 {
			t.Fatal("retention never closed any commits")
		}
		h.clk.Advance(25 * time.Minute)
		s.put(t)
		s.base(t, h.shards[i%len(h.shards)])
		s.pass(t)
		s.nextGC = clock.Mono{}
		s.pass(t)
	}
	known, _ := s.led.Item()
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	written := time.Unix(0, int64(known.Item.ItemWrittenAt())).UTC()
	h.clk.Advance(written.Add(59 * time.Minute).Sub(h.clk.WallNow().Time()))
	first, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, closed()-1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(t.Context(), first); err != nil {
		t.Fatalf("commit before closed place missing early: %v", err)
	}
	s.nextGC = clock.Mono{}
	s.pass(t)
	if _, err := store.Get(t.Context(), first); err != nil {
		t.Errorf("commit went 59 minutes after close: %v", err)
	}
	h.clk.Advance(2 * time.Minute)
	// Record the last commit made at the moment GC finishes listing (on the test
	// side, independent of s.gc.need) so omitting the post-list commit fails.
	var madeAtListEnd backupfmt.CommitSeq
	store.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
		if op == objstore.OpList || op == objstore.OpListIncomplete {
			madeAtListEnd, _ = s.led.Made()
		}
		return nil
	}
	deleted := 0
	s.setHook(func(stage hookStage, _ ids.ShardID, _ backupfmt.ObjectKey) {
		if stage != hookBeforeGCDelete {
			return
		}
		deleted++
		proved, _ := s.led.Proved()
		if madeAtListEnd == 0 || proved <= madeAtListEnd {
			t.Errorf("delete began while commit %d is proved, want > %d (made at end of GC listing)", proved, madeAtListEnd)
		}
	})
	s.nextGC = clock.Mono{}
	s.pass(t)
	s.pass(t)
	if _, err := store.Get(t.Context(), first); !errors.Is(err, objstore.ErrNotFound) || deleted == 0 {
		t.Errorf("closed commit after 61 minutes: %v, deletes=%d", err, deleted)
	}
}

// TestATimeBeforeTheOldestCommitIsOutside replaces the prototype's
// TestTheOldestBaseServesItsOwnTime: the time of the oldest base is outside
// when it maps to an earlier closed commit; the oldest time and last time
// both restore (including after a gap and with equal-cut commits).
func TestATimeBeforeTheOldestCommitIsOutside(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := &story{life: startLife(t, store, h), store: store}
	s.nextGC = s.now().mono.Add(10_000 * time.Hour)
	round := func(shards ...ids.ShardID) (base, named time.Time) {
		h.clk.Advance(20 * time.Minute)
		s.put(t)
		s.pass(t)
		base = h.clk.WallNow().Time()
		for _, shard := range shards {
			s.base(t, shard)
		}
		h.clk.Advance(10 * time.Minute)
		s.pass(t)
		return base, h.clk.WallNow().Time()
	}
	round(h.shards...)
	base, named := round(tenant)
	round(h.shards...)
	round(h.shards...)
	s.retention = h.clk.WallNow().Time().Sub(named) + time.Minute
	collect := func() {
		s.gc = &gcPass{}
		for s.gc != nil {
			if err := s.stepGC(t.Context(), s.now()); err != nil {
				t.Fatal(err)
			}
			s.pass(t)
		}
	}
	collect()
	known, _ := s.led.Item()
	floor, ok := known.Item.ItemFloor().Get()
	if !ok || floor.Closed.Seq == 0 {
		t.Fatal("retention closed nothing")
	}
	h.clk.Advance(2 * time.Hour)
	s.retention += 2 * time.Hour
	collect()
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	closedKey, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, floor.Closed.Seq-1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(t.Context(), closedKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("retention deleted nothing: %v", err)
	}
	_, err = restoredAt(t, store, base)
	if _, outside := errors.AsType[*RangeError](err); !outside {
		t.Errorf("restore to oldest base time before oldest commit = %v, want *RangeError", err)
	}
	r, err := OpenSnapshotReader(t.Context(), store)
	if err != nil {
		t.Fatalf("OpenSnapshotReader: %v", err)
	}
	w := r.Window()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	oldestTime := time.Unix(0, int64(w.TMin)).UTC()
	lastTime := time.Unix(0, int64(w.TSafe)).UTC()
	if _, err := restoredAt(t, store, oldestTime); err != nil {
		t.Errorf("restore to oldestTime %s failed: %v", oldestTime, err)
	}
	if got, err := restoredAt(t, store, lastTime); err != nil || got["x"] != s.valueAt(lastTime) {
		t.Errorf("restore to lastTime %s = %v (%v), want x=%q", lastTime, got, err, s.valueAt(lastTime))
	}
	if _, err := restoredAt(t, store, oldestTime.Add(-time.Nanosecond)); err == nil {
		t.Error("restore to oldestTime-1ns succeeded")
	} else if _, outside := errors.AsType[*RangeError](err); !outside {
		t.Errorf("restore to oldestTime-1ns = %v, want *RangeError", err)
	}
	if _, err := restoredAt(t, store, lastTime.Add(time.Nanosecond)); err == nil {
		t.Error("restore to lastTime+1ns succeeded")
	} else if _, outside := errors.AsType[*RangeError](err); !outside {
		t.Errorf("restore to lastTime+1ns = %v, want *RangeError", err)
	}

	// Verify equal-cut commits and unrestorable gap still let TMin and TSafe restore.
	h.clk.Advance(time.Minute)
	s.put(t)
	s.pass(t)
	// Write an equal-cut commit directly via startPass(prevCut, prevCut, true).
	prev, _ := s.led.Last().Get()
	prevCut := time.Unix(0, int64(prev.Commit.CutTime)).UTC()
	s.startPass(ids.StampOf(prevCut), ids.EpochMicrosOf(prevCut), true)
	for s.Shipper.pass != nil {
		if err := s.stepPass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	r2, err := OpenSnapshotReader(t.Context(), store)
	if err != nil {
		t.Fatalf("OpenSnapshotReader after equal cut: %v", err)
	}
	w2 := r2.Window()
	if err := r2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := restoredAt(t, store, time.Unix(0, int64(w2.TMin)).UTC()); err != nil {
		t.Errorf("restore to TMin after equal cut: %v", err)
	}
	if _, err := restoredAt(t, store, time.Unix(0, int64(w2.TSafe)).UTC()); err != nil {
		t.Errorf("restore to TSafe after equal cut: %v", err)
	}
}

func TestAChangedCommitIsAnError(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	s := &story{life: startLife(t, store, h), store: store}
	s.pass(t)
	s.put(t)
	s.pass(t)
	changed, _ := s.led.Made()
	s.put(t)
	s.pass(t)
	lh, err := s.led.History()
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.CommitKey(lh.Destination, lh.Segments[0].History, changed)
	if err != nil {
		t.Fatal(err)
	}
	cOpt, err := ledger.ReadCommit(t.Context(), store, lh.Destination, lh.Segments[0].History, changed)
	if err != nil {
		t.Fatal(err)
	}
	c, ok := cOpt.Get()
	if !ok {
		t.Fatal("missing commit")
	}
	b := c.Commit.Nonce.Bytes()
	b[0] ^= 0xff
	nonce, err := backupfmt.CommitNonceFromBytes(b[:])
	if err != nil {
		t.Fatal(err)
	}
	c.Commit.Nonce = nonce
	payload, err := backupfmt.EncodeCommit(c.Commit)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(h.history.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), key, env); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSnapshotReader(t.Context(), store); err == nil {
		t.Error("restore accepted a commit that was modified")
	}
}

type gcWork struct{ reads, lists, deletes int }

func (s *story) work(t *testing.T, r *recordingStore) gcWork {
	t.Helper()
	r.ops = nil
	s.gc = &gcPass{}
	for s.gc != nil {
		if err := s.stepGC(t.Context(), s.now()); err != nil {
			t.Fatal(err)
		}
		s.pass(t)
	}
	var w gcWork
	for _, op := range r.ops {
		switch {
		case strings.HasPrefix(op, string(objstore.OpGet)):
			w.reads++
		case strings.HasPrefix(op, string(objstore.OpDelete)):
			w.deletes++
		case op == string(objstore.OpList):
			w.lists++
		}
	}
	return w
}

func TestTheWorkOfRetentionFollowsWhatItCloses(t *testing.T) {
	run := func(kept int) gcWork {
		const closed, bases = 8, 4
		store, h := newRecordingStore(objstore.NewMem()), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.nextGC = s.now().mono.Add(100_000 * time.Hour)
		var ends []time.Time
		for range closed + bases {
			h.clk.Advance(10 * time.Minute)
			s.put(t)
			s.pass(t)
			for _, shard := range h.shards {
				s.base(t, shard)
			}
			h.clk.Advance(time.Minute)
			s.pass(t)
			ends = append(ends, h.clk.WallNow().Time())
		}
		for range kept {
			h.clk.Advance(time.Second)
			s.put(t)
			s.pass(t)
		}
		s.retention = h.clk.WallNow().Time().Sub(ends[closed])
		s.work(t, store)
		h.clk.Advance(2 * time.Hour)
		s.retention += 2 * time.Hour
		return s.work(t, store)
	}
	small, large := run(50), run(2000)
	t.Logf("50 commits stay: %+v; 2000 commits stay: %+v", small, large)
	if small.deletes == 0 || small.deletes != large.deletes {
		t.Errorf("retention makes %d and %d deletes, want equal non-zero counts", small.deletes, large.deletes)
	}
	if large.reads > small.reads+8 {
		t.Errorf("retention makes %d and %d reads", small.reads, large.reads)
	}
	if small.lists != large.lists {
		t.Errorf("retention lists %d and %d pages, want equal counts", small.lists, large.lists)
	}
}

func TestTheWorkOfACommitAndAStartIsConstant(t *testing.T) {
	run := func(rounds int) (commit, start, firstStep int, commitOps, startOps []string) {
		store, h := newRecordingStore(objstore.NewMem()), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.nextGC = s.now().mono.Add(100_000 * time.Hour)
		for range rounds {
			h.clk.Advance(time.Minute)
			s.put(t)
			s.pass(t)
		}
		store.ops = nil
		h.clk.Advance(time.Second)
		s.put(t)
		s.pass(t)
		commit = len(store.ops)
		commitOps = slices.Clone(store.ops)
		store.ops = nil
		restarted := newLife(t, store, h)
		restarted.nextGC = restarted.now().mono.Add(100_000 * time.Hour)
		if err := restarted.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		start = len(store.ops)
		startOps = slices.Clone(store.ops)
		restarted.nextWAL = restarted.now().mono.Add(time.Hour)
		restarted.nextLook = restarted.now().mono.Add(time.Hour)
		if _, err := restarted.Step(t.Context()); err != nil {
			t.Fatal(err)
		}
		firstStep = len(store.ops) - start
		return commit, start, firstStep, commitOps, startOps
	}
	c1, s1, f1, cops1, sops1 := run(5)
	c2, s2, f2, _, _ := run(80)
	t.Logf("commit=%d/%d (ops=%v) start=%d/%d (ops=%v) firstStep=%d/%d", c1, c2, cops1, s1, s2, sops1, f1, f2)
	if c1 != 3 || c2 != 3 {
		t.Errorf("commit requests = %d and %d, want 3 and 3", c1, c2)
	}
	if s1 != 10 || s2 != 10 {
		t.Errorf("start requests = %d and %d, want 10 and 10", s1, s2)
	}
	if f1 != f2 || f1 > 8 {
		t.Errorf("firstStep requests = %d and %d, want equal and <= 8", f1, f2)
	}
}

func TestTheWorkOfARestoreFollowsTheWALAfterTheBases(t *testing.T) {
	run := func(kept int) int {
		store, h := newRecordingStore(objstore.NewMem()), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.pass(t)
		for range kept {
			h.clk.Advance(time.Second)
			s.put(t)
			s.pass(t)
		}
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		for range 10 {
			h.clk.Advance(time.Second)
			s.put(t)
			s.pass(t)
		}
		store.ops = nil
		wantRestored(t, store, map[string]string{"x": strconv.Itoa(s.n)})
		return len(store.ops)
	}
	small, large := run(50), run(2000)
	t.Logf("restore requests: 50=%d, 2000=%d", small, large)
	if large > small+16 {
		t.Errorf("restore makes %d and %d requests, want nearly equal", small, large)
	}
}
