package ledger

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

// fate says what happens with a create on a wire.
type fate int

const (
	onTime fate = iota
	// answerLost arrives, and the sender gets no answer.
	answerLost
	// late does not arrive, and the sender gets no answer. The test delivers it.
	late
)

// wire is the network between a Ledger and a destination. It asks for the fate
// of each create, and keeps the late ones.
type wire struct {
	objstore.Store
	fate func(key backupfmt.ObjectKey) fate
	held []heldItem
	// down makes each read fail.
	down bool
}

func (w *wire) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if w.down {
		return nil, errDown
	}
	return w.Store.Get(ctx, key)
}

func (w *wire) create(ctx context.Context, key backupfmt.ObjectKey, data []byte, put func(context.Context, backupfmt.ObjectKey, []byte) error) error {
	switch w.fate(key) {
	case late:
		w.held = append(w.held, heldItem{key: key, data: bytes.Clone(data)})
		return errors.New("no answer")
	case answerLost:
		return errors.Join(errors.New("no answer"), put(ctx, key, data))
	case onTime:
	}
	return put(ctx, key, data)
}

func (w *wire) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return w.create(ctx, key, data, w.Store.PutExclusive)
}

func (w *wire) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return w.create(ctx, key, data, w.Store.PutExclusiveOnce)
}

// deliver lets each late create arrive at store, one time.
func (w *wire) deliver(t *testing.T, store objstore.Store) {
	t.Helper()
	for _, h := range w.held {
		if err := store.PutExclusive(t.Context(), h.key, h.data); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
			t.Fatal(err)
		}
	}
	w.held = nil
}

func emptyPlace(t *testing.T, store objstore.Store) {
	t.Helper()
	list, err := store.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range list {
		if err := store.Delete(t.Context(), o.Key); err != nil {
			t.Fatal(err)
		}
	}
}

// readBackup reads all commits that the log at store leaves open, and the bases
// of the last one, as a restore does.
func readBackup(t *testing.T, store objstore.Reader) error {
	t.Helper()
	h, err := ReadHistory(t.Context(), store)
	if err != nil {
		return err
	}
	head, err := h.Head(t.Context())
	if err != nil {
		return err
	}
	if _, err := h.State(t.Context(), head); err != nil {
		return err
	}
	return h.Range(t.Context(), h.Segments[0].First, head, func(backupfmt.HistoryRef, Commit) error { return nil })
}

// deleteClosed deletes the commits that the log of l closes, as a retention run
// does.
func deleteClosed(t *testing.T, store objstore.Store, l *Ledger) {
	t.Helper()
	h, err := l.History()
	if err != nil {
		t.Fatal(err)
	}
	fl, ok := h.Item.ItemFloor().Get()
	if !ok {
		return
	}
	for seq := backupfmt.CommitSeq(1); seq < fl.Closed.Seq; seq++ {
		key, err := backupfmt.CommitKey(h.Destination, h.Segments[0].History, seq)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}
}

// checkGoesOn checks that l, a restart of its directory, and a reader find
// nothing wrong at store.
func checkGoesOn(t *testing.T, store objstore.Store, l *Ledger, d *dir, own ids.DatabaseHistory) {
	t.Helper()
	if err := l.Look(t.Context()); err != nil {
		t.Errorf("Look = %T: %v", err, err)
	}
	if err := l.Check(t.Context()); err != nil {
		t.Errorf("Check = %T: %v", err, err)
	}
	if err := readBackup(t, store); err != nil {
		t.Errorf("a read of the backup = %T: %v", err, err)
	}
	restarted, err := openLedger(t, store, d, own, "test://x")
	if err != nil {
		t.Errorf("Boot of a new process = %T: %v", err, err)
		return
	}
	if err := restarted.Commit(t.Context(), CommitInput{CutTime: 1000}); err != nil {
		t.Errorf("Commit after the restart = %T: %v", err, err)
	}
	if err := readBackup(t, store); err != nil {
		t.Errorf("a read of the backup after the restart = %T: %v", err, err)
	}
}

// commitWithBase makes a commit with a base, and more commits after it.
func commitWithBase(t *testing.T, l *Ledger, cut backupfmt.UnixNanos, more int) {
	t.Helper()
	st := testBaseState(t, l, cut-1)
	if err := l.Commit(t.Context(), CommitInput{CutTime: cut, Restorable: true, NewState: opt.Some(st)}); err != nil {
		t.Fatal(err)
	}
	for i := range more {
		if err := l.Commit(t.Context(), CommitInput{CutTime: cut + backupfmt.UnixNanos(i+1), Restorable: true}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestALateCloseOfAnEarlierLogClosesNothing: a server sends log/1 and commits.
// Its Close is late. The place is emptied, and a copy of the directory from the
// moment of the first create starts there. Then the Close arrives.
func TestALateCloseOfAnEarlierLogClosesNothing(t *testing.T) {
	for name, more := range map[string]int{"before the closed place": 0, "after the closed place": 4} {
		t.Run(name, func(t *testing.T) {
			store, own := objstore.NewMem(), identity(t, 1, 1, 1)
			d, twin := &dir{}, &dir{}
			w := &wire{Store: store, fate: func(key backupfmt.ObjectKey) fate {
				if it, ok := backupfmt.ParseLogItemKey(key); ok && it.Index == 1 && twin.data == nil {
					twin.data = bytes.Clone(d.data)
				} else if ok && it.Index == 2 {
					return late
				}
				return onTime
			}}
			l := mustOpen(t, w, d, own)
			commitWithBase(t, l, 10, 2)
			fl := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 3}, Oldest: backupfmt.Place{History: 1, Seq: 4}, OldestTime: 12}
			if err := l.Close(t.Context(), now, fl, 10); err == nil || len(w.held) != 1 {
				t.Fatalf("Close = %v with %d late creates, want no answer and 1", err, len(w.held))
			}
			emptyPlace(t, store)
			c := mustOpen(t, store, twin, own)
			if more > 0 {
				commitWithBase(t, c, 100, more)
			}
			w.deliver(t, store)
			if err := c.Look(t.Context()); err != nil {
				t.Errorf("Look after the late Close = %T: %v", err, err)
			}
			deleteClosed(t, store, c)
			checkGoesOn(t, store, c, twin, own)
		})
	}
}

// TestALateDeleteOfAnEarlierLogDeletesNothing: a server sends log/1, and any
// later create of log/1 is late. It deletes commit 1 after a Close, and the
// delete is late too. The place is emptied, the late creates arrive, and a copy
// of the directory from the moment of the first create starts there. Then the
// delete arrives.
func TestALateDeleteOfAnEarlierLogDeletesNothing(t *testing.T) {
	store, own := objstore.NewMem(), identity(t, 1, 1, 1)
	d, twin := &dir{}, &dir{}
	w := &wire{Store: store, fate: func(key backupfmt.ObjectKey) fate {
		if key != backupfmt.FirstItemKey() {
			return onTime
		}
		if twin.data == nil {
			twin.data = bytes.Clone(d.data)
			return onTime
		}
		return late
	}}
	l, err := openLedger(t, w, d, own, "test://x")
	if err != nil {
		w.fate = func(backupfmt.ObjectKey) fate { return onTime }
		if err := l.Boot(t.Context(), own, now); err != nil {
			t.Fatal(err)
		}
	}
	commitWithBase(t, l, 10, 1)
	p := backupfmt.Place{History: 1, Seq: 2}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 9}, 10); err != nil {
		t.Fatal(err)
	}
	h, err := l.History()
	if err != nil {
		t.Fatal(err)
	}
	lateDelete, err := backupfmt.CommitKey(h.Destination, h.Segments[0].History, 1)
	if err != nil {
		t.Fatal(err)
	}

	emptyPlace(t, store)
	w.deliver(t, store)
	c := mustOpen(t, store, twin, own)
	commitWithBase(t, c, 100, 1)
	p = backupfmt.Place{History: 1, Seq: 1}
	if err := c.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 99}, 10); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), lateDelete); err != nil {
		t.Fatal(err)
	}
	checkGoesOn(t, store, c, twin, own)
}

// firstItemFate gives f as the fate of each create of log item 1. Every other
// create is on time.
func firstItemFate(f func() fate) func(backupfmt.ObjectKey) fate {
	return func(key backupfmt.ObjectKey) fate {
		if key == backupfmt.FirstItemKey() {
			return f()
		}
		return onTime
	}
}

// openStartOf returns the open start of the active entry of d.
func openStartOf(t *testing.T, d *dir) backupfmt.OpenStart {
	t.Helper()
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	open, ok := rec.Histories[0].State.(backupfmt.OpenStart)
	if !ok {
		t.Fatalf("the active entry has no open start: %+v", rec.Histories[0])
	}
	return open
}

// TestAStartWithoutAnAnswerGoesOn: the first create of log/1 gets no answer, and
// the destination does not answer any more. The next Boot goes on with the item
// that arrived first.
func TestAStartWithoutAnAnswerGoesOn(t *testing.T) {
	for name, tc := range map[string]struct {
		// first and second are the fates of the first two creates.
		first, second fate
		// overtakes lets the first create arrive just before the second one.
		overtakes bool
		creates   int
		winner    int
	}{
		"it arrived":                                     {first: answerLost, creates: 1, winner: 0},
		"it never arrives":                               {first: late, creates: 2, winner: 1},
		"it arrives before the second create":            {first: late, overtakes: true, creates: 2, winner: 0},
		"it arrives, and the second one is lost":         {first: late, second: late, overtakes: true, creates: 2, winner: 0},
		"the second one arrives, and its answer is lost": {first: late, second: answerLost, creates: 2, winner: 1},
	} {
		for _, sameProcess := range []bool{false, true} {
			t.Run(name+"/same_process="+strconv.FormatBool(sameProcess), func(t *testing.T) {
				store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
				w := &wire{Store: store}
				var sent []backupfmt.ItemID
				w.fate = firstItemFate(func() fate {
					sentIDs := openStartOf(t, d).SentItemIDs
					sent = append(sent, sentIDs[len(sentIDs)-1])
					switch len(sent) {
					case 1:
						w.down = true
						return tc.first
					case 2:
						if tc.overtakes {
							w.deliver(t, store)
						}
						return tc.second
					default:
						t.Fatal("a third create of log item 1")
						return onTime
					}
				})
				l, err := openLedger(t, w, d, own, "test://x")
				if err == nil {
					t.Fatal("the first Boot succeeded without an answer")
				}
				w.down = false
				if sameProcess {
					err = l.Boot(t.Context(), own, now)
				} else {
					l, err = openLedger(t, w, d, own, "test://x")
				}
				if err != nil {
					t.Fatalf("Boot = %v", err)
				}
				if len(sent) != tc.creates {
					t.Fatalf("%d creates of log item 1, want %d", len(sent), tc.creates)
				}
				if got, want := storeDestID(t, store), backupfmt.DestinationIDOf(sent[tc.winner]); got != want {
					t.Fatalf("the log has the ID %s, want %s of create %d", got, want, tc.winner+1)
				}
				commitWithBase(t, l, 10, 2)
				p := backupfmt.Place{History: 1, Seq: 2}
				if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 9}, 10); err != nil {
					t.Fatal(err)
				}
				deleteClosed(t, store, l)
				checkGoesOn(t, store, l, d, own)
				w.deliver(t, store)
				checkGoesOn(t, store, mustOpen(t, store, d, own), d, own)
			})
		}
	}
}

// TestALostAnswerDoesNotStopTheStart: the create of log/1 arrives, and only its
// answer is lost.
func TestALostAnswerDoesNotStopTheStart(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, &wire{Store: store, fate: firstItemFate(func() fate { return answerLost })}, d, own)
	commitWithBase(t, l, 10, 1)
	checkGoesOn(t, store, l, d, own)
}

// TestAStartKeepsTheNewestIDs: 70 creates of log/1 get no answer. The record
// keeps the newest 64 IDs. One of them that arrives is the own start, and an
// older one is refused.
func TestAStartKeepsTheNewestIDs(t *testing.T) {
	const creates = 70
	d, own := &dir{}, identity(t, 1, 1, 1)
	w := &wire{Store: objstore.NewMem(), fate: firstItemFate(func() fate { return late })}
	l, err := openLedger(t, w, d, own, "test://x")
	for range creates - 1 {
		if err == nil {
			t.Fatal("Boot succeeded without an answer")
		}
		err = l.Boot(t.Context(), own, now)
	}
	if err == nil || len(w.held) != creates {
		t.Fatalf("Boot = %v after %d creates, want no answer and %d", err, len(w.held), creates)
	}
	kept := openStartOf(t, d).SentItemIDs
	if len(kept) != backupfmt.MaxSentItemIDs {
		t.Fatalf("the record keeps %d IDs, want %d", len(kept), backupfmt.MaxSentItemIDs)
	}
	for i, id := range kept {
		if want := itemIn(t, w.held[creates-len(kept)+i].data).ItemID(); id != want {
			t.Fatalf("ID %d of the record = %s, want %s", i, id, want)
		}
	}
	for name, tc := range map[string]struct {
		create int
		own    bool
	}{
		"the newest":       {creates, true},
		"the last kept":    {creates - backupfmt.MaxSentItemIDs + 1, true},
		"the first forgot": {creates - backupfmt.MaxSentItemIDs, false},
		"the first":        {1, false},
	} {
		t.Run(name, func(t *testing.T) {
			store, copied := objstore.NewMem(), &dir{data: bytes.Clone(d.data)}
			h := w.held[tc.create-1]
			if err := store.PutExclusive(t.Context(), h.key, h.data); err != nil {
				t.Fatal(err)
			}
			l, err := openLedger(t, store, copied, own, "test://x")
			if tc.own {
				if err != nil {
					t.Fatalf("Boot = %v, want the own start", err)
				}
				commitWithBase(t, l, 10, 1)
				checkGoesOn(t, store, l, copied, own)
				return
			}
			if _, ok := errors.AsType[*OtherWriterError](err); !ok {
				t.Fatalf("Boot = %T (%v), want *OtherWriterError", err, err)
			}
			if n := countObjects(t, store); n != 1 || !bytes.Equal(copied.data, d.data) {
				t.Errorf("a refused start left %d objects, want 1, or changed the record", n)
			}
		})
	}
}

// TestStartsThatFailKeepTheOtherDestinations: a record that is full of other
// destinations loses one for the new URL, and no more with each start that
// fails there.
func TestStartsThatFailKeepTheOtherDestinations(t *testing.T) {
	d, own := &dir{}, identity(t, 1, 1, 1)
	others := map[string]*objstore.Mem{}
	for i := range maxHistories {
		url := "test://other-" + string(rune('a'+i))
		others[url] = objstore.NewMem()
		if _, err := openLedger(t, others[url], d, own, url); err != nil {
			t.Fatal(err)
		}
	}
	delete(others, "test://other-a")
	w := &wire{Store: objstore.NewMem(), fate: firstItemFate(func() fate { return late })}
	for range 10 {
		l := newLedger(t, w, d, "test://x")
		for range 2 {
			if err := l.Boot(t.Context(), own, now); err == nil {
				t.Fatal("Boot succeeded without an answer")
			}
		}
	}
	if n := len(openStartOf(t, d).SentItemIDs); n != 20 {
		t.Errorf("the open start has %d IDs, want 20", n)
	}
	for url, store := range others {
		known := storeDestID(t, store)
		l, err := openLedger(t, store, d, own, url)
		if err != nil {
			t.Errorf("a start at %s = %v", url, err)
			continue
		}
		if dest, err := l.destinationID(); err != nil || dest != known {
			t.Errorf("%s has the ID %s (%v), want %s", url, dest, err, known)
		}
	}
}

// TestAStartOfAnUnknownIDIsRefused: log/1 has the own identity, and an ID that
// the open start did not send.
func TestAStartOfAnUnknownIDIsRefused(t *testing.T) {
	own := identity(t, 1, 1, 1)
	for name, sends := range map[string]int{"nothing was sent": 0, "one create is late": 1} {
		t.Run(name, func(t *testing.T) {
			store, d := objstore.NewMem(), &dir{}
			w := &wire{Store: store, fate: firstItemFate(func() fate { return late })}
			l := newLedger(t, w, d, "test://x")
			for range sends {
				if err := l.Boot(t.Context(), own, now); err == nil {
					t.Fatal("Boot succeeded without an answer")
				}
			}
			emptyPlace(t, store)
			mustOpen(t, store, &dir{}, own)
			if err := store.Delete(t.Context(), backupfmt.CreateCheckKey()); err != nil {
				t.Fatal(err)
			}
			before, record := countObjects(t, store), bytes.Clone(d.data)
			_, err := openLedger(t, store, d, own, "test://x")
			if _, ok := errors.AsType[*OtherWriterError](err); !ok {
				t.Fatalf("Boot = %T (%v), want *OtherWriterError", err, err)
			}
			if after := countObjects(t, store); after != before || !bytes.Equal(d.data, record) {
				t.Errorf("a refused start wrote %d objects, or changed the record", after-before)
			}
		})
	}
}

// TestADestinationWithoutConditionalCreateGetsNoLog: the probe refuses the
// destination before log/1 goes out.
func TestADestinationWithoutConditionalCreateGetsNoLog(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l, err := openLedger(t, &overwriteStore{Store: store}, d, own, "test://x")
	if !errors.Is(err, objstore.ErrConditionalCreateUnsupported) || l.Booted() {
		t.Fatalf("Boot = %v, booted=%t; want ErrConditionalCreateUnsupported and false", err, l.Booted())
	}
	if first, err := ReadFirstItem(t.Context(), store); err != nil || first.IsSome() {
		t.Errorf("log item 1 = %+v, %v; want none", first, err)
	}
	if d.data != nil {
		t.Errorf("the record has %d bytes, want none", len(d.data))
	}
}

// TestAKnownLogEndsTheOpenStartOfItsURL: one place has the URLs a and b, and the
// first create at each of them is late. The one of a arrives, and is the log.
// The place is emptied, and then the one of b arrives. The start is refused: the
// directory lost its log at this URL, and must not begin another one in silence.
func TestAKnownLogEndsTheOpenStartOfItsURL(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	atA := &wire{Store: store, fate: firstItemFate(func() fate { return late })}
	atB := &wire{Store: store, fate: atA.fate}
	for url, w := range map[string]*wire{"test://a": atA, "test://b": atB} {
		if _, err := openLedger(t, w, d, own, url); err == nil {
			t.Fatal("Boot succeeded without an answer")
		}
	}
	atA.deliver(t, store)
	l, err := openLedger(t, store, d, own, "test://b")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, l, 1)
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Histories) != 1 || rec.Histories[0].URL != "test://b" {
		t.Fatalf("record after known log at test://b = %+v, want only the known log", rec.Histories)
	}
	emptyPlace(t, store)
	atB.deliver(t, store)
	_, err = openLedger(t, store, d, own, "test://b")
	if _, ok := errors.AsType[*OtherWriterError](err); !ok {
		t.Fatalf("Boot = %T (%v), want *OtherWriterError", err, err)
	}
}

// TestAStartKnowsTheIDsOfEveryURL: one place has the URLs a and b. The create
// under a is late, and arrives between the read and the create of the start at
// b. The item there is the own one.
func TestAStartKnowsTheIDsOfEveryURL(t *testing.T) {
	for name, second := range map[string]fate{"the create at b is refused": onTime, "the create at b is lost": late} {
		t.Run(name, func(t *testing.T) {
			store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
			atA := &wire{Store: store, fate: firstItemFate(func() fate { return late })}
			if _, err := openLedger(t, atA, d, own, "test://a"); err == nil {
				t.Fatal("Boot succeeded without an answer")
			}
			sentAtA := openStartOf(t, d).SentItemIDs
			atB := &wire{Store: store, fate: firstItemFate(func() fate {
				atA.deliver(t, store)
				return second
			})}
			l, err := openLedger(t, atB, d, own, "test://b")
			if err != nil {
				t.Fatalf("the start at b = %T: %v", err, err)
			}
			if got, want := storeDestID(t, store), backupfmt.DestinationIDOf(sentAtA[0]); got != want {
				t.Fatalf("the log has the ID %s, want %s of the create at a", got, want)
			}
			rec, err := loadRecord(d)
			if err != nil {
				t.Fatal(err)
			}
			if _, isKnown := rec.Histories[0].State.(backupfmt.KnownLog); len(rec.Histories) != 1 || rec.Histories[0].URL != "test://b" || !isKnown {
				t.Fatalf("the record is %+v, want one entry with the URL b and the log", rec.Histories)
			}
			commitWithBase(t, l, 10, 1)
			atB.deliver(t, store)
			checkGoesOn(t, store, l, d, own)
			if _, err := openLedger(t, store, d, own, "test://a"); err != nil {
				t.Fatalf("the next start at a = %T: %v", err, err)
			}
		})
	}
}

// TestALostLogIsNotReplacedByALateStartOfAnotherURL: one place has the URLs a
// and b. The create under a is late, and the one under b is the log. The place
// is emptied, and the create of a arrives. The start at b is refused: the
// directory lost its log at this URL, and must not begin another one in silence.
func TestALostLogIsNotReplacedByALateStartOfAnotherURL(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	atA := &wire{Store: store, fate: firstItemFate(func() fate { return late })}
	if _, err := openLedger(t, atA, d, own, "test://a"); err == nil {
		t.Fatal("Boot succeeded without an answer")
	}
	l, err := openLedger(t, store, d, own, "test://b")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, l, 1)
	emptyPlace(t, store)
	atA.deliver(t, store)
	record := bytes.Clone(d.data)
	if _, err = openLedger(t, store, d, own, "test://b"); !isOtherWriterErr(err) {
		t.Fatalf("Boot = %T (%v), want *OtherWriterError", err, err)
	}
	if !sameRecord(d, record) {
		t.Error("the refused start changed the record")
	}
}

func openFakeS3(t *testing.T, srv *s3fake.Server) objstore.Store {
	t.Helper()
	env := map[string]string{"AWS_REGION": "us-east-1", "AWS_ACCESS_KEY_ID": "a", "AWS_SECRET_ACCESS_KEY": "b", "AWS_ENDPOINT_URL_S3": srv.URL()}
	st, err := objstore.Open(t.Context(), "s3://"+srv.Bucket(), objstore.Options{
		LookupEnv:  func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		Transport:  srv.Transport(),
		IsolateEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Error(err)
		}
	})
	return st
}

// TestAConflictProvesNothing: S3 answers 409 when another request for the same
// name runs. That does not say that the object exists, so the check does not
// pass. The next Boot checks again.
func TestAConflictProvesNothing(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk", ConditionalMode: s3fake.Conditional409})
	t.Cleanup(srv.Close)
	d, own := &dir{}, identity(t, 1, 1, 1)
	l := newLedger(t, openFakeS3(t, srv), d, "test://x")
	for range 2 {
		if err := l.Boot(t.Context(), own, now); err == nil || errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
			t.Fatalf("Boot with the answer 409 = %v, want an error that the next Boot can clear", err)
		}
	}
	if keys := srv.Keys(); !slices.Equal(keys, []string{"create-check"}) || d.data != nil {
		t.Fatalf("the place has %v and the record %d bytes, want only create-check and none", keys, len(d.data))
	}
	srv.SetConditionalMode(s3fake.Conditional412)
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatalf("the next Boot = %v", err)
	}
}

// TestTheCheckLeavesTheObjectsOfAUser: a user has the object probe at the same
// place, and the store ignores the condition of a create. The start is refused,
// and the object of the user is as it was.
func TestTheCheckLeavesTheObjectsOfAUser(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk", ConditionalMode: s3fake.ConditionalIgnore})
	t.Cleanup(srv.Close)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL()+"/bk/probe", strings.NewReader("of the user"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT = %d, %v", resp.StatusCode, err)
	}
	_, err = openLedger(t, openFakeS3(t, srv), &dir{}, identity(t, 1, 1, 1), "test://x")
	if !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		t.Fatalf("Boot = %v, want ErrConditionalCreateUnsupported", err)
	}
	if got, _ := srv.RawObject("probe"); string(got) != "of the user" {
		t.Errorf("the object of the user is %q", got)
	}
}

// TestACheckOfAPlaceThatWasEmptiedIsMadeAgain: the place is emptied between the
// two creates of the check, so both of them make the object. The next Boot
// checks again, in the same process and in a new one.
func TestACheckOfAPlaceThatWasEmptiedIsMadeAgain(t *testing.T) {
	for _, sameProcess := range []bool{false, true} {
		t.Run("same_process="+strconv.FormatBool(sameProcess), func(t *testing.T) {
			store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
			checks := 0
			w := &wire{Store: store, fate: func(key backupfmt.ObjectKey) fate {
				if key == backupfmt.CreateCheckKey() {
					if checks++; checks == 2 {
						emptyPlace(t, store)
					}
				}
				return onTime
			}}
			l := newLedger(t, w, d, "test://x")
			if err := l.Boot(t.Context(), own, now); !errors.Is(err, objstore.ErrConditionalCreateUnsupported) || d.data != nil {
				t.Fatalf("Boot = %v with a record of %d bytes, want ErrConditionalCreateUnsupported and none", err, len(d.data))
			}
			if !sameProcess {
				l = newLedger(t, w, d, "test://x")
			}
			if err := l.Boot(t.Context(), own, now); err != nil {
				t.Fatalf("the next Boot = %v", err)
			}
		})
	}
}

func TestClaimRefusesAsSupersededWhenATakeoverFollowsItemOne(t *testing.T) {
	store, d, own, newer := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	// Another writer makes log item 1 and a takeover before the create of the claim.
	w := &wire{Store: store, fate: firstItemFate(func() fate {
		commit(t, mustOpen(t, store, &dir{}, own), 1)
		writeTakeover(t, store, own, newer, 11)
		return onTime
	})}
	if _, err := openLedger(t, w, d, own, "test://x"); !isSupersededErr(err) {
		t.Fatalf("claim = %T (%v), want *SupersededError", err, err)
	}
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	wantMark := opt.Some(backupfmt.SupersededMark{Identity: own, ByHistory: newer.Number()})
	if rec.Superseded != wantMark {
		t.Errorf("superseded mark = %+v, want %+v", rec.Superseded, wantMark)
	}
	if len(rec.Histories) != 1 {
		t.Fatalf("histories len = %d, want 1", len(rec.Histories))
	}
	open, ok := rec.Histories[0].State.(backupfmt.OpenStart)
	if !ok || len(open.SentItemIDs) != 1 {
		t.Errorf("histories[0].State = %#v, want OpenStart with 1 sent item ID", rec.Histories[0].State)
	}
}
