package txn

import (
	"context"
	"errors"
	"iter"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
)

// Request returns the commit request of t. The caller calls it before Close,
// because it reads the snapshot.
//
// Request checks the preconditions of t on the snapshot, and adds what the
// checks read to the reads of the request. So when no entry after the
// snapshot wrote into those reads, the state at the commit gives the same
// answers. When a precondition does not hold, the request has no write, and
// failure is the error of the first one: that error stands only when what t
// read is still current. Request returns err when a check could not read
// the snapshot.
//
// The reads of the request are the reads of the statements and of the
// checks, and the definition of each table that a statement used. The drop
// of a table writes its definition, so a transaction that used the table
// conflicts with the drop. The writes of the request are the ranges that t
// deleted and the keys that t wrote, except for row_cell mutations elided
// against the baseline state that built the request; those elided cells
// appear in neither Mutations nor Writes. So a transaction that read a key in
// a range that t deleted conflicts with t, as a reader of a key that t wrote
// does.
//
// The mutations were built with the catalog of the snapshot, so the catalog
// version of the request is the catalog version of the snapshot. The request
// changes the catalog when a mutation, a mark, or a commit fill writes a key
// of the catalog, as logentry.ChangesCatalog tells: the State Machine decides
// the catalog version of the entry with the same function. When t took an
// object ID, the request has the mark of the counter of the object IDs, so
// that the counter holds the highest ID at the commit. The request has the
// mark of each counter of an AUTO_INCREMENT column that t took a number from
// or raises, so that the counter holds each number of t at the commit, and the
// raise of each counter that t raises at the commit. The key of a counter is
// no write of the request: no transaction reads it.
//
// When t writes the record of an idempotency key, the request has its mark,
// and the key of the record is a write of the request. When t wrote nothing
// else, the key of the record is the only read of the request, and t checks
// no precondition, as a transaction that only reads commits nothing to check.
//
// Each put of PutOnCommit is emitted in req.CommitFills instead of
// req.Mutations, with its key in req.Writes.
//
// The request has the fence precondition of t and the fence transition of
// its statements, which the Adjudicator decides on the fence of the last
// entry (fence.go).
func (t *Tx) Request() (req commitrequest.Request, failure, err error) {
	rec, hasRecord := t.idem.mark.Get()
	var fencePre *commitrequest.FencePrecondition
	if pre, ok := t.fence.precondition.Get(); ok {
		fencePre = &pre
	}
	if t.writes.empty() && len(t.alloc.counterOrder) == 0 && len(t.events.ops) == 0 && t.fence.transition == (commitrequest.FenceTransition{}) && hasRecord {
		req = commitrequest.Request{Snapshot: t.snaps.LSN(), Reads: []commitrequest.Range{commitrequest.Point(rec.Key)}, BaseCatalogVersion: ids.CatalogVersion(t.snaps.CatalogVersion())}
		req.FencePrecondition, req.FenceTransition = fencePre, t.fence.transition
		if err := t.addRecord(&req, nil); err != nil {
			return commitrequest.Request{}, nil, err
		}
		t.occ.checked, t.occ.onlyRecord = nil, true
		return req, nil, nil
	}
	checks, failure, err := t.checkPreconditions()
	if err != nil {
		return commitrequest.Request{}, nil, err
	}
	t.occ.checked, t.occ.onlyRecord = checks, false
	reads, sharedReads := t.conflictReads()
	req = commitrequest.Request{
		Snapshot:           t.snaps.LSN(),
		Reads:              reads,
		SharedReads:        sharedReads,
		BaseCatalogVersion: ids.CatalogVersion(t.snaps.CatalogVersion()),
		FencePrecondition:  fencePre,
		FenceTransition:    t.fence.transition,
	}
	if len(sharedReads) > 0 && t.snaps.HasShared() {
		req.SharedSnapshot = opt.Some(t.snaps.SharedLSN())
	}
	if failure != nil {
		return req, failure, nil
	}
	s := t.snaps.PostStep()
	if req.Mutations, req.CommitFills, req.Writes, err = t.writes.commitMutations(t.writes.keys(everyKey), s.Get); err != nil {
		return commitrequest.Request{}, nil, err
	}
	req.RowOriginWrites = t.writes.originWrites()
	req.BitmapEdits = t.writes.bitmapEdits()
	if t.alloc.gaveIDs {
		req.Marks = []commitrequest.Mark{{Key: catalog.IDCounterKey(), Prefix: catalog.IDCounterPrefix(), Value: commitrequest.HighestObjectID}}
	}
	req.Marks = append(req.Marks, t.alloc.counterMarks()...)
	req.CounterRaises = t.alloc.counterRaises()
	cat := s.Catalog().Reader(s.Get)
	if t.schema.wroteCatalog {
		cat = catalog.Get(writesOver{t: t, state: s}.Get)
	}
	var causedBy [][16]byte
	if req.StreamOps, req.DomainOps, req.EmitOrder, causedBy, err = t.buildStreamOps(s, cat, logentry.LSN(req.BaseCatalogVersion), nil); err != nil {
		return commitrequest.Request{}, nil, err
	}
	if err := t.addRecord(&req, causedBy); err != nil {
		return commitrequest.Request{}, nil, err
	}
	if slices.ContainsFunc(req.Mutations, logentry.ChangesCatalog) ||
		slices.ContainsFunc(req.Marks, func(m commitrequest.Mark) bool { return logentry.ChangesCatalog(logentry.TablePut{Key: m.Key}) }) ||
		slices.ContainsFunc(req.CommitFills, func(cf commitrequest.CommitFill) bool { return logentry.ChangesCatalog(logentry.TablePut{Key: cf.Key}) }) {
		req.CatalogChange = opt.Some(commitrequest.CatalogChange{})
	}
	return req, nil, nil
}

// BuildAgain returns req, the request that Request gave, with the writes of
// t built again with the catalog of the state s, whose decoded catalog is v.
// The commit calls it when the catalog of req is older than the last catalog
// that the Adjudicator committed. t can be closed. b builds the writes of the
// rows again.
//
// The catalog is the one that a statement of t would read on s: the catalog
// of v, or the catalog of the writes of t over s when t wrote a key of the
// catalog. A table that t created then has its definition.
//
// When the request of t holds the record of its idempotency key alone, t
// wrote nothing else, and completes on its snapshot: BuildAgain returns req
// with the catalog version of v, and checks nothing.
//
// Else BuildAgain first checks the preconditions of t on s: a table that a
// statement wrote, or a column that it wrote by its name, which s no longer
// has, fails the commit with the error of the condition, OBJECT_NOT_FOUND.
// A column that a statement read by its name, which the catalog no longer
// has, fails it with DefinitionChanged, as a write of the definition that
// the statement read, and so does a change of a part of the definition of a
// column that a statement used, as UseColumns says, and a new rule on the
// truncation of a table, as checkTruncations says.
//
// Then it builds again, with that catalog, the writes of the rows of each
// table whose definition changed, as buildRows says, the counters that
// the catalog keeps, and each delete of ranges that depends on the
// catalog. The other writes stay. The catalog version of the new request is
// the version of v. The reads, and whether the request changes the
// catalog, stay: the key of a row is no key of the catalog, and the ranges
// hold no key of the catalog.
//
// When t wrote a key of the catalog, BuildAgain checks the limit of the size
// of the catalog again on the catalog of s with the definitions of t, as a
// transaction that committed after the snapshot can have made the catalog
// larger. When the definitions of t make that catalog larger and over the
// limit, BuildAgain fails with SIZE_LIMIT_EXCEEDED. It checks the limit of
// the number of the tenant types again in the same way, and fails with
// INVALID_VALUE.
//
// When a row or a delete does not build, or the writes grow over their
// limit, BuildAgain fails, and t must not commit.
func (t *Tx) BuildAgain(req commitrequest.Request, s State, v *catalog.Version, b Builder) (commitrequest.Request, error) {
	// The ranges of an earlier call leave the request, so the record of the
	// reads no longer counts them.
	if err := t.acct.AddReadRecord(-t.occ.rebuildSize()); err != nil {
		return commitrequest.Request{}, err
	}
	t.occ.rebuildReads = nil
	if t.occ.onlyRecord {
		req.RebuildReads = commitrequest.RebuildReads{}
		req.RowOriginWrites = nil
		req.BaseCatalogVersion = ids.CatalogVersion(v.Version())
		return req, nil
	}
	view := s
	c := v.Reader(s.Get)
	if t.schema.wroteCatalog {
		view = writesOver{t: t, state: s}
		c = catalog.Get(view.Get)
	}
	if t.schema.wroteCatalog {
		before, after, err := t.catalogBytes(s, v)
		if err != nil {
			return commitrequest.Request{}, err
		}
		if err := catalog.CheckGrowth(before, after); err != nil {
			return commitrequest.Request{}, err
		}
		added, err := t.tenantTypesDelta(s)
		if err != nil {
			return commitrequest.Request{}, err
		}
		if added > 0 {
			n, err := v.TenantTypes(s.Scan)
			if err != nil {
				return commitrequest.Request{}, err
			}
			if err := catalog.CheckTenantTypes(n, n+added); err != nil {
				return commitrequest.Request{}, err
			}
		}
	}
	for _, p := range t.Preconditions() {
		if err := p.Check(s); err != nil {
			return commitrequest.Request{}, err
		}
	}
	if read, changed, err := t.changedUse(c); err != nil || changed {
		if err == nil {
			err = DefinitionChanged{Read: read}
		}
		return commitrequest.Request{}, err
	}
	if read, changed, err := t.changedLinks(c); err != nil || changed {
		if err == nil {
			err = DefinitionChanged{Read: read}
		}
		return commitrequest.Request{}, err
	}
	if err := t.checkTruncations(c, b); err != nil {
		return commitrequest.Request{}, err
	}
	if t.writes.dependsOnCatalog() {
		o, err := objects(view, c)
		if err != nil {
			return commitrequest.Request{}, err
		}
		if err := t.writes.buildRanges(o.tables); err != nil {
			return commitrequest.Request{}, err
		}
	}
	before := func(key []byte) ([]byte, bool, error) {
		if t.writes.dropped(key) {
			return nil, false, nil
		}
		return s.Get(key)
	}
	rebuildRanges, err := t.buildRows(c, before, b)
	if err != nil {
		return commitrequest.Request{}, err
	}
	if err := t.acct.Err(); err != nil {
		return commitrequest.Request{}, err
	}
	marks, err := survivingMarks(c, b, req.Marks)
	if err != nil {
		return commitrequest.Request{}, err
	}
	req.Marks = marks
	req.CounterRaises = survivingRaises(req.CounterRaises, marks)
	if req.Mutations, req.CommitFills, req.Writes, err = t.writes.commitMutations(t.writes.keys(everyKey), s.Get); err != nil {
		return commitrequest.Request{}, err
	}
	req.RowOriginWrites = t.writes.originWrites()
	req.RebuildReads = commitrequest.RebuildReads{Snapshot: req.RebuildReads.Snapshot, Ranges: rebuildRanges}
	req.BitmapEdits = t.writes.bitmapEdits()
	if rec, ok := t.idem.mark.Get(); ok {
		req.Writes = append(req.Writes, commitrequest.Point(rec.Key))
	}
	ops, domainOps, emitOrder, _, err := t.buildStreamOps(view, c, v.Version(), b)
	if err != nil {
		return commitrequest.Request{}, err
	}
	req.StreamOps = ops
	req.DomainOps = domainOps
	req.EmitOrder = emitOrder
	req.BaseCatalogVersion = ids.CatalogVersion(v.Version())
	return req, nil
}

// addRecord adds to req the idempotency record of t and any commit-time event
// completion registered via CompleteEmits. It returns an internal error when
// a registered hook has a nil complete callback, or when req has both an
// idempotency record and an emitting stream operation with a nil response
// callback. When req carries an emitting stream operation and t has a
// completion hook, req.EmitCompletion is set (wrapping the idempotency record
// with CompleteEmitRecord when present, else CompleteEmitResults). Otherwise
// req.EmitCompletion stays None and any idempotency record is appended
// directly to req.Marks. Whenever t has a record, its key is appended to
// req.Writes.
func (t *Tx) addRecord(req *commitrequest.Request, causedBy [][16]byte) error {
	rec, hasRec := t.idem.mark.Get()
	hook, hasHook := t.events.complete.Get()
	if hasHook && hook.complete == nil {
		return dberr.Internal(errors.New("emit completion callback is missing"))
	}
	if hasHook && (hasEmit(req.StreamOps) || hasDomainEmit(req.DomainOps)) {
		if hasRec {
			if hook.response == nil {
				return dberr.Internal(errors.New("emit completion response callback is missing for idempotency record"))
			}
			req.EmitCompletion = opt.Some(commitrequest.CompleteEmitRecord(rec, func(ctx context.Context, ae commitrequest.AssignedEmits) ([]byte, error) {
				if err := hook.complete(ctx, ae, causedBy); err != nil {
					return nil, err
				}
				return hook.response()
			}))
		} else {
			req.EmitCompletion = opt.Some(commitrequest.CompleteEmitResults(func(ctx context.Context, ae commitrequest.AssignedEmits) error {
				return hook.complete(ctx, ae, causedBy)
			}))
		}
	} else {
		req.EmitCompletion = opt.None[commitrequest.EmitCompletion]()
		if hasRec {
			req.Marks = append(req.Marks, rec)
		}
	}
	if hasRec {
		req.Writes = append(req.Writes, commitrequest.Point(rec.Key))
	}
	return nil
}

// emptyRange is a non-nil empty range used to preserve unified statement-order
// read indices across req.Reads and req.SharedReads when SHARED tables are read.
var emptyRange = commitrequest.Range{Lower: []byte{}, Upper: []byte{}}

// conflictReads returns the ranges that decide the conflicts of t, in the
// order of requested. When t read any SHARED table, reads and sharedReads share
// the unified index space of requested with emptyRange placeholders so the
// Adjudicator can pick the earliest conflicting read across both shards. The
// defect defectNoConflictCheck gives an empty range in place of a read of the
// rows of a table, so that each read keeps its index in the reads of the request.
func (t *Tx) conflictReads() (reads, sharedReads []commitrequest.Range) {
	n := len(t.occ.reads.reads) + len(t.schema.definitions) + len(t.occ.checked)
	reads = make([]commitrequest.Range, 0, n)
	if t.occ.reads.hasShared {
		sharedReads = make([]commitrequest.Range, 0, n)
	}
	noRows := defectOn(defectNoConflictCheck)
	for r := range t.requested() {
		rng := commitrequest.Range{Lower: r.Lower, Upper: r.Upper, ReversePrefix: r.prefix, ReverseRows: r.rows}
		if noRows && keyroute.Of(r.Kind).RowData() {
			rng = commitrequest.Range{Lower: r.Lower, Upper: r.Lower}
		}
		if !t.occ.reads.hasShared {
			reads = append(reads, rng)
			continue
		}
		if r.shared {
			reads = append(reads, emptyRange)
			sharedReads = append(sharedReads, rng)
		} else {
			reads = append(reads, rng)
			sharedReads = append(sharedReads, emptyRange)
		}
	}
	return reads, sharedReads
}

// requested returns the reads that decide the conflicts of t, in the order
// of the reads of its request: the reads of its statements and the
// definitions that they used, in the order of the statements, with the
// definitions of a statement before its other reads, and then the reads of
// the checks of its preconditions at its last request. So the first read in
// this order that a later commit wrote into is a read of the first
// statement whose reads met such a commit.
func (t *Tx) requested() iter.Seq[Read] {
	return func(yield func(Read) bool) {
		reads, defs := t.occ.reads.reads, t.schema.definitions
		for len(reads) > 0 || len(defs) > 0 {
			var r Read
			if len(defs) > 0 && (len(reads) == 0 || defs[0].Step <= reads[0].Step) {
				r, defs = defs[0], defs[1:]
			} else {
				r, reads = reads[0], reads[1:]
			}
			if !yield(r) {
				return
			}
		}
		for _, r := range t.occ.checked {
			if !yield(r) {
				return
			}
		}
	}
}

// Conflicted is a read of a transaction that a commit after its snapshot
// wrote into.
type Conflicted struct {
	// Step is the position of the part of the batch that made the read, as
	// Statement took it. InStep is false for a read that no part made, such
	// as the read of the record of an idempotency key.
	Step   int
	InStep bool
	// Name names the read. Named is false for a read with no name, such as
	// a read of a DDL statement, or of a check of a precondition.
	Name  catalog.ReadName
	Named bool
}

// Conflicted returns the read at the index i of the reads of the last
// request of t, which a commit after the snapshot of t wrote into, as the
// answer of the Adjudicator gives i. t can be closed.
func (t *Tx) Conflicted(i int) Conflicted {
	if t.occ.onlyRecord {
		return Conflicted{}
	}
	n := 0
	for r := range t.requested() {
		if n == i {
			c := Conflicted{Step: r.Step, InStep: r.Step >= 0}
			c.Name, c.Named = t.occ.reads.named(r)
			return c
		}
		n++
	}
	if j := i - n; j >= 0 && j < len(t.occ.rebuildReads) {
		rr := t.occ.rebuildReads[j]
		step, inStep := rr.step.Get()
		return Conflicted{Step: step, InStep: inStep, Named: rr.named, Name: rr.name}
	}
	return Conflicted{}
}

// checkPreconditions checks the preconditions of t on the state at its
// snapshot. It returns the reads of the checks, and in failure the error of
// the first condition that does not hold. It returns err when a check could
// not read the state.
func (t *Tx) checkPreconditions() (reads []Read, failure, err error) {
	r := &recorder{state: t.snaps.PostStep()}
	for _, p := range t.occ.preconditions {
		r.step = p.Step
		if failure := p.Check(r); failure != nil {
			if re, ok := errors.AsType[readError](failure); ok {
				return nil, nil, re.err
			}
			return r.reads, failure, nil
		}
	}
	return r.reads, nil, nil
}

// readError wraps a snapshot read failure returned through recorder so
// checkPreconditions can separate state read errors from precondition
// failures without storing a sticky error field on recorder.
type readError struct{ err error }

func (e readError) Error() string { return e.err.Error() }
func (e readError) Unwrap() error { return e.err }

// recorder is the state that the preconditions of a transaction read. It
// reads the snapshot, and keeps the reads of the checks. Its record has no
// limit of its size: the preconditions read a few keys of the catalog.
type recorder struct {
	state Snapshot
	step  int
	reads []Read
}

func (r *recorder) Get(key []byte) ([]byte, bool, error) {
	r.reads = append(r.reads, pointRead(r.step, 0, key))
	value, found, err := r.state.Get(key)
	if err != nil {
		return nil, false, readError{err: err}
	}
	return value, found, nil
}

func (r *recorder) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	r.reads = append(r.reads, spanRead(r.step, 0, lower, upper))
	failed := false
	err := r.state.Scan(lower, upper, func(key, value []byte) error {
		if err := fn(key, value); err != nil {
			failed = true
			return err
		}
		return nil
	})
	if err != nil && !failed {
		return readError{err: err}
	}
	return err
}
