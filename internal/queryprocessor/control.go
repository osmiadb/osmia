package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// ControlResult is the result of a statement of operational control: the
// number of the objects that it acted on, and whether it changed a state.
type ControlResult struct {
	Count   uint64
	Changed bool
}

// Control runs the statement sql of operational control with the named
// parameters params. A request of Control has no tenant ID, and is no
// transaction: it takes no slot of the transactions and the queries in
// progress, so an operator can run it while those slots are full.
//
// PAUSE and RESUME of a Consumer or a Queue change the paused state in its
// definition on the Meta Shard, and then wait until each Data Shard that
// holds events of the object applied the catalog version of that state:
// the Global Shard for an object without TENANT KEY, and also every other
// Data Shard for an object with it. The shards decide the deliveries with
// the definition of their catalog version, so no shard delivers an event of
// a paused object after Control returns. PAUSE and RESUME of a Schedule do
// the same for its automatic firing, on the Global Shard: PAUSE SCHEDULE
// writes the commit time as its paused time, and the sync of the catalog
// counts the times that passed before it and that no tick took, in the
// same entry; RESUME SCHEDULE writes the commit time as its anchor, so the
// firing counts no time of the pause. A statement that finds the object
// in the state that it asks for writes nothing, still waits for the shards,
// and reports Changed false: a retry of an interrupted call returns only
// when the state holds on every shard, and a RESUME of a Schedule that runs
// keeps its anchor.
//
// PAUSE OUTBOX and RESUME OUTBOX change the state of the operational
// controls in the catalog of the Meta Shard, and then wait until every Data
// Shard applied the catalog version of that state: each shard decides the
// stores of the events of EMIT ASYNC INTO that it receives with the state of
// its catalog version, so no shard stores such an event while the outbox is
// paused after PAUSE OUTBOX returns. A statement that finds the state that it
// asks for writes nothing, still waits for every Data Shard, and reports
// Changed false. When a Data Shard does not apply the version, the wait
// returns its error, and the statement fails with the state committed: a
// retry finds the state, and waits for the shards again.
//
// DROP OUTBOX binds in the catalog of the Meta Shard, and then the router
// discards the events on the Data Shards. It reports the number of the
// events that it discarded, and Changed true when it discarded any. It
// checks no fence of the tenant, and runs while the outbox is paused.
//
// Each other statement of the class fails with UNIMPLEMENTED.
func (p *Processor) Control(ctx context.Context, sql string, params ParamMap) (ControlResult, error) {
	parsed, err := parse(sql, statements.RpcControl, tenant.Key{}, params, false)
	if err != nil {
		return ControlResult{}, err
	}
	if err := checkParamNames(params, parsed.ParamNames); err != nil {
		return ControlResult{}, err
	}
	meta := p
	if sp, ok := p.router.Meta().(ShardProcessor); ok && p.multiShard {
		meta = sp.Processor()
	}
	var t pauseTarget
	switch s := parsed.Statement.(type) {
	case *syntax.PauseOutbox:
		return meta.setOutboxPaused(ctx, !s.Resume)
	case *syntax.DropOutbox:
		return meta.dropOutbox(ctx, parsed, params)
	case *syntax.PauseTarget:
		t = pauseTarget{object: s.Object, name: s.Name, pause: true}
	case *syntax.ResumeTarget:
		t = pauseTarget{object: s.Object, name: s.Name}
	}
	if t.object != syntax.ControlConsumer && t.object != syntax.ControlQueue && t.object != syntax.ControlSchedule {
		//msgcheck:allow the name of the kind is a constant of the list of the statements, such as KILL QUERY
		return ControlResult{}, dberr.New(reasons.Unimplemented, "this server does not run "+parsed.Statement.Kind().Name())
	}
	return meta.setPaused(ctx, t)
}

// setOutboxPaused runs PAUSE OUTBOX, or RESUME OUTBOX when pause is false,
// as a transaction of the catalog on p, the processor of the Meta Shard,
// which it runs again after a conflict, and then catches every Data Shard up
// with the catalog version that holds the state.
func (p *Processor) setOutboxPaused(ctx context.Context, pause bool) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	var seen logentry.LSN
	for {
		res, ver, err := p.setOutboxPausedOnce(ctx, pause, seen)
		if c, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, c.last)
			continue
		}
		if err != nil {
			return ControlResult{}, err
		}
		if err := p.router.CatchUpCatalog(ctx, ver, p.allDataShards()...); err != nil {
			return ControlResult{}, err
		}
		return res, nil
	}
}

// setOutboxPausedOnce runs PAUSE OUTBOX or RESUME OUTBOX once, on a snapshot
// at seen or after it. It reads the state of the operational controls, so
// the commit conflicts with a change of it. It returns the result and the
// catalog version that holds the state: the version of the commit, or of
// the snapshot when the state is the one that it asks for.
func (p *Processor) setOutboxPausedOnce(ctx context.Context, pause bool, seen logentry.LSN) (ControlResult, logentry.LSN, error) {
	s, err := p.tenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlResult{}, 0, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTx(s, newRequest(ctx, tenant.Key{}))
	state, err := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }).ControlState()
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	if state.OutboxPaused == pause {
		return ControlResult{}, snapCatalog, tx.Close()
	}
	state.OutboxPaused = pause
	value, err := catalog.EncodeControlState(state)
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	if err := tx.Put(keyspace.ControlStateKey(), value); err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	ver, _, err := p.commitCatalog(ctx, tx, p.adj.Commit)
	if err != nil {
		return ControlResult{}, 0, err
	}
	return ControlResult{Changed: true}, ver, nil
}

// dropOutbox runs DROP OUTBOX, the statement parsed with the named
// parameters params, on p, the processor of the Meta Shard.
func (p *Processor) dropOutbox(ctx context.Context, parsed *syntax.Parsed, params ParamMap) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	d, err := p.outboxDropOf(ctx, parsed, params)
	if err != nil {
		return ControlResult{}, err
	}
	counts, err := p.router.DropOutbox(ctx, d)
	if err != nil {
		return ControlResult{}, err
	}
	var total uint64
	for _, c := range counts {
		total += c.Count
	}
	return ControlResult{Count: total, Changed: total > 0}, nil
}

// outboxDropOf binds the DROP OUTBOX parsed with the named parameters
// params on the last committed state of p, and returns what it discards.
// A tenant ID that is NULL fails with INVALID_VALUE.
func (p *Processor) outboxDropOf(ctx context.Context, parsed *syntax.Parsed, params ParamMap) (OutboxDrop, error) {
	s, err := p.confirmedSnapshot(ctx, 0)
	if err != nil {
		return OutboxDrop{}, err
	}
	q := &queryRead{snapshot: s, view: s.View}
	q.acct = newRequest(ctx, tenant.Key{}).Transaction(func() error { return p.snapshots.check(s.entry, holderQuery) })
	d, err := p.evalOutboxDrop(q, parsed, params)
	if cerr := q.close(); cerr != nil {
		return OutboxDrop{}, errors.Join(err, cerr)
	}
	return d, err
}

// evalOutboxDrop binds the DROP OUTBOX parsed in the catalog of q, and
// evaluates its tenant ID with the named parameters params.
func (p *Processor) evalOutboxDrop(q *queryRead, parsed *syntax.Parsed, params ParamMap) (OutboxDrop, error) {
	reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return q.Get(nil, key) })
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: q.Catalog(), Reads: reads, Snapshot: q.SnapshotCatalog()}, bind.Request{})
	if err != nil {
		return OutboxDrop{}, err
	}
	values, err := namedParams(params, bound.Params)
	if err != nil {
		return OutboxDrop{}, err
	}
	st, ok := bound.Statement.(*bind.DropOutbox)
	if !ok {
		return OutboxDrop{}, fmt.Errorf("DROP OUTBOX bound to a %T", bound.Statement)
	}
	d := OutboxDrop{To: st.To}
	if st.Target != nil {
		d.HasTarget, d.Target = true, uint64(st.Target.ID)
	}
	if st.Tenant == nil {
		return d, nil
	}
	env := &bind.Env{Params: values, Now: q.snapshot.Taken().Truncate(time.Microsecond), IDs: p.lead, Work: q.acct}
	v, err := st.Tenant.Eval(nil, env)
	if err != nil {
		return OutboxDrop{}, err
	}
	if v.IsNull() {
		return OutboxDrop{}, dberr.New(reasons.InvalidValue, "the tenant of DROP OUTBOX is NULL; give the ID of a tenant")
	}
	k, err := tenant.Of(st.TenantType, v, "the tenant of DROP OUTBOX")
	if err != nil {
		return OutboxDrop{}, err
	}
	id, _ := k.Get()
	d.Tenant = keyspace.ForTenant(ids.TenantTypeID(k.TypeID()), id)
	return d, nil
}

// allDataShards returns the IDs of the Global Shard and of every other Data
// Shard.
func (p *Processor) allDataShards() []ids.ShardID {
	shards := []ids.ShardID{shardmap.GlobalID}
	for _, sh := range p.router.DataShards() {
		if sh.ID() != shardmap.GlobalID {
			shards = append(shards, sh.ID())
		}
	}
	return shards
}

// pauseTarget is PAUSE or RESUME of a Consumer, a Queue, or a Schedule: the
// kind of the object, its name, and whether the statement pauses it.
type pauseTarget struct {
	object syntax.ControlObject
	name   *syntax.ObjectName
	pause  bool
}

// objectType returns the kind of the object of t, as an error names it.
func (t pauseTarget) objectType() string {
	switch t.object {
	case syntax.ControlConsumer:
	case syntax.ControlQueue:
		return catalog.ObjectQueue
	case syntax.ControlSchedule:
		return catalog.ObjectSchedule
	}
	return catalog.ObjectConsumer
}

// setPaused runs t as a transaction of the catalog on p, the processor of
// the Meta Shard, which it runs again after a conflict, and then catches the
// Data Shards of the object up with the catalog version that holds the
// state.
func (p *Processor) setPaused(ctx context.Context, t pauseTarget) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	var seen logentry.LSN
	for {
		res, shards, ver, err := p.setPausedOnce(ctx, t, seen)
		if c, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, c.last)
			continue
		}
		if err != nil {
			return ControlResult{}, err
		}
		if err := p.router.CatchUpCatalog(ctx, ver, shards...); err != nil {
			return ControlResult{}, err
		}
		return res, nil
	}
}

// setPausedOnce runs t once, on a snapshot at seen or after it. It reads the
// names and the definition of the object, so the commit conflicts with a
// change of them. It returns the result, the Data Shards of the object, and
// the catalog version that holds the state: the version of the commit, or
// of the snapshot when the object is in the state already.
func (p *Processor) setPausedOnce(ctx context.Context, t pauseTarget, seen logentry.LSN) (ControlResult, []ids.ShardID, logentry.LSN, error) {
	s, err := p.tenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlResult{}, nil, 0, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTx(s, newRequest(ctx, tenant.Key{}))
	d, full, err := controlTarget(catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }), t)
	if err != nil {
		return ControlResult{}, nil, 0, abort(tx, err)
	}
	var (
		paused   bool
		tenanted bool
		next     func(at int64) catalog.Descriptor
		// stamped is true when the definition takes the commit time: the
		// paused time of a pause, and the anchor of a RESUME SCHEDULE.
		stamped = t.pause
	)
	switch d := d.(type) {
	case *catalog.Consumer:
		paused = d.Paused
		st, found, err := tx.Catalog().Descriptor(d.Stream)
		if err != nil {
			return ControlResult{}, nil, 0, abort(tx, err)
		}
		stream, ok := st.(*catalog.Stream)
		if !found || !ok {
			return ControlResult{}, nil, 0, abort(tx, fmt.Errorf("the consumer %d reads the stream %d, which has no definition of a stream", d.ID, d.Stream))
		}
		tenanted = stream.Schema.HasTenant()
		next = func(at int64) catalog.Descriptor {
			c := d.Clone()
			c.Paused, c.PausedAtMicros = t.pause, at
			return c
		}
	case *catalog.Queue:
		paused, tenanted = d.Paused, d.Schema.HasTenant()
		next = func(at int64) catalog.Descriptor {
			q := d.Clone()
			q.Paused, q.PausedAtMicros = t.pause, at
			return q
		}
	case *catalog.Schedule:
		paused, stamped = d.Paused, true
		keepAnchor := defectOn(defectResumeKeepsAnchor)
		next = func(at int64) catalog.Descriptor {
			s := d.Clone()
			switch {
			case t.pause:
				s.Paused, s.PausedAtMicros = true, at
			default:
				s.Paused, s.PausedAtMicros = false, 0
				if !keepAnchor {
					s.Anchor = catalog.StampAt(ids.EpochMicros(at))
				}
			}
			return s
		}
	}
	shards := []ids.ShardID{shardmap.GlobalID}
	if tenanted {
		shards = p.allDataShards()
	}
	if paused == t.pause {
		return ControlResult{}, shards, snapCatalog, tx.Close()
	}
	if err := putPaused(tx, next, full, stamped); err != nil {
		return ControlResult{}, nil, 0, abort(tx, err)
	}
	ver, _, err := p.commitCatalog(ctx, tx, p.adj.Commit)
	if err != nil {
		return ControlResult{}, nil, 0, err
	}
	return ControlResult{Changed: true}, shards, ver, nil
}

// putPaused writes the definition that next gives in tx, after it checks the
// limits of one definition and of the catalog on it, as a DDL statement
// checks a definition that it changes. next gives the definition with the
// time at, in microseconds since the Unix epoch: the paused time of a
// pause, or the anchor of a RESUME SCHEDULE. When stamped is true, the
// definition gets the commit time: until the commit, the transaction holds
// the definition with its own time, which encodes to the same length.
func putPaused(tx *txn.Tx, next func(at int64) catalog.Descriptor, full string, stamped bool) error {
	var at int64
	if stamped {
		at = tx.Time().UnixMicro()
	}
	def := next(at)
	value, err := catalog.EncodeDescriptor(def)
	if err != nil {
		return err
	}
	if err := catalog.CheckDefinition(def, full, value); err != nil {
		return err
	}
	key := catalog.DescriptorKey(def.Object().ID)
	old, _, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	if err := catalog.CheckGrowth(before, before+int64(len(value)-len(old))); err != nil {
		return err
	}
	if !stamped {
		return tx.Put(key, value)
	}
	return tx.PutOnCommit(key, value, func(commitTime time.Time) ([]byte, error) {
		return catalog.EncodeDescriptor(next(commitTime.UnixMicro()))
	})
}

// controlTarget returns the definition of the object of t, a Consumer, a
// Queue, or a Schedule, and its name with its namespace, which it reads
// through get. It
// returns OBJECT_NOT_FOUND when the namespace or the object does not exist,
// also when the name names an object of another kind.
func controlTarget(get catalog.Get, t pauseTarget) (catalog.Descriptor, string, error) {
	ns, nsName := catalog.PublicID, catalog.PublicName
	if t.name.Schema != nil {
		nsName = t.name.Schema.Name
		target, found, err := get.Name(catalog.NoNamespace, nsName)
		if err != nil {
			return nil, "", err
		}
		if !found || target.Kind != catalog.KindNamespace {
			return nil, "", catalog.NotFound(catalog.ObjectSchema, nsName)
		}
		ns = target.ID
	}
	full := nsName + "." + t.name.Name.Name
	kind := catalog.KindConsumer
	switch t.object {
	case syntax.ControlConsumer:
	case syntax.ControlQueue:
		kind = catalog.KindQueue
	case syntax.ControlSchedule:
		kind = catalog.KindSchedule
	}
	target, found, err := get.Name(ns, t.name.Name.Name)
	if err != nil {
		return nil, "", err
	}
	if !found || target.Kind != kind {
		return nil, "", catalog.NotFound(t.objectType(), full)
	}
	d, found, err := get.Descriptor(target.ID)
	if err != nil {
		return nil, "", err
	}
	switch d.(type) {
	case *catalog.Consumer, *catalog.Queue, *catalog.Schedule:
		if found && d.Object().Kind == kind {
			return d, full, nil
		}
	}
	return nil, "", fmt.Errorf("the name of the %s %d names no definition of a %s", kind, target.ID, kind)
}
