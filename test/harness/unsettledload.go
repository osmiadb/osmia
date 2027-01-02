package harness

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
)

// The probes of the unsettled events of a run on a server. One worker of the
// Consumers (consumerWorkerOf) takes no delivery. While the workers of the
// load emit, the workers of the Consumers settle, and the worker of the
// changes alters the Streams and the Queues of the changes, it reads the
// unsettled events of the Queues ev_q, ev_gq, and ev_tpq and of the
// Consumers c_fan and c_work with unsettled_events() (unsettledWalk):
//
//   - with Query, page by page, on one of the three paths of the scan: the
//     events of an ordering key (ORDERING_KEY), the events in process by
//     _due_at (DELIVERY_STATE), or every event by _seq (EVENT_SEQ),
//   - with a read_only batch, whose three statements read the three paths
//     on one snapshot,
//   - with a read_only Transaction, which reads the three paths page by
//     page on its snapshot, and the rows of the table that the link el of
//     the events names, which the reads of the events follow.
//
// Between the reads, it sends each request of refusalSteps once, and an
// Extend of a delivery that a lone ACK settled (refuseStaleExtend), as a
// request that is not in the history: requests that the server refuses, and
// Extends that fail. It records each read (WalkRecord) and each answer
// (ProbeRecord) in the record of the Consumers. Two Extends need a scheduled
// event of ev_keep, which a batch of the history emits. Three PURGE TENANT
// refusals commit setup state on ev_qo in dedicated h_org probe tenants,
// probe PURGE TENANT, and commit PURGE TENANT FORCE.
//
// After the workers of the load and of the Consumers end, the harness reads
// the counts of the unsettled events of each Consumer and Queue of
// reconcileTargets (reconcileUnsettled): from unsettled_events() of every
// tenant, from system.consumer_stats, system.consumer_tenants,
// system.queue_stats, and system.queue_tenants, and from the metrics of the
// server, which it reads before and after the others. It records them
// (ReconcileRecord) once two reads of the metrics agree, so that no event
// changed its state between them.
//
// The setup also creates two tenant types that only a Stream and a Queue
// use (unsettledCreateSteps): a DROP TYPE of each fails with
// DEPENDENTS_EXIST. The worker emits an event to that Queue, ev_tpq, which
// no worker takes, whose link the first read_only Transaction follows.

// The pace of the reads: unsettledRounds is the most rounds of a worker, each
// one read and at most one request of refusalSteps, and unsettledPace the
// wait between two rounds while the load runs. A path reads at most
// queryPages pages with Query, and walkPages in a read_only Transaction,
// which follows at most walkLinks links.
const (
	unsettledRounds = 400
	unsettledPace   = 25 * time.Millisecond
	queryPages      = 16
	walkPages       = 256
	walkLinks       = 6
)

// walkOrderingKeys are the ordering keys of the events of the Queues and of
// the Consumers of the load.
var walkOrderingKeys = []string{"ok:0", "ok:1", "ok:2", "dk"}

// unsettledColumns are the columns of each read of unsettled_events().
const unsettledColumns = "_seq, _state, _ordering_key, _delivered_at, _due_at, _deliver_count, _defer_count, _redrive_count, _visible_at <= NOW() AS vis"

// walkSQL returns the read of the path path of the target t, with the
// ordering key as its parameter $p1 for ORDERING_KEY.
func walkSQL(t workload.UnsettledTarget, path string) string {
	cols := unsettledColumns
	if t.LinkTable != "" {
		cols += ", lk, u.el.w AS lw"
	}
	from := "SELECT " + cols + " FROM unsettled_events(" + t.Name + ") AS u"
	switch path {
	case workload.PathOrderingKey:
		return from + " WHERE _ordering_key = $p1 ORDER BY _seq"
	case workload.PathDeliveryState:
		return from + " WHERE _state != 'PENDING' ORDER BY _due_at"
	}
	return from + " ORDER BY _seq"
}

// walkTenant returns the tenant ref of the reads of the target t: the first
// tenant of the load, or "" for a target without TENANT KEY.
func walkTenant(t workload.UnsettledTarget) string {
	if t.TenantType == "" {
		return ""
	}
	return workload.FirstTenant
}

// unsettledProbe runs the probes of the unsettled events until stop is set,
// each method read, and each request of refusalSteps went, or for
// unsettledRounds rounds. After stop, it ends when the server does not
// answer a read.
//
// The Extend of an ACKed delivery (refuseStaleExtend) needs a lone ACK of a
// worker of the Consumers, which can come late in a life, or never. Each
// round tries it, beside the request of refusalSteps, until it sends it
// refusalTries times or the server answers it. A round that finds no lone
// ACK does not count. After stop, the probes do not wait for a lone ACK.
func (cw *consumerWorker) unsettledProbe(ctx context.Context, stop *atomic.Bool) error {
	if err := cw.emitLinked(ctx); err != nil {
		return err
	}
	steps := cw.refusalSteps()
	next, tries := 0, 0
	staleLeft, staleWaits := refusalTries, false
	methods := []string{history.MethodQuery, history.MethodExecuteTx, history.MethodTransaction}
	linked := slices.DeleteFunc(slices.Clone(workload.WalkTargets), func(t workload.UnsettledTarget) bool { return t.LinkTable == "" })
	for round := range unsettledRounds {
		method := methods[round%len(methods)]
		t := workload.WalkTargets[cw.rng.IntN(len(workload.WalkTargets))]
		switch {
		case round == len(methods)-1:
			// The first read_only Transaction reads ev_tpq, which keeps the
			// event of emitLinked: no worker takes it.
			t, _ = workload.UnsettledTargetOf(workload.TpqQueue)
		case method == history.MethodTransaction:
			// A read_only Transaction follows the link of the events.
			t = linked[cw.rng.IntN(len(linked))]
		}
		answered, err := cw.unsettledWalk(ctx, t, method)
		if err != nil {
			return err
		}
		if stop.Load() && !answered {
			// The server ended: a fault ended its life.
			break
		}
		if next < len(steps) {
			done, err := steps[next](ctx)
			if err != nil {
				return err
			}
			if tries++; done || tries == refusalTries {
				next, tries = next+1, 0
			}
		}
		if staleLeft > 0 {
			sent, done, err := cw.refuseStaleExtend(ctx)
			if err != nil {
				return err
			}
			switch {
			case done:
				staleLeft = 0
			case sent:
				staleLeft--
			}
			staleWaits = !sent
		}
		if stop.Load() {
			if next == len(steps) && (staleLeft == 0 || staleWaits) && round >= len(workload.WalkTargets)*len(methods) {
				break
			}
			// The workers of the load ended, so the rounds left run
			// without a wait between them.
			continue
		}
		<-clock.NewTimer(clock.Real{}, unsettledPace).C()
	}
	return nil
}

// emitLinked emits an event to ev_tpq, in a batch of the history, whose
// link names the row of sh_cfg with the key 1, if any. No worker takes the
// events of ev_tpq, so the event waits, and the reads of ev_tpq follow its
// link.
func (cw *consumerWorker) emitLinked(ctx context.Context) error {
	cw.markers++
	st := history.Step{SQL: "EMIT INTO " + workload.TpqQueue + " (t, type, payload, lk) VALUES ($p1, $p2, $p3, 1)", Params: []history.Value{history.Int64Value(7), history.StringValue(workload.CwJobType), history.BytesValue([]byte(workload.EventTag(cw.markers, 0)))}}
	op := workload.ExecuteTxOp("", st, workload.MarkerStep(cw.markers))
	_, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, "", cw.rec)
	return err
}

// unsettledWalk reads the unsettled events of t with the method method, and
// records the read. It returns whether the server answered. It returns an
// error when the client cannot read the answer of the server as an answer
// of the read: the server answered out of its protocol, or the harness
// failed.
func (cw *consumerWorker) unsettledWalk(ctx context.Context, t workload.UnsettledTarget, method string) (bool, error) {
	tn := walkTenant(t)
	wr := &history.WalkRecord{Start: cw.rec.position(), Target: t.Name, Tenant: tn, Method: method, Outcome: history.OK}
	var err error
	switch method {
	case history.MethodQuery:
		path := []string{workload.PathOrderingKey, workload.PathDeliveryState, workload.PathEventSeq}[cw.rng.IntN(3)]
		var p history.WalkPath
		p, err = cw.queryPath(ctx, t, tn, path, walkOrderingKeys[cw.rng.IntN(len(walkOrderingKeys))])
		wr.Paths = []history.WalkPath{p}
	case history.MethodExecuteTx:
		wr.Paths, err = cw.batchPaths(ctx, t, tn, walkOrderingKeys[cw.rng.IntN(len(walkOrderingKeys))])
	default:
		wr.Paths, wr.Links, err = cw.transactionPaths(ctx, t, tn)
	}
	if err != nil {
		var oerr error
		wr.Outcome, wr.Code, wr.Reason, oerr = walkOutcome(err)
		if oerr != nil {
			return false, fmt.Errorf("read unsettled_events(%s) with %s: %w", t.Name, method, oerr)
		}
	}
	cw.rec.consume(cw.client.auth.applyConsume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: history.ConsumeWalk, Consumer: t.Name, Walk: wr}))
	return wr.Outcome != history.Unknown || !workload.NoAnswer(wr.Reason), nil
}

// walkOutcome returns the outcome of a read of unsettled_events() that
// ended with the error err, and the code and the reason of the error. A
// read fails with INVALID_REQUEST only when the server refuses a read that
// it serves, which checkWalk reports. walkOutcome returns err itself when
// it is not an error of a request: the client read an answer that does not
// fit the read.
func walkOutcome(err error) (o history.Outcome, code, reason string, _ error) {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return "", "", "", err
	}
	if ce.IsRemote() {
		r, rerr := reasonOf(ce)
		if rerr != nil {
			return "", "", "", rerr
		}
		if r == reasons.InvalidRequest.Reason() {
			return history.Fail, ce.Code().String(), r, nil
		}
	}
	return outcomeOf(err)
}

// queryPath reads the path path of t with Query, page by page, with the
// tenant ref tn, and the ordering key key for ORDERING_KEY.
func (cw *consumerWorker) queryPath(ctx context.Context, t workload.UnsettledTarget, tn, path, key string) (history.WalkPath, error) {
	p := history.WalkPath{Path: path}
	var params []history.Value
	if path == workload.PathOrderingKey {
		p.Key, params = key, []history.Value{history.StringValue(key)}
	}
	pm, err := sqlmodel.ProtoParams(params)
	if err != nil {
		return p, err
	}
	size := uint32(1 + cw.rng.IntN(2))
	token := ""
	for {
		if p.Pages == queryPages {
			p.Truncated = true
			break
		}
		cols, rows, next, err := queryAll(ctx, cw.client.db, &osmiav1.QueryRequest{Sql: walkSQL(t, path), Params: pm, Tenant: check.RequestTenant(tn), PageSize: size, PageToken: token})
		if err != nil {
			return p, err
		}
		p.Pages++
		got, err := unsettledRows(cols, rows)
		if err != nil {
			return p, err
		}
		p.Rows = append(p.Rows, got...)
		if next == "" {
			break
		}
		token = next
	}
	return p, nil
}

// batchPaths reads the three paths of t in one read_only batch of the
// tenant ref tn, with the ordering key key, on one snapshot.
func (cw *consumerWorker) batchPaths(ctx context.Context, t workload.UnsettledTarget, tn, key string) ([]history.WalkPath, error) {
	paths := []history.WalkPath{{Path: workload.PathEventSeq}, {Path: workload.PathDeliveryState}, {Path: workload.PathOrderingKey, Key: key}}
	var steps []*osmiav1.SqlStep
	for _, p := range paths {
		st := history.Step{SQL: walkSQL(t, p.Path)}
		if p.Path == workload.PathOrderingKey {
			st.Params = []history.Value{history.StringValue(key)}
		}
		ps, err := protoStep(st)
		if err != nil {
			return nil, err
		}
		steps = append(steps, ps)
	}
	res, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: check.RequestTenant(tn), Steps: steps, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	if len(res.GetResults()) != len(paths) {
		return nil, fmt.Errorf("a read_only batch of %d statements returned %d results", len(paths), len(res.GetResults()))
	}
	for i, r := range res.GetResults() {
		rows, err := unsettledRows(protoColumnNames(r.GetRows().GetColumns()), r.GetRows().GetRows())
		if err != nil {
			return nil, err
		}
		paths[i].Pages, paths[i].Rows = 1, rows
	}
	return paths, nil
}

// transactionPaths reads the three paths of t page by page in a read_only
// Transaction of the tenant ref tn, and, for a target with the link, the
// rows of the table of the link that the events name, on the snapshot of
// the Transaction. The ordering key of ORDERING_KEY is one that EVENT_SEQ
// read, when it read one.
func (cw *consumerWorker) transactionPaths(ctx context.Context, t workload.UnsettledTarget, tn string) (_ []history.WalkPath, _ map[int64]*string, err error) {
	stream, err := cw.client.db.Transaction(ctx)
	if err != nil {
		return nil, nil, err
	}
	// clean says that the stream ended with no error after RollbackTx, so
	// that its close does not fail.
	clean := false
	defer func() {
		if !clean {
			_ = stream.Close()
			return
		}
		if cerr := stream.Close(); cerr != nil && !errors.Is(cerr, io.EOF) {
			err = errors.Join(err, cerr)
		}
	}()
	ts := txStream{stream: stream}
	res, end, err := ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tenant: check.RequestTenant(tn), ReadOnly: true}}})
	switch {
	case err != nil:
		return nil, nil, err
	case end || res.GetBegun() == nil:
		return nil, nil, outOfOrder("BeginTx", "begun", res)
	}
	size := uint32(2 + cw.rng.IntN(3))
	page := func(st history.Step) (walkPage, error) {
		ps, err := protoStep(st)
		if err != nil {
			return walkPage{}, err
		}
		res, end, err := ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: ps}})
		switch {
		case err != nil:
			return walkPage{}, err
		case end || res.GetStep() == nil:
			return walkPage{}, outOfOrder("a statement", "its result", res)
		}
		r := res.GetStep()
		return walkPage{cols: protoColumnNames(r.GetRows().GetColumns()), rows: r.GetRows().GetRows(), next: r.GetNextPageToken()}, nil
	}
	walk := func(path, key string) (history.WalkPath, error) {
		p := history.WalkPath{Path: path, Key: key}
		st := history.Step{SQL: walkSQL(t, path), PageSize: size}
		if path == workload.PathOrderingKey {
			st.Params = []history.Value{history.StringValue(key)}
		}
		for {
			if p.Pages == walkPages {
				p.Truncated = true
				break
			}
			r, err := page(st)
			if err != nil {
				return p, err
			}
			p.Pages++
			rows, err := unsettledRows(r.cols, r.rows)
			if err != nil {
				return p, err
			}
			p.Rows = append(p.Rows, rows...)
			if r.next == "" {
				break
			}
			st.PageToken = r.next
		}
		return p, nil
	}
	all, err := walk(workload.PathEventSeq, "")
	if err != nil {
		return nil, nil, err
	}
	key := walkOrderingKeys[cw.rng.IntN(len(walkOrderingKeys))]
	if i := slices.IndexFunc(all.Rows, func(r history.UnsettledRow) bool { return r.Key != nil && r.State != workload.StatePending }); i >= 0 {
		key = *all.Rows[i].Key
	} else if i := slices.IndexFunc(all.Rows, func(r history.UnsettledRow) bool { return r.Key != nil }); i >= 0 {
		key = *all.Rows[i].Key
	}
	paths := []history.WalkPath{all}
	for _, path := range []string{workload.PathDeliveryState, workload.PathOrderingKey} {
		p, err := walk(path, key)
		if err != nil {
			return nil, nil, err
		}
		paths = append(paths, p)
	}
	var links map[int64]*string
	if t.LinkTable != "" {
		links = map[int64]*string{}
		for _, r := range all.Rows {
			if r.LK == nil || len(links) >= walkLinks {
				continue
			}
			if _, ok := links[*r.LK]; ok {
				continue
			}
			got, err := page(history.Step{SQL: "SELECT w FROM " + t.LinkTable + " WHERE " + t.LinkKey + " = $p1", Params: []history.Value{history.Int64Value(*r.LK)}})
			if err != nil {
				return nil, nil, err
			}
			links[*r.LK] = nil
			if len(got.rows) > 0 && len(got.rows[0].GetValues()) == 1 {
				if s, ok := got.rows[0].GetValues()[0].GetKind().(*osmiav1.Value_StringValue); ok {
					links[*r.LK] = &s.StringValue
				}
			}
		}
	}
	res, end, err = ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}})
	switch {
	case err != nil:
		return nil, nil, err
	case !end:
		return nil, nil, outOfOrder("RollbackTx", "the end of the stream", res)
	}
	clean = true
	return paths, links, nil
}

// walkPage is a page of a statement: the names of its columns, its
// rows, and the token of its next page, or "" for none.
type walkPage struct {
	cols []string
	rows []*osmiav1.Row
	next string
}

// columnNames returns the names of the columns cols.
func protoColumnNames(cols []*osmiav1.Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.GetName()
	}
	return out
}

// queryAll sends the Query req through db, and returns the names of its
// columns, its rows, and the token of its next page.
func queryAll(ctx context.Context, db osmiav1connect.DatabaseServiceClient, req *osmiav1.QueryRequest) (cols []string, rows []*osmiav1.Row, next string, err error) {
	in, err := db.Query(ctx, req)
	if err != nil {
		return nil, nil, "", err
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	for {
		part, err := in.Receive()
		if errors.Is(err, io.EOF) {
			return cols, rows, next, nil
		}
		if err != nil {
			return nil, nil, "", err
		}
		if c := part.GetColumns(); len(c) > 0 {
			cols = protoColumnNames(c)
		}
		rows = append(rows, part.GetRows()...)
		if t := part.GetNextPageToken(); t != "" {
			next = t
		}
	}
}

// unsettledRows returns the rows of a read of unsettled_events() of
// walkSQL, whose columns have the names cols.
func unsettledRows(cols []string, rows []*osmiav1.Row) ([]history.UnsettledRow, error) {
	at := map[string]int{}
	for i, c := range cols {
		at[c] = i
	}
	for _, c := range []string{"_seq", "_state", "_ordering_key", "_delivered_at", "_due_at", "_deliver_count", "_defer_count", "_redrive_count", "vis"} {
		if _, ok := at[c]; !ok && len(rows) > 0 {
			return nil, fmt.Errorf("a read of unsettled_events() has the columns %v, without %s", cols, c)
		}
	}
	_, link := at["lw"]
	out := make([]history.UnsettledRow, 0, len(rows))
	for _, row := range rows {
		vs := row.GetValues()
		if len(vs) != len(cols) {
			return nil, fmt.Errorf("a row of a read of unsettled_events() has %d values, and the read %d columns", len(vs), len(cols))
		}
		get := func(name string) *osmiav1.Value { return vs[at[name]] }
		r := history.UnsettledRow{
			Seq: get("_seq").GetUint64Value(), State: get("_state").GetStringValue(),
			Delivered:    !isNullProto(get("_delivered_at")),
			DeliverCount: get("_deliver_count").GetUint64Value(), DeferCount: get("_defer_count").GetUint64Value(),
			RedriveCount: get("_redrive_count").GetUint64Value(), Visible: get("vis").GetBoolValue(), HasLink: link,
		}
		if v := get("_ordering_key"); !isNullProto(v) {
			s := v.GetStringValue()
			r.Key = &s
		}
		if v := get("_due_at"); !isNullProto(v) {
			ts := v.GetTimestampValue()
			d := ts.GetSeconds()*1_000_000 + int64(ts.GetNanos())/1000
			r.Due = &d
		}
		if link {
			if v := vs[at["lk"]]; !isNullProto(v) {
				n := v.GetInt64Value()
				r.LK = &n
			}
			if v := vs[at["lw"]]; !isNullProto(v) {
				s := v.GetStringValue()
				r.LinkW = &s
			}
		}
		out = append(out, r)
	}
	return out, nil
}

// isNullProto reports whether v is NULL.
func isNullProto(v *osmiav1.Value) bool {
	_, ok := v.GetKind().(*osmiav1.Value_Null)
	return ok || v.GetKind() == nil
}

// refusalTries is the most sends of a request of the probes whose answer
// says nothing of its rule (workload.ProbeOutcome).
const refusalTries = 3

// otherTenant is a tenant of h_tenant that no request of the load names, the
// tenant of the requests whose tenant does not match the event.
const otherTenant = "tenant-other"

// refusalStep sends one request of the probes of the refusals. It returns
// true when it recorded an answer of the server that says whether the rule
// holds, or when it cannot send its request in this run.
type refusalStep func(context.Context) (bool, error)

// refusalSteps returns the requests of the probes of the refusals, in their
// order.
func (cw *consumerWorker) refusalSteps() []refusalStep {
	tn := workload.FirstTenant
	invalid, notNull, checkViolation := reasons.InvalidRequest.Reason(), reasons.NotNullViolation.Reason(), reasons.CheckViolation.Reason()
	mismatch, invalidValue := reasons.TenantMismatch.Reason(), reasons.InvalidValue.Reason()
	pad := func() history.Value {
		cw.markers++
		return history.BytesValue([]byte(workload.EventTag(cw.markers, 0)))
	}
	batch := func(step string, want, typ, name string, st func() history.Step) refusalStep {
		return func(ctx context.Context) (bool, error) {
			return cw.refuseBatch(ctx, step, tn, st(), want, typ, name)
		}
	}
	ddl := func(step, sql, name string) refusalStep {
		return func(ctx context.Context) (bool, error) {
			invoked := cw.rec.position()
			_, err := cw.client.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{{Sql: sql}}})
			return cw.recordRefusal(step, invoked, reasons.DependentsExist.Reason(), "COLUMN", name, err, true)
		}
	}
	var sched scheduledProbe
	orgTenant := func(id string) string { return "h_org" + sqlmodel.TenantRefSep + id }
	purge := func(step, tn, category string, setup func() history.Step) refusalStep {
		return func(ctx context.Context) (bool, error) {
			return cw.refusePurgeProbe(ctx, step, tn, category, setup)
		}
	}
	return []refusalStep{
		batch(workload.RefusalUnsettledInBatch, invalid, "", "", func() history.Step {
			return history.Step{SQL: "SELECT count(*) FROM unsettled_events(" + workload.QueueName + ")"}
		}),
		func(ctx context.Context) (bool, error) { return cw.refuseInTransaction(ctx, tn) },
		func(ctx context.Context) (bool, error) {
			return cw.refuseQuery(ctx, workload.RefusalBareQueue, tn, "SELECT _seq FROM "+workload.QueueName, "QUEUE", publicName(workload.QueueName))
		},
		func(ctx context.Context) (bool, error) {
			return cw.refuseQuery(ctx, workload.RefusalBareConsumer, tn, "SELECT _seq FROM "+workload.CwFanName, "CONSUMER", publicName(workload.CwFanName))
		},
		func(ctx context.Context) (bool, error) {
			invoked := cw.rec.position()
			_, err := cw.client.db.Extend(ctx, &osmiav1.ExtendRequest{
				Tenant:  check.RequestTenant(tn),
				Receipt: "r",
				Target:  &osmiav1.ExtendRequest_Scheduled{Scheduled: workload.CwFanName},
			})
			return cw.recordRefusal(workload.RefusalExtendWrongKind, invoked, reasons.ObjectNotFound.Reason(), "STREAM", publicName(workload.CwFanName), err, false)
		},
		ddl(workload.RefusalDropStreamType, "DROP TYPE "+workload.TpsType, publicName(workload.TpsStream)+".g"),
		ddl(workload.RefusalDropQueueType, "DROP TYPE "+workload.TpqType, publicName(workload.TpqQueue)+".t"),
		batch(workload.RefusalEmitNotNull, notNull, "QUEUE", publicName(workload.QueueName), func() history.Step {
			return history.Step{SQL: "EMIT INTO " + workload.QueueName + " (payload) VALUES ($p1)", Params: []history.Value{pad()}}
		}),
		batch(workload.RefusalEmitCheck, checkViolation, "QUEUE", publicName(workload.QueueName), func() history.Step {
			return history.Step{SQL: "EMIT INTO " + workload.QueueName + " (type, payload, n) VALUES ($p1, $p2, -1)", Params: []history.Value{history.StringValue(workload.CwJobType), pad()}}
		}),
		batch(workload.RefusalEmitTenant, mismatch, "", "", func() history.Step {
			return history.Step{SQL: "EMIT INTO " + workload.QueueName + " (g, type, payload) VALUES ($p1, $p2, $p3)", Params: []history.Value{history.StringValue(otherTenant), history.StringValue(workload.CwJobType), pad()}}
		}),
		batch(workload.RefusalEmitVisible, invalidValue, "", "", func() history.Step {
			return history.Step{SQL: "EMIT INTO " + workload.QueueName + " (type, payload) VALUES ($p1, $p2) VISIBLE AFTER 366d", Params: []history.Value{history.StringValue(workload.CwJobType), pad()}}
		}),
		batch(workload.RefusalDLQNotNull, notNull, "QUEUE", publicName(workload.QueueName), func() history.Step {
			return history.Step{SQL: "INSERT INTO dead_letters(" + workload.QueueName + ") (payload) VALUES ($p1)", Params: []history.Value{pad()}}
		}),
		batch(workload.RefusalDLQCheck, checkViolation, "CONSUMER", publicName(workload.CwFanName), func() history.Step {
			return history.Step{SQL: "INSERT INTO dead_letters(" + workload.CwFanName + ") (type, payload, n) VALUES ($p1, $p2, -1)", Params: []history.Value{history.StringValue(workload.CwJobType), pad()}}
		}),
		batch(workload.RefusalDLQTenant, mismatch, "", "", func() history.Step {
			return history.Step{SQL: "INSERT INTO dead_letters(" + workload.CwFanName + ") (g, type, payload) VALUES ($p1, $p2, $p3)", Params: []history.Value{history.StringValue(otherTenant), history.StringValue(workload.CwJobType), pad()}}
		}),
		batch(workload.RefusalDLQReason, invalidValue, "", "", func() history.Step {
			return history.Step{SQL: "INSERT INTO dead_letters(" + workload.QueueName + ") (type, payload, _dead_letter_reason) VALUES ($p1, $p2, 'EXPIRED')", Params: []history.Value{history.StringValue(workload.CwJobType), pad()}}
		}),
		func(ctx context.Context) (bool, error) { return cw.scheduleForExtend(ctx, tn, &sched) },
		func(ctx context.Context) (bool, error) {
			return cw.refuseExtend(ctx, workload.RefusalExtendTenant, &sched, history.Settlement{Action: history.SettleExtendScheduled, Target: workload.KeepStream, Tenant: otherTenant}, mismatch, "", "")
		},
		func(ctx context.Context) (bool, error) {
			return cw.refuseExtend(ctx, workload.RefusalExtendTarget, &sched, history.Settlement{Action: history.SettleExtend, Target: workload.QueueName, Tenant: tn}, reasons.ReceiptInvalid.Reason(), "QUEUE", publicName(workload.QueueName))
		},
		purge(workload.RefusalPurgePending, orgTenant("org-purge-pending"), "pending", func() history.Step {
			return history.Step{SQL: "EMIT INTO " + workload.OrgQueueName + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(workload.CwJobType), pad()}}
		}),
		purge(workload.RefusalPurgeDLQ, orgTenant("org-purge-dlq"), "dlq", func() history.Step {
			return history.Step{SQL: "INSERT INTO dead_letters(" + workload.OrgQueueName + ") (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(workload.CwJobType), pad()}}
		}),
		purge(workload.RefusalPurgeScheduled, orgTenant("org-purge-scheduled"), "scheduled", func() history.Step {
			// The event stays scheduled across each forward wall jump of the
			// clock faults.
			return history.Step{SQL: "EMIT INTO " + workload.OrgQueueName + " (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3", Params: []history.Value{history.StringValue(workload.CwJobType), pad(), workload.PeriodValue(workload.ClockPatternMargin)}}
		}),
	}
}

// recordRefusal records the answer of the request of the step step, sent at
// event position invoked, which fails with the reason want, and with the
// objectType typ and the objectName name in its metadata, unless typ is "". It
// returns whether the answer says whether the rule holds.
func (cw *consumerWorker) recordRefusal(step string, invoked int, want, typ, name string, sendErr error, batch bool) (bool, error) {
	return cw.recordAnswer(&history.ProbeRecord{Step: step, Want: want, WantType: typ, WantName: name}, invoked, sendErr, batch)
}

// recordAnswer records the answer sendErr of the request of the refusal
// rec, sent at event position invoked, as recordRefusal does.
func (cw *consumerWorker) recordAnswer(rec *history.ProbeRecord, invoked int, sendErr error, batch bool) (bool, error) {
	rec.Invoked = opt.Some(invoked)
	rec.Outcome = history.OK
	if ce, ok := errors.AsType[*connect.Error](sendErr); ok && ce.IsRemote() {
		rec.Outcome = history.Fail
		for _, d := range ce.Details() {
			m, derr := connectproto.UnmarshalErrorDetail(d)
			if derr != nil {
				return false, derr
			}
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				md := info.GetMetadata()
				rec.Reason, rec.ObjectType, rec.ObjectName, rec.Category = info.GetReason(), md["objectType"], md["objectName"], md["pendingCategory"]
			}
		}
	}
	if sendErr != nil {
		rec.Outcome = workload.ProbeOutcome(history.Fail, rec.Reason, batch)
	}
	cw.rec.consume(history.ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: workload.ConsumeRefusal, Consumer: cw.consumer, Probe: rec})
	return rec.Outcome != history.Unknown, nil
}

// refuseBatch sends the statement st in a batch of the tenant ref tn, with
// the next marker of the worker, and records its answer as the step step.
// The batch is not in the history: when it commits, the checks find a
// marker that no request of the history inserts.
func (cw *consumerWorker) refuseBatch(ctx context.Context, step, tn string, st history.Step, want, typ, name string) (bool, error) {
	cw.markers++
	var steps []*osmiav1.SqlStep
	for _, s := range []history.Step{st, workload.MarkerStepIn(tn, cw.markers)} {
		p, err := protoStep(s)
		if err != nil {
			return false, err
		}
		steps = append(steps, p)
	}
	invoked := cw.rec.position()
	_, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: check.RequestTenant(tn), Steps: steps})
	return cw.recordRefusal(step, invoked, want, typ, name, err, true)
}

// refusePurge sends PURGE TENANT in a batch of the tenant tn, which has
// events of the category category that it has not finished first, and
// records its answer as the step step. The batch is not in the history.
func (cw *consumerWorker) refusePurge(ctx context.Context, step, tn, category string) (bool, error) {
	cw.markers++
	var steps []*osmiav1.SqlStep
	for _, s := range []history.Step{{SQL: "PURGE TENANT"}, workload.MarkerStepIn(tn, cw.markers)} {
		p, err := protoStep(s)
		if err != nil {
			return false, err
		}
		steps = append(steps, p)
	}
	invoked := cw.rec.position()
	_, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: check.RequestTenant(tn), Steps: steps})
	return cw.recordAnswer(&history.ProbeRecord{Step: step, Want: reasons.TenantNotDrained.Reason(), WantCategory: category}, invoked, err, true)
}

// refusePurgeProbe commits the setup statement in a recorded batch of the
// tenant ref tn, probes PURGE TENANT in an unrecorded batch expecting
// TENANT_NOT_DRAINED with pendingCategory category, and commits PURGE
// TENANT FORCE in a recorded batch so post-load reconciliation sees clean
// drained counts. If the setup batch does not commit, it skips cleanly.
func (cw *consumerWorker) refusePurgeProbe(ctx context.Context, step, tn, category string, setup func() history.Step) (bool, error) {
	st := setup()
	cw.markers++
	op := workload.ExecuteTxOp(tn, st, workload.MarkerStepIn(tn, cw.markers))
	o, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, "", cw.rec)
	if err != nil || o != history.OK {
		return true, err
	}
	done, err := cw.refusePurge(ctx, step, tn, category)
	if err != nil {
		return done, err
	}
	cw.markers++
	cleanup := workload.ExecuteTxOp(tn, history.Step{SQL: "PURGE TENANT FORCE"}, workload.MarkerStepIn(tn, cw.markers))
	if _, _, _, cerr := cw.client.sendOp(ctx, cw.life, cw.w, cleanup, "", cw.rec); cerr != nil {
		return done, cerr
	}
	return done, nil
}

// refuseQuery sends the Query sql of the tenant ref tn, which fails with
// INVALID_REQUEST and the object typ and name, and records its answer as
// the step step.
func (cw *consumerWorker) refuseQuery(ctx context.Context, step, tn, sql, typ, name string) (bool, error) {
	invoked := cw.rec.position()
	_, _, _, err := queryAll(ctx, cw.client.db, &osmiav1.QueryRequest{Sql: sql, Tenant: check.RequestTenant(tn)})
	return cw.recordRefusal(step, invoked, reasons.InvalidRequest.Reason(), typ, name, err, false)
}

// refuseInTransaction reads unsettled_events() in a Transaction of the
// tenant ref tn that may write, which fails with INVALID_REQUEST, and
// records the answer. The Transaction commits nothing. An error that
// ended the stream is the answer, so the close of the stream fails the
// probe only after a RollbackTx that ended the stream with no error.
func (cw *consumerWorker) refuseInTransaction(ctx context.Context, tn string) (_ bool, err error) {
	invoked := cw.rec.position()
	stream, err := cw.client.db.Transaction(ctx)
	if err != nil {
		return cw.recordRefusal(workload.RefusalUnsettledInTransaction, invoked, reasons.InvalidRequest.Reason(), "", "", err, false)
	}
	// clean says that the stream ended with no error after RollbackTx, so
	// that its close does not fail.
	clean := false
	defer func() {
		if !clean {
			_ = stream.Close()
			return
		}
		if cerr := stream.Close(); cerr != nil && !errors.Is(cerr, io.EOF) {
			err = errors.Join(err, cerr)
		}
	}()
	ts := txStream{stream: stream}
	res, end, err := ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tenant: check.RequestTenant(tn)}}})
	switch {
	case err != nil:
		return cw.recordRefusal(workload.RefusalUnsettledInTransaction, invoked, reasons.InvalidRequest.Reason(), "", "", err, false)
	case end || res.GetBegun() == nil:
		return false, outOfOrder("BeginTx", "begun", res)
	}
	ps, err := protoStep(history.Step{SQL: "SELECT count(*) FROM unsettled_events(" + workload.CwFanName + ")"})
	if err != nil {
		return false, err
	}
	res, end, err = ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: ps}})
	if err == nil && !end && res.GetStep() != nil {
		// The read succeeded: the Transaction ends without a commit.
		res, end, err = ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}})
		switch {
		case err != nil:
			return cw.recordRefusal(workload.RefusalUnsettledInTransaction, invoked, reasons.InvalidRequest.Reason(), "", "", err, false)
		case !end:
			return false, outOfOrder("RollbackTx", "the end of the stream", res)
		}
		clean = true
		return cw.recordRefusal(workload.RefusalUnsettledInTransaction, invoked, reasons.InvalidRequest.Reason(), "", "", nil, false)
	}
	if err == nil {
		return false, outOfOrder("a statement", "its result or an error", res)
	}
	return cw.recordRefusal(workload.RefusalUnsettledInTransaction, invoked, reasons.InvalidRequest.Reason(), "", "", err, false)
}

// refuseStaleExtend extends a delivery that a worker of the Consumers ACKed
// with a lone ACK that succeeded, which fails with RECEIPT_INVALID, and
// records the answer. It returns whether it sent the Extend, and whether
// the answer says whether the rule holds. It sends nothing while no such
// ACK is in the record of the Consumers.
func (cw *consumerWorker) refuseStaleExtend(ctx context.Context) (sent, done bool, err error) {
	var acked *history.Settlement
	for _, rc := range cw.rec.consumeHistory() {
		s := rc.Settle
		if rc.Kind != history.ConsumeSettle || s == nil || s.Outcome != history.OK || len(s.Actions) != 1 || len(s.Reasons) != 1 || s.Reasons[0] != "" || s.Actions[0].Action != history.SettleAck {
			continue
		}
		a := s.Actions[0]
		acked = &a
		break
	}
	if acked == nil {
		return false, false, nil
	}
	invoked := cw.rec.position()
	serr := sendSettlement(ctx, cw.client.db, history.Settlement{Receipt: acked.Receipt, Action: history.SettleExtend, Target: acked.Target, Tenant: acked.Tenant})
	typ := "CONSUMER"
	if workload.IsQueueName(acked.Target) {
		typ = "QUEUE"
	}
	done, err = cw.recordRefusal(workload.RefusalExtendStale, invoked, reasons.ReceiptInvalid.Reason(), typ, publicName(acked.Target), serr, false)
	return true, done, err
}

// scheduledProbe is the scheduled event of ev_keep of the Extends of the
// probes: its receipt, or "" when its EMIT did not succeed. The event stays
// scheduled: the serial run, which leaves out each CANCEL, keeps it too.
type scheduledProbe struct {
	receipt string
}

// scheduleForExtend emits an event of the tenant ref tn to ev_keep, VISIBLE
// AFTER a day, in a batch of the history, and keeps its receipt in sched.
func (cw *consumerWorker) scheduleForExtend(ctx context.Context, tn string, sched *scheduledProbe) (bool, error) {
	cw.markers++
	st := history.Step{SQL: "EMIT INTO " + workload.KeepStream + " (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 RETURNING _receipt", Params: []history.Value{history.StringValue(workload.CwJobType), history.BytesValue([]byte(workload.EventTag(cw.markers, 0))), workload.PeriodValue(24 * time.Hour)}}
	op := workload.ExecuteTxOp(tn, st, workload.MarkerStepIn(tn, cw.markers))
	o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, op, "", cw.rec)
	if err != nil || o != history.OK {
		return true, err
	}
	if r, ok := workload.FirstReceipt(res.Results[:1]); ok {
		sched.receipt = r
	}
	return true, nil
}

// refuseExtend sends the Extend s of the receipt of the scheduled event of
// sched, which fails with the reason want and metadata (typ, name) unless typ
// is "", and records the answer as the step step. It sends nothing when the
// EMIT of the event did not succeed.
func (cw *consumerWorker) refuseExtend(ctx context.Context, step string, sched *scheduledProbe, s history.Settlement, want, typ, name string) (bool, error) {
	if sched.receipt == "" {
		return true, nil
	}
	s.Receipt = sched.receipt
	invoked := cw.rec.position()
	err := sendSettlement(ctx, cw.client.db, s)
	return cw.recordRefusal(step, invoked, want, typ, name, err, false)
}

// The reads of reconcileUnsettled: reconcileReads is the most reads of all
// the counts, and reconcileWait the wait between two of them.
const (
	reconcileReads = 60
	reconcileWait  = 10 * time.Millisecond
)

// reconcileUnsettled reads the counts of the unsettled events of each target
// of reconcileTargets, from the server at addr, as worker w in the life
// life, until the reads settle (reconcileSettled). It then records each,
// or the last read when no read settles. It records nothing when a read
// fails: a fault can have ended the server.
func reconcileUnsettled(ctx context.Context, addr string, auth authIdentity, life, w int, rec *recorder) error {
	client, err := newServerClient(addr, history.EntryGRPC, auth)
	if err != nil {
		return err
	}
	defer client.close()
	var last []history.ReconcileRecord
	for range reconcileReads {
		before, err := readMetrics(ctx, addr, auth)
		if err != nil {
			return nil
		}
		var got []history.ReconcileRecord
		for _, t := range workload.ReconcileTargets {
			r, err := readReconcile(ctx, client, t)
			if err != nil {
				return nil
			}
			got = append(got, r)
		}
		after, err := readMetrics(ctx, addr, auth)
		if err != nil {
			return nil
		}
		server := after.server()
		if server == (history.ServerGauges{}) {
			// A stream that closed during the reads was open at their start.
			server = before.server()
		}
		quiet := before.deliveryEqual(after)
		for i := range got {
			got[i].Metrics, got[i].MetricWorkers, got[i].Buffer = after.delivery(got[i].Target, got[i].Queue)
			got[i].Server, got[i].Quiet = server, quiet
		}
		last = got
		if reconcileSettled(got) {
			break
		}
		<-clock.NewTimer(clock.Real{}, reconcileWait).C()
	}
	for i := range last {
		rec.consume(history.ConsumeRecord{Worker: w, Life: life, Kind: history.ConsumeReconcile, Consumer: last[i].Target, Reconcile: &last[i]})
	}
	return nil
}

// reconcileSettled reports whether the reads got of the counts settled: the
// metrics of the deliveries, osmia_delivery_workers among them, were the
// same before and after the reads, the server had no stream of Consume, no
// running Query or transaction, and no snapshot before or after them, and
// no target had a worker in the view of the stats or in the metrics. A
// stream of Consume that a client closed can end on the server after the
// client: its worker stays until then.
func reconcileSettled(got []history.ReconcileRecord) bool {
	return !slices.ContainsFunc(got, func(r history.ReconcileRecord) bool {
		return !r.Quiet || r.Server != (history.ServerGauges{}) || r.Workers != 0 || r.MetricWorkers != 0
	})
}

// readReconcile reads the counts of the target t through the client.
func readReconcile(ctx context.Context, client *serverClient, t workload.UnsettledTarget) (history.ReconcileRecord, error) {
	r := history.ReconcileRecord{Target: t.Name, Queue: t.Queue, Global: t.TenantType == "", Unsettled: map[string]history.DeliveryCounts{}}
	cross, g := "CROSS TENANT ", "g"
	if r.Global {
		cross, g = "", "''"
	}
	_, rows, _, err := queryAll(ctx, client.db, &osmiav1.QueryRequest{Sql: cross + "SELECT " + g + " AS tn, _state, _ordering_key FROM unsettled_events(" + t.Name + ")"})
	if err != nil {
		return r, err
	}
	for _, row := range rows {
		vs := row.GetValues()
		if len(vs) != 3 {
			return r, fmt.Errorf("a read of the unsettled events of %s returned a row of %d values", t.Name, len(vs))
		}
		tn := vs[0].GetStringValue()
		c := r.Unsettled[tn]
		switch vs[1].GetStringValue() {
		case workload.StatePending:
			c.Pending++
		case workload.StateInflight:
			c.Delivering++
		case workload.StateRetryWaiting:
			c.RetryWaiting++
		case workload.StateDeferred:
			c.Deferred++
		}
		if vs[1].GetStringValue() != workload.StatePending && !isNullProto(vs[2]) {
			c.BlockedKeys++
		}
		r.Unsettled[tn] = c
	}
	counts := "pending_count, delivering_count, retry_waiting_count, deferred_count, blocked_ordering_key_count"
	where := " WHERE " + t.View + "_name = '" + t.Name + "'"
	if !r.Global {
		r.Tenants = map[string]history.DeliveryCounts{}
		_, rows, _, err := queryAll(ctx, client.db, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT tenant, " + counts + " FROM system." + t.View + "_tenants" + where})
		if err != nil {
			return r, err
		}
		for _, row := range rows {
			vs := row.GetValues()
			if len(vs) != 6 {
				return r, fmt.Errorf("a read of system.%s_tenants returned a row of %d values", t.View, len(vs))
			}
			r.Tenants[vs[0].GetStringValue()] = countsOf(vs[1:])
		}
	}
	sql := "SELECT " + counts + ", worker_count"
	if t.Queue {
		sql += ", scheduled_event_count"
	}
	_, rows, _, err = queryAll(ctx, client.db, &osmiav1.QueryRequest{Sql: sql + " FROM system." + t.View + "_stats" + where})
	if err != nil {
		return r, err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) < 6 {
		return r, fmt.Errorf("a read of system.%s_stats of %s returned %d rows", t.View, t.Name, len(rows))
	}
	vs := rows[0].GetValues()
	r.Stats, r.Workers = countsOf(vs[:5]), vs[5].GetUint64Value()
	if t.Queue && len(vs) == 7 {
		r.Scheduled = vs[6].GetUint64Value()
	}
	return r, nil
}

// countsOf returns the counts of the values vs of the columns pending_count,
// delivering_count, retry_waiting_count, deferred_count, and
// blocked_ordering_key_count.
func countsOf(vs []*osmiav1.Value) history.DeliveryCounts {
	return history.DeliveryCounts{Pending: vs[0].GetUint64Value(), Delivering: vs[1].GetUint64Value(), RetryWaiting: vs[2].GetUint64Value(), Deferred: vs[3].GetUint64Value(), BlockedKeys: vs[4].GetUint64Value()}
}

// metricSample is a sample of a metric: its name, its labels, and its value.
type metricSample struct {
	name   string
	labels map[string]string
	value  float64
}

// serverMetrics are the samples of the metrics of a server.
type serverMetrics []metricSample

// readMetrics reads /metrics from addr, attaching auth's Bearer header when
// configured.
func readMetrics(ctx context.Context, addr string, auth authIdentity) (serverMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	auth.applyHeader(req.Header)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the metrics of the server answered %s", res.Status)
	}
	var out serverMetrics
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		s, ok := parseSample(line)
		if ok {
			out = append(out, s)
		}
	}
	return out, sc.Err()
}

// parseSample parses a line of the text format of the metrics: a name, its
// labels in braces, and a value.
func parseSample(line string) (metricSample, bool) {
	s := metricSample{labels: map[string]string{}}
	var rest string
	if i := strings.IndexByte(line, '{'); i >= 0 {
		j := strings.LastIndexByte(line, '}')
		if j < i {
			return s, false
		}
		s.name = line[:i]
		for part := range strings.SplitSeq(line[i+1:j], ",") {
			k, v, ok := strings.Cut(part, "=")
			if !ok {
				continue
			}
			s.labels[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"`)
		}
		rest = strings.TrimSpace(line[j+1:])
	} else {
		name, value, ok := strings.Cut(line, " ")
		if !ok {
			return s, false
		}
		s.name, rest = name, value
	}
	if f := strings.Fields(rest); len(f) > 0 {
		v, err := strconv.ParseFloat(f[0], 64)
		if err != nil {
			return s, false
		}
		s.value = v
		return s, true
	}
	return s, false
}

// sum returns the sum of the samples of the metric name whose labels have
// the values of want.
func (m serverMetrics) sum(name string, want map[string]string) float64 {
	var n float64
	for _, s := range m {
		if s.name != name {
			continue
		}
		match := true
		for k, v := range want {
			if s.labels[k] != v {
				match = false
				break
			}
		}
		if match {
			n += s.value
		}
	}
	return n
}

// delivery returns the counts of the metrics of the delivery of the Consumer
// or the Queue name, osmia_delivery_workers of it, and osmia_buffer_events
// of a Queue.
func (m serverMetrics) delivery(name string, queue bool) (history.DeliveryCounts, uint64, uint64) {
	kind := "CONSUMER"
	if queue {
		kind = "QUEUE"
	}
	obj := map[string]string{"object_type": kind, "schema_name": "public", "object_name": name}
	state := func(s string) uint64 {
		return uint64(m.sum("osmia_delivery_inflight_events", map[string]string{"object_type": kind, "schema_name": "public", "object_name": name, "state": s}))
	}
	c := history.DeliveryCounts{
		Pending: uint64(m.sum("osmia_delivery_pending_events", obj)), Delivering: state(workload.StateInflight), RetryWaiting: state(workload.StateRetryWaiting),
		Deferred: state(workload.StateDeferred), BlockedKeys: uint64(m.sum("osmia_delivery_blocked_ordering_keys", obj)),
	}
	var buffer uint64
	if queue {
		buffer = uint64(m.sum("osmia_buffer_events", obj))
	}
	return c, uint64(m.sum("osmia_delivery_workers", obj)), buffer
}

// server returns the gauges of the server as a whole.
func (m serverMetrics) server() history.ServerGauges {
	return history.ServerGauges{
		ConsumeStreams: m.sum("osmia_consume_streams_active", nil), Queries: m.sum("osmia_queries_active", nil),
		OldestSnapshotS: m.sum("osmia_snapshot_oldest_age_seconds", nil),
	}
}

// deliveryNames are the metrics whose samples change when an event of a
// Consumer or a Queue changes its state, or when a worker of one comes or
// goes.
var deliveryNames = []string{
	"osmia_delivery_pending_events", "osmia_delivery_inflight_events", "osmia_delivery_blocked_ordering_keys", "osmia_buffer_events",
	"osmia_delivered_events_total", "osmia_settled_events_total", "osmia_expired_deliveries_total", "osmia_dead_lettered_events_total",
	"osmia_redriven_events_total", "osmia_emitted_events_total", "osmia_delivery_workers",
}

// deliveryEqual reports whether the samples of deliveryNames of m and o are
// the same.
func (m serverMetrics) deliveryEqual(o serverMetrics) bool {
	pick := func(ms serverMetrics) []string {
		var out []string
		for _, s := range ms {
			if slices.Contains(deliveryNames, s.name) {
				out = append(out, fmt.Sprintf("%s%v=%v", s.name, sortedLabels(s.labels), s.value))
			}
		}
		slices.Sort(out)
		return out
	}
	return slices.Equal(pick(m), pick(o))
}

// sortedLabels returns the labels l as sorted pairs.
func sortedLabels(l map[string]string) []string {
	out := make([]string, 0, len(l))
	for k, v := range l {
		out = append(out, k+"="+v)
	}
	slices.Sort(out)
	return out
}
