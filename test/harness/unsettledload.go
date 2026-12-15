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

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
// event of ev_keep, which a batch of the history emits.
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

// The kinds of the records of the Consumers of the probes of the unsettled
// events.
const (
	ConsumeWalk      = "unsettled_walk"
	ConsumeRefusal   = "refusal"
	ConsumeReconcile = "unsettled_reconcile"
)

// The paths of the scan of unsettled_events().
const (
	PathOrderingKey   = "ORDERING_KEY"
	PathDeliveryState = "DELIVERY_STATE"
	PathEventSeq      = "EVENT_SEQ"
)

// The states of an unsettled event.
const (
	StatePending      = "PENDING"
	StateInflight     = "INFLIGHT"
	StateRetryWaiting = "RETRY_WAITING"
	StateDeferred     = "DEFERRED"
)

// WalkRecord is a read of the unsettled events of a Consumer or a Queue: its
// target, the tenant ref of its request, or "" for none, its method, and
// what each path read. Start is the number of the events of the history
// when the read started, and the record of the Consumers holds it where it
// ended. A read whose outcome is not OK has the reason of its error.
type WalkRecord struct {
	Start   int        `json:"start"`
	Target  string     `json:"target"`
	Tenant  string     `json:"tenant,omitempty"`
	Method  string     `json:"method"`
	Outcome Outcome    `json:"outcome"`
	Reason  string     `json:"reason,omitempty"`
	Code    string     `json:"code,omitempty"`
	Paths   []WalkPath `json:"paths,omitempty"`
	// Links holds the rows of the table of the link that a read_only
	// Transaction read on its snapshot, by their key: the value of w, or nil
	// for no row.
	Links map[int64]*string `json:"links,omitempty"`
}

// WalkPath is what one path of a read returned: its key, the ordering key of
// ORDERING_KEY, the number of its pages, and its rows in their order.
// Truncated says that the read stopped before the last page.
type WalkPath struct {
	Path      string         `json:"path"`
	Key       string         `json:"key,omitempty"`
	Pages     int            `json:"pages"`
	Truncated bool           `json:"truncated,omitzero"`
	Rows      []UnsettledRow `json:"rows"`
}

// UnsettledRow is a row of unsettled_events(). Due is _due_at in
// microseconds since the Unix epoch, or nil for NULL, and Delivered says
// that _delivered_at is not NULL. Visible is _visible_at <= NOW(). LK is
// the column lk, and LinkW the column w of the row of the table of the link
// that its link names, for a target whose events have the link; HasLink
// says that the read has them.
type UnsettledRow struct {
	Seq          uint64  `json:"seq"`
	State        string  `json:"state"`
	Key          *string `json:"key,omitempty"`
	Delivered    bool    `json:"delivered,omitzero"`
	Due          *int64  `json:"due,omitempty"`
	DeliverCount uint64  `json:"deliver_count,omitzero"`
	DeferCount   uint64  `json:"defer_count,omitzero"`
	RedriveCount uint64  `json:"redrive_count,omitzero"`
	Visible      bool    `json:"visible"`
	HasLink      bool    `json:"has_link,omitzero"`
	LK           *int64  `json:"lk,omitempty"`
	LinkW        *string `json:"link_w,omitempty"`
}

// unsettledTarget is a Consumer or a Queue whose unsettled events the probes
// read: its name, the tenant type of its events, or "" for a target
// without TENANT KEY, whether it is a Queue, and the table of the link el
// of its events and the key of that table, or "" for no link. Each table of
// a link has the column w. A Queue has the limits of its events in process,
// of its deliveries, and of its DEFERs, which no ALTER changes.
type unsettledTarget struct {
	name, tenantType string
	queue            bool
	linkTable        string
	linkKey          string
	maxInflight      uint64
	maxDeliver       uint64
	maxDefer         uint64
	// view names the system views of its kind: consumer or queue.
	view string
}

// walkTargets are the targets of the reads while the load runs, and
// reconcileTargets those of the reads after it.
var (
	walkTargets = []unsettledTarget{
		{name: queueName, tenantType: tenantTypeName, queue: true, linkTable: apTable, linkKey: "id", maxInflight: 3, maxDeliver: 3, maxDefer: 2, view: "queue"},
		{name: gqueueName, queue: true, maxInflight: 4, maxDeliver: 3, maxDefer: 2, view: "queue"},
		{name: cwFanName, tenantType: tenantTypeName, linkTable: apTable, linkKey: "id", view: "consumer"},
		{name: cwWorkName, tenantType: tenantTypeName, view: "consumer"},
		{name: tpqQueue, queue: true, linkTable: shCfgTable, linkKey: "k", maxInflight: 2, maxDeliver: 3, maxDefer: 2, view: "queue"},
	}
	reconcileTargets = slices.Concat(walkTargets, []unsettledTarget{
		{name: cwIdleName, tenantType: tenantTypeName, view: "consumer"},
		{name: orgQueueName, tenantType: "h_org", queue: true, maxInflight: 2, maxDeliver: 3, maxDefer: 2, view: "queue"},
		{name: capQueue, tenantType: tenantTypeName, queue: true, maxInflight: 2, maxDeliver: 3, maxDefer: 2, view: "queue"},
	})
)

// unsettledTargetOf returns the target of the probes with the name name.
func unsettledTargetOf(name string) (unsettledTarget, bool) {
	i := slices.IndexFunc(reconcileTargets, func(t unsettledTarget) bool { return t.name == name })
	if i < 0 {
		return unsettledTarget{}, false
	}
	return reconcileTargets[i], true
}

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
func walkSQL(t unsettledTarget, path string) string {
	cols := unsettledColumns
	if t.linkTable != "" {
		cols += ", lk, u.el.w AS lw"
	}
	from := "SELECT " + cols + " FROM unsettled_events(" + t.name + ") AS u"
	switch path {
	case PathOrderingKey:
		return from + " WHERE _ordering_key = $p1 ORDER BY _seq"
	case PathDeliveryState:
		return from + " WHERE _state != 'PENDING' ORDER BY _due_at"
	}
	return from + " ORDER BY _seq"
}

// walkTenant returns the tenant ref of the reads of the target t: the first
// tenant of the load, or "" for a target without TENANT KEY.
func walkTenant(t unsettledTarget) string {
	if t.tenantType == "" {
		return ""
	}
	return firstTenant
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
	methods := []string{MethodQuery, MethodExecuteTx, MethodTransaction}
	linked := slices.DeleteFunc(slices.Clone(walkTargets), func(t unsettledTarget) bool { return t.linkTable == "" })
	for round := range unsettledRounds {
		method := methods[round%len(methods)]
		t := walkTargets[cw.rng.IntN(len(walkTargets))]
		switch {
		case round == len(methods)-1:
			// The first read_only Transaction reads ev_tpq, which keeps the
			// event of emitLinked: no worker takes it.
			t, _ = unsettledTargetOf(tpqQueue)
		case method == MethodTransaction:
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
			if next == len(steps) && (staleLeft == 0 || staleWaits) && round >= len(walkTargets)*len(methods) {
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
	st := Step{SQL: "EMIT INTO " + tpqQueue + " (t, type, payload, lk) VALUES ($p1, $p2, $p3, 1)", Params: []Value{Int64Value(7), StringValue(cwJobType), BytesValue([]byte(eventTag(cw.markers, 0)))}}
	op := txOp{method: MethodExecuteTx, steps: []Step{st, markerStep(cw.markers)}}
	_, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
	return err
}

// unsettledWalk reads the unsettled events of t with the method method, and
// records the read. It returns whether the server answered. It returns an
// error when the client cannot read the answer of the server as an answer
// of the read: the server answered out of its protocol, or the harness
// failed.
func (cw *consumerWorker) unsettledWalk(ctx context.Context, t unsettledTarget, method string) (bool, error) {
	tn := walkTenant(t)
	wr := &WalkRecord{Start: cw.rec.position(), Target: t.name, Tenant: tn, Method: method, Outcome: OK}
	var err error
	switch method {
	case MethodQuery:
		path := []string{PathOrderingKey, PathDeliveryState, PathEventSeq}[cw.rng.IntN(3)]
		var p WalkPath
		p, err = cw.queryPath(ctx, t, tn, path, walkOrderingKeys[cw.rng.IntN(len(walkOrderingKeys))])
		wr.Paths = []WalkPath{p}
	case MethodExecuteTx:
		wr.Paths, err = cw.batchPaths(ctx, t, tn, walkOrderingKeys[cw.rng.IntN(len(walkOrderingKeys))])
	default:
		wr.Paths, wr.Links, err = cw.transactionPaths(ctx, t, tn)
	}
	if err != nil {
		var oerr error
		wr.Outcome, wr.Code, wr.Reason, oerr = walkOutcome(err)
		if oerr != nil {
			return false, fmt.Errorf("read unsettled_events(%s) with %s: %w", t.name, method, oerr)
		}
	}
	cw.rec.consume(ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: ConsumeWalk, Consumer: t.name, Walk: wr})
	return wr.Outcome != Unknown || !noAnswer(wr.Reason), nil
}

// walkOutcome returns the outcome of a read of unsettled_events() that
// ended with the error err, and the code and the reason of the error. A
// read fails with INVALID_REQUEST only when the server refuses a read that
// it serves, which checkWalk reports. walkOutcome returns err itself when
// it is not an error of a request: the client read an answer that does not
// fit the read.
func walkOutcome(err error) (o Outcome, code, reason string, _ error) {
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
			return Fail, ce.Code().String(), r, nil
		}
	}
	return outcomeOf(err)
}

// queryPath reads the path path of t with Query, page by page, with the
// tenant ref tn, and the ordering key key for ORDERING_KEY.
func (cw *consumerWorker) queryPath(ctx context.Context, t unsettledTarget, tn, path, key string) (WalkPath, error) {
	p := WalkPath{Path: path}
	var params []Value
	if path == PathOrderingKey {
		p.Key, params = key, []Value{StringValue(key)}
	}
	pm, err := protoParams(params)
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
		cols, rows, next, err := queryAll(ctx, cw.client.db, &osmiav1.QueryRequest{Sql: walkSQL(t, path), Params: pm, Tenant: requestTenant(tn), PageSize: size, PageToken: token})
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
func (cw *consumerWorker) batchPaths(ctx context.Context, t unsettledTarget, tn, key string) ([]WalkPath, error) {
	paths := []WalkPath{{Path: PathEventSeq}, {Path: PathDeliveryState}, {Path: PathOrderingKey, Key: key}}
	var steps []*osmiav1.SqlStep
	for _, p := range paths {
		st := Step{SQL: walkSQL(t, p.Path)}
		if p.Path == PathOrderingKey {
			st.Params = []Value{StringValue(key)}
		}
		ps, err := protoStep(st)
		if err != nil {
			return nil, err
		}
		steps = append(steps, ps)
	}
	res, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: requestTenant(tn), Steps: steps, ReadOnly: true})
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
func (cw *consumerWorker) transactionPaths(ctx context.Context, t unsettledTarget, tn string) (_ []WalkPath, _ map[int64]*string, err error) {
	stream, err := cw.client.db.Transaction(ctx)
	if err != nil {
		return nil, nil, err
	}
	// clean says that the stream ended with no error after RollbackTx, so
	// that its close does not fail.
	clean := false
	defer func() {
		if cerr := stream.Close(); err == nil && clean && cerr != nil && !errors.Is(cerr, io.EOF) {
			err = cerr
		}
	}()
	ts := txStream{stream: stream}
	res, end, err := ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tenant: requestTenant(tn), ReadOnly: true}}})
	switch {
	case err != nil:
		return nil, nil, err
	case end || res.GetBegun() == nil:
		return nil, nil, outOfOrder("BeginTx", "begun", res)
	}
	size := uint32(2 + cw.rng.IntN(3))
	page := func(st Step) (walkPage, error) {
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
	walk := func(path, key string) (WalkPath, error) {
		p := WalkPath{Path: path, Key: key}
		st := Step{SQL: walkSQL(t, path), PageSize: size}
		if path == PathOrderingKey {
			st.Params = []Value{StringValue(key)}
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
	all, err := walk(PathEventSeq, "")
	if err != nil {
		return nil, nil, err
	}
	key := walkOrderingKeys[cw.rng.IntN(len(walkOrderingKeys))]
	if i := slices.IndexFunc(all.Rows, func(r UnsettledRow) bool { return r.Key != nil && r.State != StatePending }); i >= 0 {
		key = *all.Rows[i].Key
	} else if i := slices.IndexFunc(all.Rows, func(r UnsettledRow) bool { return r.Key != nil }); i >= 0 {
		key = *all.Rows[i].Key
	}
	paths := []WalkPath{all}
	for _, path := range []string{PathDeliveryState, PathOrderingKey} {
		p, err := walk(path, key)
		if err != nil {
			return nil, nil, err
		}
		paths = append(paths, p)
	}
	var links map[int64]*string
	if t.linkTable != "" {
		links = map[int64]*string{}
		for _, r := range all.Rows {
			if r.LK == nil || len(links) >= walkLinks {
				continue
			}
			if _, ok := links[*r.LK]; ok {
				continue
			}
			got, err := page(Step{SQL: "SELECT w FROM " + t.linkTable + " WHERE " + t.linkKey + " = $p1", Params: []Value{Int64Value(*r.LK)}})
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
	defer func() {
		if cerr := in.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()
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
func unsettledRows(cols []string, rows []*osmiav1.Row) ([]UnsettledRow, error) {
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
	out := make([]UnsettledRow, 0, len(rows))
	for _, row := range rows {
		vs := row.GetValues()
		if len(vs) != len(cols) {
			return nil, fmt.Errorf("a row of a read of unsettled_events() has %d values, and the read %d columns", len(vs), len(cols))
		}
		get := func(name string) *osmiav1.Value { return vs[at[name]] }
		r := UnsettledRow{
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

// The requests of the probes of the refusals, refusalSteps and
// refuseStaleExtend, which name their scenes. Each fails with its reason.
const (
	RefusalUnsettledInBatch       = "refused_unsettled_events_in_write_batch"
	RefusalUnsettledInTransaction = "refused_unsettled_events_in_write_transaction"
	RefusalBareQueue              = "refused_bare_from_queue"
	RefusalBareConsumer           = "refused_bare_from_consumer"
	RefusalExtendSQL              = "refused_extend_on_in_sql"
	RefusalDropStreamType         = "refused_drop_type_of_stream"
	RefusalDropQueueType          = "refused_drop_type_of_queue"
	RefusalEmitNotNull            = "refused_emit_not_null"
	RefusalEmitCheck              = "refused_emit_check"
	RefusalEmitTenant             = "refused_emit_tenant_mismatch"
	RefusalEmitVisible            = "refused_emit_visible_after_365_days"
	RefusalDLQNotNull             = "refused_dlq_insert_not_null"
	RefusalDLQCheck               = "refused_dlq_insert_check"
	RefusalDLQTenant              = "refused_dlq_insert_tenant_mismatch"
	RefusalDLQReason              = "refused_dlq_insert_invalid_reason"
	RefusalExtendStale            = "refused_extend_of_acked_delivery"
	RefusalExtendTenant           = "refused_extend_of_another_tenant"
	RefusalExtendTarget           = "refused_extend_of_scheduled_as_delivery"
)

// RefusalSceneNames are the requests of the probes of the refusals, each a
// scene when the server answered as the request says.
var RefusalSceneNames = []string{
	RefusalUnsettledInBatch, RefusalUnsettledInTransaction, RefusalBareQueue, RefusalBareConsumer, RefusalExtendSQL,
	RefusalDropStreamType, RefusalDropQueueType, RefusalEmitNotNull, RefusalEmitCheck, RefusalEmitTenant, RefusalEmitVisible,
	RefusalDLQNotNull, RefusalDLQCheck, RefusalDLQTenant, RefusalDLQReason,
	RefusalExtendStale, RefusalExtendTenant, RefusalExtendTarget,
}

// refusalInvariant is the invariant that a request of the probes checks
// when the server does not answer as it says.
var refusalInvariant = map[string]string{
	RefusalUnsettledInBatch: "TX-3", RefusalUnsettledInTransaction: "TX-3", RefusalBareQueue: "TX-3", RefusalBareConsumer: "TX-3",
	RefusalExtendSQL: "TX-2", RefusalDropStreamType: "TX-5", RefusalDropQueueType: "TX-5",
	RefusalEmitNotNull: "TX-5", RefusalEmitCheck: "TX-5", RefusalEmitTenant: "TN-1", RefusalEmitVisible: "EV-5",
	RefusalDLQNotNull: "TX-5", RefusalDLQCheck: "TX-5", RefusalDLQTenant: "TN-1", RefusalDLQReason: "TX-5",
	RefusalExtendStale: "EV-4", RefusalExtendTenant: "TN-1", RefusalExtendTarget: "EV-4",
	RefusalScheduleEmit: "CR-1", RefusalScheduleCancel: "CR-1", RefusalScheduleRead: "TX-3",
	RefusalScheduleTriggerTenant: "TN-1", RefusalScheduleTriggerNull: "CR-1",
}

// refusalTries is the most sends of a request of the probes whose answer
// says nothing of its rule (probeOutcome).
const refusalTries = 3

// The objects that only the probes use: the tenant type tpsType, which only
// the Stream tpsStream uses, for its TENANT KEY, and tpqType, which only the
// Queue tpqQueue uses, for a column of its events. tpqQueue has no TENANT
// KEY, the columns type and payload, which the checks read (eventColumns),
// and a link to sh_cfg. No worker takes its events.
const (
	tpsType   = "h_tps"
	tpsStream = "ev_tps"
	tpqType   = "h_tpq"
	tpqQueue  = "ev_tpq"
)

// typeProbeObjects are the Stream and the Queue of the probes of DROP
// TYPE, which no request emits to.
var typeProbeObjects = []streamSpec{
	{name: tpsStream, shape: eventShape{cols: "(g " + tpsType + ", n INT64) TENANT KEY (g)", names: []string{"g", "n"}, tenantType: tpsType}},
	{name: tpqQueue, shape: eventShape{cols: "(t " + tpqType + ", type STRING, payload BYTES, lk Nullable(INT64), LINK el (lk) TO " + shCfgTable + ")", names: []string{"t", "type", "payload", "lk"}}, queue: true, settings: "max_inflight = 2, " + queueSettings, qdef: queueDef(0, 2, 0)},
}

// unsettledCreateSteps returns the statements of the setup that create the
// tenant types, the Stream, and the Queue of the probes of DROP TYPE.
func unsettledCreateSteps() []Step {
	out := []Step{{SQL: "CREATE TENANT TYPE " + tpsType + " AS STRING"}, {SQL: "CREATE TENANT TYPE " + tpqType + " AS INT64"}}
	for _, s := range typeProbeObjects {
		out = append(out, Step{SQL: s.create()})
	}
	return out
}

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
	tn := firstTenant
	invalid, notNull, check := reasons.InvalidRequest.Reason(), reasons.NotNullViolation.Reason(), reasons.CheckViolation.Reason()
	mismatch, invalidValue := reasons.TenantMismatch.Reason(), reasons.InvalidValue.Reason()
	pad := func() Value {
		cw.markers++
		return BytesValue([]byte(eventTag(cw.markers, 0)))
	}
	batch := func(step string, want, typ, name string, st func() Step) refusalStep {
		return func(ctx context.Context) (bool, error) {
			return cw.refuseBatch(ctx, step, tn, st(), want, typ, name)
		}
	}
	ddl := func(step, sql, name string) refusalStep {
		return func(ctx context.Context) (bool, error) {
			_, err := cw.client.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{Statements: []*osmiav1.SqlStep{{Sql: sql}}})
			return cw.recordRefusal(step, reasons.DependentsExist.Reason(), "COLUMN", name, err, true)
		}
	}
	var sched scheduledProbe
	return []refusalStep{
		batch(RefusalUnsettledInBatch, invalid, "", "", func() Step {
			return Step{SQL: "SELECT count(*) FROM unsettled_events(" + queueName + ")"}
		}),
		func(ctx context.Context) (bool, error) { return cw.refuseInTransaction(ctx, tn) },
		func(ctx context.Context) (bool, error) {
			return cw.refuseQuery(ctx, RefusalBareQueue, tn, "SELECT _seq FROM "+queueName, "QUEUE", publicName(queueName))
		},
		func(ctx context.Context) (bool, error) {
			return cw.refuseQuery(ctx, RefusalBareConsumer, tn, "SELECT _seq FROM "+cwFanName, "CONSUMER", publicName(cwFanName))
		},
		batch(RefusalExtendSQL, invalid, "", "", func() Step {
			return Step{SQL: "EXTEND ON " + queueName + " DELIVERY 'r'"}
		}),
		ddl(RefusalDropStreamType, "DROP TYPE "+tpsType, publicName(tpsStream)+".g"),
		ddl(RefusalDropQueueType, "DROP TYPE "+tpqType, publicName(tpqQueue)+".t"),
		batch(RefusalEmitNotNull, notNull, "QUEUE", publicName(queueName), func() Step {
			return Step{SQL: "EMIT INTO " + queueName + " (payload) VALUES ($p1)", Params: []Value{pad()}}
		}),
		batch(RefusalEmitCheck, check, "QUEUE", publicName(queueName), func() Step {
			return Step{SQL: "EMIT INTO " + queueName + " (type, payload, n) VALUES ($p1, $p2, -1)", Params: []Value{StringValue(cwJobType), pad()}}
		}),
		batch(RefusalEmitTenant, mismatch, "", "", func() Step {
			return Step{SQL: "EMIT INTO " + queueName + " (g, type, payload) VALUES ($p1, $p2, $p3)", Params: []Value{StringValue(otherTenant), StringValue(cwJobType), pad()}}
		}),
		batch(RefusalEmitVisible, invalidValue, "", "", func() Step {
			return Step{SQL: "EMIT INTO " + queueName + " (type, payload) VALUES ($p1, $p2) VISIBLE AFTER INTERVAL '366 days'", Params: []Value{StringValue(cwJobType), pad()}}
		}),
		batch(RefusalDLQNotNull, notNull, "QUEUE", publicName(queueName), func() Step {
			return Step{SQL: "INSERT INTO dead_letters(" + queueName + ") (payload) VALUES ($p1)", Params: []Value{pad()}}
		}),
		batch(RefusalDLQCheck, check, "CONSUMER", publicName(cwFanName), func() Step {
			return Step{SQL: "INSERT INTO dead_letters(" + cwFanName + ") (type, payload, n) VALUES ($p1, $p2, -1)", Params: []Value{StringValue(cwJobType), pad()}}
		}),
		batch(RefusalDLQTenant, mismatch, "", "", func() Step {
			return Step{SQL: "INSERT INTO dead_letters(" + cwFanName + ") (g, type, payload) VALUES ($p1, $p2, $p3)", Params: []Value{StringValue(otherTenant), StringValue(cwJobType), pad()}}
		}),
		batch(RefusalDLQReason, invalidValue, "", "", func() Step {
			return Step{SQL: "INSERT INTO dead_letters(" + queueName + ") (type, payload, _dead_letter_reason) VALUES ($p1, $p2, 'EXPIRED')", Params: []Value{StringValue(cwJobType), pad()}}
		}),
		func(ctx context.Context) (bool, error) { return cw.scheduleForExtend(ctx, tn, &sched) },
		func(ctx context.Context) (bool, error) {
			return cw.refuseExtend(ctx, RefusalExtendTenant, &sched, Settlement{Action: SettleExtendScheduled, Target: keepStream, Tenant: otherTenant}, mismatch)
		},
		func(ctx context.Context) (bool, error) {
			return cw.refuseExtend(ctx, RefusalExtendTarget, &sched, Settlement{Action: SettleExtend, Target: queueName, Tenant: tn}, reasons.ReceiptInvalid.Reason())
		},
	}
}

// recordRefusal records the answer of the request of the step step, which
// fails with the reason want, and with the objectType typ and the objectName
// name in its metadata, unless typ is "". It returns whether the answer says
// whether the rule holds.
func (cw *consumerWorker) recordRefusal(step, want, typ, name string, sendErr error, batch bool) (bool, error) {
	rec := &ProbeRecord{Step: step, Want: want, WantType: typ, WantName: name, Outcome: OK}
	if ce, ok := errors.AsType[*connect.Error](sendErr); ok && ce.IsRemote() {
		rec.Outcome = Fail
		for _, d := range ce.Details() {
			m, derr := connectproto.UnmarshalErrorDetail(d)
			if derr != nil {
				return false, derr
			}
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				rec.Reason, rec.ObjectType, rec.ObjectName = info.GetReason(), info.GetMetadata()["objectType"], info.GetMetadata()["objectName"]
			}
		}
	}
	if sendErr != nil {
		rec.Outcome = probeOutcome(Fail, rec.Reason, batch)
	}
	cw.rec.consume(ConsumeRecord{Worker: cw.w, Life: cw.life, Kind: ConsumeRefusal, Consumer: cw.consumer, Probe: rec})
	return rec.Outcome != Unknown, nil
}

// refuseBatch sends the statement st in a batch of the tenant ref tn, with
// the next marker of the worker, and records its answer as the step step.
// The batch is not in the history: when it commits, the checks find a
// marker that no request of the history inserts.
func (cw *consumerWorker) refuseBatch(ctx context.Context, step, tn string, st Step, want, typ, name string) (bool, error) {
	cw.markers++
	var steps []*osmiav1.SqlStep
	for _, s := range []Step{st, markerStepIn(tn, cw.markers)} {
		p, err := protoStep(s)
		if err != nil {
			return false, err
		}
		steps = append(steps, p)
	}
	_, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: requestTenant(tn), Steps: steps})
	return cw.recordRefusal(step, want, typ, name, err, true)
}

// refuseQuery sends the Query sql of the tenant ref tn, which fails with
// INVALID_REQUEST and the object typ and name, and records its answer as
// the step step.
func (cw *consumerWorker) refuseQuery(ctx context.Context, step, tn, sql, typ, name string) (bool, error) {
	_, _, _, err := queryAll(ctx, cw.client.db, &osmiav1.QueryRequest{Sql: sql, Tenant: requestTenant(tn)})
	return cw.recordRefusal(step, reasons.InvalidRequest.Reason(), typ, name, err, false)
}

// refuseInTransaction reads unsettled_events() in a Transaction of the
// tenant ref tn that may write, which fails with INVALID_REQUEST, and
// records the answer. The Transaction commits nothing. An error that
// ended the stream is the answer, so the close of the stream fails the
// probe only after a RollbackTx that ended the stream with no error.
func (cw *consumerWorker) refuseInTransaction(ctx context.Context, tn string) (_ bool, err error) {
	stream, err := cw.client.db.Transaction(ctx)
	if err != nil {
		return cw.recordRefusal(RefusalUnsettledInTransaction, reasons.InvalidRequest.Reason(), "", "", err, false)
	}
	// clean says that the stream ended with no error after RollbackTx, so
	// that its close does not fail.
	clean := false
	defer func() {
		if cerr := stream.Close(); err == nil && clean && cerr != nil && !errors.Is(cerr, io.EOF) {
			err = cerr
		}
	}()
	ts := txStream{stream: stream}
	res, end, err := ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tenant: requestTenant(tn)}}})
	switch {
	case err != nil:
		return cw.recordRefusal(RefusalUnsettledInTransaction, reasons.InvalidRequest.Reason(), "", "", err, false)
	case end || res.GetBegun() == nil:
		return false, outOfOrder("BeginTx", "begun", res)
	}
	ps, err := protoStep(Step{SQL: "SELECT count(*) FROM unsettled_events(" + cwFanName + ")"})
	if err != nil {
		return false, err
	}
	res, end, err = ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: ps}})
	if err == nil && !end && res.GetStep() != nil {
		// The read succeeded: the Transaction ends without a commit.
		res, end, err = ts.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}})
		switch {
		case err != nil:
			return cw.recordRefusal(RefusalUnsettledInTransaction, reasons.InvalidRequest.Reason(), "", "", err, false)
		case !end:
			return false, outOfOrder("RollbackTx", "the end of the stream", res)
		}
		clean = true
		return cw.recordRefusal(RefusalUnsettledInTransaction, reasons.InvalidRequest.Reason(), "", "", nil, false)
	}
	if err == nil {
		return false, outOfOrder("a statement", "its result or an error", res)
	}
	return cw.recordRefusal(RefusalUnsettledInTransaction, reasons.InvalidRequest.Reason(), "", "", err, false)
}

// refuseStaleExtend extends a delivery that a worker of the Consumers ACKed
// with a lone ACK that succeeded, which fails with RECEIPT_INVALID, and
// records the answer. It returns whether it sent the Extend, and whether
// the answer says whether the rule holds. It sends nothing while no such
// ACK is in the record of the Consumers.
func (cw *consumerWorker) refuseStaleExtend(ctx context.Context) (sent, done bool, err error) {
	var acked *Settlement
	for _, rc := range cw.rec.consumeHistory() {
		s := rc.Settle
		if rc.Kind != ConsumeSettle || s == nil || s.Outcome != OK || len(s.Actions) != 1 || len(s.Reasons) != 1 || s.Reasons[0] != "" || s.Actions[0].Action != SettleAck {
			continue
		}
		a := s.Actions[0]
		acked = &a
		break
	}
	if acked == nil {
		return false, false, nil
	}
	serr := sendSettlement(ctx, cw.client.db, Settlement{Receipt: acked.Receipt, Action: SettleExtend, Target: acked.Target, Tenant: acked.Tenant})
	done, err = cw.recordRefusal(RefusalExtendStale, reasons.ReceiptInvalid.Reason(), "", "", serr, false)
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
	st := Step{SQL: "EMIT INTO " + keepStream + " (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3 RETURNING _receipt", Params: []Value{StringValue(cwJobType), BytesValue([]byte(eventTag(cw.markers, 0))), periodValue(24 * time.Hour)}}
	op := txOp{method: MethodExecuteTx, tenant: tn, steps: []Step{st, markerStepIn(tn, cw.markers)}}
	o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, op, cw.rec)
	if err != nil || o != OK {
		return true, err
	}
	if r, ok := firstReceipt(res.Results[:1]); ok {
		sched.receipt = r
	}
	return true, nil
}

// refuseExtend sends the Extend s of the receipt of the scheduled event of
// sched, which fails with the reason want, and records the answer as the
// step step. It sends nothing when the EMIT of the event did not succeed.
func (cw *consumerWorker) refuseExtend(ctx context.Context, step string, sched *scheduledProbe, s Settlement, want string) (bool, error) {
	if sched.receipt == "" {
		return true, nil
	}
	s.Receipt = sched.receipt
	err := sendSettlement(ctx, cw.client.db, s)
	return cw.recordRefusal(step, want, "", "", err, false)
}

// ReconcileRecord is a read of the counts of the unsettled events of a
// Consumer or a Queue after the load (reconcileUnsettled): by tenant, from
// unsettled_events() and from the system view of the tenants, and in all,
// from the system view of the stats and from the metrics of the server.
// The key of a tenant is its tenant ID, or "" for a target without TENANT
// KEY, which no view of the tenants has.
type ReconcileRecord struct {
	Target    string                    `json:"target"`
	Queue     bool                      `json:"queue,omitzero"`
	Global    bool                      `json:"global,omitzero"`
	Unsettled map[string]DeliveryCounts `json:"unsettled"`
	Tenants   map[string]DeliveryCounts `json:"tenants,omitempty"`
	Stats     DeliveryCounts            `json:"stats"`
	Metrics   DeliveryCounts            `json:"metrics"`
	// Workers is worker_count of the view of the stats, and MetricWorkers
	// osmia_delivery_workers.
	Workers       uint64 `json:"workers"`
	MetricWorkers uint64 `json:"metric_workers"`
	// Scheduled is scheduled_event_count of a Queue, and Buffer
	// osmia_buffer_events of a Queue.
	Scheduled uint64 `json:"scheduled,omitzero"`
	Buffer    uint64 `json:"buffer,omitzero"`
	// Server holds the metrics of the server as a whole: the streams of
	// Consume, the running Queries and transactions, and the age of the
	// oldest snapshot.
	Server ServerGauges `json:"server"`
	// Quiet says that the metrics of the deliveries were the same before
	// and after the reads, so that no event changed its state between them.
	Quiet bool `json:"quiet,omitzero"`
}

// DeliveryCounts are the counts of the unsettled events of a Consumer or a
// Queue: by state, and the ordering keys that the events in process hold.
type DeliveryCounts struct {
	Pending      uint64 `json:"pending"`
	Delivering   uint64 `json:"delivering"`
	RetryWaiting uint64 `json:"retry_waiting"`
	Deferred     uint64 `json:"deferred"`
	BlockedKeys  uint64 `json:"blocked_keys"`
}

// add adds the counts of o to d.
func (d *DeliveryCounts) add(o DeliveryCounts) {
	d.Pending += o.Pending
	d.Delivering += o.Delivering
	d.RetryWaiting += o.RetryWaiting
	d.Deferred += o.Deferred
	d.BlockedKeys += o.BlockedKeys
}

// total returns the number of the unsettled events of d.
func (d DeliveryCounts) total() uint64 { return d.Pending + d.Delivering + d.RetryWaiting + d.Deferred }

// ServerGauges are the gauges of the server as a whole that a server with
// no client open holds at 0.
type ServerGauges struct {
	ConsumeStreams  float64 `json:"consume_streams"`
	Queries         float64 `json:"queries"`
	OldestSnapshotS float64 `json:"oldest_snapshot_s"`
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
func reconcileUnsettled(ctx context.Context, addr string, life, w int, rec *recorder) error {
	client, err := newServerClient(addr, EntryGRPC)
	if err != nil {
		return err
	}
	defer client.close()
	var last []ReconcileRecord
	for range reconcileReads {
		before, err := readMetrics(ctx, addr)
		if err != nil {
			return nil
		}
		var got []ReconcileRecord
		for _, t := range reconcileTargets {
			r, err := readReconcile(ctx, client, t)
			if err != nil {
				return nil
			}
			got = append(got, r)
		}
		after, err := readMetrics(ctx, addr)
		if err != nil {
			return nil
		}
		server := after.server()
		if server == (ServerGauges{}) {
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
		rec.consume(ConsumeRecord{Worker: w, Life: life, Kind: ConsumeReconcile, Consumer: last[i].Target, Reconcile: &last[i]})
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
func reconcileSettled(got []ReconcileRecord) bool {
	return !slices.ContainsFunc(got, func(r ReconcileRecord) bool {
		return !r.Quiet || r.Server != (ServerGauges{}) || r.Workers != 0 || r.MetricWorkers != 0
	})
}

// readReconcile reads the counts of the target t through the client.
func readReconcile(ctx context.Context, client *serverClient, t unsettledTarget) (ReconcileRecord, error) {
	r := ReconcileRecord{Target: t.name, Queue: t.queue, Global: t.tenantType == "", Unsettled: map[string]DeliveryCounts{}}
	cross, g := "CROSS TENANT ", "g"
	if r.Global {
		cross, g = "", "''"
	}
	_, rows, _, err := queryAll(ctx, client.db, &osmiav1.QueryRequest{Sql: cross + "SELECT " + g + " AS tn, _state, _ordering_key FROM unsettled_events(" + t.name + ")"})
	if err != nil {
		return r, err
	}
	for _, row := range rows {
		vs := row.GetValues()
		if len(vs) != 3 {
			return r, fmt.Errorf("a read of the unsettled events of %s returned a row of %d values", t.name, len(vs))
		}
		tn := vs[0].GetStringValue()
		c := r.Unsettled[tn]
		switch vs[1].GetStringValue() {
		case StatePending:
			c.Pending++
		case StateInflight:
			c.Delivering++
		case StateRetryWaiting:
			c.RetryWaiting++
		case StateDeferred:
			c.Deferred++
		}
		if vs[1].GetStringValue() != StatePending && !isNullProto(vs[2]) {
			c.BlockedKeys++
		}
		r.Unsettled[tn] = c
	}
	counts := "pending_count, delivering_count, retry_waiting_count, deferred_count, blocked_ordering_key_count"
	where := " WHERE " + t.view + "_name = '" + t.name + "'"
	if !r.Global {
		r.Tenants = map[string]DeliveryCounts{}
		_, rows, _, err := queryAll(ctx, client.db, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT tenant, " + counts + " FROM system." + t.view + "_tenants" + where})
		if err != nil {
			return r, err
		}
		for _, row := range rows {
			vs := row.GetValues()
			if len(vs) != 6 {
				return r, fmt.Errorf("a read of system.%s_tenants returned a row of %d values", t.view, len(vs))
			}
			r.Tenants[vs[0].GetStringValue()] = countsOf(vs[1:])
		}
	}
	sql := "SELECT " + counts + ", worker_count"
	if t.queue {
		sql += ", scheduled_event_count"
	}
	_, rows, _, err = queryAll(ctx, client.db, &osmiav1.QueryRequest{Sql: sql + " FROM system." + t.view + "_stats" + where})
	if err != nil {
		return r, err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) < 6 {
		return r, fmt.Errorf("a read of system.%s_stats of %s returned %d rows", t.view, t.name, len(rows))
	}
	vs := rows[0].GetValues()
	r.Stats, r.Workers = countsOf(vs[:5]), vs[5].GetUint64Value()
	if t.queue && len(vs) == 7 {
		r.Scheduled = vs[6].GetUint64Value()
	}
	return r, nil
}

// countsOf returns the counts of the values vs of the columns pending_count,
// delivering_count, retry_waiting_count, deferred_count, and
// blocked_ordering_key_count.
func countsOf(vs []*osmiav1.Value) DeliveryCounts {
	return DeliveryCounts{Pending: vs[0].GetUint64Value(), Delivering: vs[1].GetUint64Value(), RetryWaiting: vs[2].GetUint64Value(), Deferred: vs[3].GetUint64Value(), BlockedKeys: vs[4].GetUint64Value()}
}

// metricSample is a sample of a metric: its name, its labels, and its value.
type metricSample struct {
	name   string
	labels map[string]string
	value  float64
}

// serverMetrics are the samples of the metrics of a server.
type serverMetrics []metricSample

// readMetrics reads the metrics of the server at addr.
func readMetrics(ctx context.Context, addr string) (serverMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		return nil, err
	}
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
func (m serverMetrics) delivery(name string, queue bool) (DeliveryCounts, uint64, uint64) {
	kind := "CONSUMER"
	if queue {
		kind = "QUEUE"
	}
	obj := map[string]string{"object_type": kind, "schema_name": "public", "object_name": name}
	state := func(s string) uint64 {
		return uint64(m.sum("osmia_delivery_inflight_events", map[string]string{"object_type": kind, "schema_name": "public", "object_name": name, "state": s}))
	}
	c := DeliveryCounts{
		Pending: uint64(m.sum("osmia_delivery_pending_events", obj)), Delivering: state(StateInflight), RetryWaiting: state(StateRetryWaiting),
		Deferred: state(StateDeferred), BlockedKeys: uint64(m.sum("osmia_delivery_blocked_ordering_keys", obj)),
	}
	var buffer uint64
	if queue {
		buffer = uint64(m.sum("osmia_buffer_events", obj))
	}
	return c, uint64(m.sum("osmia_delivery_workers", obj)), buffer
}

// server returns the gauges of the server as a whole.
func (m serverMetrics) server() ServerGauges {
	return ServerGauges{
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
