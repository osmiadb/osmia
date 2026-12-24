package cli

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"google.golang.org/protobuf/types/known/timestamppb"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// dlqChunk is the most events that one transaction of osmia dlq redrive or
// osmia dlq delete takes. A chunk that the server refuses with TX_TOO_LARGE
// is halved, down to one event.
const dlqChunk = 1000

// dlqAction is what osmia dlq redrive or osmia dlq delete does to the events
// of a DLQ.
type dlqAction struct {
	cmd  clidefs.Command
	verb string // the name of the action in the output
	help string // what the action does, for the help
	// statement returns the statement that takes at most limit events of
	// the DLQ of the Consumer or the Queue target, the text of its name,
	// for which the WHERE clause where holds, and counts them. Its one
	// parameter is the latest _dead_lettered_at of the events it takes.
	statement func(target, where string, limit uint64) string
}

var (
	dlqRedrive = dlqAction{
		cmd:  clidefs.CommandDlqRedrive,
		verb: "redrive",
		help: "Move the events back to the events that wait for a delivery of the consumer or the queue",
		statement: func(target, where string, limit uint64) string {
			return "REDRIVE FROM dead_letters(" + target + ")" + where + " LIMIT " + strconv.FormatUint(limit, 10)
		},
	}
	dlqDelete = dlqAction{
		cmd:  clidefs.CommandDlqDelete,
		verb: "delete",
		help: "Delete the events from the DLQ of the consumer or the queue",
		statement: func(target, where string, limit uint64) string {
			return "DELETE FROM dead_letters(" + target + ")" + where + " LIMIT " + strconv.FormatUint(limit, 10)
		},
	}
)

// dlqRun is one run of osmia dlq redrive or osmia dlq delete, after its
// arguments are read.
type dlqRun struct {
	action dlqAction
	db     osmiav1connect.DatabaseServiceClient
	opts   remoteOptions
	// target is the text of the argument <consumer>, which the output
	// shows. targetName is the name of the Consumer or the Queue, and conds
	// the condition of --where, or none. The statements hold the text of
	// the trees, and never the text of the arguments.
	target     string
	targetName *syntax.ObjectName
	conds      []syntax.Expr
	limit      opt.Val[uint64]
	dryRun     bool
}

// dlqGroup is the events of the DLQ that the run takes with one tenant and
// one dead_letter_reason. tenant is nil for the events with no tenant.
type dlqGroup struct {
	tenant *osmiav1.TenantKey
	reason string
	count  uint64
}

// dlqTenant is the events of the DLQ that the run takes with one tenant, or
// with no tenant (nil): the count that match, the count that the run takes,
// and the latest _dead_lettered_at of the matching events. An event that
// enters the DLQ after the summary has a later _dead_lettered_at, so the run
// does not take it, also when a worker fails a redriven event again at once.
type dlqTenant struct {
	tenant  *osmiav1.TenantKey
	matched uint64
	planned uint64
	cutoff  *timestamppb.Timestamp
}

// dlqPlan is the summary of the events that a run takes, in the order of
// the tenants: with --tenant, its tenant; without it, the events with no
// tenant of a target whose events have no TENANT KEY, or the tenants of a
// target whose events have TENANT KEY in the order of their tenant IDs as
// values of the TENANT KEY column.
type dlqPlan struct {
	groups  []dlqGroup
	tenants []dlqTenant
	matched uint64
	total   uint64
}

// runDLQ runs osmia dlq redrive or osmia dlq delete. It reads the summary of
// the matching events of each tenant, shows it, and asks for a confirmation
// unless --yes or --dry-run is given. Then it sends the statement of the
// action in chunks, one ExecuteTx for each chunk, with the tenant of the
// events of the chunk. It takes at most the events of the summary.
func runDLQ(ctx context.Context, action dlqAction, args []string, sys IO) clidefs.ExitCode {
	name := "osmia " + action.cmd.Name()
	r, err := parseDLQ(action, args, sys)
	if errors.Is(err, errHelp) {
		if werr := writeDLQHelp(sys.Stdout, action); werr != nil {
			return fail(sys, name, werr)
		}
		return clidefs.ExitCode0
	}
	if err != nil {
		return fail(sys, name, err)
	}
	if !r.dryRun && !r.yes && !sys.StdinTerminal {
		return fail(sys, name, usagef("the standard input is not a terminal, so osmia cannot ask for a confirmation: give --yes to run without one, or --dry-run to only show the target"))
	}
	db, closeIdle, err := newDatabaseClient(r.opts, sys.ReadFile)
	if err != nil {
		return fail(sys, name, err)
	}
	defer closeIdle()
	r.db = db

	plan, err := r.summary(ctx)
	if err != nil {
		return fail(sys, name, err)
	}
	if r.dryRun || plan.total == 0 {
		if err := r.write(sys.Stdout, plan, nil); err != nil {
			return fail(sys, name, err)
		}
		return clidefs.ExitCode0
	}
	if !r.yes {
		ok, err := r.confirm(sys, plan)
		if err != nil {
			return fail(sys, name, err)
		}
		if !ok {
			return fail(sys, name, errors.New("the operation was not confirmed, and nothing changed"))
		}
	}
	if sys.NotifyInterrupt != nil {
		var stop context.CancelFunc
		ctx, stop = sys.NotifyInterrupt(ctx)
		defer stop()
	}
	processed, err := r.execute(ctx, plan)
	if err != nil {
		return fail(sys, name, err)
	}
	if err := r.write(sys.Stdout, plan, &processed); err != nil {
		return fail(sys, name, err)
	}
	return clidefs.ExitCode0
}

// dlqArgs are the values of the arguments of a run that only the start of
// the run reads.
type dlqArgs struct {
	dlqRun
	yes bool
}

// parseDLQ reads the arguments of osmia dlq redrive or osmia dlq delete. It
// checks that <consumer> is the name of an object and that --where is one
// expression, before it sends anything.
func parseDLQ(action dlqAction, args []string, sys IO) (dlqArgs, error) {
	var where, limit, dryRun, yes string
	var hasWhere, hasLimit, hasDryRun, hasYes bool
	own := []commandFlag{
		{name: "--where", value: &where, set: &hasWhere},
		{name: "--limit", value: &limit, set: &hasLimit},
		{name: "--dry-run", value: &dryRun, set: &hasDryRun, boolean: true},
		{name: "--yes", value: &yes, set: &hasYes, boolean: true},
	}
	opts, positional, err := parseRemote(action.cmd, args, own, sys.LookupEnv, sys.StdoutTerminal)
	if err != nil {
		return dlqArgs{}, err
	}
	if opts.fenceToken != "" && opts.tenant == nil {
		return dlqArgs{}, usagef("--fence-token goes only with the requests of one tenant, and osmia %s without --tenant reads the target and its tenants with requests of no tenant; give --tenant", action.cmd.Name())
	}
	r := dlqArgs{
		dlqRun: dlqRun{
			action: action,
			opts:   opts,
			target: positional[0],
			dryRun: hasDryRun && dryRun == "true",
		},
		yes: hasYes && yes == "true",
	}
	if r.targetName, err = parseTargetName(r.target); err != nil {
		return dlqArgs{}, err
	}
	if hasWhere {
		cond, perr := syntax.ParseExpression(where)
		if perr != nil {
			return dlqArgs{}, usagef("--where is not one SQL expression: %v", perr)
		}
		r.conds = []syntax.Expr{cond}
		// The run binds no parameter of --where.
		if parsed, perr := syntax.Parse(r.summarySQL()); perr != nil || parsed.Params != 0 {
			return dlqArgs{}, usagef("--where has a parameter ($<name>), and osmia %s has no value to bind to it", action.cmd.Name())
		}
	}
	if hasLimit {
		n, perr := strconv.ParseUint(limit, 10, 64)
		if perr != nil || n == 0 {
			return dlqArgs{}, usagef("the flag --limit needs an integer from 1 to %d", uint64(math.MaxUint64))
		}
		r.limit = opt.Some(n)
	}
	return r, nil
}

// parseTargetName reads name, the name of an object, with or without its
// namespace.
func parseTargetName(name string) (*syntax.ObjectName, error) {
	n, perr := syntax.ParseObjectName(name)
	if perr != nil {
		return nil, usagef("the argument <consumer> %q is not the name of a consumer or a queue", name)
	}
	return n, nil
}

// where returns the WHERE clause of the summary statements of the run on
// the events of the DLQ, or "" for no condition.
func (r *dlqRun) where() string {
	switch len(r.conds) {
	case 0:
		return ""
	case 1:
		return " WHERE " + syntax.FormatExpr(r.conds[0])
	default:
		return " WHERE " + syntax.FormatExpr(&syntax.Chain{Op: syntax.OpAnd, Terms: r.conds})
	}
}

// whereWithCutoff returns the WHERE clause of the execute statements of the
// run on the events of the DLQ, with the latest _dead_lettered_at as $cutoff.
func (r *dlqRun) whereWithCutoff() string {
	e, perr := syntax.ParseExpression("_dead_lettered_at <= $cutoff")
	// Invariant: "_dead_lettered_at <= $cutoff" is a fixed valid SQL expression parsed through syntax so syntax.Ident and syntax.Param originate in package syntax.
	if perr != nil {
		panic(perr)
	}
	if len(r.conds) == 0 {
		return " WHERE " + syntax.FormatExpr(e)
	}
	terms := make([]syntax.Expr, 0, len(r.conds)+1)
	terms = append(terms, e)
	terms = append(terms, r.conds...)
	return " WHERE " + syntax.FormatExpr(&syntax.Chain{Op: syntax.OpAnd, Terms: terms})
}

// summary reads the count of the matching events of each tenant and
// _dead_letter_reason. With --tenant, one Query of that tenant reads the
// events of that tenant. Without it, it reads the scope of the target: of
// the Stream of a Consumer, or of a Queue. For a target without TENANT KEY,
// or a name of no Consumer and no Queue, one Query with no tenant reads the
// events with no tenant on the Global Shard: the summary of a name of no
// target fails with the error that names it. For a target with TENANT KEY,
// one CROSS TENANT Query reads the events of every tenant, grouped by the
// TENANT KEY column. The CLI holds one entry for each tenant and
// _dead_letter_reason.
func (r *dlqRun) summary(ctx context.Context) (dlqPlan, error) {
	var plan dlqPlan
	key := opt.None[dlqTenantKey]()
	if r.opts.tenant == nil {
		var err error
		if key, err = r.scope(ctx); err != nil {
			return dlqPlan{}, err
		}
	}
	if k, ok := key.Get(); ok {
		if err := r.crossSummary(ctx, k, &plan); err != nil {
			return dlqPlan{}, err
		}
	} else if err := r.summaryOf(ctx, r.opts.tenant, &plan); err != nil {
		return dlqPlan{}, err
	}
	remaining := uint64(math.MaxUint64)
	if limit, ok := r.limit.Get(); ok {
		remaining = limit
	}
	for i := range plan.tenants {
		tn := &plan.tenants[i]
		tn.planned = min(tn.matched, remaining)
		remaining -= tn.planned
		plan.total += tn.planned
	}
	return plan, nil
}

// dlqTenantKey is the TENANT KEY of the events of a target: the tenant
// type, as <schema>.<type>, and the column.
type dlqTenantKey struct {
	typ    string
	column *syntax.Ident
}

// The Queries that read the scope of the target of a run. A Consumer and a
// Queue share the names of a namespace, so at most one of them names the
// target. The scope of a Consumer is the scope of its Stream.
const (
	consumerStreamSQL = "SELECT stream_schema, stream_name FROM system.consumers WHERE schema_name = $schema AND consumer_name = $name"
	streamScopeSQL    = "SELECT scope, tenant_type, tenant_key_column FROM system.streams WHERE schema_name = $schema AND stream_name = $name"
	queueScopeSQL     = "SELECT scope, tenant_type, tenant_key_column FROM system.queues WHERE schema_name = $schema AND queue_name = $name"
)

// scope reads the TENANT KEY of the events of the target, a Consumer or a
// Queue. A target without TENANT KEY, and a name of no Consumer and no
// Queue, has none.
func (r *dlqRun) scope(ctx context.Context) (opt.Val[dlqTenantKey], error) {
	var stream []string
	err := r.query(ctx, &osmiav1.QueryRequest{Sql: consumerStreamSQL, Params: r.nameParams()}, "read the consumer", func(values []*osmiav1.Value) error {
		var err error
		stream, err = stringsOf(values, 2, "the server returned a row of the consumer that is not the name of a stream")
		return err
	})
	if err != nil {
		return opt.None[dlqTenantKey](), err
	}
	if stream != nil {
		params := map[string]*osmiav1.Value{
			"schema": {Kind: &osmiav1.Value_StringValue{StringValue: stream[0]}},
			"name":   {Kind: &osmiav1.Value_StringValue{StringValue: stream[1]}},
		}
		return r.tenantKey(ctx, &osmiav1.QueryRequest{Sql: streamScopeSQL, Params: params}, "read the stream of the consumer")
	}
	return r.tenantKey(ctx, &osmiav1.QueryRequest{Sql: queueScopeSQL, Params: r.nameParams()}, "read the queue")
}

// tenantKey runs req, which reads the scope, the tenant type, and the TENANT
// KEY column of one object, and returns the TENANT KEY when the scope is
// TENANT. An object that req does not find has none.
func (r *dlqRun) tenantKey(ctx context.Context, req *osmiav1.QueryRequest, what string) (opt.Val[dlqTenantKey], error) {
	key := opt.None[dlqTenantKey]()
	err := r.query(ctx, req, what, func(values []*osmiav1.Value) error {
		bad := errors.New("the server returned a row of the scope that is not a scope, a tenant type, and a column")
		if len(values) != 3 {
			return bad
		}
		scope, ok := values[0].GetKind().(*osmiav1.Value_StringValue)
		if !ok {
			return bad
		}
		if scope.StringValue != "TENANT" {
			return nil
		}
		k, err := stringsOf(values[1:], 2, "the server returned a row of a scope TENANT without the tenant type and the TENANT KEY column")
		if err == nil {
			obj, serr := syntax.ParseObjectName(`"` + strings.ReplaceAll(k[1], `"`, `""`) + `"`)
			if serr != nil {
				return bad
			}
			key = opt.Some(dlqTenantKey{typ: k[0], column: obj.Name})
		}
		return err
	})
	return key, err
}

// stringsOf returns the n STRING values of values, or an error with the
// message bad.
func stringsOf(values []*osmiav1.Value, n int, bad string) ([]string, error) {
	if len(values) != n {
		return nil, errors.New(bad)
	}
	out := make([]string, n)
	for i, v := range values {
		s, ok := v.GetKind().(*osmiav1.Value_StringValue)
		if !ok {
			return nil, errors.New(bad)
		}
		out[i] = s.StringValue
	}
	return out, nil
}

// nameParams returns the parameters $schema and $name of the name of the
// target.
func (r *dlqRun) nameParams() map[string]*osmiav1.Value {
	return map[string]*osmiav1.Value{
		"schema": {Kind: &osmiav1.Value_StringValue{StringValue: namespaceOf(r.targetName)}},
		"name":   {Kind: &osmiav1.Value_StringValue{StringValue: r.targetName.Name.Name}},
	}
}

// summaryOf reads the count of the matching events of the tenant tn, or of
// the events with no tenant for nil, for each _dead_letter_reason, and adds
// them to the plan.
func (r *dlqRun) summaryOf(ctx context.Context, tn *osmiav1.TenantKey, plan *dlqPlan) error {
	req := &osmiav1.QueryRequest{Sql: r.summarySQL(), Tenant: tn, FenceToken: r.fenceTokenOf(tn)}
	return r.query(ctx, req, "read the summary of the DLQ", func(values []*osmiav1.Value) error {
		return plan.add(tn, values)
	})
}

// fenceTokenOf returns the fence token of a request of the tenant tn: the
// one of --fence-token, or "" for a request with no tenant. parseDLQ refuses
// --fence-token without --tenant, so every request with a tenant is of the
// tenant of --tenant.
func (r *dlqRun) fenceTokenOf(tn *osmiav1.TenantKey) string {
	if tn == nil {
		return ""
	}
	return r.opts.fenceToken
}

// crossSummary reads the count of the matching events of each tenant of a
// target with the TENANT KEY key, for each _dead_letter_reason, with one
// CROSS TENANT Query, and adds them to the plan. The rows come in the order
// of the values of the TENANT KEY column, so the rows of one tenant come
// together.
func (r *dlqRun) crossSummary(ctx context.Context, key dlqTenantKey, plan *dlqPlan) error {
	req := &osmiav1.QueryRequest{Sql: r.crossSummarySQL(key.column)}
	return r.query(ctx, req, "read the summary of the DLQ", func(values []*osmiav1.Value) error {
		if len(values) != 4 {
			return errors.New("the server returned a row of the summary of the DLQ that is not a tenant, a reason, a count, and a time")
		}
		id, err := tenantIDOf(values[0])
		if err != nil {
			return err
		}
		tn := &osmiav1.TenantKey{Type: key.typ, Id: id}
		if n := len(plan.tenants); n > 0 && plan.tenants[n-1].tenant.GetId() == id {
			tn = plan.tenants[n-1].tenant
		}
		return plan.add(tn, values[1:])
	})
}

// tenantIDOf returns the tenant ID of v, a value of a TENANT KEY column: a
// STRING as it is, a UUID in its standard form, and an INT64 or a UINT64 in
// decimal.
func tenantIDOf(v *osmiav1.Value) (string, error) {
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_StringValue:
		return k.StringValue, nil
	case *osmiav1.Value_UuidValue:
		return k.UuidValue, nil
	case *osmiav1.Value_Int64Value:
		return strconv.FormatInt(k.Int64Value, 10), nil
	case *osmiav1.Value_Uint64Value:
		return strconv.FormatUint(k.Uint64Value, 10), nil
	}
	return "", errors.New("the server returned a row of the summary of the DLQ whose tenant is not a STRING, a UUID, an INT64, or a UINT64")
}

// summarySQL returns the Query of the summary of one tenant.
func (r *dlqRun) summarySQL() string {
	return "SELECT _dead_letter_reason, count(*), max(_dead_lettered_at) FROM dead_letters(" + syntax.FormatObjectName(r.targetName) + ")" +
		r.where() + " GROUP BY _dead_letter_reason ORDER BY _dead_letter_reason"
}

// crossSummarySQL returns the CROSS TENANT Query of the summary of every
// tenant of a target whose TENANT KEY column is column. It groups and
// orders the events by the values of that column.
func (r *dlqRun) crossSummarySQL(column *syntax.Ident) string {
	tenant := syntax.FormatIdent(column)
	return "CROSS TENANT SELECT " + tenant + ", _dead_letter_reason, count(*), max(_dead_lettered_at) FROM dead_letters(" + syntax.FormatObjectName(r.targetName) + ")" +
		r.where() + " GROUP BY " + tenant + ", _dead_letter_reason ORDER BY " + tenant + ", _dead_letter_reason"
}

// query runs req, and calls row with the values of each row. what names the
// query in an error.
func (r *dlqRun) query(ctx context.Context, req *osmiav1.QueryRequest, what string, row func([]*osmiav1.Value) error) error {
	req.Tag = r.opts.tagString()
	stream, err := r.db.Query(ctx, req)
	if err != nil {
		return fmt.Errorf("%s: %w", what, rpcError("", err))
	}
	for {
		resp, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return fmt.Errorf("%s: %w", what, errors.Join(rpcError("", rerr), stream.Close()))
		}
		for _, rw := range resp.GetRows() {
			if err := row(rw.GetValues()); err != nil {
				return errors.Join(err, stream.Close())
			}
		}
	}
	if err := stream.Close(); err != nil {
		return fmt.Errorf("%s: %w", what, rpcError("", err))
	}
	return nil
}

// add adds a row of the summary of the tenant tn: the _dead_letter_reason,
// the count, and the latest _dead_lettered_at.
func (p *dlqPlan) add(tn *osmiav1.TenantKey, values []*osmiav1.Value) error {
	bad := errors.New("the server returned a row of the summary of the DLQ that is not a reason, a count, and a time")
	if len(values) != 3 {
		return bad
	}
	reason, ok := values[0].GetKind().(*osmiav1.Value_StringValue)
	count, ok2 := values[1].GetKind().(*osmiav1.Value_Int64Value)
	last, ok3 := values[2].GetKind().(*osmiav1.Value_TimestampValue)
	if !ok || !ok2 || !ok3 || count.Int64Value < 1 {
		return bad
	}
	g := dlqGroup{tenant: tn, reason: reason.StringValue, count: uint64(count.Int64Value)}
	p.groups = append(p.groups, g)
	p.matched += g.count
	n := len(p.tenants)
	if n == 0 || p.tenants[n-1].tenant != tn {
		p.tenants = append(p.tenants, dlqTenant{tenant: tn})
		n++
	}
	t := &p.tenants[n-1]
	t.matched += g.count
	if ts := last.TimestampValue; t.cutoff == nil || later(ts, t.cutoff) {
		t.cutoff = ts
	}
	return nil
}

// later says whether a is later than b.
func later(a, b *timestamppb.Timestamp) bool {
	if a.GetSeconds() != b.GetSeconds() {
		return a.GetSeconds() > b.GetSeconds()
	}
	return a.GetNanos() > b.GetNanos()
}

// confirm writes the summary and the question to the standard error, and
// reads the answer from the standard input. Only "y" or "yes" confirms.
func (r *dlqRun) confirm(sys IO, plan dlqPlan) (bool, error) {
	if err := r.write(sys.Stderr, plan, nil); err != nil {
		return false, err
	}
	if _, err := fmt.Fprintf(sys.Stderr, "%s %d events of the DLQ of %s? [y/N] ", r.action.verb, plan.total, r.target); err != nil {
		return false, err
	}
	line, err := bufio.NewReader(sys.Stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("read the standard input: %w", err)
	}
	switch strings.ToLower(strings.TrimSpace(line)) {
	case "y", "yes":
		return true, nil
	}
	return false, nil
}

// execute sends the chunks of each tenant of the plan, and returns the count
// of the events that they took. When ctx ends, it sends no more chunks.
func (r *dlqRun) execute(ctx context.Context, plan dlqPlan) (uint64, error) {
	where := r.whereWithCutoff()
	var processed uint64
	chunk := uint64(dlqChunk)
	stopped := func(err error) error {
		return fmt.Errorf("%w; the %d events of the chunks that committed before stay done: run the command again to go on", err, processed)
	}
	for _, tn := range plan.tenants {
		remaining := tn.planned
		for remaining > 0 {
			n := min(chunk, remaining)
			resp, err := r.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{
					Sql:    r.action.statement(syntax.FormatObjectName(r.targetName), where, n),
					Params: map[string]*osmiav1.Value{"cutoff": {Kind: &osmiav1.Value_TimestampValue{TimestampValue: tn.cutoff}}},
				}},
				Tenant:     tn.tenant,
				FenceToken: r.fenceTokenOf(tn.tenant),
				Tag:        r.opts.tagString(),
			})
			if err != nil {
				if ctx.Err() != nil {
					return processed, interrupted(processed)
				}
				if reasonOf(err) == reasons.TxTooLarge.Reason() && n > 1 {
					chunk = n / 2
					continue
				}
				return processed, stopped(rpcError("", err))
			}
			if len(resp.GetResults()) != 1 || resp.GetResults()[0].GetChangedCount() > n {
				return processed, stopped(errors.New("the server returned a result that is not the count of one statement"))
			}
			got := resp.GetResults()[0].GetChangedCount()
			processed += got
			remaining -= got
			if got < n {
				break
			}
		}
	}
	return processed, nil
}

// interrupted returns the error of a run that an interrupt stopped after
// processed events.
func interrupted(processed uint64) error {
	return fmt.Errorf("interrupted after %d events: the chunks that committed stay done, and a chunk that was sent may also have committed; run the command again to go on", processed)
}

// write writes the summary of the plan, and the count of the events that
// the run took when processed is not nil, in the format of the run.
func (r *dlqRun) write(w io.Writer, plan dlqPlan, processed *uint64) error {
	if r.opts.format == formatJSON {
		return r.writeJSON(w, plan, processed)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "target:    %s\naction:    %s\ndry_run:   %t\nmatched:   %d\ntotal:     %d\n", oneLine(r.target), r.action.verb, r.dryRun, plan.matched, plan.total)
	if processed != nil {
		fmt.Fprintf(&b, "processed: %d\n", *processed)
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return err
	}
	if len(plan.groups) == 0 {
		return nil
	}
	t := &tableWriter{w: w}
	if err := t.columns([]*osmiav1.Column{{Name: "tenant", Type: "Nullable(STRING)"}, {Name: "dead_letter_reason", Type: "STRING"}, {Name: "count", Type: "UINT64"}}); err != nil {
		return err
	}
	for _, g := range plan.groups {
		tenant := &osmiav1.Value{Kind: &osmiav1.Value_Null{}}
		if g.tenant != nil {
			tenant = &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: tenantText(g.tenant)}}
		}
		if err := t.row([]*osmiav1.Value{tenant, {Kind: &osmiav1.Value_StringValue{StringValue: g.reason}}, {Kind: &osmiav1.Value_Uint64Value{Uint64Value: g.count}}}); err != nil {
			return err
		}
	}
	return t.end()
}

// writeJSON writes the summary as one JSON object on one line.
func (r *dlqRun) writeJSON(w io.Writer, plan dlqPlan, processed *uint64) error {
	b := []byte(`{"target":`)
	var err error
	if b, err = jsontext.AppendQuote(b, r.target); err != nil {
		return errors.New("the argument <consumer> is not valid UTF-8")
	}
	b = fmt.Appendf(b, `,"action":%q,"dry_run":%t,"matched":%d,"total":%d`, r.action.verb, r.dryRun, plan.matched, plan.total)
	if processed != nil {
		b = fmt.Appendf(b, `,"processed":%d`, *processed)
	}
	b = append(b, `,"breakdown":[`...)
	for i, g := range plan.groups {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"tenant":`...)
		if g.tenant != nil {
			if b, err = jsontext.AppendQuote(b, tenantText(g.tenant)); err != nil {
				return errors.New("the server returned a tenant ID that is not valid UTF-8")
			}
		} else {
			b = append(b, "null"...)
		}
		b = append(b, `,"dead_letter_reason":`...)
		if b, err = jsontext.AppendQuote(b, g.reason); err != nil {
			return errors.New("the server returned a dead_letter_reason that is not valid UTF-8")
		}
		b = fmt.Appendf(b, `,"count":%d}`, g.count)
	}
	b = append(b, "]}\n"...)
	_, err = w.Write(b)
	return err
}

func writeDLQHelp(w io.Writer, action dlqAction) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: osmia %s <consumer> [flags]\n\n%s.\n%s, at most %d in one transaction.\n<consumer> is the name of a consumer or a queue.\n\nFlags:\n",
		action.cmd.Name(), action.cmd.Description(), action.help, dlqChunk)
	b.WriteString("  --where <expr>        Take only the events of the DLQ for which the SQL expression holds\n")
	b.WriteString("  --limit <n>           Take at most n events: the tenants in the order of their tenant IDs as values of the TENANT KEY column, and in each the oldest _dead_lettered_at first\n")
	b.WriteString("  --dry-run             Show the count of the target events and change nothing\n")
	b.WriteString("  --yes                 Run without a confirmation\n")
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, action.cmd)
	_, err := io.WriteString(w, b.String())
	return err
}

// reasonOf returns the reason of the error of a call, or "".
func reasonOf(err error) string {
	return errorInfo(err).GetReason()
}
