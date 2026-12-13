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

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	// the DLQ of consumer for which cond holds, and counts them. Its one
	// parameter is the latest dead_lettered_at of the events it takes.
	statement func(consumer, cond string, limit uint64) string
}

var (
	dlqRedrive = dlqAction{
		cmd:  clidefs.CommandDlqRedrive,
		verb: "redrive",
		help: "Move the events back to the queue of the consumer",
		statement: func(consumer, cond string, limit uint64) string {
			return "REDRIVE CONSUMER " + consumer + "\nWHERE " + cond + " LIMIT " + strconv.FormatUint(limit, 10)
		},
	}
	dlqDelete = dlqAction{
		cmd:  clidefs.CommandDlqDelete,
		verb: "delete",
		help: "Delete the events from the DLQ of the consumer",
		statement: func(consumer, cond string, limit uint64) string {
			return "DELETE FROM dead_letters(" + consumer + "\n) WHERE " + cond + " LIMIT " + strconv.FormatUint(limit, 10)
		},
	}
)

// dlqRun is one run of osmia dlq redrive or osmia dlq delete, after its
// arguments are read.
type dlqRun struct {
	action dlqAction
	db     osmiav1connect.DatabaseServiceClient
	opts   remoteOptions
	// consumer and where are the text of the arguments. Each is followed by
	// a line break in a statement, so that a comment at its end does not
	// hide the text after it.
	consumer string
	where    string
	hasWhere bool
	limit    uint64
	hasLimit bool
	dryRun   bool
}

// dlqGroup is the events of the DLQ that the run takes with one tenant and
// one dead_letter_reason.
type dlqGroup struct {
	tenant    string
	hasTenant bool
	reason    string
	count     uint64
}

// dlqTenant is the events of the DLQ that the run takes with one tenant, or
// with no tenant: the count that match, the count that the run takes, and
// the latest dead_lettered_at of the matching events. An event that enters
// the DLQ after the summary has a later dead_lettered_at, so the run does
// not take it, also when a worker fails a redriven event again at once.
type dlqTenant struct {
	tenant    string
	hasTenant bool
	matched   uint64
	planned   uint64
	cutoff    *timestamppb.Timestamp
}

// dlqPlan is the summary of the events that a run takes, in the order of
// the tenants, with no tenant first.
type dlqPlan struct {
	groups  []dlqGroup
	tenants []dlqTenant
	matched uint64
	total   uint64
}

// runDLQ runs osmia dlq redrive or osmia dlq delete. It reads the summary of
// the matching events with one Query, shows it, and asks for a confirmation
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
	db, closeIdle := newDatabaseClient(r.opts.addr)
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
	r := dlqArgs{
		dlqRun: dlqRun{
			action:   action,
			opts:     opts,
			consumer: positional[0],
			where:    where,
			hasWhere: hasWhere,
			hasLimit: hasLimit,
			dryRun:   hasDryRun && dryRun == "true",
		},
		yes: hasYes && yes == "true",
	}
	if err := checkConsumerName(r.consumer); err != nil {
		return dlqArgs{}, err
	}
	if hasWhere {
		if _, perr := syntax.ParseExpression(where); perr != nil {
			return dlqArgs{}, usagef("--where is not one SQL expression: %v", perr)
		}
	}
	if hasWhere {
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
		r.limit = n
	}
	return r, nil
}

// checkConsumerName checks that name is the name of an object, with or
// without its namespace.
func checkConsumerName(name string) error {
	e, perr := syntax.ParseExpression(name)
	if ref, ok := e.(*syntax.ColumnRef); perr == nil && ok && len(ref.Parts) <= 2 {
		return nil
	}
	return usagef("the argument <consumer> %q is not the name of a consumer", name)
}

// cond returns the condition of the statements of the run on the events of
// the DLQ, with the latest dead_lettered_at as its parameter when cutoff is
// true.
func (r *dlqRun) cond(cutoff bool) string {
	var parts []string
	if cutoff {
		parts = append(parts, "dead_lettered_at <= $cutoff")
	}
	if r.hasWhere {
		parts = append(parts, "("+r.where+"\n)")
	}
	return strings.Join(parts, " AND ")
}

// tenantOf returns the tenant of the chunks of tn: the tenant ID of tn of the
// tenant type of --tenant, or nil for the events with no tenant.
func (r *dlqRun) tenantOf(tn dlqTenant) *osmiav1.TenantKey {
	if !tn.hasTenant {
		return nil
	}
	typ, _, _ := strings.Cut(r.opts.tenant, ":")
	return &osmiav1.TenantKey{Type: typ, Id: tn.tenant}
}

// summary reads the count of the matching events of each tenant and
// dead_letter_reason with one Query, with the tenant of --tenant, or of the
// events with no tenant without it. The CLI holds one entry for each of them.
func (r *dlqRun) summary(ctx context.Context) (dlqPlan, error) {
	stream, err := r.db.Query(ctx, &osmiav1.QueryRequest{Sql: r.summarySQL(), Tenant: tenantKey(r.opts.tenant), Tag: r.opts.tag})
	if err != nil {
		return dlqPlan{}, fmt.Errorf("read the summary of the DLQ: %w", rpcError("", err))
	}
	return r.readSummary(stream)
}

// summarySQL returns the Query of the summary of the run.
func (r *dlqRun) summarySQL() string {
	sql := "SELECT tenant, dead_letter_reason, count(*), max(dead_lettered_at) FROM dead_letters(" + r.consumer + "\n)"
	if r.hasWhere {
		sql += " WHERE " + r.cond(false)
	}
	return sql + " GROUP BY tenant, dead_letter_reason ORDER BY tenant IS NOT NULL, tenant, dead_letter_reason"
}

// readSummary reads the rows of the summary from stream, and plans the
// count of the events of each tenant.
func (r *dlqRun) readSummary(stream osmiav1connect.DatabaseServiceQueryClientStream) (dlqPlan, error) {
	var plan dlqPlan
	for {
		resp, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			_ = stream.Close() // the error of the stream is the failure
			return dlqPlan{}, fmt.Errorf("read the summary of the DLQ: %w", rpcError("", rerr))
		}
		for _, row := range resp.GetRows() {
			if err := plan.add(row.GetValues()); err != nil {
				return dlqPlan{}, errors.Join(err, stream.Close())
			}
		}
	}
	if err := stream.Close(); err != nil {
		return dlqPlan{}, fmt.Errorf("read the summary of the DLQ: %w", rpcError("", err))
	}
	remaining := uint64(math.MaxUint64)
	if r.hasLimit {
		remaining = r.limit
	}
	for i := range plan.tenants {
		tn := &plan.tenants[i]
		tn.planned = min(tn.matched, remaining)
		remaining -= tn.planned
		plan.total += tn.planned
	}
	return plan, nil
}

// add adds a row of the summary: the tenant, the dead_letter_reason, the
// count, and the latest dead_lettered_at.
func (p *dlqPlan) add(values []*osmiav1.Value) error {
	bad := errors.New("the server returned a row of the summary of the DLQ that is not a tenant, a reason, a count, and a time")
	if len(values) != 4 {
		return bad
	}
	var g dlqGroup
	switch k := values[0].GetKind().(type) {
	case *osmiav1.Value_Null:
	case *osmiav1.Value_StringValue:
		g.tenant, g.hasTenant = k.StringValue, true
	default:
		return bad
	}
	reason, ok := values[1].GetKind().(*osmiav1.Value_StringValue)
	count, ok2 := values[2].GetKind().(*osmiav1.Value_Int64Value)
	last, ok3 := values[3].GetKind().(*osmiav1.Value_TimestampValue)
	if !ok || !ok2 || !ok3 || count.Int64Value < 1 {
		return bad
	}
	g.reason, g.count = reason.StringValue, uint64(count.Int64Value)
	p.groups = append(p.groups, g)
	p.matched += g.count
	n := len(p.tenants)
	if n == 0 || p.tenants[n-1].hasTenant != g.hasTenant || p.tenants[n-1].tenant != g.tenant {
		p.tenants = append(p.tenants, dlqTenant{tenant: g.tenant, hasTenant: g.hasTenant})
		n++
	}
	tn := &p.tenants[n-1]
	tn.matched += g.count
	if t := last.TimestampValue; tn.cutoff == nil || later(t, tn.cutoff) {
		tn.cutoff = t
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
	if _, err := fmt.Fprintf(sys.Stderr, "%s %d events of the DLQ of %s? [y/N] ", r.action.verb, plan.total, r.consumer); err != nil {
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
					Sql:    r.action.statement(r.consumer, r.cond(true), n),
					Params: map[string]*osmiav1.Value{"cutoff": {Kind: &osmiav1.Value_TimestampValue{TimestampValue: tn.cutoff}}},
				}},
				Tenant: r.tenantOf(tn),
				Tag:    r.opts.tag,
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
			if len(resp.GetResults()) != 1 || resp.GetResults()[0].GetCount() > n {
				return processed, stopped(errors.New("the server returned a result that is not the count of one statement"))
			}
			got := resp.GetResults()[0].GetCount()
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
	fmt.Fprintf(&b, "consumer:  %s\naction:    %s\ndry_run:   %t\nmatched:   %d\ntotal:     %d\n", oneLine(r.consumer), r.action.verb, r.dryRun, plan.matched, plan.total)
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
		if g.hasTenant {
			tenant = &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: g.tenant}}
		}
		if err := t.row([]*osmiav1.Value{tenant, {Kind: &osmiav1.Value_StringValue{StringValue: g.reason}}, {Kind: &osmiav1.Value_Uint64Value{Uint64Value: g.count}}}); err != nil {
			return err
		}
	}
	return t.end()
}

// writeJSON writes the summary as one JSON object on one line.
func (r *dlqRun) writeJSON(w io.Writer, plan dlqPlan, processed *uint64) error {
	b := []byte(`{"consumer":`)
	var err error
	if b, err = jsontext.AppendQuote(b, r.consumer); err != nil {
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
		if g.hasTenant {
			if b, err = jsontext.AppendQuote(b, g.tenant); err != nil {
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
	fmt.Fprintf(&b, "Usage: osmia %s <consumer> [flags]\n\n%s.\n%s, at most %d in one transaction.\n\nFlags:\n",
		action.cmd.Name(), action.cmd.Description(), action.help, dlqChunk)
	b.WriteString("  --where <expr>        Take only the events of the DLQ for which the SQL expression holds\n")
	b.WriteString("  --limit <n>           Take at most n events: no tenant first, then the tenants in order, and in each the oldest dead_lettered_at first\n")
	b.WriteString("  --dry-run             Show the count of the target events and change nothing\n")
	b.WriteString("  --yes                 Run without a confirmation\n")
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, action.cmd)
	_, err := io.WriteString(w, b.String())
	return err
}

// reasonOf returns the reason of the error of a call, or "".
func reasonOf(err error) string {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return ""
	}
	for _, d := range ce.Details() {
		if m, derr := connectproto.UnmarshalErrorDetail(d); derr == nil {
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				return info.GetReason()
			}
		}
	}
	return ""
}
