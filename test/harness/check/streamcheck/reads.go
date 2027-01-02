package streamcheck

import (
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// ReadEvent is an event that a read returned.
type ReadEvent struct {
	ID        string
	Seq       uint64
	emitted   int64
	Visible   int64
	typ       string
	hasTenant bool
	tenant    string
	hasKey    bool
	key       string
	hasName   bool
	name      string
	headers   string
	payload   string
	receipt   string
	// cols is the text of the values of the columns of the definition of
	// the Stream that the read returned, by their names (namedValuesText).
	cols string
}

// ReadEvents returns the events of the result res of a read of a Stream
// whose events have the columns of t, with their receipts for a read of its
// scheduled events. A Stream without the columns type, g, and payload gives
// its events none.
func ReadEvents(res history.StepResult, t *catalog.Table, scheduled bool) ([]ReadEvent, error) {
	col := func(name string) int {
		return slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == name })
	}
	idx := map[string]int{}
	names := []string{"_event_id", "_seq", "_emitted_at", "_visible_at", "_ordering_key", "_name", "_headers"}
	if scheduled {
		names = append(names, "_receipt")
	}
	for _, name := range names {
		if idx[name] = col(name); idx[name] < 0 {
			return nil, fmt.Errorf("the result has no column %s", name)
		}
	}
	for _, name := range []string{"type", "g", "payload"} {
		idx[name] = col(name)
	}
	var defined []string
	if t != nil {
		for _, c := range t.Columns {
			defined = append(defined, c.Name)
			idx[c.Name] = col(c.Name)
		}
	}
	optional := func(v history.Value) (bool, string, error) {
		switch {
		case v.IsNull():
			return false, "", nil
		case v.String != nil:
			return true, *v.String, nil
		}
		return false, "", fmt.Errorf("a value of the kind %s in place of a Nullable(STRING)", sqlmodel.KindOf(v))
	}
	micros := func(v history.Value) (int64, error) {
		if v.Timestamp == nil {
			return 0, fmt.Errorf("a value of the kind %s in place of a TIMESTAMP", sqlmodel.KindOf(v))
		}
		t, err := history.ParseTimestamp(*v.Timestamp)
		if err != nil {
			return 0, err
		}
		return t.UnixMicro(), nil
	}
	var out []ReadEvent
	for _, row := range res.Rows {
		var e ReadEvent
		get := func(name string) history.Value {
			if idx[name] < 0 {
				return history.NullValue()
			}
			return row[idx[name]]
		}
		if v := get("_event_id"); v.UUID != nil {
			id, perr := uuidvalue.Parse(*v.UUID)
			if perr != nil {
				return nil, perr
			}
			e.ID = checkcore.EventIDText(id)
		} else {
			return nil, errors.New("the event_id is not a UUID")
		}
		if v := get("_seq"); v.Uint64 != nil {
			e.Seq = *v.Uint64
		} else {
			return nil, errors.New("the seq is not a UINT64")
		}
		var err error
		if e.emitted, err = micros(get("_emitted_at")); err != nil {
			return nil, err
		}
		if e.Visible, err = micros(get("_visible_at")); err != nil {
			return nil, err
		}
		if v := get("type"); v.String != nil {
			e.typ = *v.String
		} else if idx["type"] >= 0 {
			return nil, errors.New("the type is not a STRING")
		}
		if e.hasTenant, e.tenant, err = optional(get("g")); err != nil {
			return nil, err
		}
		if e.hasKey, e.key, err = optional(get("_ordering_key")); err != nil {
			return nil, err
		}
		if e.hasName, e.name, err = optional(get("_name")); err != nil {
			return nil, err
		}
		if scheduled {
			if v := get("_receipt"); v.String != nil {
				e.receipt = *v.String
			} else {
				return nil, errors.New("the receipt is not a STRING")
			}
		}
		v := get("_headers")
		if v.Map == nil {
			return nil, errors.New("the headers are not a Map")
		}
		if e.headers, err = checkcore.MapHeaders(*v.Map); err != nil {
			return nil, err
		}
		if v := get("payload"); v.Bytes != nil {
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return nil, err
			}
			e.payload = string(b)
		} else if idx["payload"] >= 0 {
			return nil, errors.New("the payload is not BYTES")
		}
		var values []history.Value
		for _, name := range defined {
			values = append(values, get(name))
		}
		e.cols = namedValuesText(defined, values)
		out = append(out, e)
	}
	return out, nil
}

// namedValuesText returns the text of the values of the columns names, by
// their names, which a read and a committed event compare.
func namedValuesText(names []string, values []history.Value) string {
	var b strings.Builder
	for k, name := range names {
		fmt.Fprintf(&b, "%s=%s;", name, history.RowText([]history.Value{values[k]}))
	}
	return b.String()
}

// sameEvent reports how the event e that a read returned differs from the
// committed event ce, whose Stream or EVENT has the columns of t, or "".
func sameEvent(e ReadEvent, ce *committedEvent, t *catalog.Table, isEv bool) string {
	ev := ce.event
	evType, evPayload := checkcore.EventText(ev)
	var (
		values  []history.Value
		decoded bool
	)
	if isEv && t != nil {
		var err error
		if values, err = checkcore.DecodeEventValues(t.Columns, ev.Payload.Bytes()); err != nil {
			return fmt.Sprintf("columns that do not decode on the definition of its EVENT: %v", err)
		}
		evType, evPayload = eventLogTypePayload(t, values)
		decoded = true
	}
	headers := map[string]string{}
	for _, h := range ev.Headers {
		headers[h.Name] = h.Value.Raw()
	}
	switch {
	case e.Seq != uint64(ev.Seq):
		return fmt.Sprintf("the sequence number %d, and its entry gives it %d", e.Seq, ev.Seq)
	case e.emitted != int64(ev.EmittedAt) || e.Visible != int64(ev.VisibleAt) && !slices.Contains(ce.extensions, e.Visible):
		return fmt.Sprintf("the emitted_at %d and the visible_at %d, and its entry gives it %d and %d", e.emitted, e.Visible, ev.EmittedAt, ev.VisibleAt)
	case e.typ != evType, e.hasKey != ev.HasOrderingKey, e.key != ev.OrderingKey.Raw(), e.hasName != ev.HasName, e.name != ev.Name.Raw(),
		e.headers != checkcore.HeadersText(headers), e.payload != evPayload:
		return "another type, ordering key, name, headers, or payload than its entry gives it"
	case e.hasTenant != ev.HasTenant || e.tenant != rawTenant(ev.Tenant):
		return fmt.Sprintf("%s, and its entry gives it %s", checkcore.DescribeTenant(e.hasTenant, e.tenant), checkcore.DescribeTenant(ev.HasTenant, ev.Tenant))
	}
	if t == nil {
		return ""
	}
	if !decoded {
		var err error
		values, err = checkcore.DecodeEventValues(t.Columns, ev.Payload.Bytes())
		if err != nil {
			return fmt.Sprintf("columns that do not decode on the definition of its Stream: %v", err)
		}
	}
	var names []string
	for k, c := range t.Columns {
		names = append(names, c.Name)
		if c.Name == "g" && ev.HasTenant {
			// A read gives the tenant ID of the column g, which the checks
			// compare above.
			values[k] = history.StringValue(rawTenant(ev.Tenant))
		}
	}
	if want := namedValuesText(names, values); e.cols != want {
		return fmt.Sprintf("the columns %s, and its entry gives it %s", e.cols, want)
	}
	return ""
}

// CheckReads checks the reads of the Streams that the server answered.
func (sc *Checker) CheckReads(env Env) error {
	purges := env.Purges.All()
	quiet := sc.QuietWindows(env)
	done := env.History.Done()
	for i, op := range env.History.Ops {
		res := checkcore.Results(op)
		// lower is the LSN of the latest commit of a batch that succeeded
		// before the read started: the read sees the state at lower or
		// after it. upper is the last LSN whose state it can see.
		lower, upper, _ := env.History.Window(env.Idem, i, done)
		for j, s := range env.History.Statements[i] {
			name, scheduled, ok := checkcore.StreamRead(s)
			if !ok || checkcore.IsAlterEventsName(name) || j >= len(res) || op.Outcome != history.OK {
				continue
			}
			q := s.(*syntax.Query)
			if !checkcore.SelectsAll(q) {
				if scheduled {
					sc.checkReadReceipts(env, i, j, name, res[j], lower)
				}
				continue
			}
			isEv := sc.isEventLogName(name)
			var read []ReadEvent
			var err error
			var tbl *catalog.Table
			if isEv {
				tbl = sc.ev.tables[name]
				read, err = ReadLogEvents(res[j], tbl)
			} else {
				tbl = sc.tables[name]
				read, err = ReadEvents(res[j], tbl, scheduled)
			}
			if err != nil {
				env.Findings.AddViolation("", "statement %d of operation %d reads the Stream %s, and its result is not events: %v", j, op.ID, name, err)
				continue
			}
			sc.CheckReadOrder(env, i, j, name, read)
			seen := map[*committedEvent]bool{}
			for _, e := range read {
				id, perr := uuidvalue.Parse(e.ID)
				if perr != nil {
					return perr
				}
				ce := sc.byID[id]
				if ce == nil {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the event %s of the Stream %s, which no committed entry appends", j, op.ID, checkcore.PayloadTag([]byte(e.payload)), name)
					continue
				}
				seen[ce] = true
				if diff := sameEvent(e, ce, tbl, isEv); diff != "" {
					env.Findings.AddViolation("EV-1", "statement %d of operation %d reads the event %s of the committed entry at LSN %d with %s", j, op.ID, ce.tag(), ce.lsn, diff)
				}
				gotName := sc.names[ce.stream]
				if isEv {
					gotName = sc.ev.names[ce.stream]
				}
				if gotName != name {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the Stream %s, and returns the event %s of the Stream %s", j, op.ID, name, ce.tag(), gotName)
				}
				if tn, hasTn := op.Request.Tenant.Get(); hasTn && (!ce.event.HasTenant || ce.event.Tenant != tn) {
					env.Findings.AddViolation("TN-1", "statement %d of operation %d with the tenant %s reads the event %s %s", j, op.ID, tn, ce.tag(), checkcore.DescribeTenant(ce.event.HasTenant, ce.event.Tenant))
				}
				for _, p := range purges {
					follows := env.History.Ops[p.Op].Request.Life < op.Request.Life || p.LSN <= lower
					if follows && ce.event.HasTenant && ce.event.Tenant == p.Tenant && ce.lsn < p.LSN {
						env.Findings.AddViolation("TN-2", "statement %d of operation %d reads the event %s of the tenant %s, which the committed entry at LSN %d appended before the PURGE TENANT of operation %d, committed at LSN %d", j, op.ID, ce.tag(), p.Tenant, ce.lsn, env.History.Ops[p.Op].ID, p.LSN)
						break
					}
				}
				if scheduled {
					sc.checkScheduledRead(env, i, j, e, ce, lower)
					continue
				}
				switch {
				case ce.heldAt == 0:
					env.Findings.AddViolation("EV-5", "statement %d of operation %d reads the event %s, which no committed entry made visible", j, op.ID, ce.tag())
				case ce.heldAt > upper:
					env.Findings.AddViolation("EV-5", "statement %d of operation %d reads the event %s, which the committed entry at LSN %d made visible after the last state that the read can see, at LSN %d", j, op.ID, ce.tag(), ce.heldAt, upper)
				}
				if ce.removedBy >= 0 && ce.removedAt > 0 && ce.removedAt <= lower {
					env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the event %s, which the committed entry at LSN %d of operation %d deleted, and a batch that succeeded before the read started committed at LSN %d", j, op.ID, ce.tag(), ce.removedAt, env.History.Ops[ce.removedBy].ID, lower)
				}
			}
			if lo, hi, ok := quiet(i); ok && len(res[j].Rows) == len(read) && checkcore.WholeRead(q, op.Request.Steps()[j]) {
				sc.checkQuietRead(env, i, j, name, scheduled, seen, lo, hi)
			}
		}
	}
	return nil
}

// CheckReadOrder checks the read statement j of operation i of the Stream
// name: with ORDER BY _seq or ORDER BY _visible_at, the events come in the
// order of that column, and with WHERE _seq >= ?, each has a sequence number
// from the parameter. Another read is a violation of TX-3.
func (sc *Checker) CheckReadOrder(env Env, i, j int, name string, read []ReadEvent) {
	op := env.History.Ops[i]
	q := env.History.Statements[i][j].(*syntax.Query)
	if len(q.OrderBy) > 0 {
		key := func(e ReadEvent) int64 { return int64(e.Seq) }
		column := "_seq"
		if r, ok := q.OrderBy[0].Expr.(*syntax.ColumnRef); ok && len(r.Parts) == 1 {
			switch r.Parts[0].Name {
			case "_visible_at":
				key, column = func(e ReadEvent) int64 { return e.Visible }, "_visible_at"
			case "_emitted_at":
				key, column = func(e ReadEvent) int64 { return e.emitted }, "_emitted_at"
			}
		}
		for k := 1; k < len(read); k++ {
			if key(read[k]) < key(read[k-1]) {
				env.Findings.AddViolation("TX-3", "statement %d of operation %d reads the Stream %s with ORDER BY %s, and returns the event of the %s %d after %d", j, op.ID, name, column, column, key(read[k]), key(read[k-1]))
				break
			}
		}
	}
	if params := op.Request.Steps()[j].Params; len(params) == 1 && params[0].Uint64 != nil {
		for _, e := range read {
			if e.Seq < *params[0].Uint64 {
				env.Findings.AddViolation("TX-3", "statement %d of operation %d reads the events of the Stream %s from the sequence number %d, and returns the sequence number %d", j, op.ID, name, *params[0].Uint64, e.Seq)
				break
			}
		}
	}
}

// QuietWindows returns the function that gives the LSNs of the commits
// around the read of operation i when no request that can write starts in
// its life before the read ends: lo is the LSN of the last commit of a batch
// of an earlier life, and hi the LSN before the first commit of a batch that
// started after the read ended, or the last LSN. Only entries without a
// batch, which delete events, append none, and make scheduled events
// visible, commit between lo and hi. ok is false for a read in a life with
// load.
func (sc *Checker) QuietWindows(env Env) func(i int) (lo, hi logentry.LSN, ok bool) {
	writes := func(j int) bool {
		return env.History.Ops[j].Request.Method() != history.MethodQuery && (env.Idem.Marker[j] != 0 || !checkcore.OnlyStreamReads(env.History.Statements[j]))
	}
	return func(i int) (lo, hi logentry.LSN, ok bool) {
		op := env.History.Ops[i]
		if op.Ended < 0 {
			return 0, 0, false
		}
		for j, o := range env.History.Ops {
			if writes(j) && o.Request.Life == op.Request.Life && o.Invoked < op.Ended {
				return 0, 0, false
			}
		}
		hi = sc.lastLSN
		for _, lsn := range env.History.LSNs {
			j, ok := env.History.CommitOp[lsn]
			if !ok {
				continue
			}
			switch o := env.History.Ops[j]; {
			case o.Request.Life < op.Request.Life:
				lo = max(lo, lsn)
			default:
				hi = min(hi, lsn-1)
			}
		}
		return lo, hi, true
	}
}

// checkQuietRead checks the read statement j of operation i of the whole
// Stream name, of its visible events or of its scheduled events, in a life
// without load whose commits are from lo to hi, which returned the events
// seen: TX-2 holds when the read returns each event of its tenant that the
// index holds from lo to hi, and only events that it holds at some LSN from
// lo to hi. Between them, the entries only delete events, and move the
// scheduled events whose time came to the visible ones. A read without a
// tenant reads the events with no tenant, and a CROSS TENANT read the events
// of every tenant.
func (sc *Checker) checkQuietRead(env Env, i, j int, name string, scheduled bool, seen map[*committedEvent]bool, lo, hi logentry.LSN) {
	op := env.History.Ops[i]
	cross := checkcore.CrossTenantRead(env.History.Statements[i][j])
	inScope := func(ce *committedEvent) bool {
		gotName := sc.names[ce.stream]
		if sc.isEventLogID(ce.stream) {
			gotName = sc.ev.names[ce.stream]
		}
		if gotName != name {
			return false
		}
		if opTn, hasTn := op.Request.Tenant.Get(); !hasTn {
			return ce.event.HasTenant == cross
		} else {
			return ce.event.HasTenant && ce.event.Tenant == opTn
		}
	}
	through, in, what := (*committedEvent).heldThrough, (*committedEvent).heldIn, "the Stream holds"
	if scheduled {
		through, in, what = (*committedEvent).scheduledThrough, (*committedEvent).scheduledIn, "are scheduled"
	}
	var missing []*committedEvent
	for _, id := range slices.SortedFunc(maps.Keys(sc.byID), checkcore.CompareEventID) {
		if ce := sc.byID[id]; inScope(ce) && through(ce, lo, hi) && !seen[ce] {
			missing = append(missing, ce)
		}
	}
	if len(missing) > 0 {
		slices.SortFunc(missing, func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) })
		env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the Stream %s %s after the load, and does not return %d events that %s from LSN %d to LSN %d, such as the event %s of the committed entry at LSN %d", j, op.ID, name, describeReadTenant(op.Request.Tenant), len(missing), what, lo, hi, missing[0].tag(), missing[0].lsn)
	}
	for _, ce := range slices.SortedFunc(maps.Keys(seen), func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) }) {
		if inScope(ce) && !in(ce, lo, hi) {
			env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the Stream %s after the load, and returns the event %s of the committed entry at LSN %d, which no index of the read holds from LSN %d to LSN %d", j, op.ID, name, ce.tag(), ce.lsn, lo, hi)
		}
	}
}

// describeReadTenant returns the tenant of a read for a message.
func describeReadTenant(tnOpt opt.Val[string]) string {
	if tn, ok := tnOpt.Get(); ok && tn != "" {
		return "of the tenant " + tn
	}
	return "of every tenant"
}
