package probecheck

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Refusal is why the server refuses a request by a rule of staticRefusal, and
// the invariant that a success of the request breaks.
//
//exhaustruct:enforce
type Refusal struct {
	Why, Inv string
}

// Env supplies the read-only indexes, model view, findings collector, and
// domain callbacks required by probecheck verification passes.
//
//exhaustruct:enforce
type Env struct {
	History           *checkcore.HistoryIndex
	Idempotency       *checkcore.IdempotencyIndex
	Model             checkcore.ModelView
	Findings          *checkcore.Findings
	Consumes          []history.ConsumeRecord
	StaticRefusal     func(req *history.Request, stmts []syntax.Statement) (why, inv string)
	WrittenTable      func(s syntax.Statement) (name string, rows bool)
	RowStatement      func(s syntax.Statement) (names []string, ok bool)
	DryRunAt          func(i int, tables []string, lsn logentry.LSN) (string, error)
	MatchPageResult   func(ps *sqlmodel.Paged, step history.Step, got history.StepResult, method string, b *checkcore.PageBoundary, nextBounds map[string]checkcore.PageBoundary) (string, error)
	ObsReadsShared    func(obs []checkcore.Observation) bool
	MatchTenantShared func(i int, obs []checkcore.Observation, done []int, accept checkcore.AcceptState) (checkcore.SharedSnap, bool, error)
	CompositeSource   func(snapByShard map[ids.ShardID]logentry.LSN, sm shardmap.Map) checkcore.Source
	CommitResults     func(lsn logentry.LSN, op int) (int, []history.StepResult, bool)
	TableChanges      func(tables []string, lower, upper logentry.LSN) []logentry.LSN
	// CanSnapshotExpire reports whether the snapshot of the Transaction op
	// can have expired while it ran. A nil func reports false.
	CanSnapshotExpire func(op history.Op) bool
}

// Checker owns parsed request statements, refusal classifications, recorded
// entry read/page checks, token bounds, matched snapshot LSNs, and recorded
// DEFAULT NOW() origin values.
//
//exhaustruct:enforce
type Checker struct {
	// statements holds the parsed statements of the request of each
	// operation, and parsed holds the original *syntax.Parsed records (with
	// ParamNames and unresolved dynamic SQL).
	statements [][]syntax.Statement
	parsed     [][]*syntax.Parsed
	// refused holds the operations with a statement that the server
	// refuses before it runs for the parameters of the request
	// (sqlmodel.Resolve), or by the rules of staticRefusal.
	// staticRefused holds why the rules of staticRefusal refuse each of the
	// latter.
	refused           map[int]bool
	staticRefused     map[int]Refusal
	entryReads        []checkcore.EntryReadCheck
	entryPages        []checkcore.EntryPageCheck
	tokenBounds       map[string]checkcore.PageBoundary
	matchedLSN        map[int]logentry.LSN
	matchedSharedSnap map[int]checkcore.SharedSnap
	nowOrigins        map[logentry.LSN][]history.Value
}

// NewChecker returns an initialized Checker sized for numOps operations.
func NewChecker(numOps int) Checker {
	return Checker{
		statements:        make([][]syntax.Statement, numOps),
		parsed:            make([][]*syntax.Parsed, numOps),
		refused:           map[int]bool{},
		staticRefused:     map[int]Refusal{},
		entryReads:        nil,
		entryPages:        nil,
		tokenBounds:       map[string]checkcore.PageBoundary{},
		matchedLSN:        map[int]logentry.LSN{},
		matchedSharedSnap: map[int]checkcore.SharedSnap{},
		nowOrigins:        map[logentry.LSN][]history.Value{},
	}
}

// Statements returns the parsed statements per operation.
func (c *Checker) Statements() [][]syntax.Statement { return c.statements }

// Parsed returns the original *syntax.Parsed records per operation.
func (c *Checker) Parsed() [][]*syntax.Parsed { return c.parsed }

// RefusedMap returns the map of refused operation indices.
func (c *Checker) RefusedMap() map[int]bool { return c.refused }

// StaticRefused returns the static refusal recorded for operation i, if any.
func (c *Checker) StaticRefused(i int) (Refusal, bool) {
	r, ok := c.staticRefused[i]
	return r, ok
}

// EntryReads returns the recorded model read/RETURNING checks.
func (c *Checker) EntryReads() []checkcore.EntryReadCheck { return c.entryReads }

// TokenBounds returns the derived page-token cursor boundaries.
func (c *Checker) TokenBounds() map[string]checkcore.PageBoundary { return c.tokenBounds }

// SetTokenBounds replaces the derived page-token cursor boundaries.
func (c *Checker) SetTokenBounds(bounds map[string]checkcore.PageBoundary) {
	c.tokenBounds = bounds
}

// MatchedLSN returns the matched single-snapshot LSN per read operation.
func (c *Checker) MatchedLSN() map[int]logentry.LSN { return c.matchedLSN }

// MatchedSharedSnap returns the matched cross-shard snapshot for operation i.
func (c *Checker) MatchedSharedSnap(i int) (checkcore.SharedSnap, bool) {
	s, ok := c.matchedSharedSnap[i]
	return s, ok
}

// NowOrigins returns the recorded DEFAULT NOW() origin values per commit LSN.
func (c *Checker) NowOrigins() map[logentry.LSN][]history.Value { return c.nowOrigins }

// CommitProbe merges the winning ProbeOutcome o into findings and c.
func (c *Checker) CommitProbe(findings *checkcore.Findings, lsn logentry.LSN, o checkcore.ProbeOutcome) {
	findings.MergeProbe(o)
	c.entryReads = append(c.entryReads, o.Reads()...)
	c.entryPages = append(c.entryPages, o.Pages()...)
	if origins := o.NowOrigins(); len(origins) > 0 {
		if c.nowOrigins == nil {
			c.nowOrigins = map[logentry.LSN][]history.Value{}
		}
		c.nowOrigins[lsn] = append(c.nowOrigins[lsn], origins...)
	}
}

// ReadRequests parses the statements of each request, and finds the marker
// of each batch.
func (c *Checker) ReadRequests(
	ops []history.Op,
	idem *checkcore.IdempotencyIndex,
	findings *checkcore.Findings,
	staticRefusal func(req *history.Request, stmts []syntax.Statement) (why, inv string),
) error {
	c.statements = make([][]syntax.Statement, len(ops))
	c.parsed = make([][]*syntax.Parsed, len(ops))
	c.refused, c.staticRefused = map[int]bool{}, map[int]Refusal{}
	for i, op := range ops {
		if op.Request == nil {
			return fmt.Errorf("operation %d sent no request to a server", op.ID)
		}
		steps := op.Request.Steps()
		for j, s := range steps {
			p, perr := syntax.Parse(s.SQL)
			if perr != nil {
				return fmt.Errorf("statement %d of operation %d does not parse: %w", j, op.ID, perr)
			}
			if !workload.StepParamsMatch(p, len(s.Params)) {
				return fmt.Errorf("statement %d of operation %d has the parameters %v, and the request gives %d values", j, op.ID, p.ParamNames, len(s.Params))
			}
			c.parsed[i] = append(c.parsed[i], p)
			var stmt syntax.Statement
			if len(s.StepParams) > 0 {
				// Never call sqlmodel.Resolve eagerly when step_params is set,
				// because reference holes hold OmittedValue until prior steps run.
				if op.Request.Method() != history.MethodExecuteTx {
					c.checkRefused(findings, i, op, j, &sqlmodel.Refusal{Reason: reasons.InvalidRequest, Msg: "step_params is only allowed in ExecuteTx"})
				} else if verr := sqlmodel.ValidateStepParams(p, s.Params, s.StepParams, j); verr != nil {
					if _, refused := errors.AsType[*sqlmodel.Refusal](verr); refused {
						c.checkRefused(findings, i, op, j, verr)
					} else {
						return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, verr)
					}
				}
				stmt = p.Statement
			} else {
				var err error
				stmt, err = sqlmodel.Resolve(p.Statement, s.Params)
				if _, refused := errors.AsType[*sqlmodel.Refusal](err); refused {
					c.checkRefused(findings, i, op, j, err)
					stmt = p.Statement
				} else if err != nil {
					return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
				}
			}
			c.statements[i] = append(c.statements[i], stmt)
			m, ok, err := checkcore.MarkerOf(stmt, s.Params)
			if err != nil {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
			}
			if !ok {
				continue
			}
			if idem.Marker[i] != 0 {
				return fmt.Errorf("operation %d inserts two markers", op.ID)
			}
			idem.Marker[i] = m
			if op.Request.Key().IsSome() {
				// The sends of a key share the marker (groupKeys).
				continue
			}
			if prev, dup := idem.ByMarker[m]; dup {
				return fmt.Errorf("operations %d and %d have the same marker %d", ops[prev].ID, op.ID, m)
			}
			idem.ByMarker[m] = i
		}
		if idem.Marker[i] == 0 {
			if key, hasKey := op.Request.Key().Get(); hasKey {
				if m, ok := workload.ParseReclaimMarker(key); ok {
					idem.Marker[i] = m
				} else if !op.Request.Tenant.IsSome() {
					if m, ok := workload.ParseDDLMarker(key); ok {
						idem.Marker[i] = m
					}
				}
			}
		}
		if op.Request.Method() == history.MethodQuery && idem.Marker[i] != 0 {
			return fmt.Errorf("operation %d is a Query with a marker", op.ID)
		}
		if op.Code == workload.CodeInternal {
			findings.AddViolation("", "operation %d got an error with the code INTERNAL: %s", op.ID, op.Error)
		}
	}
	for i, op := range ops {
		if why, inv := staticRefusal(op.Request, c.statements[i]); why != "" && !c.refused[i] {
			c.checkStaticRefused(findings, i, op, why, inv)
		}
	}
	return nil
}

// checkStaticRefused checks operation op, which the server refuses with
// INVALID_REQUEST before its statements run, as why says (staticRefusal).
// The checks of the reads and of the entries do not run its statements. A
// success is a violation of the invariant inv. A failure with another
// reason is not, as the rules do not say which error wins when a statement
// before it fails. apply reports a commit.
func (c *Checker) checkStaticRefused(findings *checkcore.Findings, i int, op history.Op, why, inv string) {
	c.refused[i] = true
	c.staticRefused[i] = Refusal{Why: why, Inv: inv}
	if op.Outcome != history.OK || checkcore.Replayed(op) {
		return
	}
	findings.AddViolation(inv, "operation %d succeeded, and the server refuses it with INVALID_REQUEST: %s", op.ID, why)
}

// checkRefused checks operation op, whose statement j the server refuses
// before it runs for the parameters of its request, as err says: an
// OPTIONAL part with some of its control parameters, or a label of ORDER BY
// SWITCH that no branch has. The operation fails with the reason of err. A
// success is a violation of TX-3, as no run of the statement gives a
// result. A failure with the other reason of a refusal, or with the reason
// of an error of a run of a statement, is a violation of TX-4. An error
// that comes before the server reads the statement, as of a leader, is not.
func (c *Checker) checkRefused(findings *checkcore.Findings, i int, op history.Op, j int, err error) {
	c.refused[i] = true
	if op.Response != nil && op.Response.Replayed {
		return
	}
	var want string
	if r, ok := errors.AsType[*sqlmodel.Refusal](err); ok {
		want = r.Reason.Reason()
	}
	switch {
	case op.Outcome == history.OK:
		findings.AddViolation("TX-3", "operation %d succeeded, and %v in its statement %d", op.ID, err, j)
	case op.Outcome == history.Fail && op.Reason != want && (op.Reason == reasons.InvalidRequest.Reason() || sqlmodel.FailureOf(op.Reason) != 0):
		findings.AddViolation("TX-4", "operation %d failed with %q, and %v in its statement %d", op.ID, checkcore.DescribeError(op), err, j)
	case op.Outcome == history.Fail && op.Reason == want && OpUsesStepOrDynamic(op):
		wantStep := checkcore.ExpectedStepIndex(op.Request, j)
		switch {
		case op.ErrorMatchedCount.IsSome() || op.ErrorChangedCount.IsSome():
			findings.AddViolation("TX-3", "operation %d failed with %s and unexpectedly carried count metadata (matchedCount=%v, changedCount=%v)", op.ID, op.Reason, op.ErrorMatchedCount, op.ErrorChangedCount)
		case op.ErrorStepIndex != wantStep:
			findings.AddViolation("TX-3", "operation %d failed with %s at stepIndex=%v, want %v", op.ID, op.Reason, op.ErrorStepIndex, wantStep)
		}
	}
}

// OpUsesStepOrDynamic reports whether op uses step_params or a dynamic assert target.
func OpUsesStepOrDynamic(op history.Op) bool {
	if op.Request == nil || op.Request.Body == nil {
		return false
	}
	for _, st := range op.Request.Steps() {
		if len(st.StepParams) > 0 {
			return true
		}
		if a, ok := st.Assert.Get(); ok {
			if mb, ok := a.Matched.Get(); ok && !isFixedBound(mb) {
				return true
			}
			if cb, ok := a.Changed.Get(); ok && !isFixedBound(cb) {
				return true
			}
		}
	}
	return false
}

// isFixedBound reports whether b compares against a constant count target.
func isFixedBound(b history.CountBound) bool {
	if b.Target == nil {
		return false
	}
	return b.Match(history.BoundTargetCases[bool]{
		Count:    func(history.CountTarget) bool { return true },
		Param:    func(history.ParamTarget) bool { return false },
		ParamLen: func(history.ParamLenTarget) bool { return false },
	})
}

// ResolveOpStep resolves step_params and assert bounds for statement j of req.
func ResolveOpStep(cat *sqlmodel.Catalog, req *history.Request, p *syntax.Parsed, fallback syntax.Statement, st history.Step, j int, prior []sqlmodel.Result) (syntax.Statement, []history.Value, opt.Val[sqlmodel.ResolvedAssert], error) {
	params := st.Params
	stmt := fallback
	if len(st.StepParams) > 0 {
		if p == nil {
			var perr *syntax.Error
			if p, perr = syntax.Parse(st.SQL); perr != nil {
				return nil, nil, opt.None[sqlmodel.ResolvedAssert](), perr
			}
		}
		if req.Method() != history.MethodExecuteTx {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), &sqlmodel.Refusal{Reason: reasons.InvalidRequest, Msg: "step_params is only allowed in ExecuteTx"}
		}
		var err error
		if params, err = sqlmodel.ResolveStepParams(cat, p, st.Params, st.StepParams, j, prior); err != nil {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), err
		}
		if stmt, err = sqlmodel.Resolve(p.Statement, params); err != nil {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), err
		}
	}
	ra := opt.None[sqlmodel.ResolvedAssert]()
	if a, ok := st.Assert.Get(); ok {
		if p == nil {
			var perr *syntax.Error
			if p, perr = syntax.Parse(st.SQL); perr != nil {
				return nil, nil, opt.None[sqlmodel.ResolvedAssert](), perr
			}
		}
		resolved, err := sqlmodel.ResolveAssert(p, cat, a, params)
		if err != nil {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), err
		}
		ra = opt.Some(resolved)
	}
	return stmt, params, ra, nil
}

// resolveParamsFromResponse substitutes step_params from prior client step results.
func resolveParamsFromResponse(p *syntax.Parsed, st history.Step, results []history.StepResult) ([]history.Value, error) {
	out := slices.Clone(st.Params)
	for _, key := range slices.Sorted(maps.Keys(st.StepParams)) {
		slot, ok := sqlmodel.ParamIndex(key, len(out))
		if !ok {
			return nil, fmt.Errorf("parameter %q out of range", key)
		}
		ref := st.StepParams[key]
		srcIdx := int(ref.Step)
		if srcIdx < 0 || srcIdx >= len(results) {
			return nil, fmt.Errorf("step %d out of range", ref.Step)
		}
		sr := results[srcIdx]
		val, err := ref.Match(history.StepProjectionCases[func() (history.Value, error)]{
			SingleColumn: func(sp history.SingleColumn) func() (history.Value, error) {
				return func() (history.Value, error) {
					colIdx := slices.IndexFunc(sr.Columns, func(c history.Column) bool { return c.Name == sp.Name })
					if colIdx < 0 {
						return history.Value{}, fmt.Errorf("column %q not found in step %d", sp.Name, ref.Step)
					}
					if len(sr.Rows) != 1 || colIdx >= len(sr.Rows[0]) {
						return history.Value{}, fmt.Errorf("step %d returned %d rows, want 1", ref.Step, len(sr.Rows))
					}
					return sr.Rows[0][colIdx], nil
				}
			},
			RowSetColumns: func(rp history.RowSetColumns) func() (history.Value, error) {
				return func() (history.Value, error) {
					indices := make([]int, len(rp.Names))
					for pos, name := range rp.Names {
						idx := slices.IndexFunc(sr.Columns, func(c history.Column) bool { return c.Name == name })
						if idx < 0 {
							return history.Value{}, fmt.Errorf("column %q not found in step %d", name, ref.Step)
						}
						indices[pos] = idx
					}
					elems := make([]history.Value, len(sr.Rows))
					for rIdx, row := range sr.Rows {
						if len(indices) == 1 {
							elems[rIdx] = row[indices[0]]
						} else {
							fields := make([]history.Value, len(indices))
							for fIdx, colIdx := range indices {
								fields[fIdx] = row[colIdx]
							}
							elems[rIdx] = history.StructValue(fields...)
						}
					}
					return history.ArrayValue(elems...), nil
				}
			},
		})()
		if err != nil {
			return nil, err
		}
		out[slot] = val
	}
	return out, nil
}
