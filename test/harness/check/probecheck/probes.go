package probecheck

import (
	"fmt"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// CheckForced checks the Transactions of the kinds of Request.Forced whose
// batch committed while they ran (checkcore.ForcedRunOf).
func (c *Checker) CheckForced(env Env) {
	ops := env.History.Ops
	for i, op := range ops {
		end, ok := checkcore.ForcedRunOf(ops, i)
		if !ok {
			continue
		}
		txBody, isTx := op.Request.Transaction()
		forced := ""
		if isTx {
			forced, _ = txBody.Forced.Get()
		}
		opTn, _ := op.Request.Tenant.Get()
		switch {
		case (forced == workload.ForcedGlobalBeforeRead || forced == workload.ForcedGlobalBetweenRead) && end == reasons.TxConflict.Reason() && !c.sharedConflictCause(env, i):
			env.Findings.AddViolation("TX-3", "operation %d, a Transaction with the tenant %s whose client sent a batch without a tenant that wrote only a GLOBAL table (%s), failed with TX_CONFLICT, and no other request in its time changed a definition, wrote %s, or wrote its tenant", op.ID, opTn, forced, workload.KtShx)
		case forced == workload.ForcedOptionalOmitted && end == reasons.TxConflict.Reason():
			env.Findings.AddViolation("TX-3", "operation %d, a Transaction whose OPTIONAL term on an indexed column the request left out, failed with TX_CONFLICT after a batch changed that column of a row outside its range: the term records no read", op.ID)
		case forced == workload.ForcedOptionalActive && end == checkcore.StraddleCommitted:
			env.Findings.AddViolation("TX-3", "operation %d, a Transaction that read the rows of an OPTIONAL term that the request gave, committed after a batch gave a row the value of the term", op.ID)
		}
	}
}

func (c *Checker) sharedConflictCause(env Env, i int) bool {
	ops := env.History.Ops
	tx := ops[i]
	if slices.ContainsFunc(env.Consumes, func(rc history.ConsumeRecord) bool {
		return rc.Kind == history.ConsumeControl && rc.Control != nil && rc.Control.Outcome != history.Fail && (tx.Ended < 0 || rc.Control.Invoked < tx.Ended) && rc.At > tx.Invoked
	}) {
		return true
	}
	for j, op := range ops {
		if j == i || op.Request == nil || (tx.Ended >= 0 && op.Invoked >= tx.Ended) || (op.Ended >= 0 && op.Ended <= tx.Invoked) {
			continue
		}
		if op.Worker == tx.Worker && !op.Request.Tenant.IsSome() {
			continue
		}
		if op.Request.Tenant == tx.Request.Tenant {
			return true
		}
		if j >= len(c.statements) {
			continue
		}
		for _, s := range c.statements[j] {
			if s.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
				return true
			}
			if name, _ := env.WrittenTable(s); name == workload.KtShx {
				return true
			}
		}
	}
	return false
}

// CheckAsserts checks the asserts of the statements of the requests that
// succeeded: the count of the result of each statement with an assert passes it.
func (c *Checker) CheckAsserts(ops []history.Op, findings *checkcore.Findings) {
	for i, op := range ops {
		if op.Outcome != history.OK || op.Response == nil || op.Response.Replayed {
			continue
		}
		steps := op.Request.Steps()
		base := checkcore.StepScopeBase(op.Request, len(steps))
		for j, st := range steps {
			a, ok := st.Assert.Get()
			if !ok || j >= len(op.Response.Results) {
				continue
			}
			var p *syntax.Parsed
			if i < len(c.parsed) && j < len(c.parsed[i]) {
				p = c.parsed[i][j]
			} else {
				var perr *syntax.Error
				p, perr = syntax.Parse(st.SQL)
				if perr != nil {
					if mb, hasM := a.Matched.Get(); hasM && IsFixedBound(mb) {
						n := mb.Match(history.BoundTargetCases[uint64]{
							Count:    func(t history.CountTarget) uint64 { return t.N },
							Param:    func(history.ParamTarget) uint64 { return 0 },
							ParamLen: func(history.ParamLenTarget) uint64 { return 0 },
						})
						if !history.BoundHolds(mb.Op, op.Response.Results[j].MatchedCount, n) {
							findings.AddViolation("TX-3", "operation %d succeeded, and its statement %d has matched_count %d, which does not pass its assert %s %d", op.ID, j, op.Response.Results[j].MatchedCount, mb.Op, n)
						}
					}
					if cb, hasC := a.Changed.Get(); hasC && IsFixedBound(cb) {
						n := cb.Match(history.BoundTargetCases[uint64]{
							Count:    func(t history.CountTarget) uint64 { return t.N },
							Param:    func(history.ParamTarget) uint64 { return 0 },
							ParamLen: func(history.ParamLenTarget) uint64 { return 0 },
						})
						if !history.BoundHolds(cb.Op, op.Response.Results[j].ChangedCount, n) {
							findings.AddViolation("TX-3", "operation %d succeeded, and its statement %d has changed_count %d, which does not pass its assert %s %d", op.ID, j, op.Response.Results[j].ChangedCount, cb.Op, n)
						}
					}
					continue
				}
			}
			params := st.Params
			if len(st.StepParams) > 0 {
				var perr error
				params, perr = ResolveParamsFromResponse(p, st, op.Response.Results, base)
				if perr != nil {
					findings.AddViolation("TX-3", "operation %d succeeded, and its statement %d step_params could not resolve assert: %v", op.ID, j, perr)
					continue
				}
			}
			ra, err := sqlmodel.ResolveAssert(p, nil, a, params)
			if err != nil {
				findings.AddViolation("TX-3", "operation %d succeeded, and its statement %d has an invalid assert: %v", op.ID, j, err)
				continue
			}
			r := op.Response.Results[j]
			hasM, hasC := syntax.CountAxes(p.Statement)
			var m, ch opt.Val[uint64]
			if hasM {
				m = opt.Some(r.MatchedCount)
			}
			if hasC {
				ch = opt.Some(r.ChangedCount)
			}
			if ref := ra.Check(m, ch); ref != nil {
				findings.AddViolation("TX-3", "operation %d succeeded, and its statement %d %s", op.ID, j, ref.Msg)
			}
		}
	}
}

// CheckReadOnly checks the read_only batches: each reads one snapshot and
// records no read, so none fails with TX_CONFLICT.
func CheckReadOnly(ops []history.Op, findings *checkcore.Findings) {
	for _, op := range ops {
		if op.Request.ReadOnly() && op.Request.Method() == history.MethodExecuteTx && op.Reason == reasons.TxConflict.Reason() {
			findings.AddViolation("TX-3", "operation %d, a read_only batch, failed with TX_CONFLICT: it records no read", op.ID)
		}
	}
}

// skipsRows reports whether the statement s has ON ROW ERROR SKIP, and returns
// whether it has RETURNING, and whether it can leave out an input row without
// an error.
func skipsRows(s syntax.Statement) (skip, returning, leaves bool) {
	switch s := s.(type) {
	case *syntax.Insert:
		oc := s.OnConflict
		return s.OnRowErrorSkip, s.Returning != nil, oc != nil && (oc.DoNothing || oc.Where != nil)
	case *syntax.Emit:
		return s.OnRowErrorSkip, s.Returning != nil, s.Visibility != nil && s.Visibility.OnConflict == syntax.ConflictIgnore
	}
	return false, false, false
}

// unconditionalDoUpdate reports whether s is a table INSERT ... ON CONFLICT DO
// UPDATE without a WHERE clause.
func unconditionalDoUpdate(s syntax.Statement) bool {
	ins, ok := s.(*syntax.Insert)
	return ok && ins.Table != nil && ins.OnConflict != nil && !ins.OnConflict.DoNothing && ins.OnConflict.Where == nil
}

// rowErrorReasons holds the reasons of the errors that ON ROW ERROR SKIP
// catches, the errors of one input row, by their names.
var rowErrorReasons = func() map[string]reasons.Error {
	out := map[string]reasons.Error{}
	for _, r := range []reasons.Error{
		reasons.InvalidValue, reasons.ValueOutOfRange, reasons.DivisionByZero, reasons.SizeLimitExceeded, reasons.TenantMismatch,
		reasons.NotNullViolation, reasons.CheckViolation, reasons.UniqueViolation, reasons.ReferenceViolation, reasons.NamedEventExists,
	} {
		out[r.Reason()] = r
	}
	return out
}()

// rowLimits holds the limits of a SIZE_LIMIT_EXCEEDED that ON ROW ERROR SKIP
// catches: those of the values of one input row.
var rowLimits = []string{"computed_value", "row", "event"}

// CheckStepResults checks the rows of RowErrors and returned_row_indices of
// each result that the history holds.
func (c *Checker) CheckStepResults(ops []history.Op, findings *checkcore.Findings) {
	for i, op := range ops {
		res := checkcore.Results(op)
		if checkcore.Replayed(op) && op.Outcome == history.OK && op.Request.Method() == history.MethodExecuteTx {
			res = op.Response.Results
		}
		for j, got := range res {
			if j >= len(c.statements[i]) {
				break
			}
			steps := op.Request.Steps()
			params := steps[j].Params
			if len(steps[j].StepParams) > 0 && len(res) == len(steps) {
				var p *syntax.Parsed
				if i < len(c.parsed) && j < len(c.parsed[i]) {
					p = c.parsed[i][j]
				} else {
					p, _ = syntax.Parse(steps[j].SQL)
				}
				base := checkcore.StepScopeBase(op.Request, len(steps))
				if resolved, err := ResolveParamsFromResponse(p, steps[j], res, base); err == nil {
					params = resolved
				}
			}
			if why := StepResultRules(c.statements[i][j], params, got); why != "" {
				findings.AddViolation("TX-3", "the result of the statement %d of operation %d %s", j, op.ID, why)
			}
		}
	}
}

// StepResultRules says how got, the result of the statement s with the
// parameters params, breaks a rule of CheckStepResults, or "".
func StepResultRules(s syntax.Statement, params []history.Value, got history.StepResult) string {
	n, indexed := sqlmodel.RowInputs(s, params)
	skip, returning, leaves := skipsRows(s)
	if !skip && len(got.RowErrors) > 0 {
		return fmt.Sprintf("has %d RowErrors, and the statement has no ON ROW ERROR SKIP", len(got.RowErrors))
	}
	skippedRows := map[uint32]bool{}
	for k, re := range got.RowErrors {
		switch {
		case int(re.RowIndex) >= n:
			return fmt.Sprintf("skips the input row %d, and the statement has %d input rows", re.RowIndex, n)
		case k > 0 && re.RowIndex <= got.RowErrors[k-1].RowIndex:
			return fmt.Sprintf("skips the input row %d after the input row %d", re.RowIndex, got.RowErrors[k-1].RowIndex)
		case rowErrorReasons[re.Reason] == (reasons.Error{}):
			return fmt.Sprintf("skips the input row %d with %s, which ON ROW ERROR SKIP does not catch", re.RowIndex, re.Reason)
		}
		if why := rowErrorFields(re); why != "" {
			return fmt.Sprintf("has the RowError of the input row %d, %s", re.RowIndex, why)
		}
		skippedRows[re.RowIndex] = true
	}
	if !indexed || !returning {
		if len(got.ReturnedRowIndices) > 0 {
			return fmt.Sprintf("gives returned_row_indices %v, and the input rows of the statement have no positions, or it has no RETURNING", got.ReturnedRowIndices)
		}
	} else {
		if len(got.ReturnedRowIndices) != len(got.Rows) {
			return fmt.Sprintf("gives %d returned_row_indices for %d rows", len(got.ReturnedRowIndices), len(got.Rows))
		}
		for k, r := range got.ReturnedRowIndices {
			switch {
			case int(r) >= n:
				return fmt.Sprintf("returns a row of the input row %d, and the statement has %d input rows", r, n)
			case k > 0 && r <= got.ReturnedRowIndices[k-1]:
				return fmt.Sprintf("returns a row of the input row %d after a row of the input row %d", r, got.ReturnedRowIndices[k-1])
			case skippedRows[r]:
				return fmt.Sprintf("returns a row of the input row %d, which it skips", r)
			}
		}
	}
	if indexed && !leaves {
		rem := uint64(n) - uint64(len(got.RowErrors))
		if unconditionalDoUpdate(s) {
			if got.ChangedCount > rem || got.MatchedCount > rem || got.MatchedCount < rem-got.ChangedCount {
				return fmt.Sprintf("gives matched_count %d and changed_count %d with %d RowErrors, and the statement has %d input rows, each of which it inserts, updates, matches unchanged, or skips", got.MatchedCount, got.ChangedCount, len(got.RowErrors), n)
			}
			if returning && uint64(len(got.Rows)) != rem {
				return fmt.Sprintf("returns %d rows with %d RowErrors, and the statement has %d input rows, each of which it returns or skips", len(got.Rows), len(got.RowErrors), n)
			}
		} else if got.ChangedCount != rem {
			return fmt.Sprintf("gives changed_count %d with %d RowErrors, and the statement has %d input rows, each of which it writes or skips", got.ChangedCount, len(got.RowErrors), n)
		}
	}
	return ""
}

func rowErrorFields(re history.RowError) string {
	if !utf8.ValidString(re.Message) {
		return "whose message is not valid UTF-8"
	}
	size := len(re.Message)
	reason := rowErrorReasons[re.Reason]
	fields := reason.Metadata()
	for _, k := range slices.Sorted(maps.Keys(re.Metadata)) {
		v := re.Metadata[k]
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return fmt.Sprintf("whose metadata has the key %q with the value %q, which are not valid UTF-8", k, v)
		}
		size += len(k) + len(v)
		if k == reasons.MetadataStepIndex.Name() || k == reasons.MetadataRowIndex.Name() {
			return fmt.Sprintf("whose metadata has %s", k)
		}
		at := slices.IndexFunc(fields, func(f reasons.MetadataField) bool { return f.Name() == k })
		if at < 0 {
			return fmt.Sprintf("whose metadata has %s, which is no field of %s", k, re.Reason)
		}
		if listed := fields[at].Values(); len(listed) > 0 && !slices.Contains(listed, v) {
			return fmt.Sprintf("whose metadata has %s = %q, which is not in the list of the field", k, v)
		}
	}
	if (re.Reason == reasons.CheckViolation.Reason() || re.Reason == reasons.UniqueViolation.Reason()) && re.Metadata[reasons.MetadataConstraint.Name()] == "" {
		return "which names no constraint"
	}
	if limit := re.Metadata[reasons.MetadataLimit.Name()]; re.Reason == reasons.SizeLimitExceeded.Reason() && !slices.Contains(rowLimits, limit) {
		return fmt.Sprintf("whose limit %q is no limit of the values of one input row", limit)
	}
	if size > dberr.MaxBytes {
		return fmt.Sprintf("whose message and metadata have %d bytes, more than %d", size, dberr.MaxBytes)
	}
	return ""
}

// CheckDryRuns checks each batch with dry_run that succeeded.
func (c *Checker) CheckDryRuns(env Env) error {
	done := env.History.Done()
	for i, op := range env.History.Ops {
		ex, isExec := op.Request.ExecuteTx()
		if !isExec || !ex.DryRun || op.Outcome != history.OK || op.Response == nil || checkcore.Replayed(op) || c.refused[i] {
			continue
		}
		names := map[string]bool{}
		for j, s := range c.statements[i] {
			tables, ok := env.RowStatement(s)
			if !ok {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, sqlmodel.NotRunForm("a dry run of a statement that reads or writes no rows"))
			}
			for _, name := range tables {
				names[name] = true
			}
		}
		lower, upper, _ := env.History.Window(env.Idempotency, i, done)
		tables := slices.Sorted(maps.Keys(names))
		var first string
		matched := false
		for _, lsn := range env.TableChanges(tables, lower, upper) {
			why, err := env.DryRunAt(i, tables, lsn)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			if why == "" {
				matched = true
				break
			}
			if first == "" {
				first = why
			}
		}
		if !matched {
			env.Findings.AddViolation("TX-4", "the dry run of operation %d gives results that its statements give on no committed state from LSN %d to LSN %d: on the first, %s", op.ID, lower, upper, first)
		}
	}
	return nil
}
