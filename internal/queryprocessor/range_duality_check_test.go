package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func (h *rdHarness) check(t *testing.T, sc *rdScenario, cov *rdCoverage) []rdMismatch {
	t.Helper()
	stmt := sc.target
	var out []rdMismatch
	fail := func(check string, probe *rdBoundaryProbe, format string, args ...any) {
		m := rdMismatch{check: check, role: -1, probe: probe, detail: fmt.Sprintf(format, args...)}
		if probe != nil {
			m.role = probe.role
		}
		out = append(out, m)
	}
	if cov != nil {
		cov.totals["scenarios"]++
		if stmt.isSelect() {
			cov.projs[stmt.proj]++
		}
		if sc.pageMode != rdPageNone {
			cov.pages[sc.pageMode]++
		}
		for _, ov := range sc.overlaySteps {
			cov.recordExpr(ov.where)
		}
		cov.recordExpr(stmt.where)
		cov.recordExpr(stmt.subWhere)
	}

	explainTenant := sc.tenant
	if stmt.crossTenant {
		explainTenant = ""
	}
	expRows, err := h.main.explain(t, explainTenant, stmt, sc.pageSize)
	if err != nil {
		fail("explain_error", nil, "%v", err)
		return out
	}
	if cov != nil {
		cov.totals["explain"]++
		for _, tag := range rdCoverageTags(h.cluster, sc, expRows) {
			cov.tags[tag]++
		}
	}
	for _, msg := range h.checkPinnedExplain(sc, expRows, cov) {
		fail("explain_pinned", nil, "%s", msg)
	}
	if stmt.crossTenant {
		return append(out, h.checkCrossTenant(t, sc, expRows, cov)...)
	}

	tok, err := h.preparePageToken(t, sc)
	if err != nil {
		fail("page_error", nil, "%v", err)
		return out
	}
	// Single-tx parity against sqlmodel (non-cut and drained paginated scenarios).
	if stmt.isSelect() && sc.pageMode != rdPageByteCutoff {
		var gotRows [][]rdValue
		if sc.pageMode == rdPageNone {
			txP, resP, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), "", access.DefaultPageScanLimit(), false)
			if txP != nil {
				_ = txP.Close()
			}
			if err != nil {
				fail("direct_error", nil, "%v", err)
				return out
			}
			gotRows = rdTypesToRDValues(t, rdColTypes(resP.Columns), resP.Rows)
		} else {
			gotRows = h.drainAllRowsDirect(t, h.main, sc.tenant, sc.allSteps(), "", false)
		}
		if err := h.verifySingleTxParity(t, sc, gotRows); err != nil {
			fail("sqlmodel_parity", nil, "%v", err)
		} else if cov != nil {
			cov.totals["sqlmodel_parity"]++
		}
	}

	scanLimit := access.DefaultPageScanLimit()
	if sc.pageMode == rdPageByteCutoff {
		scanLimit, err = access.BytesPageScanLimit(1)
		if err != nil {
			fail("cutoff", nil, "%v", err)
			return out
		}
	}
	txA, directRes, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), tok, scanLimit, false)
	if err != nil {
		fail("direct_error", nil, "%v", err)
		return out
	}
	reqA, _, err := txA.Request()
	if err != nil {
		_ = txA.Close()
		fail("direct_error", nil, "txA.Request: %v", err)
		return out
	}
	for _, msg := range h.checkAttribution(txA, reqA.Reads, expRows, sc) {
		fail("attribution", nil, "%s", msg)
	}
	if cov != nil {
		cov.totals["attribution"]++
	}
	if sc.pageMode == rdPageByteCutoff && directRes.NextPageToken == "" {
		fail("cutoff", nil, "BytesPageScanLimit(1) returned empty NextPageToken")
	}
	if sc.name == "reverse_bitmap_narrow_and" && !h.hasReverseBitmapRead(reqA.Reads, "p", "y") {
		fail("attribution", nil, "reverse_bitmap_narrow_and did not record a reverse bitmap read on p.y")
	}
	var pw *rdPageWindow
	if sc.pageMode != rdPageNone {
		pw = h.buildPageWindow(t, sc, directRes)
		if sc.pageMode == rdPageReversePrev && (pw == nil || pw.lookaheadRow == nil) {
			fail("page_error", nil, "reverse prev scene %s produced no reverse lookahead row", sc.name)
		}
	}
	overlapFn := func(m rdMutation) (bool, error) {
		ov, _, _, err := h.main.checkDirectConflict(t, txA, reqA.Reads, m)
		return ov, err
	}
	probes, err := rdSynthesizeProbes(h.cluster, sc, expRows, pw, overlapFn)
	_ = txA.Close()
	if err != nil {
		fail("probe_error", nil, "%v", err)
		return out
	}

	// For ByteCutoff, also verify a partial-fit limit (rdPartialLimit) on directTx.
	var partialLimit access.PageScanLimit
	if sc.pageMode == rdPageByteCutoff {
		partialLimit, err = access.BytesPageScanLimit(rdPartialLimit)
		if err != nil {
			fail("cutoff", nil, "%v", err)
			return out
		}
	}

	batchRetried := false
	batchStepChecked := false
	for _, probe := range probes {
		out = append(out, h.checkProbe(t, sc, expRows, tok, scanLimit, partialLimit, &probe, cov, &batchRetried, &batchStepChecked)...)
	}
	return out
}

func (h *rdHarness) checkProbe(
	t *testing.T,
	sc *rdScenario,
	expRows []plan.Read,
	inputTok string,
	scanLimit access.PageScanLimit,
	partialLimit access.PageScanLimit,
	probe *rdBoundaryProbe,
	cov *rdCoverage,
	batchRetried *bool,
	batchStepChecked *bool,
) []rdMismatch {
	t.Helper()
	stmt := sc.target
	var out []rdMismatch
	fail := func(check, format string, args ...any) {
		out = append(out, rdMismatch{check: check, role: probe.role, probe: probe, detail: fmt.Sprintf(format, args...)})
	}
	if cov != nil {
		cov.roles[probe.role]++
		cov.mutations[probe.mutation.kind]++
		cov.totals["conflict_checks"]++
	}

	// Overlap consistency on fresh direct snapshot.
	probeTxA, _, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), inputTok, scanLimit, false)
	if err != nil {
		fail("direct_error", "%v", err)
		return out
	}
	reqA, _, err := probeTxA.Request()
	if err != nil {
		_ = probeTxA.Close()
		fail("direct_error", "probeTxA.Request: %v", err)
		return out
	}
	directWrites, err := h.main.collectWrites(t, probe.mutation)
	if err != nil {
		_ = probeTxA.Close()
		fail("direct_error", "%v", err)
		return out
	}
	wantConflict, directStep, directMeta, err := rdFirstOverlap(probeTxA, reqA.Reads, directWrites)
	if err != nil {
		_ = probeTxA.Close()
		fail("direct_error", "%v", err)
		return out
	}
	if wantConflict {
		wantMin := rdEarliestStep(probeTxA, reqA.Reads, directWrites)
		if directStep != wantMin {
			fail("direct_step", "direct step=%d want earliest=%d", directStep, wantMin)
		}
		if directStep == len(sc.overlaySteps) && !h.rdMetaMatchesExplain(directMeta, expRows, sc.target, directWrites) {
			fail("attribution_conflict", "direct TX_CONFLICT meta=%v does not match EXPLAIN=%+v", directMeta, expRows)
		}
	}
	_ = probeTxA.Close()

	// Neighbor-tenant isolation: isolated single-tenant reads never conflict with another tenant's write.
	if probe.mutation.tenant != sc.tenant && wantConflict {
		fail("tenant_isolation", "isolated tenant read conflicted with neighbor %q", probe.mutation.tenant)
	}

	if cov != nil && probe.role == rdRoleOptionalOmittedColumn && !wantConflict {
		cov.totals["omitted_column_clean"]++
	}

	// Cut scenes on directTx (both 1-byte limit and partial-fit limit).
	// Check overlap separately for each limit because a larger limit reads more keys.
	if sc.pageMode == rdPageByteCutoff {
		if !wantConflict {
			tx1, res1, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), inputTok, scanLimit, false)
			if err != nil {
				if tx1 != nil {
					_ = tx1.Close()
				}
				fail("direct_error", "%v", err)
			} else {
				req1, _, rerr := tx1.Request()
				_ = tx1.Close()
				if rerr != nil {
					fail("direct_error", "%v", rerr)
				} else if !rdAnyOverlap(req1.Reads, directWrites) {
					if err := h.verifyCutSoundness(t, sc, inputTok, scanLimit, probe.mutation, res1, false); err != nil {
						fail("soundness_cut_1b", "%v", err)
					}
					h.serial.resetTenant(t, probe.mutation.tenant)
				}
			}
		}
		txP, resP, err := h.main.runDirectTx(t, sc.tenant, sc.allSteps(), inputTok, partialLimit, false)
		if err != nil {
			if txP != nil {
				_ = txP.Close()
			}
			fail("direct_error", "%v", err)
		} else {
			reqP, _, rerr := txP.Request()
			_ = txP.Close()
			if rerr != nil {
				fail("direct_error", "%v", rerr)
			} else if !rdAnyOverlap(reqP.Reads, directWrites) {
				full := h.drainAllRowsDirect(t, h.main, sc.tenant, sc.allSteps(), inputTok, false)
				if cov != nil && len(resP.Rows) >= 2 && len(resP.Rows) < len(full) && resP.NextPageToken != "" {
					cov.totals["partial_cut_multi_row"]++
				}
				if err := h.verifyCutSoundness(t, sc, inputTok, partialLimit, probe.mutation, resP, false); err != nil {
					fail("soundness_cut_partial", "%v", err)
				}
				h.serial.resetTenant(t, probe.mutation.tenant)
			}
		}
		if cov != nil {
			if wantConflict {
				cov.totals["conflicts"]++
			} else {
				cov.totals["clean"]++
			}
		}
		return out
	}

	// Interactive Tx A + concurrent batch Tx B commit.
	h.logSeq++
	tenID := h.main.tenant(t, sc.tenant)
	var gotRes exec.Result
	commitErr := h.main.p.Transaction(t.Context(), Begin{Tenant: tenID, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
		for _, ov := range sc.overlaySteps {
			if _, err := tx.Execute(Step{SQL: ov.sql, Params: rdToParamMap(t, ov)}); err != nil {
				return Rollback, err
			}
		}
		res, err := tx.Execute(Step{
			SQL:       stmt.sql,
			Params:    rdToParamMap(t, stmt),
			PageSize:  sc.pageSize,
			PageToken: inputTok,
		})
		if err != nil {
			return Rollback, err
		}
		gotRes = res
		if sc.isReadOnly || gotRes.ChangedCount == opt.Some[uint64](0) {
			if _, err := tx.Execute(Step{
				SQL:    "INSERT INTO log (id) VALUES ($p1)",
				Params: ParamMap{"p1": {State: bind.ParamValue, Value: types.Int64Value(h.logSeq)}},
			}); err != nil {
				return Rollback, err
			}
		}
		h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
		return Commit, nil
	})
	ce, isCE := errors.AsType[*dberr.Error](commitErr)
	gotConflict := isCE && ce.Reason() == reasons.TxConflict
	switch {
	case commitErr != nil && !gotConflict:
		fail("commit_error", "unexpected Commit error: %v (SQL=%q)", commitErr, stmt.sql)
	case gotConflict != wantConflict:
		fail("interactive_conflict", "interactive conflict=%v, want %v (SQL=%q)", gotConflict, wantConflict, stmt.sql)
	case gotConflict:
		if cov != nil {
			cov.totals["conflicts"]++
		}
		meta := rdErrorMetadata(t, ce)
		if _, hasStep := meta["stepIndex"]; hasStep {
			fail("interactive_step", "interactive TX_CONFLICT included stepIndex: %v", meta)
		}
		if directStep == len(sc.overlaySteps) && !h.rdMetaMatchesExplain(meta, expRows, sc.target, directWrites) {
			fail("attribution_conflict", "interactive TX_CONFLICT meta=%v does not match EXPLAIN=%+v", meta, expRows)
		}
	}

	// Non-cut serial soundness: compare SELECT rows/tokens, DML counts/RETURNING, and final table rows.
	if commitErr == nil {
		h.serial.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
		compared := false
		if sc.isReadOnly && stmt.isSelect() {
			serialTx, serialRes, err := h.serial.runDirectTx(t, sc.tenant, sc.allSteps(), inputTok, scanLimit, false)
			if serialTx != nil {
				_ = serialTx.Close()
			}
			if err != nil {
				fail("soundness", "serial TxA failed: %v", err)
			} else {
				compared = true
				gotRows := rdTypesToRDValues(t, rdColTypes(gotRes.Columns), gotRes.Rows)
				wantRows := rdTypesToRDValues(t, rdColTypes(serialRes.Columns), serialRes.Rows)
				ordered := len(stmt.orderBy) > 0 || sc.pageMode != rdPageNone || stmt.proj == rdProjCount
				if diff := rdCompareResultRows(gotRows, wantRows, ordered); diff != "" {
					fail("soundness_rows", "%s", diff)
				}
				if (gotRes.NextPageToken != "") != (serialRes.NextPageToken != "") {
					fail("soundness_next_tok", "next_page_token presence got=%t serial=%t", gotRes.NextPageToken != "", serialRes.NextPageToken != "")
				}
				if (gotRes.PrevPageToken != "") != (serialRes.PrevPageToken != "") {
					fail("soundness_prev_tok", "prev_page_token presence got=%t serial=%t", gotRes.PrevPageToken != "", serialRes.PrevPageToken != "")
				}
			}
		} else {
			if msg := h.verifyDMLSerialSoundness(t, sc, inputTok, probe.mutation, gotRes); msg != "" {
				fail("soundness_dml", "%s", msg)
			} else {
				compared = true
			}
		}
		h.serial.resetTenant(t, probe.mutation.tenant)
		if !sc.isReadOnly && probe.mutation.tenant != sc.tenant {
			h.serial.resetTenant(t, sc.tenant)
		}
		if cov != nil {
			cov.totals["clean"]++
			if compared {
				cov.totals["soundness"]++
			}
		}
	}

	// Restore mutated tenant(s) before interleaved read-only and batch-retry checks.
	h.main.resetTenant(t, probe.mutation.tenant)
	if commitErr == nil && !sc.isReadOnly && probe.mutation.tenant != sc.tenant {
		h.main.resetTenant(t, sc.tenant)
	}

	// Read-only paths: Query, ExecuteBatch{ReadOnly:true}, and Begin{ReadOnly:true}
	// never conflict when a conflicting TxB commits between snapshot open and completion.
	if sc.isReadOnly && wantConflict && sc.pageMode == rdPageNone {
		qSink := rdInterleaveSink{onCols: func() {
			h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
		}}
		if err := h.main.p.Query(t.Context(), tenID, stmt.sql, rdToParamMap(t, stmt), &qSink); err != nil {
			fail("read_only", "Query failed under concurrent write: %v", err)
		} else if !qSink.once {
			fail("read_only", "Query interleaving hook did not fire")
		}
		h.main.resetTenant(t, probe.mutation.tenant)

		batchInterleaved := false
		if _, _, err := h.main.p.ExecuteBatch(t.Context(), Batch{
			Tenant:   tenID,
			Steps:    []Step{{SQL: stmt.sql, Params: rdToParamMap(t, stmt)}},
			ReadOnly: true,
			Auth:     DataBatch(internalcap.MintLoopbackDataTx()),
			SetWatermark: func(string) {
				if !batchInterleaved {
					batchInterleaved = true
					h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
				}
			},
		}); err != nil {
			fail("read_only", "ExecuteBatch ReadOnly failed under concurrent write: %v", err)
		} else if !batchInterleaved {
			fail("read_only", "ExecuteBatch ReadOnly interleaving hook did not fire")
		}
		h.main.resetTenant(t, probe.mutation.tenant)

		txInterleaved := false
		if err := h.main.p.Transaction(t.Context(), Begin{Tenant: tenID, ReadOnly: true, Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
			if _, err := tx.Execute(Step{SQL: stmt.sql, Params: rdToParamMap(t, stmt)}); err != nil {
				return Rollback, err
			}
			txInterleaved = true
			h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
			return Commit, nil
		}); err != nil {
			fail("read_only", "Begin ReadOnly failed under concurrent write: %v", err)
		} else if !txInterleaved {
			fail("read_only", "Begin ReadOnly interleaving hook did not fire")
		}
		h.main.resetTenant(t, probe.mutation.tenant)
		if cov != nil {
			cov.totals["read_only"]++
		}
	}

	// Exercise batch OCC retry via Fit on one conflicting scenario per scenario.
	if sc.isReadOnly && wantConflict && sc.pageMode == rdPageNone && !*batchRetried && probe.mutation.tenant == sc.tenant {
		*batchRetried = true
		h.logSeq++
		attempts := 0
		steps := []Step{
			{SQL: stmt.sql, Params: rdToParamMap(t, stmt)},
			{SQL: "INSERT INTO log (id) VALUES ($p1)", Params: ParamMap{"p1": {State: bind.ParamValue, Value: types.Int64Value(h.logSeq)}}},
		}
		if _, err := h.main.p.ExecuteTx(t.Context(), tenID, steps, func([]exec.Result) error {
			attempts++
			if attempts == 1 {
				h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
			}
			return nil
		}, nil); err != nil {
			fail("batch_retry", "ExecuteTx retry failed: %v", err)
		} else if attempts < 2 {
			fail("batch_retry", "ExecuteTx committed in %d attempt(s) despite conflicting TxB", attempts)
		} else if cov != nil {
			cov.totals["batch_retry"]++
		}
		h.main.resetTenant(t, probe.mutation.tenant)
	}

	// Exercise real ExecuteTx TX_CONFLICT metadata["stepIndex"] on a multi-step batch.
	if sc.isReadOnly && wantConflict && sc.pageMode == rdPageNone && !*batchStepChecked &&
		probe.mutation.tenant == sc.tenant && probe.mutation.kind == rdMutUpdateUnindexed && len(probe.mutation.oldPK) == 1 {
		*batchStepChecked = true
		if msg := h.checkBatchConflictStepIndex(t, sc, expRows, probe.mutation); msg != "" {
			fail("batch_step_index", "%s", msg)
		} else if cov != nil {
			cov.totals["batch_conflict_step_index"]++
		}
		h.main.resetTenant(t, probe.mutation.tenant)
	}
	return out
}

func (h *rdHarness) checkCrossTenant(t *testing.T, sc *rdScenario, expRows []plan.Read, cov *rdCoverage) []rdMismatch {
	t.Helper()
	stmt := sc.target
	var out []rdMismatch
	fail := func(check string, probe *rdBoundaryProbe, format string, args ...any) {
		m := rdMismatch{check: check, role: -1, probe: probe, detail: fmt.Sprintf(format, args...)}
		if probe != nil {
			m.role = probe.role
		}
		out = append(out, m)
	}
	var sk rdSink
	if err := h.main.p.Query(t.Context(), tenant.Key{}, stmt.sql, rdToParamMap(t, stmt), &sk); err != nil {
		fail("cross_tenant_error", nil, "Query: %v", err)
		return out
	}
	if err := h.verifySingleTxParity(t, sc, rdTypesToRDValues(t, rdColTypes(sk.cols), sk.rows)); err != nil {
		fail("sqlmodel_parity", nil, "%v", err)
	} else if cov != nil {
		cov.totals["sqlmodel_parity"]++
	}
	txA, _, err := h.main.runDirectTx(t, "", sc.allSteps(), "", access.DefaultPageScanLimit(), true)
	if err != nil {
		fail("direct_error", nil, "%v", err)
		return out
	}
	defer func() { _ = txA.Close() }()
	reqA, _, err := txA.Request()
	if err != nil {
		fail("direct_error", nil, "txA.Request: %v", err)
		return out
	}
	for _, msg := range h.checkAttribution(txA, reqA.Reads, expRows, sc) {
		fail("attribution", nil, "%s", msg)
	}
	overlapFn := func(m rdMutation) (bool, error) {
		ov, _, _, err := h.main.checkDirectConflict(t, txA, reqA.Reads, m)
		return ov, err
	}
	probes, err := rdSynthesizeProbes(h.cluster, sc, expRows, nil, overlapFn)
	if err != nil {
		fail("probe_error", nil, "%v", err)
		return out
	}
	for _, probe := range probes {
		if cov != nil {
			cov.roles[probe.role]++
			cov.mutations[probe.mutation.kind]++
			cov.totals["cross_tenant_probes"]++
			cov.totals["conflict_checks"]++
		}
		// Never require MustNotConflict on CROSS TENANT neighbor writes; compare post-TxB query against sqlmodel.
		h.main.execBatch(t, probe.mutation.tenant, probe.mutation.sqls...)
		var afterSink rdSink
		if err := h.main.p.Query(t.Context(), tenant.Key{}, stmt.sql, rdToParamMap(t, stmt), &afterSink); err != nil {
			fail("cross_tenant_error", &probe, "Query after TxB: %v", err)
		} else {
			got := rdTypesToRDValues(t, rdColTypes(afterSink.cols), afterSink.rows)
			if err := h.verifySingleTxParity(t, sc, got, probe.mutation); err != nil {
				fail("soundness", &probe, "post-TxB sqlmodel parity: %v", err)
			}
		}
		h.main.resetTenant(t, probe.mutation.tenant)
	}
	return out
}

func (h *rdHarness) shrink(t *testing.T, f rdFeature, variant int, name string, input []byte, first rdMismatch) {
	t.Helper()
	var last rdMismatch
	res := choice.Shrink(input, rdShrinkBudget, func(src *choice.Source) bool {
		sc := rdGenerateScenario(h.cluster, f, variant, src, name)
		for _, m := range h.check(t, &sc, nil) {
			if m.signature() == first.signature() {
				last = m
				return true
			}
		}
		return false
	})
	if !res.Failed {
		t.Errorf("%s: failure %s does not reproduce from choices %x", name, first.signature(), input)
		return
	}
	sc := rdGenerateScenario(h.cluster, f, variant, choice.FromBytes(res.Input), name)
	t.Errorf("%s: smallest counterexample after %d runs, choices %x (variant %d):\n  %s\n  %s", name, res.Runs, res.Input, variant, sc.describe(), last)
}

func rdKeyspaceAllowed(keyType string, kind keys.Kind, isRev bool) bool {
	switch keyType {
	case "PRIMARY_KEY":
		// Covering PRIMARY_KEY scans may read reverse bitmap entries (0x01) for covered projection columns.
		return kind == keys.TableRow || kind == keys.RowIdMap || (kind == keys.IndexEntry && isRev)
	case "UNIQUE":
		// Covering UNIQUE scans may read reverse bitmap entries (0x01) for covered projection columns.
		return kind == keys.UniqueEntry || kind == keys.TableRow || kind == keys.RowIdMap || (kind == keys.IndexEntry && isRev)
	case "INDEX", "REF":
		if kind == keys.IndexEntry {
			return true
		}
		return kind == keys.RowIdMap || kind == keys.TableRow
	default:
		return false
	}
}

func rdSameReadName(a, b catalog.ReadName) bool {
	return a.ObjectType == b.ObjectType && a.Schema == b.Schema && a.Object == b.Object &&
		a.KeyType == b.KeyType && a.KeyName == b.KeyName && a.Path == b.Path &&
		slices.Equal(a.RangeColumns, b.RangeColumns)
}

func rdEarliestStep(txA *txn.Tx, reads, writes []commitrequest.Range) int {
	earliest := -1
	for ri, rr := range reads {
		for _, wr := range writes {
			if rdReadOverlaps(rr, wr) {
				s := txA.Conflicted(ri).Step
				if earliest < 0 || s < earliest {
					earliest = s
				}
			}
		}
	}
	return earliest
}

func (h *rdHarness) rdMetaMatchesExplain(meta map[string]string, expRows []plan.Read, stmt *rdStmtSpec, writes []commitrequest.Range) bool {
	if len(meta) == 0 {
		return false
	}
	// DML writes also record their own row/constraint check key with empty Path.
	if !stmt.isSelect() && meta["objectType"] == catalog.ObjectTable && meta["path"] == "" &&
		meta["objectName"] == "public."+stmt.table &&
		(meta["keyType"] == "PRIMARY_KEY" || meta["keyType"] == "UNIQUE") {
		if h.writtenMatchesRead(writes, stmt.table, meta["keyType"], meta["keyName"]) {
			return true
		}
	}
	for _, er := range expRows {
		if meta["objectType"] != er.ObjectType ||
			meta["objectName"] != er.Schema+"."+er.Object ||
			meta["keyType"] != er.KeyType ||
			meta["keyName"] != er.KeyName ||
			meta["path"] != er.Path ||
			meta["rangeColumns"] != strings.Join(er.RangeColumns, ",") {
			continue
		}
		if h.writtenMatchesRead(writes, er.Object, er.KeyType, er.KeyName) {
			return true
		}
	}
	return false
}

func (h *rdHarness) writtenMatchesRead(writes []commitrequest.Range, tableName, keyType, keyName string) bool {
	tbl, ok := h.catalogTableByName(tableName)
	if !ok {
		return false
	}
	overlaps := func(sp keyspace.Span) bool {
		for _, wr := range writes {
			if rdReadOverlaps(commitrequest.Range{Lower: sp.Start, Upper: sp.End}, wr) {
				return true
			}
		}
		return false
	}
	switch keyType {
	case "PRIMARY_KEY":
		if overlaps(tablekey.TableRowGroupSpan(tbl.ID)) || overlaps(tablekey.RowIdMapGroupSpan(tbl.ID)) {
			return true
		}
		for _, wr := range writes {
			kind, ok := keys.KindOf(wr.Lower)
			if !ok || kind != keys.IndexEntry {
				continue
			}
			tid, _, _, rest, err := tablekey.DecodeIndexEntryPrefix(wr.Lower, tbl.TenantTypeID())
			if err == nil && tid == tbl.ID && len(rest) > 0 && rest[0] == 0x01 {
				return true
			}
		}
		return false
	case "UNIQUE":
		cid, ok := rdTableUniqueID(tbl, keyName)
		if !ok {
			return false
		}
		sp, err := tablekey.UniqueEntrySpan(tbl.ID, cid, keyspace.AllTenants())
		if err != nil {
			return false
		}
		return overlaps(sp) || overlaps(tablekey.TableRowGroupSpan(tbl.ID)) || overlaps(tablekey.RowIdMapGroupSpan(tbl.ID))
	case "INDEX", "REF":
		if overlaps(tablekey.TableRowGroupSpan(tbl.ID)) || overlaps(tablekey.RowIdMapGroupSpan(tbl.ID)) {
			return true
		}
		if keyType == "INDEX" {
			idxID, ok := rdTableIndexID(tbl, keyName)
			if !ok {
				return false
			}
			sp, err := tablekey.IndexEntrySpan(tbl.ID, idxID, keyspace.AllTenants())
			if err != nil {
				return false
			}
			return overlaps(sp)
		}
		return overlaps(tablekey.IndexEntryGroupSpan(tbl.ID))
	default:
		return false
	}
}

func (h *rdHarness) hasReverseBitmapRead(reads []commitrequest.Range, tableName, colName string) bool {
	tbl, ok := h.catalogTableByName(tableName)
	if !ok {
		return false
	}
	idxID, ok := rdTableIndexID(tbl, colName)
	if !ok {
		return false
	}
	for _, rr := range reads {
		if rr.ReverseRows == nil {
			continue
		}
		kind, ok := keys.KindOf(rr.Lower)
		if !ok || kind != keys.IndexEntry {
			continue
		}
		tid, gotIdx, _, rest, err := tablekey.DecodeIndexEntryPrefix(rr.Lower, tbl.TenantTypeID())
		if err == nil && tid == tbl.ID && gotIdx == idxID && len(rest) > 0 && rest[0] == 0x01 {
			return true
		}
	}
	return false
}

// rdPinnedExplainTable returns expected whole EXPLAIN rows for deterministic
// BuildSuite statements whose range_columns and key choices are pinned.
// Statements whose range_columns or subquery/link-column plans can narrow
// further are intentionally omitted.
func rdPinnedExplainTable(name string) ([]plan.Read, bool) {
	tbl := func(object, keyType, keyName string, cols []string, path string, order plan.PageOrder) plan.Read {
		return plan.Read{
			ReadName: catalog.ReadName{
				ObjectType:   catalog.ObjectTable,
				Schema:       "public",
				Object:       object,
				KeyType:      keyType,
				KeyName:      keyName,
				RangeColumns: cols,
				Path:         path,
			},
			Order: order,
		}
	}
	switch name {
	case "proj_all_bitmap", "proj_count_bitmap", "proj_fixed_tenant", "proj_pk_only", "proj_covered_reverse":
		return []plan.Read{tbl("p", "INDEX", "x", []string{"x"}, "p", plan.NotPaged)}, true
	case "proj_covered_unique":
		return []plan.Read{tbl("p", "UNIQUE", "u1_single", []string{"u1"}, "p", plan.NotPaged)}, true
	case "proj_covered_order_only":
		return []plan.Read{tbl("p", "INDEX", "x", []string{}, "p", plan.NotPaged)}, true
	case "page_pk_fwd_first", "page_pk_fwd_follow", "page_pk_rev_prev", "page_pk_rev_last_lookahead", "page_pk_byte_cutoff", "page_pk_last_lookahead":
		return []plan.Read{tbl("p", "PRIMARY_KEY", "", []string{}, "p", plan.KeyOrderedPage)}, true
	case "page_uniq_fwd_first", "page_uniq_fwd_follow", "page_uniq_rev_prev", "page_uniq_byte_cutoff", "page_uniq_last_lookahead":
		return []plan.Read{tbl("p", "UNIQUE", "u1_single", []string{"u1"}, "p", plan.KeyOrderedPage)}, true
	case "page_bm_fwd_first", "page_bm_fwd_follow", "page_bm_byte_cutoff":
		return []plan.Read{tbl("p", "INDEX", "z", []string{}, "p", plan.KeyOrderedPage)}, true
	case "page_heap_nonkey":
		return []plan.Read{tbl("p", "PRIMARY_KEY", "", []string{}, "p", plan.HeapPage)}, true
	case "clead_pk_prefix":
		return []plan.Read{tbl("c_lead", "PRIMARY_KEY", "", []string{"parent"}, "c_lead", plan.NotPaged)}, true
	default:
		return nil, false
	}
}

func rdRowsEqual(a, b [][]rdValue) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for j := range a[i] {
			if !a[i][j].equal(b[i][j]) {
				return false
			}
		}
	}
	return true
}

func rdCompareResultRows(got, want [][]rdValue, ordered bool) string {
	if len(got) != len(want) {
		return fmt.Sprintf("got %d rows (%v), want %d rows (%v)", len(got), got, len(want), want)
	}
	if ordered {
		for i := range want {
			if !rdRowsEqual(got[i:i+1], want[i:i+1]) {
				return fmt.Sprintf("row %d: got %v, want %v", i, got[i], want[i])
			}
		}
		return ""
	}
	gs := sqlmodel.ResultSet(rdRowsToHistory(got))
	ws := sqlmodel.ResultSet(rdRowsToHistory(want))
	if !slices.Equal(gs, ws) {
		return fmt.Sprintf("unordered rows got %v, want %v", gs, ws)
	}
	return ""
}

func rdRowsToHistory(rows [][]rdValue) [][]history.Value {
	out := make([][]history.Value, len(rows))
	for i, r := range rows {
		hr := make([]history.Value, len(r))
		for j, v := range r {
			hr[j] = v.toHistory()
		}
		out[i] = hr
	}
	return out
}

func rdToHistoryParams(parsed *syntax.Parsed, spec *rdStmtSpec) []history.Value {
	out := make([]history.Value, len(parsed.ParamNames))
	for i, name := range parsed.ParamNames {
		idx, err := strconv.Atoi(strings.TrimPrefix(name, "p"))
		if err != nil || idx < 1 || idx > len(spec.params) {
			out[i] = history.OmittedValue()
			continue
		}
		if spec.absent[idx-1] {
			out[i] = history.OmittedValue()
			continue
		}
		out[i] = spec.params[idx-1].toHistory()
	}
	return out
}

func rdColTypes(cols []bind.Column) []types.Type {
	out := make([]types.Type, len(cols))
	for i, c := range cols {
		out[i] = c.Type
	}
	return out
}

type rdSink struct {
	cols []bind.Column
	rows [][]types.Value
}

func (s *rdSink) Columns(cols []bind.Column) error {
	s.cols = slices.Clone(cols)
	return nil
}

func (s *rdSink) Row(v []types.Value) error {
	s.rows = append(s.rows, slices.Clone(v))
	return nil
}

func rdToParamMap(t *testing.T, spec *rdStmtSpec) ParamMap {
	t.Helper()
	if len(spec.params) == 0 {
		return nil
	}
	out := make(ParamMap, len(spec.params))
	for i, v := range spec.params {
		if spec.absent[i] {
			continue
		}
		tv := rdToTypesValue(t, v)
		slot := bind.ParamSlot{State: bind.ParamValue, Value: tv}
		if tv.IsNull() {
			slot = bind.ParamSlot{State: bind.ParamNull, Value: types.Null()}
		}
		out["p"+strconv.Itoa(i+1)] = slot
	}
	return out
}

func rdToTypesValue(t *testing.T, v rdValue) types.Value {
	t.Helper()
	if v.null {
		return types.Null()
	}
	none := func() types.Value {
		t.Fatalf("unsupported value kind %s", v.kind.Name())
		return types.Null()
	}
	return v.kind.Match(sqltypes.Cases[func() types.Value]{
		Bool:   none,
		Int64:  func() types.Value { return types.Int64Value(v.intV) },
		Uint64: none,
		Decimal: func() types.Value {
			d, err := decimal.Parse(v.text())
			if err != nil {
				t.Fatal(err)
			}
			return types.DecimalValue(d)
		},
		Float64:   none,
		String:    func() types.Value { return types.StringValue(v.str) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() types.Value {
			elems := make([]types.Value, len(v.elems))
			for i, s := range v.elems {
				elems[i] = types.StringValue(s)
			}
			return types.ArrayValue(elems)
		},
		Struct: none,
		Map:    none,
	})()
}

func rdFromTypesValue(t *testing.T, k sqltypes.Type, v types.Value) rdValue {
	t.Helper()
	if v.IsNull() {
		return rdNullVal(k)
	}
	none := func() rdValue {
		t.Fatalf("unsupported value kind %s", k.Name())
		return rdValue{}
	}
	return k.Match(sqltypes.Cases[func() rdValue]{
		Bool:   none,
		Int64:  func() rdValue { return rdIntVal(v.AsInt64()) },
		Uint64: none,
		Decimal: func() rdValue {
			s := v.AsDecimal().Format(2)
			neg := strings.HasPrefix(s, "-")
			whole, frac, _ := strings.Cut(strings.TrimPrefix(s, "-"), ".")
			frac = (frac + "00")[:2]
			var n int64
			for i := range len(whole) {
				n = n*10 + int64(whole[i]-'0')
			}
			n = n*100 + int64(frac[0]-'0')*10 + int64(frac[1]-'0')
			if neg {
				n = -n
			}
			return rdDecVal(n)
		},
		Float64:   none,
		String:    func() rdValue { return rdStrVal(v.AsString()) },
		Bytes:     none,
		Uuid:      none,
		Timestamp: none,
		Date:      none,
		Interval:  none,
		Json:      none,
		Array: func() rdValue {
			src := v.Elems()
			elems := make([]string, len(src))
			for i, e := range src {
				elems[i] = e.AsString()
			}
			return rdArrVal(elems...)
		},
		Struct: none,
		Map:    none,
	})()
}

func rdErrorMetadata(t *testing.T, e *dberr.Error) map[string]string {
	t.Helper()
	ce := e.Wire("")
	for _, d := range ce.Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			return maps.Clone(info.GetMetadata())
		}
	}
	return nil
}

type rdSharedHistoryRouter struct {
	ShardRouter
	dbHistory opt.Val[ids.DatabaseHistory]
	stampKey  opt.Val[stamp.SigningKey]
}

func (r rdSharedHistoryRouter) DatabaseHistory() opt.Val[ids.DatabaseHistory] { return r.dbHistory }
func (r rdSharedHistoryRouter) SignStamp(st ids.Stamp) (string, error) {
	return signStampWith(r.dbHistory, r.stampKey, st)
}
func (r rdSharedHistoryRouter) VerifyStamp(p stamp.Parsed) (ids.Stamp, error) {
	return verifyStampWith(r.dbHistory, r.stampKey, p)
}

type rdDirectSnapshot struct {
	*statemachine.View
	cv    *catalog.Version
	cats  *catalog.Versions
	taken time.Time
}

func (s *rdDirectSnapshot) Taken() time.Time          { return s.taken }
func (s *rdDirectSnapshot) Catalog() *catalog.Version { return s.cv }
func (s *rdDirectSnapshot) Check() error              { return nil }
func (s *rdDirectSnapshot) Columnar() (txn.ColumnarReader, bool) {
	return txn.StateReader(s.View), true
}
func (s *rdDirectSnapshot) Close() error {
	s.cats.Release(s.cv)
	return s.View.Close()
}

type rdDirectLeader struct{ nextRowID uint64 }

func (l *rdDirectLeader) NewObjectID() (uint64, error) { l.nextRowID++; return l.nextRowID, nil }
func (l *rdDirectLeader) TakeNumber(_ context.Context, _ commitrequest.Mark, _, _ uint64, _ logentry.LSN) (uint64, error) {
	l.nextRowID++
	return l.nextRowID, nil
}
func (l *rdDirectLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	cur := l.nextRowID
	for _, tk := range takes {
		next := max(cur, tk.Floor) + 1
		if next != tk.Want {
			obs := make([]uint64, len(takes))
			for j := range obs {
				obs[j] = l.nextRowID
			}
			return commitrequest.CounterTakesMismatch{Observed: obs}, nil
		}
		cur = next
	}
	l.nextRowID = cur
	return commitrequest.CounterTakesMatched{}, nil
}

type rdDirectExecLeader struct{}

func (rdDirectExecLeader) NewV7() uuid.UUID       { return uuid.NewV4() }
func (rdDirectExecLeader) NewV4() uuid.UUID       { return uuid.NewV4() }
func (rdDirectExecLeader) Server() sysview.Server { return sysview.Server{} }
func (rdDirectExecLeader) SystemLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.LookupFunc {
	return nil
}
func (rdDirectExecLeader) SystemShardLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.ShardLookupFunc {
	return nil
}
func (rdDirectExecLeader) SystemJobsLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.JobsLookupFunc {
	return nil
}
