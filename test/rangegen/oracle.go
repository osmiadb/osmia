package rangegen

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// BoundaryRole classifies each automated boundary-mutation probe so tests can
// assert non-zero coverage and zero false positives/negatives across every role.
type BoundaryRole int

const (
	RoleCoverNonCoveredUpdate BoundaryRole = iota
	RoleCoverCoveredUpdate
	RolePageBeforeStart
	RolePageInsideWindow
	RolePageAtLookahead
	RolePageLookaheadNonKeyUpdate
	RolePagePastStop
	RoleRefVisitedTarget
	RoleRefUnvisitedOrNull
	RoleRefTerminalPKElision
	RoleCheckNoLinkMatch
	RoleCheckNoLinkAdjacentOrNull
	RoleUniqueMultiNullCoexist
	RoleUniqueNonNullCollision
	RoleUpsertOnConflictMatch
	RoleOverlayEmptyChunkPhantom
	RoleTruncateTable
	RoleTenantPrevBucket
	RoleTenantSameBucketPrev
	RoleTenantSameBucketPrefixExt
	RoleTenantSameBucketNext
	RoleTenantNextBucket
	RoleRangeIn
	RoleRangeOut
	// RoleOptionalOmittedColumn updates a column that only the OPTIONAL
	// items that the request omits read.
	RoleOptionalOmittedColumn
)

// String returns the canonical name of r.
func (r BoundaryRole) String() string {
	names := [...]string{
		RoleCoverNonCoveredUpdate:     "CoverNonCoveredUpdate",
		RoleCoverCoveredUpdate:        "CoverCoveredUpdate",
		RolePageBeforeStart:           "PageBeforeStart",
		RolePageInsideWindow:          "PageInsideWindow",
		RolePageAtLookahead:           "PageAtLookahead",
		RolePageLookaheadNonKeyUpdate: "PageLookaheadNonKeyUpdate",
		RolePagePastStop:              "PagePastStop",
		RoleRefVisitedTarget:          "RefVisitedTarget",
		RoleRefUnvisitedOrNull:        "RefUnvisitedOrNull",
		RoleRefTerminalPKElision:      "RefTerminalPKElision",
		RoleCheckNoLinkMatch:          "CheckNoLinkMatch",
		RoleCheckNoLinkAdjacentOrNull: "CheckNoLinkAdjacentOrNull",
		RoleUniqueMultiNullCoexist:    "UniqueMultiNullCoexist",
		RoleUniqueNonNullCollision:    "UniqueNonNullCollision",
		RoleUpsertOnConflictMatch:     "UpsertOnConflictMatch",
		RoleOverlayEmptyChunkPhantom:  "OverlayEmptyChunkPhantom",
		RoleTruncateTable:             "TruncateTable",
		RoleTenantPrevBucket:          "TenantPrevBucket",
		RoleTenantSameBucketPrev:      "TenantSameBucketPrev",
		RoleTenantSameBucketPrefixExt: "TenantSameBucketPrefixExt",
		RoleTenantSameBucketNext:      "TenantSameBucketNext",
		RoleTenantNextBucket:          "TenantNextBucket",
		RoleRangeIn:                   "RangeIn",
		RoleRangeOut:                  "RangeOut",
		RoleOptionalOmittedColumn:     "OptionalOmittedColumn",
	}
	if r >= 0 && int(r) < len(names) {
		return names[r]
	}
	return fmt.Sprintf("BoundaryRole(%d)", r)
}

// AllBoundaryRoles returns every BoundaryRole in canonical order.
func AllBoundaryRoles() []BoundaryRole {
	return []BoundaryRole{
		RoleCoverNonCoveredUpdate,
		RoleCoverCoveredUpdate,
		RolePageBeforeStart,
		RolePageInsideWindow,
		RolePageAtLookahead,
		RolePageLookaheadNonKeyUpdate,
		RolePagePastStop,
		RoleRefVisitedTarget,
		RoleRefUnvisitedOrNull,
		RoleRefTerminalPKElision,
		RoleCheckNoLinkMatch,
		RoleCheckNoLinkAdjacentOrNull,
		RoleUniqueMultiNullCoexist,
		RoleUniqueNonNullCollision,
		RoleUpsertOnConflictMatch,
		RoleOverlayEmptyChunkPhantom,
		RoleTruncateTable,
		RoleTenantPrevBucket,
		RoleTenantSameBucketPrev,
		RoleTenantSameBucketPrefixExt,
		RoleTenantSameBucketNext,
		RoleTenantNextBucket,
		RoleRangeIn,
		RoleRangeOut,
		RoleOptionalOmittedColumn,
	}
}

// OracleMode selects between SpecPromises (black-box conformance) and
// ExactPhysical (white-box package precision with zero MayConflict).
type OracleMode int

const (
	SpecPromises OracleMode = iota
	ExactPhysical
)

// ConflictVerdict is Layer 2's predicted conflict classification.
type ConflictVerdict int

const (
	MustNotConflict ConflictVerdict = iota
	MustConflict
	MayConflict
)

// String returns the name of v.
func (v ConflictVerdict) String() string {
	switch v {
	case MustNotConflict:
		return "MustNotConflict"
	case MustConflict:
		return "MustConflict"
	case MayConflict:
		return "MayConflict"
	default:
		return "UnknownVerdict"
	}
}

// PrecisionPrediction is the Layer 2 oracle output for one (Tx A, Tx B) pair.
type PrecisionPrediction struct {
	Verdict      ConflictVerdict
	MinStep      int
	PrimaryMeta  map[string]string
	AllowedMetas []map[string]string
}

// MatchesMeta reports whether got matches any expected TX_CONFLICT metadata map.
func (p PrecisionPrediction) MatchesMeta(got map[string]string) bool {
	for _, want := range p.AllowedMetas {
		if maps.Equal(got, want) {
			return true
		}
	}
	return false
}

// PredictConflict computes Layer 2 PrecisionOracle's verdict and expected
// TX_CONFLICT metadata for Tx A's recorded physical ReadSpans against Tx B's
// physical WriteFootprint.
//
// In ExactPhysical mode, MayConflict is NEVER returned: every read-write pair
// resolves deterministically to MustConflict or MustNotConflict with exact
// minimum StepIndex attribution.
//
// In SpecPromises mode, covering-scan and lookahead non-key optimizations (not
// promised by the specification) resolve to MayConflict while all spec-promised
// boundaries remain MustConflict or MustNotConflict.
func PredictConflict(txARes *TxShadowResult, txBWrites WriteFootprint, role BoundaryRole, mode OracleMode, includeStep bool) PrecisionPrediction {
	minStep := -1
	var hitSources []ReadSource
	addSource := func(src ReadSource) {
		if !slices.ContainsFunc(hitSources, src.Equal) {
			hitSources = append(hitSources, src)
		}
	}

	for _, rs := range txARes.Reads {
		if minStep >= 0 && rs.StepIndex > minStep {
			break
		}
		if readIntersectsWrites(rs, txBWrites) {
			if minStep < 0 {
				minStep = rs.StepIndex
			}
			addSource(rs.Source)
		}
	}

	if minStep >= 0 {
		allowed := make([]map[string]string, len(hitSources))
		for i, src := range hitSources {
			allowed[i] = src.ConflictMeta(minStep, includeStep)
		}
		return PrecisionPrediction{
			Verdict:      MustConflict,
			MinStep:      minStep,
			PrimaryMeta:  allowed[0],
			AllowedMetas: allowed,
		}
	}

	// Physical read-set did NOT intersect Tx B's write-set.
	if mode == ExactPhysical {
		return PrecisionPrediction{Verdict: MustNotConflict, MinStep: -1}
	}

	// In SpecPromises mode, non-conflicts that depend solely on internal covering
	// or UNIQUE lookahead base-row elision are not specification promises.
	switch role {
	case RoleCoverNonCoveredUpdate, RolePageLookaheadNonKeyUpdate:
		return PrecisionPrediction{Verdict: MayConflict, MinStep: -1}
	case RoleCoverCoveredUpdate, RolePageBeforeStart, RolePageInsideWindow,
		RolePageAtLookahead, RolePagePastStop, RoleRefVisitedTarget,
		RoleRefUnvisitedOrNull, RoleRefTerminalPKElision, RoleCheckNoLinkMatch,
		RoleCheckNoLinkAdjacentOrNull, RoleUniqueMultiNullCoexist,
		RoleUniqueNonNullCollision, RoleUpsertOnConflictMatch,
		RoleOverlayEmptyChunkPhantom, RoleTruncateTable, RoleTenantPrevBucket,
		RoleTenantSameBucketPrev, RoleTenantSameBucketPrefixExt,
		RoleTenantSameBucketNext, RoleTenantNextBucket, RoleRangeIn,
		RoleRangeOut, RoleOptionalOmittedColumn:
		return PrecisionPrediction{Verdict: MustNotConflict, MinStep: -1}
	}
	return PrecisionPrediction{Verdict: MustNotConflict, MinStep: -1}
}

func readIntersectsWrites(rs ReadSpan, writes WriteFootprint) bool {
	for _, wr := range writes.Ranges {
		if rs.MatchesWriteRange(wr) {
			return true
		}
	}
	for _, wk := range writes.Keys {
		if rs.MatchesWriteKey(wk) {
			return true
		}
	}
	return false
}

// VerifySerialSoundness implements Layer 1 SoundnessOracle (100% of
// non-conflicting commits — zero skips).
//
// Whenever Tx A commits after Tx B without TX_CONFLICT, it evaluates
// S0 -> Tx B -> Tx A serially on ShadowDB and verifies that:
//  1. Tx A's target step returns the exact same result rows (order-sensitive
//     when ORDER BY or pagination applies, multiset-equal otherwise), AND
//  2. The final database state matches serial post-state across all seeded
//     tables and tenants.
func VerifySerialSoundness(
	s0 *ShadowDB,
	ten string,
	txA []PlannedStmt,
	pageReq *ShadowPageReq,
	txBMut Mutation,
	gotTargetRows [][]Value,
	gotFinalDB *ShadowDB,
) error {
	// Evaluate S0 -> Tx B.
	s1 := s0.Clone()
	if _, err := s1.ApplyMutation(txBMut); err != nil {
		return fmt.Errorf("soundness: apply Tx B (%s) on S0: %w", txBMut.Kind, err)
	}
	// Evaluate S1 -> Tx A.
	serialRes, err := ShadowExecuteTx(s1, ten, txA, pageReq)
	if err != nil {
		return fmt.Errorf("soundness: serial Tx A failed after Tx B (%s) despite concurrent commit: %w", txBMut.Kind, err)
	}
	targetStmt := txA[len(txA)-1].Spec
	wantRows := serialRes.Steps[len(txA)-1].Rows

	// Compare returned rows for SELECT target steps.
	if targetStmt.Kind == StmtSelect || targetStmt.Kind == StmtSelectCorrSub {
		ordered := len(targetStmt.OrderBy) > 0 || targetStmt.PageMode != PageNone || targetStmt.Proj == ProjCount
		if diff := compareResultRows(gotTargetRows, wantRows, ordered); diff != "" {
			return fmt.Errorf("soundness: Tx A result mismatch vs serial (S0 -> Tx B -> Tx A) for %q after %v: %s",
				targetStmt.SQL, txBMut.SQLs, diff)
		}
	}

	// Compare final database state if provided.
	if gotFinalDB != nil {
		if diff := CompareDBStates(gotFinalDB, serialRes.PostDB); diff != "" {
			return fmt.Errorf("soundness: final DB mismatch vs serial (S0 -> Tx B -> Tx A) for %q after %v: %s",
				targetStmt.SQL, txBMut.SQLs, diff)
		}
	}
	return nil
}

// VerifyRows checks that got holds the rows that the last step of txA
// returns on s0, in their order when the statement orders them.
func VerifyRows(s0 *ShadowDB, ten string, txA []PlannedStmt, pageReq *ShadowPageReq, got [][]Value) error {
	res, err := ShadowExecuteTx(s0, ten, txA, pageReq)
	if err != nil {
		return err
	}
	stmt := txA[len(txA)-1].Spec
	ordered := len(stmt.OrderBy) > 0 || stmt.PageMode != PageNone || stmt.Proj == ProjCount
	if diff := compareResultRows(got, res.Steps[len(txA)-1].Rows, ordered); diff != "" {
		return fmt.Errorf("rows of %q: %s", stmt.SQL, diff)
	}
	return nil
}

func compareResultRows(got, want [][]Value, ordered bool) string {
	if len(got) != len(want) {
		return fmt.Sprintf("got %d rows (%v), want %d rows (%v)", len(got), got, len(want), want)
	}
	if ordered {
		for i := range want {
			if !TuplesEqual(got[i], want[i]) {
				return fmt.Sprintf("row %d: got %v, want %v", i, got[i], want[i])
			}
		}
		return ""
	}
	// Multiset comparison via sqlmodel's canonical row set.
	gs := sqlmodel.ResultSet(rowsToHistory(got))
	ws := sqlmodel.ResultSet(rowsToHistory(want))
	if !slices.Equal(gs, ws) {
		return fmt.Sprintf("unordered rows got %v, want %v", gs, ws)
	}
	return ""
}

func rowsToHistory(rows [][]Value) [][]history.Value {
	out := make([][]history.Value, len(rows))
	for i, r := range rows {
		out[i] = rowToHistory(r)
	}
	return out
}
