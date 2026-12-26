package main

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiadefsv1 "github.com/osmiadb/osmia/internal/gen/osmia/defs/v1"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/genproto/googleapis/rpc/code"
)

const (
	defaultErrorDomain  = errorDomain("osmiadb")
	authorizationHeader = "authorization"
)

type loadedSuite struct {
	file  relPath
	suite *contractv1.ContractSuite
}

type reasonKey string

type claimTarget interface {
	isClaimTarget()
	String() string
	coverageTarget() coverageTarget
}

type coverageTarget interface {
	isCoverageTarget()
	String() string
}

type reasonTarget struct {
	reason reasonKey
	code   connect.Code
}

func (reasonTarget) isClaimTarget()                   {}
func (reasonTarget) isCoverageTarget()                {}
func (t reasonTarget) coverageTarget() coverageTarget { return t }
func (t reasonTarget) String() string                 { return fmt.Sprintf("reason %q", t.reason) }

type codeOnlyRowTarget struct {
	code connect.Code
}

func (codeOnlyRowTarget) isClaimTarget()                   {}
func (codeOnlyRowTarget) isCoverageTarget()                {}
func (t codeOnlyRowTarget) coverageTarget() coverageTarget { return t }
func (t codeOnlyRowTarget) String() string                 { return fmt.Sprintf("code_only_row %s", t.code) }

type codeFallbackTarget struct {
	code connect.Code
}

func (codeFallbackTarget) isClaimTarget()                   {}
func (codeFallbackTarget) isCoverageTarget()                {}
func (t codeFallbackTarget) coverageTarget() coverageTarget { return t }
func (t codeFallbackTarget) String() string                 { return fmt.Sprintf("code_fallback %s", t.code) }

type otherFallbackTarget struct {
	code connect.Code
}

func (otherFallbackTarget) isClaimTarget()                   {}
func (t otherFallbackTarget) coverageTarget() coverageTarget { return otherFallbackAllTarget{} }
func (t otherFallbackTarget) String() string                 { return fmt.Sprintf("other_code_fallback %s", t.code) }

type otherFallbackAllTarget struct{}

func (otherFallbackAllTarget) isCoverageTarget() {}
func (otherFallbackAllTarget) String() string    { return "other_code_fallback" }

func isFallbackClaim(target claimTarget) bool {
	switch target.(type) {
	case codeFallbackTarget, otherFallbackTarget:
		return true
	case reasonTarget, codeOnlyRowTarget:
		return false
	}
	return false
}

type coverageKey struct {
	target    coverageTarget
	condition contractv1.RetryCondition
	retry     bool
}

type errorPair struct {
	code   connect.Code
	reason reasonKey
}

type metaEntry struct {
	key string
	val string
}

type errorIdentity interface {
	isErrorIdentity()
	errCode() connect.Code
	matchesIdentity(other errorIdentity) bool
	describe() string
}

type bareError struct {
	code connect.Code
}

func (bareError) isErrorIdentity()        {}
func (e bareError) errCode() connect.Code { return e.code }
func (e bareError) matchesIdentity(other errorIdentity) bool {
	o, ok := other.(bareError)
	return ok && e.code == o.code
}
func (e bareError) describe() string {
	return fmt.Sprintf("(%s, omit=true)", e.code)
}

type infoError struct {
	code     connect.Code
	reason   reasonKey
	domain   errorDomain
	metadata []metaEntry
}

func (infoError) isErrorIdentity()        {}
func (e infoError) errCode() connect.Code { return e.code }
func (e infoError) matchesIdentity(other errorIdentity) bool {
	o, ok := other.(infoError)
	return ok && e.code == o.code && e.reason == o.reason && e.domain == o.domain
}
func (e infoError) describe() string {
	return fmt.Sprintf("(%s, %q, domain=%q, omit=false)", e.code, e.reason, e.domain)
}

func makeErrorIdentity(spec *contractv1.RpcErrorSpec) (errorIdentity, bool) {
	if spec == nil {
		return nil, false
	}
	c := connect.Code(spec.GetCode())
	if spec.GetOmitErrorInfo() {
		return bareError{code: c}, true
	}
	domain := cmp.Or(errorDomain(spec.GetDomain()), defaultErrorDomain)
	return infoError{
		code:     c,
		reason:   reasonKey(spec.GetReason()),
		domain:   domain,
		metadata: makeMetaEntries(spec.GetMetadata()),
	}, true
}

type unlistedShape uint8

const (
	shapeOmitErrorInfo unlistedShape = iota + 1
	shapeUnknownReason
	shapeMismatchedPair
)

func (s unlistedShape) String() string {
	switch s {
	case shapeOmitErrorInfo:
		return "omit_error_info"
	case shapeUnknownReason:
		return "unknown_reason"
	case shapeMismatchedPair:
		return "mismatched_code_reason"
	default:
		return fmt.Sprintf("unlistedShape(%d)", s)
	}
}

type retryStreamScope uint8

const (
	streamRetryNone retryStreamScope = iota + 1
	streamRetryConsumeOnly
	streamRetryWatchAndConsume
)

func streamScopeFor(target coverageTarget) retryStreamScope {
	switch t := target.(type) {
	case reasonTarget:
		if t.code != connect.CodeAborted {
			return streamRetryWatchAndConsume
		}
		return streamRetryNone
	case codeOnlyRowTarget:
		if t.code != connect.CodeAborted {
			return streamRetryWatchAndConsume
		}
		return streamRetryNone
	case codeFallbackTarget:
		if t.code == connect.CodeAborted {
			return streamRetryConsumeOnly
		}
		return streamRetryWatchAndConsume
	case otherFallbackAllTarget:
		return streamRetryWatchAndConsume
	}
	return streamRetryNone
}

// expectedPolicy is the single authoritative mapping from a defs/reasons.txtpb
// Retry policy, its stream retry scope, and a RetryCondition to whether the
// condition applies and whether the SDK must retry. Both claim validation and
// required coverage enumeration derive from this function.
func expectedPolicy(policy osmiadefsv1.Retry, scope retryStreamScope, cond contractv1.RetryCondition) (expectedRetry bool, applicable bool) {
	switch policy {
	case osmiadefsv1.Retry_RETRY_ALWAYS:
		switch cond {
		case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW:
			return true, true
		case contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW:
			return false, true
		case contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT:
			if scope == streamRetryWatchAndConsume {
				return true, true
			}
			return false, false
		case contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT:
			if scope == streamRetryWatchAndConsume || scope == streamRetryConsumeOnly {
				return true, true
			}
			return false, false
		case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN,
			contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
			return false, false
		}
	case osmiadefsv1.Retry_RETRY_SAFE_OR_IDEMPOTENT:
		switch cond {
		case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT:
			return true, true
		case contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW:
			return false, true
		case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
			return false, false
		}
	case osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY:
		switch cond {
		case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY:
			return true, true
		case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY:
			return false, true
		case contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN,
			contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
			return false, false
		}
	case osmiadefsv1.Retry_RETRY_WITH_NEW_TOKEN:
		switch cond {
		case contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK:
			return true, true
		case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK:
			return false, true
		case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN,
			contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
			return false, false
		}
	case osmiadefsv1.Retry_RETRY_NEVER:
		switch cond {
		case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY:
			return false, true
		case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN,
			contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
			contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW,
			contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK,
			contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
			return false, false
		}
	case osmiadefsv1.Retry_RETRY_UNSPECIFIED:
		return false, false
	}
	return false, false
}

func allRetryConditions() []contractv1.RetryCondition {
	nums := slices.Sorted(maps.Values(contractv1.RetryCondition_value))
	out := make([]contractv1.RetryCondition, 0, len(nums))
	for _, n := range nums {
		c := contractv1.RetryCondition(n)
		if c != contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED {
			out = append(out, c)
		}
	}
	return out
}

type reasonsUniverse struct {
	rows          []reasons.Error
	byPair        map[errorPair]osmiadefsv1.Retry
	byReason      map[reasonKey]connect.Code
	byReasonRetry map[reasonKey]osmiadefsv1.Retry
	byCodeOnly    map[connect.Code]osmiadefsv1.Retry
	fallbacks     []reasons.CodeFallback
	fallbackCodes map[connect.Code]osmiadefsv1.Retry
	otherFallback osmiadefsv1.Retry
}

func loadReasonsUniverse() reasonsUniverse {
	all := reasons.All()
	fallbacks := reasons.CodeFallbacks()
	u := reasonsUniverse{
		rows:          all,
		byPair:        make(map[errorPair]osmiadefsv1.Retry, len(all)),
		byReason:      make(map[reasonKey]connect.Code, len(all)),
		byReasonRetry: make(map[reasonKey]osmiadefsv1.Retry, len(all)),
		byCodeOnly:    map[connect.Code]osmiadefsv1.Retry{},
		fallbacks:     fallbacks,
		fallbackCodes: make(map[connect.Code]osmiadefsv1.Retry, len(fallbacks)),
		otherFallback: reasons.OtherCodeFallback(),
	}
	for _, r := range all {
		rk := reasonKey(r.Reason())
		u.byPair[errorPair{code: r.Code(), reason: rk}] = r.Retry()
		if rk != "" {
			u.byReason[rk] = r.Code()
			u.byReasonRetry[rk] = r.Retry()
		} else {
			u.byCodeOnly[r.Code()] = r.Retry()
		}
	}
	for _, fb := range fallbacks {
		u.fallbackCodes[fb.Code] = fb.Retry
	}
	return u
}

func (u reasonsUniverse) policyOf(target coverageTarget) (osmiadefsv1.Retry, bool) {
	switch t := target.(type) {
	case reasonTarget:
		p, ok := u.byReasonRetry[t.reason]
		return p, ok
	case codeOnlyRowTarget:
		p, ok := u.byCodeOnly[t.code]
		return p, ok
	case codeFallbackTarget:
		p, ok := u.fallbackCodes[t.code]
		return p, ok
	case otherFallbackAllTarget:
		return u.otherFallback, true
	}
	return osmiadefsv1.Retry_RETRY_UNSPECIFIED, false
}

func (u reasonsUniverse) requiredFallbackShapes(target coverageTarget) []unlistedShape {
	switch t := target.(type) {
	case codeFallbackTarget:
		if _, bareListed := u.byCodeOnly[t.code]; bareListed {
			return []unlistedShape{shapeUnknownReason, shapeMismatchedPair}
		}
		return []unlistedShape{shapeOmitErrorInfo, shapeUnknownReason, shapeMismatchedPair}
	case otherFallbackAllTarget:
		return []unlistedShape{shapeOmitErrorInfo, shapeUnknownReason, shapeMismatchedPair}
	case reasonTarget, codeOnlyRowTarget:
		return nil
	}
	return nil
}

func (u reasonsUniverse) classifyUnlisted(errInfo errorIdentity) (unlistedShape, error) {
	switch e := errInfo.(type) {
	case bareError:
		if _, listed := u.byPair[errorPair{code: e.code, reason: ""}]; listed {
			return 0, fmt.Errorf("bare %s with omit_error_info = true matches a listed code-only error row, not a fallback", e.code)
		}
		return shapeOmitErrorInfo, nil
	case infoError:
		if e.reason == "" {
			return 0, errors.New("error with omit_error_info = false must carry a non-empty reason")
		}
		if expectedCode, known := u.byReason[e.reason]; known {
			if expectedCode == e.code {
				return 0, fmt.Errorf("(%s, %q) matches a listed error row, not a fallback", e.code, e.reason)
			}
			return shapeMismatchedPair, nil
		}
		return shapeUnknownReason, nil
	}
	return 0, errors.New("missing error identity")
}

func (u reasonsUniverse) resolveClaimTarget(claim *contractv1.ErrorCoverageClaim) (claimTarget, errorIdentity, error) {
	switch t := claim.GetTarget().(type) {
	case *contractv1.ErrorCoverageClaim_Reason:
		rk := reasonKey(strings.TrimSpace(t.Reason))
		if rk == "" {
			return nil, nil, errors.New("reason must not be empty")
		}
		c, ok := u.byReason[rk]
		if !ok {
			return nil, nil, fmt.Errorf("reason %q is not defined in defs/reasons.txtpb", rk)
		}
		return reasonTarget{reason: rk, code: c}, infoError{code: c, reason: rk, domain: defaultErrorDomain}, nil
	case *contractv1.ErrorCoverageClaim_CodeOnlyRow:
		if t.CodeOnlyRow == code.Code_OK {
			return nil, nil, errors.New("code_only_row must not be OK")
		}
		c := connect.Code(t.CodeOnlyRow)
		if _, ok := u.byCodeOnly[c]; !ok {
			return nil, nil, fmt.Errorf("code_only_row %s is not a code-only row in defs/reasons.txtpb", c)
		}
		return codeOnlyRowTarget{code: c}, bareError{code: c}, nil
	case *contractv1.ErrorCoverageClaim_CodeFallback:
		if t.CodeFallback == code.Code_OK {
			return nil, nil, errors.New("code_fallback must not be OK")
		}
		c := connect.Code(t.CodeFallback)
		if _, ok := u.fallbackCodes[c]; !ok {
			return nil, nil, fmt.Errorf("code_fallback %s is not listed in code_fallbacks", c)
		}
		return codeFallbackTarget{code: c}, bareError{code: c}, nil
	case *contractv1.ErrorCoverageClaim_OtherFallback:
		if t.OtherFallback == code.Code_OK {
			return nil, nil, errors.New("other_fallback must not be OK")
		}
		c := connect.Code(t.OtherFallback)
		if _, ok := u.fallbackCodes[c]; ok {
			return nil, nil, fmt.Errorf("other_fallback %s is listed in code_fallbacks; use code_fallback instead", c)
		}
		return otherFallbackTarget{code: c}, bareError{code: c}, nil
	default:
		return nil, nil, errors.New("target must be set")
	}
}

type coverageState struct {
	covered                map[coverageKey]bool
	fallbackShapes         map[coverageTarget]map[unlistedShape]bool
	retryIfKeyProcs        map[coverageTarget]map[contractv1.RpcProcedure]bool
	readDryKinds           map[coverageTarget]map[readDryKind]bool
	tokenSuccessCovered    map[coverageTarget]bool
	tokenDoubleFailCovered map[coverageTarget]bool
}

type readDryKind uint8

const (
	readDryGetServerInfo readDryKind = iota + 1
	readDryExecuteTxReadOnly
	readDryTransactionReadOnly
	readDryDryRun
)

func (k readDryKind) String() string {
	switch k {
	case readDryGetServerInfo:
		return "GetServerInfo"
	case readDryExecuteTxReadOnly:
		return "ExecuteTx(read_only)"
	case readDryTransactionReadOnly:
		return "Transaction(read_only)"
	case readDryDryRun:
		return "dry_run"
	default:
		return fmt.Sprintf("readDryKind(%d)", k)
	}
}

func readDryKindOf(a *observedAttempt) (readDryKind, bool) {
	if a.proc == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO {
		return readDryGetServerInfo, true
	}
	if a.dryRun {
		return readDryDryRun, true
	}
	if a.readOnly {
		switch a.proc {
		case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
			return readDryExecuteTxReadOnly, true
		case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
			return readDryTransactionReadOnly, true
		case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
			contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
			contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
			contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
			contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
			contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		}
	}
	return 0, false
}

func newCoverageState() *coverageState {
	return &coverageState{
		covered:                map[coverageKey]bool{},
		fallbackShapes:         map[coverageTarget]map[unlistedShape]bool{},
		retryIfKeyProcs:        map[coverageTarget]map[contractv1.RpcProcedure]bool{},
		readDryKinds:           map[coverageTarget]map[readDryKind]bool{},
		tokenSuccessCovered:    map[coverageTarget]bool{},
		tokenDoubleFailCovered: map[coverageTarget]bool{},
	}
}

func checkCoverage(suites []loadedSuite) []problem {
	universe := loadReasonsUniverse()
	state := newCoverageState()
	conditions := allRetryConditions()
	var problems []problem
	add := func(file relPath, format string, args ...any) {
		problems = append(problems, problem{file: file, msg: fmt.Sprintf(format, args...)})
	}

	for _, ls := range suites {
		for _, sc := range ls.suite.GetScenarios() {
			claims := sc.GetErrorClaims()
			if len(claims) == 0 {
				continue
			}
			attempts := extractObservedAttempts(sc)
			for ci, claim := range claims {
				where := fmt.Sprintf("scenario %q: error_claims[%d]", sc.GetId(), ci)
				target, wantErr, err := universe.resolveClaimTarget(claim)
				if err != nil {
					add(ls.file, "%s: %s", where, err)
					continue
				}
				cond := claim.GetCondition()
				if cond == contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED {
					continue
				}
				covTarget := target.coverageTarget()
				policy, _ := universe.policyOf(covTarget)
				wantRetry, applicable := expectedPolicy(policy, streamScopeFor(covTarget), cond)
				if !applicable {
					add(ls.file, "%s (%s, %s): condition is not applicable for policy %s", where, target, cond, policy)
					continue
				}
				if claim.GetExpectedRetry() != wantRetry {
					add(ls.file, "%s (%s, %s, expected_retry=%v): contradicts policy %s (want expected_retry=%v)", where, target, cond, claim.GetExpectedRetry(), policy, wantRetry)
					continue
				}
				if detail := verifyErrorClaim(universe, state, sc, attempts, target, wantErr, cond, wantRetry); detail != "" {
					add(ls.file, "%s (%s, %s, expected_retry=%v): %s", where, target, cond, wantRetry, detail)
					continue
				}
				state.covered[coverageKey{target: covTarget, condition: cond, retry: wantRetry}] = true
			}
		}
	}

	// Verify 100% matrix completeness against internal/gen/defs/reasons.
	const coverageFile = relPath("spec/sdk-contract")
	for _, row := range universe.rows {
		var ct coverageTarget
		if row.Reason() != "" {
			ct = reasonTarget{reason: reasonKey(row.Reason()), code: row.Code()}
		} else {
			ct = codeOnlyRowTarget{code: row.Code()}
		}
		checkPolicyCoverage(coverageFile, universe, ct, row.Retry(), conditions, state, add)
	}
	for _, fb := range universe.fallbacks {
		ct := codeFallbackTarget{code: fb.Code}
		checkPolicyCoverage(coverageFile, universe, ct, fb.Retry, conditions, state, add)
	}
	checkPolicyCoverage(coverageFile, universe, otherFallbackAllTarget{}, universe.otherFallback, conditions, state, add)

	return problems
}

func checkPolicyCoverage(
	file relPath,
	universe reasonsUniverse,
	target coverageTarget,
	policy osmiadefsv1.Retry,
	conditions []contractv1.RetryCondition,
	state *coverageState,
	add func(relPath, string, ...any),
) {
	if policy == osmiadefsv1.Retry_RETRY_UNSPECIFIED {
		add(file, "error %s has RETRY_UNSPECIFIED policy in defs/reasons.txtpb", target)
		return
	}
	scope := streamScopeFor(target)
	for _, cond := range conditions {
		wantRetry, applicable := expectedPolicy(policy, scope, cond)
		if !applicable {
			continue
		}
		if !state.covered[coverageKey{target: target, condition: cond, retry: wantRetry}] {
			add(file, "missing error coverage for %s with %s (expected_retry=%v)", target, cond, wantRetry)
		}
	}
	switch policy {
	case osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY:
		procs := state.retryIfKeyProcs[target]
		if !procs[contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX] {
			add(file, "missing WITH_IDEMPOTENCY_KEY retry coverage for %s on RPC_PROCEDURE_EXECUTE_TX", target)
		}
		if !procs[contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION] {
			add(file, "missing WITH_IDEMPOTENCY_KEY retry coverage for %s on RPC_PROCEDURE_TRANSACTION", target)
		}
	case osmiadefsv1.Retry_RETRY_SAFE_OR_IDEMPOTENT:
		kinds := state.readDryKinds[target]
		for _, kind := range []readDryKind{readDryGetServerInfo, readDryExecuteTxReadOnly, readDryTransactionReadOnly, readDryDryRun} {
			if !kinds[kind] {
				add(file, "missing %s READ_ONLY_OR_DRY_RUN retry scenario for %s", target, kind)
			}
		}
	case osmiadefsv1.Retry_RETRY_WITH_NEW_TOKEN:
		if !state.tokenSuccessCovered[target] {
			add(file, "missing retry-success scenario for %s with %s", target, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK)
		}
		if !state.tokenDoubleFailCovered[target] {
			add(file, "missing consecutive second-failure termination scenario for %s with %s", target, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK)
		}
	case osmiadefsv1.Retry_RETRY_ALWAYS,
		osmiadefsv1.Retry_RETRY_NEVER,
		osmiadefsv1.Retry_RETRY_UNSPECIFIED:
	}
	shapes := state.fallbackShapes[target]
	for _, shape := range universe.requiredFallbackShapes(target) {
		if !shapes[shape] {
			add(file, "missing fallback coverage for %s with unlisted error shape %s", target, shape)
		}
	}
}

func verifyErrorClaim(
	universe reasonsUniverse,
	state *coverageState,
	sc *contractv1.Scenario,
	attempts []*observedAttempt,
	target claimTarget,
	wantErr errorIdentity,
	cond contractv1.RetryCondition,
	expectRetry bool,
) string {
	isSurrogate := sc.GetServerScript().GetSurrogate() != nil
	if isFallbackClaim(target) && !isSurrogate {
		return "fallback claims require server_script.surrogate backed by RpcErrorSpec"
	}

	var firstFailure string
	recordFail := func(msg string) {
		if firstFailure == "" {
			firstFailure = msg
		}
	}

	foundMatchingErr := false
	for i, a1 := range attempts {
		gotErr, matched := a1.matchesError(target, wantErr)
		if !matched {
			continue
		}
		foundMatchingErr = true

		// Anti-self-certification check against surrogate script.
		actualErr := gotErr
		var s1Opt opt.Val[surrogateView]
		if isSurrogate {
			s1, hasSurr := a1.surrogate.Get()
			if !hasSurr {
				recordFail("client_transcript error attempt has no matching surrogate interaction")
				continue
			}
			s1Opt = opt.Some(s1)
			var surrErr errorIdentity
			switch term := s1.terminal.(type) {
			case surrDisconnect:
				recordFail("claim is backed by TransportDisconnectSpec instead of RpcErrorSpec")
				continue
			case surrRPCError:
				surrErr = term.err
			case surrNoTerminal, surrOKUnary, surrStreamEOF:
				recordFail("surrogate interaction does not inject an RpcErrorSpec")
				continue
			}
			actualErr = surrErr
			if isFallbackClaim(target) {
				if surrErr.errCode() != wantErr.errCode() {
					recordFail(fmt.Sprintf("surrogate RpcErrorSpec code %s does not match claim code %s", surrErr.errCode(), wantErr.errCode()))
					continue
				}
				shape, err := universe.classifyUnlisted(surrErr)
				if err != nil {
					recordFail(err.Error())
					continue
				}
				if !gotErr.matchesIdentity(surrErr) {
					recordFail(fmt.Sprintf("client_transcript rpc_error %s does not match surrogate %s", gotErr.describe(), surrErr.describe()))
					continue
				}
				if expectRetry {
					if d := verifyRetryProof(a1, s1Opt, attempts, i, cond, sc); d != "" {
						recordFail(d)
						continue
					}
				} else {
					if d := verifyNoRetryProof(a1, attempts, i, cond, sc, surrErr); d != "" {
						recordFail(d)
						continue
					}
				}
				covTarget := target.coverageTarget()
				if state.fallbackShapes[covTarget] == nil {
					state.fallbackShapes[covTarget] = map[unlistedShape]bool{}
				}
				state.fallbackShapes[covTarget][shape] = true
				recordExtraCoverage(universe, state, target, cond, expectRetry, a1, attempts, i, sc)
				return ""
			}
			if !surrErr.matchesIdentity(wantErr) {
				recordFail(fmt.Sprintf("surrogate RpcErrorSpec %s does not match claim %s", surrErr.describe(), wantErr.describe()))
				continue
			}
		}

		if expectRetry {
			if d := verifyRetryProof(a1, s1Opt, attempts, i, cond, sc); d != "" {
				recordFail(d)
				continue
			}
		} else {
			if d := verifyNoRetryProof(a1, attempts, i, cond, sc, actualErr); d != "" {
				recordFail(d)
				continue
			}
		}
		recordExtraCoverage(universe, state, target, cond, expectRetry, a1, attempts, i, sc)
		return ""
	}

	if !foundMatchingErr {
		return "claimed error does not appear in client_transcript"
	}
	return firstFailure
}

func recordExtraCoverage(universe reasonsUniverse, state *coverageState, target claimTarget, cond contractv1.RetryCondition, expectRetry bool, a1 *observedAttempt, attempts []*observedAttempt, idx int, sc *contractv1.Scenario) {
	if !expectRetry {
		return
	}
	covTarget := target.coverageTarget()
	if cond == contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY {
		if state.retryIfKeyProcs[covTarget] == nil {
			state.retryIfKeyProcs[covTarget] = map[contractv1.RpcProcedure]bool{}
		}
		state.retryIfKeyProcs[covTarget][a1.proc] = true
	}
	if policy, ok := universe.policyOf(covTarget); ok && policy == osmiadefsv1.Retry_RETRY_SAFE_OR_IDEMPOTENT && cond == contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN {
		if k, hasKind := readDryKindOf(a1); hasKind {
			if state.readDryKinds[covTarget] == nil {
				state.readDryKinds[covTarget] = map[readDryKind]bool{}
			}
			state.readDryKinds[covTarget][k] = true
		}
	}
	if cond == contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK && idx+1 == len(attempts)-1 {
		a2 := attempts[idx+1]
		switch o2 := a2.outcome.(type) {
		case outcomeOK, outcomeStreamEOF:
			state.tokenSuccessCovered[covTarget] = true
		case outcomeRPCError:
			if o1, ok1 := a1.outcome.(outcomeRPCError); ok1 && o1.err.matchesIdentity(o2.err) {
				surrOK := true
				if s2, hasSurr := a2.surrogate.Get(); hasSurr {
					se, isErr := s2.terminal.(surrRPCError)
					surrOK = isErr && se.err.matchesIdentity(o2.err)
				}
				if surrOK && verifyNoRetryProof(a2, attempts, idx+1, cond, sc, o2.err) == "" {
					state.tokenDoubleFailCovered[covTarget] = true
				}
			}
		case outcomeUnset, outcomeTransportError:
		}
	}
}

func verifyAttemptMatchesCondition(a *observedAttempt, cond contractv1.RetryCondition, sc *contractv1.Scenario) string {
	s, hasSurrogate := a.surrogate.Get()
	switch cond {
	case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY:
		if !isIdempotentWriteProc(a.proc) {
			return fmt.Sprintf("procedure %s does not accept idempotency_key", a.proc)
		}
		if !a.key.isSet() {
			return "request is missing idempotency_key"
		}
		if hasSurrogate {
			switch s.key.(type) {
			case keyCaptureAuto, keyEqualsSlot, keyExact:
			case keyUnset, keyMustBeEmpty, keyDiffersSlot:
				return "surrogate interaction does not expect an idempotency_key"
			}
		}
	case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY:
		if !isIdempotentWriteProc(a.proc) {
			return fmt.Sprintf("procedure %s is not an idempotency-key RPC", a.proc)
		}
		if a.key.isSet() {
			return "WITHOUT_IDEMPOTENCY_KEY request must not set idempotency_key"
		}
		if hasSurrogate {
			if _, ok := s.key.(keyMustBeEmpty); !ok {
				return "surrogate interaction for WITHOUT_IDEMPOTENCY_KEY must set idempotency_key.must_be_empty = true"
			}
		}
	case contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_CONTROL", a.proc)
		}
	case contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_CONTROL_JOB", a.proc)
		}
	case contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN:
		if !a.isReadOnlyOrDryRun() {
			return fmt.Sprintf("procedure %s must be GetServerInfo, read_only, or dry_run", a.proc)
		}
		if a.key.isSet() {
			return "READ_ONLY_OR_DRY_RUN request must not set idempotency_key"
		}
		if !a.readOnlyOrDryRunSurrogateOK() {
			return "surrogate interaction must enforce read_only or dry_run matching client_transcript"
		}
		if hasSurrogate && isIdempotentWriteProc(a.proc) {
			if _, ok := s.key.(keyMustBeEmpty); !ok {
				return "surrogate interaction for READ_ONLY_OR_DRY_RUN must set idempotency_key.must_be_empty = true"
			}
		}
	case contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_EXTEND", a.proc)
		}
	case contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_WATCH {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_WATCH", a.proc)
		}
	case contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_CONSUME", a.proc)
		}
	case contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_QUERY {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_QUERY", a.proc)
		}
		if a.queryRowFrames > 0 || a.queryFramesTotal > 0 {
			return "QUERY_BEFORE_FIRST_ROW must emit zero frames before error in client_transcript"
		}
		if hasSurrogate && (s.queryRowFrames > 0 || s.queryTotal > 0) {
			return "QUERY_BEFORE_FIRST_ROW must emit zero frames before error in surrogate script"
		}
	case contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_QUERY {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_QUERY", a.proc)
		}
		if a.queryRowFrames == 0 {
			return "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in client_transcript"
		}
		if hasSurrogate && s.queryRowFrames == 0 {
			return "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in surrogate script"
		}
	case contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK:
		if len(sc.GetSdkExpectations().GetClientOptions().GetTokenSequence()) < 2 {
			return "WITH_TOKEN_CALLBACK requires sdk_expectations.client_options.token_sequence with at least 2 tokens"
		}
		if _, ok := a.authHeader.Get(); !ok {
			return "WITH_TOKEN_CALLBACK requires an authorization header or bearer_token_slot"
		}
	case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK:
		if len(sc.GetSdkExpectations().GetClientOptions().GetTokenSequence()) > 1 {
			return "WITHOUT_TOKEN_CALLBACK must not configure a multi-token refresh sequence"
		}
	case contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
		// Filtered out in checkCoverage before verifyErrorClaim.
	}
	return ""
}

func isIdempotentWriteProc(proc contractv1.RpcProcedure) bool {
	switch proc {
	case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_CATALOG_TX,
		contractv1.RpcProcedure_RPC_PROCEDURE_START_JOB:
		return true
	case contractv1.RpcProcedure_RPC_PROCEDURE_UNSPECIFIED,
		contractv1.RpcProcedure_RPC_PROCEDURE_QUERY,
		contractv1.RpcProcedure_RPC_PROCEDURE_WATCH,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME,
		contractv1.RpcProcedure_RPC_PROCEDURE_EXTEND,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL,
		contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB,
		contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO:
		return false
	}
	return false
}

func verifyRetryProof(a1 *observedAttempt, s1Opt opt.Val[surrogateView], attempts []*observedAttempt, idx int, cond contractv1.RetryCondition, sc *contractv1.Scenario) string {
	if sc.GetSdkExpectations() == nil {
		return "expected_retry = true requires sdk_expectations"
	}
	if d := verifyAttemptMatchesCondition(a1, cond, sc); d != "" {
		return d
	}
	if idx+1 >= len(attempts) {
		return "expected_retry = true but client_transcript has no subsequent retry attempt"
	}
	a2 := attempts[idx+1]
	if a2.startPos <= a1.errorPos {
		return "retry attempt must start after the failed attempt receives the error"
	}
	if a2.proc != a1.proc {
		return fmt.Sprintf("retry attempt uses procedure %s, want %s", a2.proc, a1.proc)
	}
	if a2.clientID != a1.clientID {
		return fmt.Sprintf("retry attempt uses client_id %q, want %q", a2.clientID, a1.clientID)
	}
	if !a1.req.equal(a2.req) {
		return "retry attempt request in client_transcript does not match initial attempt"
	}

	s1, isSurrogate := s1Opt.Get()
	var s2 surrogateView
	if isSurrogate {
		var ok2 bool
		s2, ok2 = a2.surrogate.Get()
		if !ok2 {
			return "retry attempt has no matching surrogate interaction"
		}
		if !s1.req.equal(s2.req) {
			return "retry attempt request in surrogate script does not match initial attempt"
		}
	}

	switch cond {
	case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY:
		if !a2.key.isSet() {
			return "WITH_IDEMPOTENCY_KEY retry attempt is missing idempotency_key"
		}
		if !a1.key.sameAs(a2.key) {
			return "WITH_IDEMPOTENCY_KEY retry attempt does not reuse the same idempotency_key slot or value"
		}
		if isSurrogate {
			switch k1 := s1.key.(type) {
			case keyCaptureAuto:
				k2, ok := s2.key.(keyEqualsSlot)
				if !ok || k2.slot != k1.slot {
					return fmt.Sprintf("WITH_IDEMPOTENCY_KEY surrogate retry must check equals_slot %q", k1.slot)
				}
			case keyEqualsSlot:
				k2, ok := s2.key.(keyEqualsSlot)
				if !ok || k2.slot != k1.slot {
					return fmt.Sprintf("WITH_IDEMPOTENCY_KEY surrogate retry must check equals_slot %q", k1.slot)
				}
			case keyExact:
				k2, ok := s2.key.(keyExact)
				if !ok || k2.value != k1.value {
					return "WITH_IDEMPOTENCY_KEY surrogate retry must check the same exact_key"
				}
			case keyUnset, keyMustBeEmpty, keyDiffersSlot:
				return "WITH_IDEMPOTENCY_KEY surrogate initial attempt must capture or pin idempotency_key"
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK:
		toks := sc.GetSdkExpectations().GetClientOptions().GetTokenSequence()
		auth1, ok1 := a1.authHeader.Get()
		auth2, ok2 := a2.authHeader.Get()
		if !ok1 || !ok2 || auth1 == auth2 {
			return "WITH_TOKEN_CALLBACK retry attempt must send a different authorization header"
		}
		wantAuth1 := "Bearer " + toks[0]
		wantAuth2 := "Bearer " + toks[1]
		if auth1 != wantAuth1 || auth2 != wantAuth2 {
			return "WITH_TOKEN_CALLBACK client_transcript authorization headers must match sdk_expectations.client_options.token_sequence in order"
		}
		if isSurrogate {
			sa1, sok1 := s1.auth.Get()
			sa2, sok2 := s2.auth.Get()
			if !sok1 || !sok2 || sa1 == sa2 {
				return "WITH_TOKEN_CALLBACK surrogate retry must enforce distinct exact_authorization headers"
			}
			if sa1 != wantAuth1 || sa2 != wantAuth2 {
				return "WITH_TOKEN_CALLBACK surrogate exact_authorization headers must match sdk_expectations.client_options.token_sequence in order"
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT:
		if len(a1.watchWatermarks) == 0 {
			return "WATCH_RECONNECT initial attempt must receive a non-heartbeat watermark before failure"
		}
		wantWM := a1.watchWatermarks[len(a1.watchWatermarks)-1]
		if isSurrogate {
			if len(s1.watchWMs) == 0 || s1.watchWMs[len(s1.watchWMs)-1] != wantWM {
				return "WATCH_RECONNECT surrogate initial attempt watermark does not match client_transcript"
			}
		}
		gotWM, ok := a2.afterWatermark.Get()
		if !ok || gotWM != wantWM {
			return fmt.Sprintf("WATCH_RECONNECT retry attempt must preserve after_watermark %q", wantWM)
		}
		if isSurrogate {
			sgotWM, sok := s2.afterWM.Get()
			if !sok || sgotWM != wantWM {
				return fmt.Sprintf("WATCH_RECONNECT surrogate retry attempt must enforce after_watermark %q", wantWM)
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT:
		if !a2.consumeOrder.validReconnect() {
			return "CONSUME_RECONNECT retry attempt must send SubscribeInit, receive SubscribeResult, and then send PullCredit"
		}
		if isSurrogate && !s2.consumeOrder.validReconnect() {
			return "CONSUME_RECONNECT surrogate retry must enforce SubscribeInit, SubscribeResult, and then PullCredit"
		}

	case contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN:
		if !a2.isReadOnlyOrDryRun() || !a2.readOnlyOrDryRunSurrogateOK() {
			return "READ_ONLY_OR_DRY_RUN retry attempt must preserve read_only or dry_run"
		}
		if a2.key.isSet() {
			return "READ_ONLY_OR_DRY_RUN retry attempt must not set idempotency_key"
		}
		if isSurrogate && isIdempotentWriteProc(a2.proc) {
			if _, ok := s2.key.(keyMustBeEmpty); !ok {
				return "READ_ONLY_OR_DRY_RUN surrogate retry must set idempotency_key.must_be_empty = true"
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC,
		contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC,
		contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC,
		contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW:
	case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY,
		contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW,
		contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK,
		contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED:
		return fmt.Sprintf("condition %s is incompatible with expected_retry = true", cond)
	}
	return ""
}

func verifyNoRetryProof(a1 *observedAttempt, attempts []*observedAttempt, idx int, cond contractv1.RetryCondition, sc *contractv1.Scenario, actualErr errorIdentity) string {
	if d := verifyAttemptMatchesCondition(a1, cond, sc); d != "" {
		return d
	}
	for _, later := range attempts[idx+1:] {
		if later.startPos > a1.errorPos {
			return fmt.Sprintf("expected_retry = false but client_transcript issued subsequent attempt for %s", later.proc)
		}
	}
	if script := sc.GetServerScript().GetSurrogate(); script != nil {
		s1, hasSurr := a1.surrogate.Get()
		isLastStrict := script.GetMatchMode() == contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER &&
			hasSurr && int(s1.idx) == len(script.GetInteractions())-1
		if !a1.quiescentProcs[a1.proc] && !isLastStrict {
			return fmt.Sprintf("non-retry surrogate scenario must assert_quiescent for %s or end a STRICT_ORDER script on the failing interaction", a1.proc)
		}
	}
	outcome := sc.GetSdkExpectations().GetOutcome()
	if outcome == nil || outcome.GetExpectedError() == nil {
		return "expected_retry = false requires sdk_expectations.outcome.expected_error"
	}
	wantOutcome, ok := makeErrorIdentity(outcome.GetExpectedError())
	if !ok || !wantOutcome.matchesIdentity(actualErr) {
		wantDesc := "<none>"
		if ok {
			wantDesc = wantOutcome.describe()
		}
		return fmt.Sprintf("sdk_expectations.outcome.expected_error %s does not match injected error %s", wantDesc, actualErr.describe())
	}
	if actualInfo, isInfo := actualErr.(infoError); isInfo {
		if !outcome.GetExpectMetadataPreserved() {
			return "expected_retry = false on ErrorInfo-bearing error requires sdk_expectations.outcome.expect_metadata_preserved = true"
		}
		wantInfo := wantOutcome.(infoError)
		if !slices.Equal(wantInfo.metadata, actualInfo.metadata) {
			return "sdk_expectations.outcome.expected_error metadata does not match injected error metadata"
		}
	}
	if cond == contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW {
		if s1, hasSurr := a1.surrogate.Get(); hasSurr && s1.queryRowCount != a1.queryRowCount {
			return fmt.Sprintf("QUERY_AFTER_FIRST_ROW surrogate emitted %d row(s), client_transcript expects %d", s1.queryRowCount, a1.queryRowCount)
		}
		if len(outcome.GetExpectedRows()) != a1.queryRowCount {
			return fmt.Sprintf("QUERY_AFTER_FIRST_ROW sdk_expectations.outcome.expected_rows count = %d, want %d emitted row(s)", len(outcome.GetExpectedRows()), a1.queryRowCount)
		}
	}
	return ""
}
