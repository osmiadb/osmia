package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiadefsv1 "github.com/osmiadb/osmia/internal/gen/osmia/defs/v1"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"google.golang.org/genproto/googleapis/rpc/code"
)

const (
	defaultErrorDomain  = "osmiadb"
	authorizationHeader = "authorization"
)

type loadedSuite struct {
	file  relPath
	suite *contractv1.ContractSuite
}

type reasonKey string

type claimKind uint8

const (
	claimReason claimKind = iota + 1
	claimCodeOnlyRow
	claimCodeFallback
	claimOtherFallback
)

type claimTarget struct {
	kind   claimKind
	reason reasonKey
	code   connect.Code
}

func (t claimTarget) String() string {
	switch t.kind {
	case claimReason:
		return fmt.Sprintf("reason %q", t.reason)
	case claimCodeOnlyRow:
		return fmt.Sprintf("code_only_row %s", t.code)
	case claimCodeFallback:
		return fmt.Sprintf("code_fallback %s", t.code)
	case claimOtherFallback:
		return "other_code_fallback"
	default:
		return fmt.Sprintf("claimKind(%d)", t.kind)
	}
}

type coverageKey struct {
	target    claimTarget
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

type rpcErrInfo struct {
	code          connect.Code
	reason        reasonKey
	domain        string
	omitErrorInfo bool
	metadata      []metaEntry
}

func makeRPCErrInfo(spec *contractv1.RpcErrorSpec) rpcErrInfo {
	if spec == nil {
		return rpcErrInfo{}
	}
	var meta []metaEntry
	if m := spec.GetMetadata(); len(m) > 0 {
		meta = make([]metaEntry, 0, len(m))
		for _, k := range slices.Sorted(maps.Keys(m)) {
			meta = append(meta, metaEntry{key: k, val: m[k]})
		}
	}
	domain := ""
	if !spec.GetOmitErrorInfo() {
		domain = spec.GetDomain()
		if domain == "" {
			domain = defaultErrorDomain
		}
	}
	return rpcErrInfo{
		code:          connect.Code(spec.GetCode()),
		reason:        reasonKey(spec.GetReason()),
		domain:        domain,
		omitErrorInfo: spec.GetOmitErrorInfo(),
		metadata:      meta,
	}
}

func (a rpcErrInfo) matchesIdentity(b rpcErrInfo) bool {
	return a.code == b.code && a.omitErrorInfo == b.omitErrorInfo && a.reason == b.reason
}

func (a rpcErrInfo) matchesOutcome(b rpcErrInfo) bool {
	if !a.matchesIdentity(b) {
		return false
	}
	if a.omitErrorInfo {
		return true
	}
	return a.domain == b.domain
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

type reasonsUniverse struct {
	rows          []reasons.Error
	byPair        map[errorPair]osmiadefsv1.Retry
	byReason      map[reasonKey]connect.Code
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
		} else {
			u.byCodeOnly[r.Code()] = r.Retry()
		}
	}
	for _, fb := range fallbacks {
		u.fallbackCodes[fb.Code] = fb.Retry
	}
	return u
}

func (u reasonsUniverse) classifyUnlisted(errInfo rpcErrInfo) (unlistedShape, string) {
	if errInfo.omitErrorInfo {
		if _, listed := u.byPair[errorPair{code: errInfo.code, reason: ""}]; listed {
			return 0, fmt.Sprintf("bare %s with omit_error_info = true matches a listed code-only error row, not a fallback", errInfo.code)
		}
		return shapeOmitErrorInfo, ""
	}
	if errInfo.reason == "" {
		return 0, "error with omit_error_info = false must carry a non-empty reason"
	}
	if expectedCode, known := u.byReason[errInfo.reason]; known {
		if expectedCode == errInfo.code {
			return 0, fmt.Sprintf("(%s, %q) matches a listed error row, not a fallback", errInfo.code, errInfo.reason)
		}
		return shapeMismatchedPair, ""
	}
	return shapeUnknownReason, ""
}

func (u reasonsUniverse) resolveClaimTarget(claim *contractv1.ErrorCoverageClaim) (claimTarget, rpcErrInfo, string) {
	switch t := claim.GetTarget().(type) {
	case *contractv1.ErrorCoverageClaim_Reason:
		rk := reasonKey(strings.TrimSpace(t.Reason))
		if rk == "" {
			return claimTarget{}, rpcErrInfo{}, "reason must not be empty"
		}
		c, ok := u.byReason[rk]
		if !ok {
			return claimTarget{}, rpcErrInfo{}, fmt.Sprintf("reason %q is not defined in defs/reasons.txtpb", rk)
		}
		return claimTarget{kind: claimReason, reason: rk, code: c}, rpcErrInfo{code: c, reason: rk, domain: defaultErrorDomain}, ""
	case *contractv1.ErrorCoverageClaim_CodeOnlyRow:
		if t.CodeOnlyRow == code.Code_OK {
			return claimTarget{}, rpcErrInfo{}, "code_only_row must not be OK"
		}
		c := connect.Code(t.CodeOnlyRow)
		if _, ok := u.byCodeOnly[c]; !ok {
			return claimTarget{}, rpcErrInfo{}, fmt.Sprintf("code_only_row %s is not a code-only row in defs/reasons.txtpb", c)
		}
		return claimTarget{kind: claimCodeOnlyRow, code: c}, rpcErrInfo{code: c, omitErrorInfo: true}, ""
	case *contractv1.ErrorCoverageClaim_CodeFallback:
		if t.CodeFallback == code.Code_OK {
			return claimTarget{}, rpcErrInfo{}, "code_fallback must not be OK"
		}
		c := connect.Code(t.CodeFallback)
		if _, ok := u.fallbackCodes[c]; !ok {
			return claimTarget{}, rpcErrInfo{}, fmt.Sprintf("code_fallback %s is not listed in code_fallbacks", c)
		}
		return claimTarget{kind: claimCodeFallback, code: c}, rpcErrInfo{code: c}, ""
	case *contractv1.ErrorCoverageClaim_OtherFallback:
		if t.OtherFallback == code.Code_OK {
			return claimTarget{}, rpcErrInfo{}, "other_fallback must not be OK"
		}
		c := connect.Code(t.OtherFallback)
		if _, ok := u.fallbackCodes[c]; ok {
			return claimTarget{}, rpcErrInfo{}, fmt.Sprintf("other_fallback %s is listed in code_fallbacks; use code_fallback instead", c)
		}
		return claimTarget{kind: claimOtherFallback, code: c}, rpcErrInfo{code: c}, ""
	default:
		return claimTarget{}, rpcErrInfo{}, "target must be set"
	}
}

func (t claimTarget) coverageTarget() claimTarget {
	if t.kind == claimOtherFallback {
		return claimTarget{kind: claimOtherFallback}
	}
	return t
}

func (t claimTarget) isFallback() bool {
	return t.kind == claimCodeFallback || t.kind == claimOtherFallback
}

type coverageState struct {
	covered                 map[coverageKey]bool
	fallbackShapes          map[unlistedShape]bool
	retryIfKeyProcs         map[claimTarget]map[contractv1.RpcProcedure]bool
	unavailableReadDryKinds map[readDryKind]bool
	tokenSuccessCovered     map[claimTarget]bool
	tokenDoubleFailCovered  map[claimTarget]bool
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

func readDryKindOf(a *observedAttempt) readDryKind {
	if a.proc == contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO {
		return readDryGetServerInfo
	}
	if a.dryRun {
		return readDryDryRun
	}
	if a.readOnly {
		switch a.proc {
		case contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX:
			return readDryExecuteTxReadOnly
		case contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION:
			return readDryTransactionReadOnly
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
	return 0
}

func newCoverageState() *coverageState {
	return &coverageState{
		covered:                 map[coverageKey]bool{},
		fallbackShapes:          map[unlistedShape]bool{},
		retryIfKeyProcs:         map[claimTarget]map[contractv1.RpcProcedure]bool{},
		unavailableReadDryKinds: map[readDryKind]bool{},
		tokenSuccessCovered:     map[claimTarget]bool{},
		tokenDoubleFailCovered:  map[claimTarget]bool{},
	}
}

func checkCoverage(suites []loadedSuite) []problem {
	universe := loadReasonsUniverse()
	state := newCoverageState()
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
				target, wantErr, errMsg := universe.resolveClaimTarget(claim)
				if errMsg != "" {
					add(ls.file, "%s: %s", where, errMsg)
					continue
				}
				cond := claim.GetCondition()
				if cond == contractv1.RetryCondition_RETRY_CONDITION_UNSPECIFIED {
					continue
				}
				if detail := verifyErrorClaim(universe, state, sc, attempts, target, wantErr, cond, claim.GetExpectedRetry()); detail != "" {
					add(ls.file, "%s (%s, %s, expected_retry=%v): %s", where, target, cond, claim.GetExpectedRetry(), detail)
					continue
				}
				covTarget := target.coverageTarget()
				state.covered[coverageKey{target: covTarget, condition: cond, retry: claim.GetExpectedRetry()}] = true
			}
		}
	}

	// Verify 100% matrix completeness against internal/gen/defs/reasons.
	const coverageFile = relPath("spec/sdk-contract")
	for _, row := range universe.rows {
		var ct claimTarget
		if row.Reason() != "" {
			ct = claimTarget{kind: claimReason, reason: reasonKey(row.Reason()), code: row.Code()}
		} else {
			ct = claimTarget{kind: claimCodeOnlyRow, code: row.Code()}
		}
		checkPolicyCoverage(coverageFile, ct, row.Retry(), true, state, add)
	}
	for _, fb := range universe.fallbacks {
		ct := claimTarget{kind: claimCodeFallback, code: fb.Code}
		checkPolicyCoverage(coverageFile, ct, fb.Retry, false, state, add)
	}
	checkPolicyCoverage(coverageFile, claimTarget{kind: claimOtherFallback}, universe.otherFallback, false, state, add)

	for _, shape := range []unlistedShape{shapeOmitErrorInfo, shapeUnknownReason, shapeMismatchedPair} {
		if !state.fallbackShapes[shape] {
			add(coverageFile, "missing fallback coverage for unlisted error shape %s", shape)
		}
	}
	if _, hasUnavailable := universe.fallbackCodes[connect.CodeUnavailable]; hasUnavailable {
		for _, kind := range []readDryKind{readDryGetServerInfo, readDryExecuteTxReadOnly, readDryTransactionReadOnly, readDryDryRun} {
			if !state.unavailableReadDryKinds[kind] {
				add(coverageFile, "missing code_fallback UNAVAILABLE READ_ONLY_OR_DRY_RUN retry scenario for %s", kind)
			}
		}
	}

	return problems
}

func checkPolicyCoverage(file relPath, target claimTarget, policy osmiadefsv1.Retry, isReasonRow bool, state *coverageState, add func(relPath, string, ...any)) {
	require := func(cond contractv1.RetryCondition, retry bool) {
		if !state.covered[coverageKey{target: target, condition: cond, retry: retry}] {
			add(file, "missing error coverage for %s with %s (expected_retry=%v)", target, cond, retry)
		}
	}

	switch policy {
	case osmiadefsv1.Retry_RETRY_ALWAYS:
		require(contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW, false)
		if isReasonRow && target.code != connect.CodeAborted {
			require(contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, true)
			require(contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, true)
		}
		if !isReasonRow && target.code == connect.CodeAborted {
			require(contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, true)
		}
	case osmiadefsv1.Retry_RETRY_SAFE_OR_IDEMPOTENT:
		require(contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, false)
		require(contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC, false)
		require(contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW, false)
	case osmiadefsv1.Retry_RETRY_IF_IDEMPOTENCY_KEY:
		require(contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, false)
		procs := state.retryIfKeyProcs[target]
		if !procs[contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX] {
			add(file, "missing WITH_IDEMPOTENCY_KEY retry coverage for %s on RPC_PROCEDURE_EXECUTE_TX", target)
		}
		if !procs[contractv1.RpcProcedure_RPC_PROCEDURE_TRANSACTION] {
			add(file, "missing WITH_IDEMPOTENCY_KEY retry coverage for %s on RPC_PROCEDURE_TRANSACTION", target)
		}
	case osmiadefsv1.Retry_RETRY_WITH_NEW_TOKEN:
		require(contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK, true)
		require(contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK, false)
		if !state.tokenSuccessCovered[target] {
			add(file, "missing retry-success scenario for %s with %s", target, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK)
		}
		if !state.tokenDoubleFailCovered[target] {
			add(file, "missing consecutive second-failure termination scenario for %s with %s", target, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK)
		}
	case osmiadefsv1.Retry_RETRY_NEVER:
		require(contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, false)
	case osmiadefsv1.Retry_RETRY_UNSPECIFIED:
		add(file, "error %s has RETRY_UNSPECIFIED policy in defs/reasons.txtpb", target)
	}
}

func verifyErrorClaim(
	universe reasonsUniverse,
	state *coverageState,
	sc *contractv1.Scenario,
	attempts []*observedAttempt,
	target claimTarget,
	wantErr rpcErrInfo,
	cond contractv1.RetryCondition,
	expectRetry bool,
) string {
	isSurrogate := sc.GetServerScript().GetSurrogate() != nil
	if target.isFallback() && !isSurrogate {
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
		if !a1.matchesError(target, wantErr) {
			continue
		}
		foundMatchingErr = true

		// Anti-self-certification check against surrogate script.
		var surrErr rpcErrInfo
		if isSurrogate {
			if !a1.hasSurrogate {
				recordFail("client_transcript error attempt has no matching surrogate interaction")
				continue
			}
			if _, isDisc := a1.surrogateDisc.Get(); isDisc {
				recordFail("claim is backed by TransportDisconnectSpec instead of RpcErrorSpec")
				continue
			}
			var hasErr bool
			surrErr, hasErr = a1.surrogateErr.Get()
			if !hasErr {
				recordFail("surrogate interaction does not inject an RpcErrorSpec")
				continue
			}
			if target.isFallback() {
				if surrErr.code != wantErr.code {
					recordFail(fmt.Sprintf("surrogate RpcErrorSpec code %s does not match claim code %s", surrErr.code, wantErr.code))
					continue
				}
				shape, msg := universe.classifyUnlisted(surrErr)
				if msg != "" {
					recordFail(msg)
					continue
				}
				gotErr, _ := a1.rpcErr.Get()
				if !gotErr.matchesIdentity(surrErr) {
					recordFail(fmt.Sprintf("client_transcript rpc_error (%s, %q, omit=%v) does not match surrogate (%s, %q, omit=%v)",
						gotErr.code, gotErr.reason, gotErr.omitErrorInfo, surrErr.code, surrErr.reason, surrErr.omitErrorInfo))
					continue
				}
				if expectRetry {
					if d := verifyRetryProof(a1, attempts, i, cond, sc); d != "" {
						recordFail(d)
						continue
					}
				} else {
					if d := verifyNoRetryProof(a1, attempts, i, cond, sc, surrErr); d != "" {
						recordFail(d)
						continue
					}
				}
				state.fallbackShapes[shape] = true
				recordExtraCoverage(state, target, cond, expectRetry, a1, attempts, i, sc)
				return ""
			}
			if !surrErr.matchesIdentity(wantErr) {
				recordFail(fmt.Sprintf("surrogate RpcErrorSpec (%s, %q, omit=%v) does not match claim (%s, %q, omit=%v)",
					surrErr.code, surrErr.reason, surrErr.omitErrorInfo, wantErr.code, wantErr.reason, wantErr.omitErrorInfo))
				continue
			}
		} else {
			surrErr, _ = a1.rpcErr.Get()
		}

		if expectRetry {
			if d := verifyRetryProof(a1, attempts, i, cond, sc); d != "" {
				recordFail(d)
				continue
			}
		} else {
			if d := verifyNoRetryProof(a1, attempts, i, cond, sc, surrErr); d != "" {
				recordFail(d)
				continue
			}
		}
		recordExtraCoverage(state, target, cond, expectRetry, a1, attempts, i, sc)
		return ""
	}

	if !foundMatchingErr {
		return "claimed error does not appear in client_transcript"
	}
	return firstFailure
}

func recordExtraCoverage(state *coverageState, target claimTarget, cond contractv1.RetryCondition, expectRetry bool, a1 *observedAttempt, attempts []*observedAttempt, idx int, sc *contractv1.Scenario) {
	if !expectRetry {
		return
	}
	if cond == contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY {
		if state.retryIfKeyProcs[target] == nil {
			state.retryIfKeyProcs[target] = map[contractv1.RpcProcedure]bool{}
		}
		state.retryIfKeyProcs[target][a1.proc] = true
	}
	if target.kind == claimCodeFallback && target.code == connect.CodeUnavailable && cond == contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN {
		if k := readDryKindOf(a1); k != 0 {
			state.unavailableReadDryKinds[k] = true
		}
	}
	if cond == contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK && idx+1 == len(attempts)-1 {
		a2 := attempts[idx+1]
		switch a2.outcome {
		case outcomeOK, outcomeStreamEOF:
			state.tokenSuccessCovered[target.coverageTarget()] = true
		case outcomeRPCError:
			if err1, ok1 := a1.rpcErr.Get(); ok1 {
				if err2, ok2 := a2.rpcErr.Get(); ok2 && err1.matchesIdentity(err2) {
					surrOK := true
					if a2.hasSurrogate {
						se, hasSE := a2.surrogateErr.Get()
						_, isDisc := a2.surrogateDisc.Get()
						surrOK = hasSE && !isDisc && se.matchesIdentity(err2)
					}
					if surrOK && verifyNoRetryProof(a2, attempts, idx+1, cond, sc, err2) == "" {
						state.tokenDoubleFailCovered[target.coverageTarget()] = true
					}
				}
			}
		case outcomeNone, outcomeTransportError:
		}
	}
}

func verifyAttemptMatchesCondition(a *observedAttempt, cond contractv1.RetryCondition, sc *contractv1.Scenario) string {
	switch cond {
	case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY:
		if !isIdempotentWriteProc(a.proc) {
			return fmt.Sprintf("procedure %s does not accept idempotency_key", a.proc)
		}
		if !a.hasIdempotencyKey {
			return "request is missing idempotency_key"
		}
		if a.hasSurrogate && a.surrogateKey.shape != keyCaptureAuto && a.surrogateKey.shape != keyEqualsSlot && a.surrogateKey.shape != keyExact {
			return "surrogate interaction does not expect an idempotency_key"
		}
	case contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY:
		if !isIdempotentWriteProc(a.proc) {
			return fmt.Sprintf("procedure %s is not an idempotency-key RPC", a.proc)
		}
		if a.hasIdempotencyKey {
			return "WITHOUT_IDEMPOTENCY_KEY request must not set idempotency_key"
		}
		if a.hasSurrogate && a.surrogateKey.shape != keyMustBeEmpty {
			return "surrogate interaction for WITHOUT_IDEMPOTENCY_KEY must set idempotency_key.must_be_empty = true"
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
		if !a.readOnlyOrDryRunSurrogateOK() {
			return "surrogate interaction must enforce read_only or dry_run matching client_transcript"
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
		if a.hasSurrogate && (a.surrogateQueryRowFrms > 0 || a.surrogateQueryTotal > 0) {
			return "QUERY_BEFORE_FIRST_ROW must emit zero frames before error in surrogate script"
		}
	case contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW:
		if a.proc != contractv1.RpcProcedure_RPC_PROCEDURE_QUERY {
			return fmt.Sprintf("procedure %s is not RPC_PROCEDURE_QUERY", a.proc)
		}
		if a.queryRowFrames == 0 {
			return "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in client_transcript"
		}
		if a.hasSurrogate && a.surrogateQueryRowFrms == 0 {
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
		return "condition must not be RETRY_CONDITION_UNSPECIFIED"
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

func verifyRetryProof(a1 *observedAttempt, attempts []*observedAttempt, idx int, cond contractv1.RetryCondition, sc *contractv1.Scenario) string {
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

	switch cond {
	case contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY:
		if !a2.hasIdempotencyKey {
			return "WITH_IDEMPOTENCY_KEY retry attempt is missing idempotency_key"
		}
		sameTranscriptKey := (a1.keySlot != "" && a1.keySlot == a2.keySlot)
		if !sameTranscriptKey {
			k1, ok1 := a1.exactKey.Get()
			k2, ok2 := a2.exactKey.Get()
			sameTranscriptKey = ok1 && ok2 && k1 == k2
		}
		if !sameTranscriptKey {
			return "WITH_IDEMPOTENCY_KEY retry attempt does not reuse the same idempotency_key slot or value"
		}
		if a1.hasSurrogate && a2.hasSurrogate {
			switch a1.surrogateKey.shape {
			case keyCaptureAuto, keyEqualsSlot:
				if a2.surrogateKey.shape != keyEqualsSlot || a2.surrogateKey.value != a1.surrogateKey.value {
					return fmt.Sprintf("WITH_IDEMPOTENCY_KEY surrogate retry must check equals_slot %q", a1.surrogateKey.value)
				}
			case keyExact:
				if a2.surrogateKey.shape != keyExact || a2.surrogateKey.value != a1.surrogateKey.value {
					return "WITH_IDEMPOTENCY_KEY surrogate retry must check the same exact_key"
				}
			case keyNone, keyMustBeEmpty, keyDiffersSlot:
				return "WITH_IDEMPOTENCY_KEY surrogate initial attempt must capture or pin idempotency_key"
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK:
		auth1, ok1 := a1.authHeader.Get()
		auth2, ok2 := a2.authHeader.Get()
		if !ok1 || !ok2 || auth1 == auth2 {
			return "WITH_TOKEN_CALLBACK retry attempt must send a different authorization header"
		}
		if a1.hasSurrogate && a2.hasSurrogate {
			sa1, sok1 := a1.surrogateAuth.Get()
			sa2, sok2 := a2.surrogateAuth.Get()
			if !sok1 || !sok2 || sa1 == sa2 {
				return "WITH_TOKEN_CALLBACK surrogate retry must enforce distinct exact_authorization headers"
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT:
		if len(a1.watchWatermarks) == 0 {
			return "WATCH_RECONNECT initial attempt must receive a non-heartbeat watermark before failure"
		}
		wantWM := a1.watchWatermarks[len(a1.watchWatermarks)-1]
		if a1.hasSurrogate {
			if len(a1.surrogateWatchWMs) == 0 || a1.surrogateWatchWMs[len(a1.surrogateWatchWMs)-1] != wantWM {
				return "WATCH_RECONNECT surrogate initial attempt watermark does not match client_transcript"
			}
		}
		gotWM, ok := a2.afterWatermark.Get()
		if !ok || gotWM != wantWM {
			return fmt.Sprintf("WATCH_RECONNECT retry attempt must preserve after_watermark %q", wantWM)
		}
		if a2.hasSurrogate {
			sgotWM, sok := a2.surrogateAfterWM.Get()
			if !sok || sgotWM != wantWM {
				return fmt.Sprintf("WATCH_RECONNECT surrogate retry attempt must enforce after_watermark %q", wantWM)
			}
		}

	case contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT:
		if !a2.consumeOrder.validReconnect() {
			return "CONSUME_RECONNECT retry attempt must send SubscribeInit, receive SubscribeResult, and then send PullCredit"
		}
		if a2.hasSurrogate && !a2.surrogateConsumeOrder.validReconnect() {
			return "CONSUME_RECONNECT surrogate retry must enforce SubscribeInit, SubscribeResult, and then PullCredit"
		}

	case contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN:
		if !a2.isReadOnlyOrDryRun() || !a2.readOnlyOrDryRunSurrogateOK() {
			return "READ_ONLY_OR_DRY_RUN retry attempt must preserve read_only or dry_run"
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

func verifyNoRetryProof(a1 *observedAttempt, attempts []*observedAttempt, idx int, cond contractv1.RetryCondition, sc *contractv1.Scenario, actualErr rpcErrInfo) string {
	if d := verifyAttemptMatchesCondition(a1, cond, sc); d != "" {
		return d
	}
	for _, later := range attempts[idx+1:] {
		if later.startPos > a1.errorPos {
			return fmt.Sprintf("expected_retry = false but client_transcript issued subsequent attempt for %s", later.proc)
		}
	}
	if script := sc.GetServerScript().GetSurrogate(); script != nil {
		isLastStrict := script.GetMatchMode() == contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_STRICT_ORDER &&
			a1.hasSurrogate && int(a1.surrogateIdx) == len(script.GetInteractions())-1
		if !a1.quiescentProcs[a1.proc] && !isLastStrict {
			return fmt.Sprintf("non-retry surrogate scenario must assert_quiescent for %s or end a STRICT_ORDER script on the failing interaction", a1.proc)
		}
	}
	outcome := sc.GetSdkExpectations().GetOutcome()
	if outcome == nil || outcome.GetExpectedError() == nil {
		return "expected_retry = false requires sdk_expectations.outcome.expected_error"
	}
	wantOutcome := makeRPCErrInfo(outcome.GetExpectedError())
	if !wantOutcome.matchesOutcome(actualErr) {
		return fmt.Sprintf("sdk_expectations.outcome.expected_error (%s, %q, domain=%q, omit=%v) does not match injected error (%s, %q, domain=%q, omit=%v)",
			wantOutcome.code, wantOutcome.reason, wantOutcome.domain, wantOutcome.omitErrorInfo,
			actualErr.code, actualErr.reason, actualErr.domain, actualErr.omitErrorInfo)
	}
	if !actualErr.omitErrorInfo {
		if !outcome.GetExpectMetadataPreserved() {
			return "expected_retry = false on ErrorInfo-bearing error requires sdk_expectations.outcome.expect_metadata_preserved = true"
		}
		if !slices.Equal(wantOutcome.metadata, actualErr.metadata) {
			return "sdk_expectations.outcome.expected_error metadata does not match injected error metadata"
		}
	}
	if cond == contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW {
		if a1.hasSurrogate && a1.surrogateQueryRowCount != a1.queryRowCount {
			return fmt.Sprintf("QUERY_AFTER_FIRST_ROW surrogate emitted %d row(s), client_transcript expects %d", a1.surrogateQueryRowCount, a1.queryRowCount)
		}
		if len(outcome.GetExpectedRows()) != a1.queryRowCount {
			return fmt.Sprintf("QUERY_AFTER_FIRST_ROW sdk_expectations.outcome.expected_rows count = %d, want %d emitted row(s)", len(outcome.GetExpectedRows()), a1.queryRowCount)
		}
	}
	return ""
}
