package authcheck

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// GrantFunc reports whether the caller's roles hold req.
type GrantFunc func(roles []authz.RoleName, req authz.RequiredPrivilege) bool

// OpGrantFunc reports whether operation opIdx's caller holds req on at least
// one live auth snapshot in the operation's concurrency window.
type OpGrantFunc func(opIdx int, roles []authz.RoleName, req authz.RequiredPrivilege) bool

type callerInfo struct {
	roles       []authz.RoleName
	hasAdmin    bool
	hasMonitor  bool
	hasReadAll  bool
	readAllOnly bool
	hasTenant   bool
	isBoundJWT  bool
}

type originTarget interface {
	originTarget()
}

type tableOriginTarget struct {
	def catalog.Table
}

type opaqueColumns interface {
	opaqueColumns()
}

type knownColumns struct {
	names []string
}

type unknownColumns struct{}

func (knownColumns) opaqueColumns()   {}
func (unknownColumns) opaqueColumns() {}

type opaqueOriginTarget struct {
	cols opaqueColumns
}

func (tableOriginTarget) originTarget()  {}
func (opaqueOriginTarget) originTarget() {}

type originQual struct{ schema, name string }

type tableOrigin struct {
	target originTarget
	quals  []originQual
	outer  *tableOrigin
}

func (o *tableOrigin) matchesQualifier(parts []*syntax.Ident) (int, bool) {
	for _, q := range o.quals {
		if q.schema != "" {
			if len(parts) >= 3 && parts[0].Name == q.schema && parts[1].Name == q.name {
				return 2, true
			}
			continue
		}
		if len(parts) >= 2 && parts[0].Name == q.name {
			return 1, true
		}
	}
	return 0, false
}

func objectOriginQuals(name *syntax.ObjectName, alias *syntax.Ident) []originQual {
	if alias != nil {
		return []originQual{{name: alias.Name}}
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	return []originQual{
		{schema: schema, name: name.Name.Name},
		{name: name.Name.Name},
	}
}

func unqualifiedOriginQuals(name string, alias *syntax.Ident) []originQual {
	if alias != nil {
		return []originQual{{name: alias.Name}}
	}
	return []originQual{{name: name}}
}

type cteInfo struct {
	name string
	cols opaqueColumns
}

type authReadCounters struct {
	linkOK  uint64
	mode3OK uint64
}

type checkEnv struct {
	op       history.Op
	caller   callerInfo
	cross    bool
	ctes     []cteInfo
	m        checkcore.ModelView
	findings *checkcore.Findings
	allows   GrantFunc
	counters *authReadCounters
}

func (e checkEnv) withCross(cross bool) checkEnv {
	e.cross = e.cross || cross
	return e
}

func (e checkEnv) withCTE(name string, cols opaqueColumns) checkEnv {
	e.ctes = append(slices.Clip(e.ctes), cteInfo{name: name, cols: cols})
	return e
}

func (e checkEnv) lookupCTE(name string) (opaqueColumns, bool) {
	for i := len(e.ctes) - 1; i >= 0; i-- {
		if e.ctes[i].name == name {
			return e.ctes[i].cols, true
		}
	}
	return nil, false
}

func (e checkEnv) tracksLinks() bool {
	return e.allows != nil && e.m != nil && !e.caller.hasAdmin && !e.caller.hasReadAll
}

func newCaller(req *history.Request) callerInfo {
	return callerWithRoles(callerInfo{
		hasTenant:  req.Tenant.IsSome(),
		isBoundJWT: req.BoundTenant.IsSome(),
	}, req.RoleNames)
}

func callerWithRoles(base callerInfo, roleNames []string) callerInfo {
	roles := parseRoles(roleNames)
	hasAdmin := slices.Contains(roles, authz.RoleAdmin())
	hasMonitor := slices.Contains(roles, authz.RoleMonitor())
	hasReadAll := slices.Contains(roles, authz.RoleReadAll())
	base.roles = roles
	base.hasAdmin = hasAdmin
	base.hasMonitor = hasMonitor
	base.hasReadAll = hasReadAll
	base.readAllOnly = hasReadAll && !hasAdmin && !hasMonitor && len(roles) == 1
	return base
}

// Check verifies TN-3 system-view scope invariants on authenticated operations
// in h. It passes allows=nil because checkcore.ModelView carries no grant
// state; callers with grant state invoke CheckWithGrants.
func Check(h *checkcore.HistoryIndex, m checkcore.ModelView, findings *checkcore.Findings) {
	CheckWithGrants(h, m, findings, nil)
}

// CheckWithGrants verifies TN-3 system-view scope invariants and, when allows
// is non-nil, verifies SELECT on every table reached through a LINK traversal.
func CheckWithGrants(h *checkcore.HistoryIndex, m checkcore.ModelView, findings *checkcore.Findings, allows GrantFunc) {
	_ = CheckWithDenials(h, m, findings, allows)
}

// SceneAuthPrivNotModelled counts PERMISSION_DENIED operations whose required
// privileges are not fully modelled by authobs and therefore are neither
// verified as denials nor reported as TX-6 violations.
const SceneAuthPrivNotModelled = "auth_privilege_not_modelled"

// CheckWithDenials verifies TN-3 and AU-1 invariants and returns the verified
// pre-execution PERMISSION_DENIED/UNAUTHENTICATED denials keyed by op index
// so idempotency checks keep TX-6 strict without false alarms after revokes.
func CheckWithDenials(h *checkcore.HistoryIndex, m checkcore.ModelView, findings *checkcore.Findings, allows GrantFunc) map[int]checkcore.AuthDenial {
	var opAllows OpGrantFunc
	if allows != nil {
		opAllows = func(_ int, roles []authz.RoleName, req authz.RequiredPrivilege) bool {
			return allows(roles, req)
		}
	}
	return CheckWithOpDenials(h, m, findings, opAllows)
}

// CheckWithOpDenials verifies TN-3 and AU-1 invariants using per-operation
// grant lookup opAllows (when non-nil) and returns verified pre-execution
// denials keyed by op index.
func CheckWithOpDenials(h *checkcore.HistoryIndex, m checkcore.ModelView, findings *checkcore.Findings, opAllows OpGrantFunc) map[int]checkcore.AuthDenial {
	if h == nil || findings == nil {
		return nil
	}
	var denials map[int]checkcore.AuthDenial
	var notModelled uint64
	var counters authReadCounters
	for i, op := range h.Ops {
		if op.Request == nil {
			continue
		}
		isPerm := op.Code == "permission_denied"
		isUnauth := op.Code == "unauthenticated"
		isKeysUnavail := op.Code == "unavailable" && op.Reason == "ISSUER_KEYS_UNAVAILABLE"
		hasJWT := op.Request.HasJWT()
		callerLabel, hasTok := callerNameOf(op.Request)
		if op.Outcome == history.Fail && (isPerm || isUnauth || isKeysUnavail) {
			obs, hasObs := h.AuthObs[i]
			if isKeysUnavail {
				if hasObs {
					if kc, ok := obs.IssuerKeyCache.Get(); ok && kc.Valid() {
						cached := kc.Match(checkcore.IssuerKeyCacheCases[bool]{
							NotFetched:      func() bool { return false },
							FetchedOtherKid: func() bool { return true },
							KidCached:       func() bool { return true },
							KidPublished:    func() bool { return true },
						})
						if cached {
							findings.AddViolation("JWKS-CACHE-1", "operation %d failed with ISSUER_KEYS_UNAVAILABLE for previously fetched issuer %q in the same jwks_url epoch", op.ID, callerLabel)
						}
					}
				}
				continue
			}
			switch {
			case !hasTok && !hasJWT && (!hasObs || (!obs.Credential.TokenID.IsSome() && !obs.Credential.IssuerID.IsSome())):
				findings.AddViolation("AU-1", "operation %d failed with %s in a run without auth", op.ID, authErrLabel(op))
			case !hasObs:
				if bt, isBound := op.Request.BoundTenant.Get(); isBound && isPerm && !checkcore.BoundTenantMatches(h.TenantLayout, bt, op.Request.Tenant) {
					denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisBoundTenantMismatch)
				} else if newCaller(op.Request).hasAdmin && !op.Request.BoundTenant.IsSome() {
					findings.AddViolation("AU-1", "operation %d failed with %s for caller %q holding role admin", op.ID, authErrLabel(op), callerLabel)
				}
			case isUnauth:
				expired := false
				if exp, ok := obs.Credential.ExpiresAt.Get(); ok && !obs.ObservedAt.Before(exp) {
					expired = true
				}
				rotated := credentialRotated(op.Request, obs.Credential)
				if hasJWT && obs.TokenLive && !expired && !rotated {
					if kc, ok := obs.IssuerKeyCache.Get(); ok && kc.Valid() {
						handled := kc.Match(checkcore.IssuerKeyCacheCases[bool]{
							NotFetched: func() bool {
								if kid, hasKid := op.Request.KeyID.Get(); hasKid && kid != "" {
									denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisKeyUnknown)
									return true
								}
								return false
							},
							FetchedOtherKid: func() bool {
								denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisKeyUnknown)
								return true
							},
							KidCached: func() bool {
								denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisKeyUnknown)
								return true
							},
							KidPublished: func() bool {
								findings.AddViolation("JWKS-CACHE-1", "operation %d failed with %s for still-published cached kid of issuer %q", op.ID, authErrLabel(op), callerLabel)
								return true
							},
						})
						if handled {
							continue
						}
					}
				}
				switch {
				case !obs.TokenLive:
					denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisTokenNotLive)
				case expired:
					denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisTokenExpired)
				case rotated:
					denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisTokenRotated)
				default:
					findings.AddViolation("AU-1", "operation %d failed with %s for live unexpired caller %q", op.ID, authErrLabel(op), callerLabel)
				}
			case isPerm && isBoundTenantDenied(h.TenantLayout, obs.Credential.BoundTenant, op.Request.Tenant):
				denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisBoundTenantMismatch)
			case isPerm && slices.Contains(obs.Credential.RoleNames, authz.RoleAdmin().String()):
				findings.AddViolation("AU-1", "operation %d failed with %s for caller %q holding role admin", op.ID, authErrLabel(op), callerLabel)
			case isPerm && obs.Privilege == checkcore.PrivilegeDenied:
				denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisInsufficientPrivilege)
			case isPerm && obs.Privilege == checkcore.PrivilegeAllowed && !keyMayExist(h.Ops, i):
				findings.AddViolation("AU-1", "operation %d failed with %s for authorized caller %q", op.ID, authErrLabel(op), callerLabel)
			case isPerm && obs.Privilege == checkcore.PrivilegeNotModelled:
				notModelled++
				denials = recordAuthDenial(denials, i, op, checkcore.DenialBasisNotModelled)
			}
			continue
		}
		admitted := op.Outcome == history.OK || len(h.Committed[i]) > 0
		if !admitted || (!hasTok && !hasJWT) {
			continue
		}
		obs, hasObs := h.AuthObs[i]
		effBound := op.Request.BoundTenant
		if hasObs {
			effBound = obs.Credential.BoundTenant
		}
		checkBoundTenantAdmitted(h, i, op, effBound, findings)
		if hasObs {
			switch {
			case !obs.TokenLive:
				findings.AddViolation("AU-1", "operation %d succeeded with %q when credential was not live", op.ID, callerLabel)
			case obs.Credential.ExpiresAt.IsSome():
				exp, _ := obs.Credential.ExpiresAt.Get()
				if !obs.ObservedAt.Before(exp) {
					findings.AddViolation("AU-1", "operation %d succeeded with expired credential %q", op.ID, callerLabel)
				}
			}
			if hasJWT {
				if reqID, ok := op.Request.TokenIssuerID.Get(); ok {
					if obsID, hasObsID := obs.Credential.IssuerID.Get(); hasObsID && uint64(obsID) != reqID {
						findings.AddViolation("AU-1", "operation %d succeeded with mismatched issuer ID for %q (request id %d, observed id %d)", op.ID, callerLabel, reqID, obsID)
					}
				}
				if reqAud, ok := op.Request.Audience.Get(); ok {
					if obsAud, hasObsAud := obs.Credential.Audience.Get(); hasObsAud && obsAud != reqAud {
						findings.AddViolation("AU-1", "operation %d succeeded with mismatched issuer audience for %q", op.ID, callerLabel)
					}
				}
			} else if reqGen, ok := op.Request.TokenGen.Get(); ok {
				if obsGen, hasObsGen := obs.Credential.Generation.Get(); hasObsGen && uint64(obsGen) != uint64(reqGen) {
					findings.AddViolation("AU-1", "operation %d succeeded with rotated token %q (request gen %d, observed gen %d)", op.ID, callerLabel, reqGen, obsGen)
				}
			}
		}
		if obs, hasObs := h.AuthObs[i]; hasObs && obs.Privilege == checkcore.PrivilegeDenied {
			if checkcore.Replayed(op) {
				findings.AddViolation("TN-3", "operation %d replayed with %q after required privilege was revoked", op.ID, callerLabel)
			} else {
				findings.AddViolation("TN-3", "operation %d succeeded with %q without required privilege", op.ID, callerLabel)
			}
		}
		if i >= len(h.Statements) {
			continue
		}
		var allows GrantFunc
		if opAllows != nil {
			opIdx := i
			allows = func(roles []authz.RoleName, req authz.RequiredPrivilege) bool {
				return opAllows(opIdx, roles, req)
			}
		}
		caller := newCaller(op.Request)
		if hasObs {
			caller.isBoundJWT = effBound.IsSome()
			if hasJWT {
				caller = callerWithRoles(caller, obs.Credential.RoleNames)
			}
		}
		env := checkEnv{
			op:       op,
			caller:   caller,
			m:        m,
			findings: findings,
			allows:   allows,
			counters: &counters,
		}
		for _, st := range h.Statements[i] {
			checkStmt(env, st)
		}
	}
	if notModelled > 0 {
		findings.AddScenes(checkcore.Scenes{SceneAuthPrivNotModelled: notModelled})
	}
	if counters.linkOK > 0 {
		findings.AddScenes(checkcore.Scenes{SceneLinkPKShortcutReadOK: counters.linkOK})
	}
	if counters.mode3OK > 0 {
		findings.AddScenes(checkcore.Scenes{SceneMode3SysviewReadOK: counters.mode3OK})
	}
	return denials
}

// keyMayExist reports whether operation i's idempotency key may already have
// been recorded by another non-failing operation in the same tenant that
// started at or before operation i ended.
func keyMayExist(ops []history.Op, i int) bool {
	op := ops[i]
	if op.Request == nil {
		return false
	}
	key, hasKey := op.Request.Key().Get()
	if !hasKey {
		return false
	}
	for j, other := range ops {
		if j == i || other.Request == nil {
			continue
		}
		if other.Request.Tenant != op.Request.Tenant {
			continue
		}
		otherKey, hasOther := other.Request.Key().Get()
		if !hasOther || otherKey != key {
			continue
		}
		if op.Ended >= 0 && other.Invoked > op.Ended {
			continue
		}
		if other.Outcome == history.Fail {
			continue
		}
		return true
	}
	return false
}

func callerNameOf(req *history.Request) (string, bool) {
	if tok, ok := req.TokenName.Get(); ok {
		return tok, true
	}
	if iss, ok := req.TokenIssuerName.Get(); ok {
		return iss, true
	}
	return "", false
}

func credentialRotated(req *history.Request, cred checkcore.CredentialIncarnation) bool {
	if req.HasJWT() {
		if reqID, ok := req.TokenIssuerID.Get(); ok {
			if obsID, has := cred.IssuerID.Get(); has && uint64(obsID) != reqID {
				return true
			}
		}
		if reqAud, ok := req.Audience.Get(); ok {
			if obsAud, has := cred.Audience.Get(); has && obsAud != reqAud {
				return true
			}
		}
		return false
	}
	if reqGen, ok := req.TokenGen.Get(); ok {
		if obsGen, has := cred.Generation.Get(); has && uint64(obsGen) != uint64(reqGen) {
			return true
		}
	}
	return false
}

func isBoundTenantDenied(layout sqlmodel.TenantLayout, bound opt.Val[history.TenantRef], reqTenant opt.Val[string]) bool {
	bt, isBound := bound.Get()
	return isBound && !checkcore.BoundTenantMatches(layout, bt, reqTenant)
}

func checkBoundTenantAdmitted(h *checkcore.HistoryIndex, i int, op history.Op, bound opt.Val[history.TenantRef], findings *checkcore.Findings) {
	bt, isBound := bound.Get()
	if !isBound {
		return
	}
	if !op.Request.Tenant.IsSome() {
		findings.AddViolation("TN-3", "admitted tenant-bound JWT operation %d omitted tenant (bound to %s/%s)", op.ID, bt.Type, bt.ID)
	} else if !checkcore.BoundTenantMatches(h.TenantLayout, bt, op.Request.Tenant) {
		reqTn, _ := op.Request.Tenant.Get()
		findings.AddViolation("TN-3", "admitted tenant-bound JWT operation %d targeted tenant %q outside bound tenant %s/%s", op.ID, reqTn, bt.Type, bt.ID)
	}
	if i >= len(h.Statements) {
		return
	}
	for _, st := range h.Statements[i] {
		checkBoundTenantStmt(op.ID, st, findings)
	}
}

func checkBoundTenantStmt(opID int, st syntax.Statement, findings *checkcore.Findings) {
	if st == nil {
		return
	}
	switch s := st.(type) {
	case *syntax.Query:
		if s.CrossTenant {
			findings.AddViolation("TN-3", "admitted tenant-bound JWT operation %d ran CROSS TENANT query", opID)
		}
		return
	case *syntax.StartJob:
		if s.CrossTenant {
			findings.AddViolation("TN-3", "admitted tenant-bound JWT operation %d ran CROSS TENANT START JOB", opID)
		}
		checkBoundTenantStmt(opID, s.Statement, findings)
		return
	case *syntax.Explain:
		checkBoundTenantStmt(opID, s.Statement, findings)
		return
	}
	if unscopedBoundJWTStmts.Get(st.Kind()) {
		findings.AddViolation("TN-3", "admitted tenant-bound JWT operation %d targeted unscoped statement %s", opID, st.Kind())
	}
}

var unscopedBoundJWTStmts = statements.NewTable(statements.Cases[bool]{
	Select:                 false,
	Explain:                false,
	Insert:                 false,
	Update:                 false,
	Delete:                 false,
	TruncateTable:          false,
	SetAutoIncrement:       false,
	Emit:                   false,
	Cancel:                 false,
	Ack:                    false,
	Nak:                    false,
	Defer:                  false,
	Term:                   false,
	InsertIntoDeadLetters:  false,
	RedriveFromDeadLetters: false,
	DeleteFromDeadLetters:  false,
	SeekConsumer:           false,
	TruncateStream:         false,
	TruncateQueue:          false,
	TriggerSchedule:        false,
	PurgeTenant:            false,
	FenceTenant:            false,
	UnfenceTenant:          false,
	CreateSchema:           true,
	DropSchema:             true,
	CreateType:             true,
	DropType:               true,
	CreateTable:            true,
	AlterTable:             true,
	DropTable:              true,
	CreateStream:           true,
	AlterStream:            true,
	DropStream:             true,
	CreateQueue:            true,
	AlterQueue:             true,
	DropQueue:              true,
	CreateConsumer:         true,
	AlterConsumer:          true,
	DropConsumer:           true,
	CreateSchedule:         true,
	AlterSchedule:          true,
	DropSchedule:           true,
	CreateRole:             true,
	DropRole:               true,
	Grant:                  true,
	Revoke:                 true,
	CreateToken:            true,
	AlterToken:             true,
	DropToken:              true,
	CreateTokenIssuer:      true,
	AlterTokenIssuer:       true,
	DropTokenIssuer:        true,
	StartJob:               false,
	PauseJob:               false,
	ResumeJob:              false,
	KillJob:                false,
	PauseConsumer:          true,
	ResumeConsumer:         true,
	PauseQueue:             true,
	ResumeQueue:            true,
	PauseSchedule:          true,
	ResumeSchedule:         true,
	PauseOutbox:            true,
	ResumeOutbox:           true,
	PauseBackground:        true,
	ResumeBackground:       true,
	DropOutbox:             true,
	KillQuery:              true,
	AlterCluster:           true,
	Begin:                  false,
	Commit:                 false,
	Rollback:               false,
	ExtendOn:               false,
})

func authErrLabel(op history.Op) string {
	if op.Code != "" {
		return op.Code
	}
	return op.Reason
}

func recordAuthDenial(m map[int]checkcore.AuthDenial, i int, op history.Op, basis checkcore.DenialBasis) map[int]checkcore.AuthDenial {
	if basis == checkcore.DenialBasisInvalid {
		return m
	}
	if m == nil {
		m = map[int]checkcore.AuthDenial{}
	}
	m[i] = checkcore.AuthDenial{
		Code:   op.Code,
		Reason: op.Reason,
		Basis:  basis,
	}
	return m
}

func parseRoles(names []string) []authz.RoleName {
	out := make([]authz.RoleName, 0, len(names))
	for _, n := range names {
		if r, err := authz.ParseRoleName(n); err == nil {
			out = append(out, r)
		}
	}
	return out
}

func deriveCTEColumns(q *syntax.Query) opaqueColumns {
	if q == nil || len(q.Selects) == 0 || q.Selects[0] == nil || len(q.Selects[0].Items) == 0 {
		return unknownColumns{}
	}
	items := q.Selects[0].Items
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item == nil || item.Star {
			return unknownColumns{}
		}
		if item.Alias != nil {
			names = append(names, item.Alias.Name)
			continue
		}
		switch e := item.Expr.(type) {
		case nil:
			return unknownColumns{}
		case *syntax.ColumnRef:
			if len(e.Parts) == 0 || e.Parts[len(e.Parts)-1] == nil {
				return unknownColumns{}
			}
			names = append(names, e.Parts[len(e.Parts)-1].Name)
		case *syntax.Fold:
			id, ok := foldDefaultIdent(e)
			if !ok {
				return unknownColumns{}
			}
			if id != nil {
				names = append(names, id.Name)
			}
		}
	}
	return knownColumns{names: names}
}

// foldDefaultIdent returns the default output column identifier for a simple
// '.' chain or multi-field projection a.b.(...), or (nil, true) when the
// expression has no default column name. ok is false for malformed AST nodes.
func foldDefaultIdent(e *syntax.Fold) (*syntax.Ident, bool) {
	ref, ok := e.First.(*syntax.ColumnRef)
	if !ok || len(e.Steps) == 0 {
		return nil, true
	}
	last := len(e.Steps) - 1
	for i := range last {
		if e.Steps[i].Op != syntax.OpField {
			return nil, true
		}
	}
	switch e.Steps[last].Op {
	case syntax.OpField:
		if e.Steps[last].Name == nil {
			return nil, false
		}
		return e.Steps[last].Name, true
	case syntax.OpProject:
		var id *syntax.Ident
		if last == 0 {
			if len(ref.Parts) == 0 {
				return nil, false
			}
			id = ref.Parts[len(ref.Parts)-1]
		} else {
			id = e.Steps[last-1].Name
		}
		if id == nil {
			return nil, false
		}
		return id, true
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
		syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
		syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
		return nil, true
	}
	return nil, true
}

func isUnnestName(name string) bool {
	const want = "unnest"
	if len(name) != len(want) {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != want[i] {
			return false
		}
	}
	return true
}

func deriveTableFuncColumns(tf *syntax.TableFunc) opaqueColumns {
	if tf == nil {
		return unknownColumns{}
	}
	if len(tf.Columns) == 0 {
		if tf.Name != nil && isUnnestName(tf.Name.Name) {
			colName := "unnest"
			if tf.Alias != nil && tf.Alias.Name != "" {
				colName = tf.Alias.Name
			}
			return knownColumns{names: []string{colName}}
		}
		return unknownColumns{}
	}
	names := make([]string, 0, len(tf.Columns))
	for _, col := range tf.Columns {
		if col == nil || col.Name == nil {
			return unknownColumns{}
		}
		names = append(names, col.Name.Name)
	}
	return knownColumns{names: names}
}

func deriveSystemViewColumns(name string) opaqueColumns {
	v, ok := systemviews.Lookup(name)
	if !ok {
		return unknownColumns{}
	}
	cols := v.Columns()
	if len(cols) == 0 {
		return unknownColumns{}
	}
	names := make([]string, 0, len(cols))
	for _, col := range cols {
		names = append(names, col.Name())
	}
	return knownColumns{names: names}
}

func hasOuterQualifier(outer *tableOrigin, parts []*syntax.Ident) bool {
	for o := outer; o != nil; o = o.outer {
		if _, matched := o.matchesQualifier(parts); matched {
			return true
		}
	}
	return false
}

func lookupLatestTable(m checkcore.ModelView, schema, name string) (catalog.Table, bool) {
	if schema == "" || schema == catalog.PublicName {
		return m.LatestTable(name)
	}
	return m.LatestTable(schema + "." + name)
}

func (e checkEnv) resolveOrigin(name *syntax.ObjectName, alias *syntax.Ident, outer *tableOrigin) *tableOrigin {
	if name == nil || name.Name == nil || !e.tracksLinks() {
		return outer
	}
	if name.Schema == nil {
		if cols, ok := e.lookupCTE(name.Name.Name); ok {
			return &tableOrigin{
				target: opaqueOriginTarget{cols: cols},
				quals:  unqualifiedOriginQuals(name.Name.Name, alias),
				outer:  outer,
			}
		}
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	quals := objectOriginQuals(name, alias)
	if def, found := lookupLatestTable(e.m, schema, name.Name.Name); found {
		return &tableOrigin{
			target: tableOriginTarget{def: def},
			quals:  quals,
			outer:  outer,
		}
	}
	return &tableOrigin{
		target: opaqueOriginTarget{cols: unknownColumns{}},
		quals:  quals,
		outer:  outer,
	}
}

func (e checkEnv) pushOpaqueObject(name *syntax.ObjectName, alias *syntax.Ident, cols opaqueColumns, outer *tableOrigin) *tableOrigin {
	if name == nil || name.Name == nil || !e.tracksLinks() {
		return outer
	}
	return &tableOrigin{
		target: opaqueOriginTarget{cols: cols},
		quals:  objectOriginQuals(name, alias),
		outer:  outer,
	}
}

func (e checkEnv) pushOpaqueFunc(tf *syntax.TableFunc, outer *tableOrigin) *tableOrigin {
	if tf == nil || !e.tracksLinks() {
		return outer
	}
	name := ""
	if tf.Name != nil {
		name = tf.Name.Name
	}
	if name == "" && tf.Alias == nil {
		return outer
	}
	if isUnnestName(name) {
		name = "unnest"
	}
	return &tableOrigin{
		target: opaqueOriginTarget{cols: deriveTableFuncColumns(tf)},
		quals:  unqualifiedOriginQuals(name, tf.Alias),
		outer:  outer,
	}
}

func checkStmt(env checkEnv, st syntax.Statement) {
	switch s := st.(type) {
	case *syntax.Query:
		checkQuery(env.withCross(s.CrossTenant), s, nil)
	case *syntax.Explain:
		checkStmt(env, s.Statement)
	case *syntax.StartJob:
		checkStmt(env.withCross(s.CrossTenant), s.Statement)
	case *syntax.Update:
		origin := env.resolveOrigin(s.Table, s.Alias, nil)
		for _, a := range s.Set {
			checkExpr(env, a.Value, origin)
		}
		checkExpr(env, s.Where, origin)
		checkOrder(env, s.OrderBy, s.OrderSwitch, origin)
		checkExpr(env, s.Limit, origin)
		checkSelectItems(env, s.Returning, origin)
	case *syntax.Delete:
		var origin *tableOrigin
		if s.DeadLetters == nil {
			origin = env.resolveOrigin(s.Table, s.Alias, nil)
		}
		checkExpr(env, s.Where, origin)
		checkOrder(env, s.OrderBy, s.OrderSwitch, origin)
		checkExpr(env, s.Limit, origin)
		checkSelectItems(env, s.Returning, origin)
	case *syntax.Insert:
		for _, row := range s.Values {
			for _, expr := range row {
				checkExpr(env, expr, nil)
			}
		}
		if s.Query != nil {
			checkQuery(env.withCross(s.Query.CrossTenant), s.Query, nil)
		}
		var origin *tableOrigin
		if s.DeadLetters == nil {
			origin = env.resolveOrigin(s.Table, nil, nil)
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Set {
				checkExpr(env, a.Value, origin)
			}
			checkExpr(env, s.OnConflict.Where, origin)
		}
		checkSelectItems(env, s.Returning, origin)
	default:
		syntax.Walk(st, func(n syntax.Node) syntax.WalkAction {
			if q, ok := n.(*syntax.Query); ok {
				checkQuery(env.withCross(q.CrossTenant), q, nil)
				return syntax.WalkSkip
			}
			return syntax.WalkContinue
		})
	}
}

func checkQuery(env checkEnv, q *syntax.Query, outer *tableOrigin) {
	for _, cte := range q.With {
		if cte == nil {
			continue
		}
		if cte.Query != nil {
			checkQuery(env.withCross(cte.Query.CrossTenant), cte.Query, outer)
		}
		if cte.Name != nil {
			env = env.withCTE(cte.Name.Name, deriveCTEColumns(cte.Query))
		}
	}
	var orderOrigin *tableOrigin
	for i, sel := range q.Selects {
		if sel == nil {
			continue
		}
		orig := checkSelect(env, sel, outer)
		if i == 0 && len(q.Selects) == 1 {
			orderOrigin = orig
		}
	}
	if orderOrigin == nil {
		orderOrigin = outer
	}
	checkOrder(env, q.OrderBy, q.OrderSwitch, orderOrigin)
	checkExpr(env, q.Limit, orderOrigin)
}

func checkSelect(env checkEnv, sel *syntax.Select, outer *tableOrigin) *tableOrigin {
	origin := outer
	if sel.From != nil {
		switch first := sel.From.First.(type) {
		case *syntax.TableName:
			if first.Name != nil && first.Name.Name != nil {
				if first.Name.Schema != nil && first.Name.Schema.Name == catalog.SystemName {
					checkSystemView(env, first.Name.Name.Name)
					origin = env.pushOpaqueObject(first.Name, first.Alias, deriveSystemViewColumns(first.Name.Name.Name), outer)
				} else {
					origin = env.resolveOrigin(first.Name, first.Alias, outer)
				}
			}
		case *syntax.TableFunc:
			for _, arg := range first.Args {
				checkExpr(env, arg, outer)
			}
			origin = env.pushOpaqueFunc(first, outer)
		}
		if sel.From.Unnest != nil {
			for _, arg := range sel.From.Unnest.Args {
				checkExpr(env, arg, origin)
			}
			origin = env.pushOpaqueFunc(sel.From.Unnest, origin)
		}
	}
	checkSelectItems(env, sel.Items, origin)
	checkExpr(env, sel.Where, origin)
	checkExpr(env, sel.Having, origin)
	for _, g := range sel.GroupBy {
		checkExpr(env, g, origin)
	}
	if sel.Fill != nil {
		checkExpr(env, sel.Fill.From, origin)
		checkExpr(env, sel.Fill.To, origin)
		checkExpr(env, sel.Fill.Step, origin)
		checkExpr(env, sel.Fill.TimeZone, origin)
	}
	return origin
}

func checkSelectItems(env checkEnv, items []*syntax.SelectItem, origin *tableOrigin) {
	for _, item := range items {
		if item != nil {
			checkExpr(env, item.Expr, origin)
		}
	}
}

func checkOrder(env checkEnv, items []*syntax.OrderItem, sw *syntax.OrderSwitch, origin *tableOrigin) {
	for _, item := range items {
		if item != nil {
			checkExpr(env, item.Expr, origin)
		}
	}
	if sw == nil {
		return
	}
	checkExpr(env, sw.Param, origin)
	checkExpr(env, sw.Default, origin)
	for _, br := range sw.Branches {
		if br == nil {
			continue
		}
		checkExpr(env, br.Label, origin)
		for _, item := range br.OrderBy {
			if item != nil {
				checkExpr(env, item.Expr, origin)
			}
		}
	}
}

func checkExpr(env checkEnv, expr syntax.Expr, origin *tableOrigin) {
	if expr == nil {
		return
	}
	syntax.Walk(expr, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			checkQuery(env.withCross(x.CrossTenant), x, origin)
			return syntax.WalkSkip
		case *syntax.Fold:
			if origin != nil {
				if ref, ok := x.First.(*syntax.ColumnRef); ok {
					allowSingle := len(x.Steps) > 0 && (x.Steps[0].Op == syntax.OpProject || x.Steps[0].Op == syntax.OpField)
					cur := checkLinkPath(env, origin, ref.Parts, allowSingle)
					for _, st := range x.Steps {
						switch st.Op {
						case syntax.OpField:
							if cur != nil && st.Name != nil {
								cur = stepLinkTarget(env, cur, st.Name.Name)
							}
						case syntax.OpProject:
							if cur != nil {
								checkProjectItems(env, cur, st.Project)
							}
							cur = nil
						case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
							syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
							syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
							checkExpr(env, st.Y, origin)
							cur = nil
						}
					}
					return syntax.WalkSkip
				}
			}
		case *syntax.ColumnRef:
			if origin != nil {
				checkLinkPath(env, origin, x.Parts, false)
			}
		}
		return syntax.WalkContinue
	})
}

func checkSystemView(env checkEnv, name string) {
	v, ok := systemviews.Lookup(name)
	if !ok {
		return
	}
	spec := catalog.SystemViewSpecOf(v)
	mode := catalog.ModeNoTenant
	if env.caller.hasTenant {
		mode = catalog.ModeTenant
	}
	if env.cross {
		mode = catalog.ModeCrossTenant
	}
	if env.caller.isBoundJWT && (mode != catalog.ModeTenant ||
		spec.Category == authz.Category1A || spec.Category == authz.Category1B ||
		spec.Category == authz.Category2 || spec.Category == authz.Category3B) {
		env.findings.AddViolation("TN-3", "operation %d read system.%s with tenant-bound JWT in forbidden mode %d", env.op.ID, name, mode)
		return
	}
	if !spec.Allows(mode) {
		env.findings.AddViolation("TN-3", "operation %d read system.%s in forbidden mode %d", env.op.ID, name, mode)
		return
	}
	if mode == catalog.ModeCrossTenant && !env.caller.hasMonitor && !env.caller.hasAdmin {
		env.findings.AddViolation("TN-3", "operation %d read CROSS TENANT system.%s without monitor or admin role", env.op.ID, name)
		return
	}
	if mode == catalog.ModeCrossTenant && env.counters != nil {
		env.counters.mode3OK++
	}
	if mode == catalog.ModeNoTenant && env.caller.readAllOnly &&
		(spec.Category == authz.Category1B || spec.Category == authz.Category2 || spec.Category == authz.Category4) {
		env.findings.AddViolation("TN-3", "operation %d read system.%s with read_all alone", env.op.ID, name)
	}
}

func stepLinkTarget(env checkEnv, cur *catalog.Table, name string) *catalog.Table {
	lnk, ok := cur.LinkByName(name)
	if !ok {
		return nil
	}
	targetSchema := lnk.TargetSchema
	if targetSchema == "" {
		targetSchema = catalog.PublicName
	}
	sn, err1 := types.ParseName("schema", targetSchema)
	on, err2 := types.ParseName("table", lnk.TargetName)
	if err1 == nil && err2 == nil {
		req := authz.RequiredPrivilege{
			Privilege: authz.PrivSelect,
			Target:    authz.TableTarget(sn, on),
		}
		if !env.allows(env.caller.roles, req) {
			env.findings.AddViolation("TN-3", "operation %d traversed LINK %s to %s.%s without SELECT privilege", env.op.ID, lnk.Name, targetSchema, lnk.TargetName)
			return nil
		}
		if env.counters != nil {
			env.counters.linkOK++
		}
	}
	next, found := lookupLatestTable(env.m, targetSchema, lnk.TargetName)
	if !found {
		return nil
	}
	return &next
}

func checkLinkPath(env checkEnv, origin *tableOrigin, parts []*syntax.Ident, allowSingle bool) *catalog.Table {
	if origin == nil || len(parts) == 0 {
		return nil
	}
	if len(parts) < 2 && !allowSingle {
		return nil
	}
	var (
		start *catalog.Table
		idx   int
	)
	for o := origin; o != nil; o = o.outer {
		qIdx, matched := o.matchesQualifier(parts)
		switch t := o.target.(type) {
		case opaqueOriginTarget:
			if matched {
				return nil
			}
			switch cols := t.cols.(type) {
			case knownColumns:
				if slices.Contains(cols.names, parts[0].Name) {
					return nil
				}
			case unknownColumns:
				if !hasOuterQualifier(o.outer, parts) {
					return nil
				}
			default:
				return nil
			}
		case tableOriginTarget:
			if matched {
				start, idx = &t.def, qIdx
				break
			}
			if _, ok := t.def.LinkByName(parts[0].Name); ok {
				start, idx = &t.def, 0
				break
			}
			if _, ok := t.def.ColumnIndexByName(parts[0].Name); ok {
				return nil
			}
		}
		if start != nil {
			break
		}
	}
	if start == nil {
		return nil
	}
	cur := start
	for idx < len(parts) {
		next := stepLinkTarget(env, cur, parts[idx].Name)
		if next == nil {
			return nil
		}
		cur = next
		idx++
	}
	return cur
}

func checkProjectItems(env checkEnv, cur *catalog.Table, items []*syntax.ProjectItem) {
	for _, it := range items {
		if it == nil {
			continue
		}
		next := cur
		for _, part := range it.Parts {
			if next == nil {
				break
			}
			next = stepLinkTarget(env, next, part.Name)
		}
		if next != nil && len(it.Items) > 0 {
			checkProjectItems(env, next, it.Items)
		}
	}
}
