package check

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type eventTargetEntry struct {
	schema  string
	name    string
	isQueue bool
}

type authObsSnapshot struct {
	lsn    logentry.LSN
	at     time.Time
	snap   catalog.AuthSnapshot
	tokens []authz.TokenEntry
	events []eventTargetEntry
}

// buildAuthObs reconstructs non-secret per-operation AuthObservation entries
// from committed Meta role, grant, token, and token_hash mutations so
// authcheck verifies AU-1 against real token lifecycle, expiration, and
// privilege state across each operation's concurrency window [lower, upper].
func buildAuthObs(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, commits []history.Commit) (map[int]checkcore.AuthObservation, error) {
	obs, _, err := buildAuthObsWithGrants(hi, idem, commits)
	return obs, err
}

// buildAuthObsWithGrants reconstructs per-operation AuthObservation entries and
// returns a window-aware OpGrantFunc backed by the same committed Meta auth
// snapshots so authcheck can verify LINK target SELECT privileges without false
// positives across concurrent GRANT/REVOKE or ALTER TOKEN operations.
func buildAuthObsWithGrants(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, commits []history.Commit) (map[int]checkcore.AuthObservation, authcheck.OpGrantFunc, error) {
	if hi == nil || len(hi.Ops) == 0 || len(commits) == 0 {
		return nil, nil, nil
	}
	authKV := map[string][]byte{}
	liveTokens := map[string]authz.TokenEntry{}
	tokenNameByID := map[string]string{}
	var snaps []authObsSnapshot
	for _, cm := range commits {
		if hi.MultiShard && hi.ShardOf[cm.LSN] != shardmap.MetaID {
			continue
		}
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return nil, nil, fmt.Errorf("buildAuthObs decode entry at LSN %d: %w", cm.LSN, err)
		}
		changed := false
		for _, m := range e.Mutations {
			switch mut := m.(type) {
			case logentry.TablePut:
				c, err := applyAuthPut(cm.LSN, mut.Key, mut.Value, authKV, liveTokens, tokenNameByID)
				if err != nil {
					return nil, nil, err
				}
				changed = changed || c
			case logentry.TableDelete:
				c, err := applyAuthDelete(cm.LSN, mut.Key, authKV, liveTokens, tokenNameByID)
				if err != nil {
					return nil, nil, err
				}
				changed = changed || c
			}
		}
		if !changed {
			continue
		}
		snap, err := catalog.LoadAuthSnapshot(scanAuthKV(authKV))
		if err != nil {
			return nil, nil, fmt.Errorf("buildAuthObs load auth snapshot at LSN %d: %w", cm.LSN, err)
		}
		snap = snap.WithAuthEnabled(true)
		tokens := make([]authz.TokenEntry, 0, len(liveTokens))
		for _, name := range slices.Sorted(maps.Keys(liveTokens)) {
			tokens = append(tokens, liveTokens[name])
		}
		events, err := snapshotEventTargets(authKV)
		if err != nil {
			return nil, nil, fmt.Errorf("buildAuthObs load event targets at LSN %d: %w", cm.LSN, err)
		}
		snaps = append(snaps, authObsSnapshot{
			lsn:    cm.LSN,
			at:     e.LeaderTime,
			snap:   snap,
			tokens: tokens,
			events: events,
		})
	}
	if len(snaps) == 0 {
		return nil, nil, nil
	}
	done := hi.Done()
	out := map[int]checkcore.AuthObservation{}
	for i, op := range hi.Ops {
		if op.Request == nil {
			continue
		}
		tokName, hasTok := op.Request.TokenName.Get()
		if !hasTok {
			continue
		}
		lower, upper, _ := hi.Window(idem, i, done)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		if endIdx < 0 {
			if op.Outcome == history.Fail && op.Code == "unauthenticated" {
				out[i] = checkcore.AuthObservation{
					Credential:     checkcore.CredentialIncarnation{RoleNames: slices.Clone(op.Request.RoleNames)},
					CatalogVersion: 0,
					ObservedAt:     hi.LeaderTime[upper],
					TokenLive:      false,
				}
			}
			continue
		}
		out[i] = observeAuthOp(hi, snaps, startIdx, endIdx, upper, i, op, tokName)
	}
	opAllows := func(opIdx int, _ []authz.RoleName, req authz.RequiredPrivilege) bool {
		if opIdx < 0 || opIdx >= len(hi.Ops) {
			return true
		}
		op := hi.Ops[opIdx]
		if op.Request == nil {
			return true
		}
		tokName, hasTok := op.Request.TokenName.Get()
		if !hasTok {
			return true
		}
		lower, upper, _ := hi.Window(idem, opIdx, done)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		if endIdx < 0 {
			return true
		}
		sawLive := false
		for k := max(startIdx, 0); k <= endIdx; k++ {
			sn := snaps[k]
			entry, isLive := lookupToken(sn.tokens, tokName)
			if !isLive {
				continue
			}
			sawLive = true
			roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
			if slices.Contains(roles, authz.RoleAdmin()) || slices.Contains(roles, authz.RoleReadAll()) {
				return true
			}
			if sn.snap.HasPrivilege(roles, req) {
				return true
			}
		}
		return !sawLive
	}
	if len(out) == 0 {
		return nil, opAllows, nil
	}
	return out, opAllows, nil
}

func applyAuthPut(lsn logentry.LSN, key, value []byte, authKV map[string][]byte, liveTokens map[string]authz.TokenEntry, tokenNameByID map[string]string) (bool, error) {
	switch {
	case bytes.HasPrefix(key, keys.Role.Tag()):
		if _, err := catalog.DecodeRoleKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode role key at LSN %d: %w", lsn, err)
		}
		if _, err := catalog.DecodeRoleRecord(value); err != nil {
			return false, fmt.Errorf("buildAuthObs decode role record at LSN %d: %w", lsn, err)
		}
		authKV[string(key)] = bytes.Clone(value)
		return true, nil
	case bytes.HasPrefix(key, keys.Grant.Tag()):
		if _, err := catalog.DecodeGrantKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode grant key at LSN %d: %w", lsn, err)
		}
		if _, err := catalog.DecodeGrantRecord(value); err != nil {
			return false, fmt.Errorf("buildAuthObs decode grant record at LSN %d: %w", lsn, err)
		}
		authKV[string(key)] = bytes.Clone(value)
		return true, nil
	case bytes.HasPrefix(key, keys.Token.Tag()):
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return false, fmt.Errorf("buildAuthObs decode token key at LSN %d: %w", lsn, err)
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return false, fmt.Errorf("buildAuthObs decode token record at LSN %d: %w", lsn, err)
		}
		authKV[string(key)] = bytes.Clone(value)
		if prevName, existed := tokenNameByID[string(key)]; existed && prevName != rec.Name.String() {
			delete(liveTokens, prevName)
		}
		tokenNameByID[string(key)] = rec.Name.String()
		liveTokens[rec.Name.String()] = authz.TokenEntry{
			ID:         id,
			Name:       rec.Name,
			Role:       rec.Role,
			Digest:     rec.Digest,
			Generation: rec.Generation,
			CreatedAt:  rec.CreatedAt,
			ExpiresAt:  rec.ExpiresAt,
		}
		return true, nil
	case bytes.HasPrefix(key, keys.TokenHash.Tag()):
		if _, err := catalog.DecodeTokenHashKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode token_hash key at LSN %d: %w", lsn, err)
		}
		if _, err := catalog.DecodeTokenHashRecord(value); err != nil {
			return false, fmt.Errorf("buildAuthObs decode token_hash record at LSN %d: %w", lsn, err)
		}
		authKV[string(key)] = bytes.Clone(value)
		return true, nil
	case bytes.HasPrefix(key, keys.Descriptor.Tag()), bytes.HasPrefix(key, keys.Name.Tag()):
		authKV[string(key)] = bytes.Clone(value)
		return false, nil
	default:
		return false, nil
	}
}

func applyAuthDelete(lsn logentry.LSN, key []byte, authKV map[string][]byte, liveTokens map[string]authz.TokenEntry, tokenNameByID map[string]string) (bool, error) {
	switch {
	case bytes.HasPrefix(key, keys.Role.Tag()):
		if _, err := catalog.DecodeRoleKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode deleted role key at LSN %d: %w", lsn, err)
		}
	case bytes.HasPrefix(key, keys.Grant.Tag()):
		if _, err := catalog.DecodeGrantKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode deleted grant key at LSN %d: %w", lsn, err)
		}
	case bytes.HasPrefix(key, keys.Token.Tag()):
		if _, err := catalog.DecodeTokenKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode deleted token key at LSN %d: %w", lsn, err)
		}
		if prevName, existed := tokenNameByID[string(key)]; existed {
			delete(liveTokens, prevName)
			delete(tokenNameByID, string(key))
		}
	case bytes.HasPrefix(key, keys.TokenHash.Tag()):
		if _, err := catalog.DecodeTokenHashKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode deleted token_hash key at LSN %d: %w", lsn, err)
		}
	case bytes.HasPrefix(key, keys.Descriptor.Tag()), bytes.HasPrefix(key, keys.Name.Tag()):
		delete(authKV, string(key))
		return false, nil
	default:
		return false, nil
	}
	if _, existed := authKV[string(key)]; !existed {
		return false, nil
	}
	delete(authKV, string(key))
	return true, nil
}

func scanAuthKV(kv map[string][]byte) catalog.Scan {
	return func(start, end []byte, fn func(key, value []byte) error) error {
		for _, k := range slices.Sorted(maps.Keys(kv)) {
			kb := []byte(k)
			if bytes.Compare(kb, start) < 0 {
				continue
			}
			if len(end) > 0 && bytes.Compare(kb, end) >= 0 {
				break
			}
			if err := fn(kb, kv[k]); err != nil {
				return err
			}
		}
		return nil
	}
}

func lastSnapAtOrBefore(snaps []authObsSnapshot, lsn logentry.LSN) int {
	idx := -1
	for k, sn := range snaps {
		if sn.lsn <= lsn {
			idx = k
		} else {
			break
		}
	}
	return idx
}

func snapObservedAt(hi *checkcore.HistoryIndex, sn authObsSnapshot, upper logentry.LSN) time.Time {
	if lt, ok := hi.LeaderTime[sn.lsn]; ok && !lt.IsZero() {
		return lt
	}
	if !sn.at.IsZero() {
		return sn.at
	}
	return hi.LeaderTime[upper]
}

func lookupToken(tokens []authz.TokenEntry, name string) (authz.TokenEntry, bool) {
	idx, ok := slices.BinarySearchFunc(tokens, name, func(e authz.TokenEntry, target string) int {
		return strings.Compare(e.Name.String(), target)
	})
	if !ok {
		return authz.TokenEntry{}, false
	}
	return tokens[idx], true
}

func obsFromSnapshot(sn authObsSnapshot, obsAt time.Time, op history.Op, tokName string, priv checkcore.PrivilegeOutcome) checkcore.AuthObservation {
	entry, isLive := lookupToken(sn.tokens, tokName)
	cred := checkcore.CredentialIncarnation{
		RoleNames: slices.Clone(op.Request.RoleNames),
	}
	if isLive {
		cred.TokenID = opt.Some(entry.ID)
		cred.Generation = opt.Some(entry.Generation)
		cred.ExpiresAt = entry.ExpiresAt
		cred.RoleNames = []string{entry.Role.String()}
	}
	return checkcore.AuthObservation{
		Credential:     cred,
		CatalogVersion: sn.lsn,
		ObservedAt:     obsAt,
		TokenLive:      isLive,
		Privilege:      priv,
	}
}

func observeAuthOp(hi *checkcore.HistoryIndex, snaps []authObsSnapshot, startIdx, endIdx int, upper logentry.LSN, i int, op history.Op, tokName string) checkcore.AuthObservation {
	upperTime := hi.LeaderTime[upper]
	if op.Outcome == history.Fail && op.Code == "unauthenticated" {
		// If the concurrency window starts before the first auth commit, the
		// token did not exist at the start of the window.
		if startIdx < 0 {
			return checkcore.AuthObservation{
				Credential:     checkcore.CredentialIncarnation{RoleNames: slices.Clone(op.Request.RoleNames)},
				CatalogVersion: 0,
				ObservedAt:     snapObservedAt(hi, snaps[0], upper),
				TokenLive:      false,
			}
		}
		var expiredObs opt.Val[checkcore.AuthObservation]
		for k := startIdx; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, isLive := lookupToken(sn.tokens, tokName)
			if !isLive {
				return obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed)
			}
			if exp, ok := entry.ExpiresAt.Get(); ok {
				intervalEnd := upperTime
				if k < endIdx {
					intervalEnd = snapObservedAt(hi, snaps[k+1], upper)
					if !upperTime.IsZero() && upperTime.Before(intervalEnd) {
						intervalEnd = upperTime
					}
				}
				if !obsAt.Before(exp) {
					expiredObs = opt.Some(obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed))
				} else if !intervalEnd.IsZero() && !intervalEnd.Before(exp) {
					expiredObs = opt.Some(obsFromSnapshot(sn, intervalEnd, op, tokName, checkcore.PrivilegeAllowed))
				}
			}
		}
		if obs, ok := expiredObs.Get(); ok {
			return obs
		}
	}
	if op.Outcome == history.Fail && op.Code == "permission_denied" {
		first := max(startIdx, 0)
		var notModelledObs opt.Val[checkcore.AuthObservation]
		var nonAdminObs opt.Val[checkcore.AuthObservation]
		for k := first; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, isLive := lookupToken(sn.tokens, tokName)
			if !isLive {
				continue
			}
			roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
			switch privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout) {
			case checkcore.PrivilegeDenied:
				return obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeDenied)
			case checkcore.PrivilegeNotModelled:
				if !notModelledObs.IsSome() {
					notModelledObs = opt.Some(obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeNotModelled))
				}
			case checkcore.PrivilegeAllowed:
				if !slices.Contains(roles, authz.RoleAdmin()) && !nonAdminObs.IsSome() {
					nonAdminObs = opt.Some(obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed))
				}
			}
		}
		if obs, ok := notModelledObs.Get(); ok {
			return obs
		}
		if obs, ok := nonAdminObs.Get(); ok {
			return obs
		}
	}
	if op.Outcome == history.OK && checkcore.Replayed(op) && startIdx >= 0 {
		allDenied := true
		sawLive := false
		for k := startIdx; k <= endIdx; k++ {
			sn := snaps[k]
			entry, isLive := lookupToken(sn.tokens, tokName)
			if !isLive {
				allDenied = false
				break
			}
			sawLive = true
			roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
			if privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout) != checkcore.PrivilegeDenied {
				allDenied = false
				break
			}
		}
		if sawLive && allDenied {
			sn := snaps[endIdx]
			obsAt := upperTime
			if obsAt.IsZero() {
				obsAt = snapObservedAt(hi, sn, upper)
			}
			return obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeDenied)
		}
	}
	sn := snaps[endIdx]
	obsAt := upperTime
	if obsAt.IsZero() {
		obsAt = snapObservedAt(hi, sn, upper)
	}
	return obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed)
}

type stmtPrivMode uint8

const (
	stmtPrivModelled stmtPrivMode = iota
	stmtPrivUnmodelled
)

var statementPrivModes = statements.NewTable(statements.Cases[stmtPrivMode]{
	Select:                 stmtPrivModelled,
	Explain:                stmtPrivModelled,
	Insert:                 stmtPrivModelled,
	Update:                 stmtPrivModelled,
	Delete:                 stmtPrivModelled,
	TruncateTable:          stmtPrivModelled,
	SetAutoIncrement:       stmtPrivUnmodelled,
	Emit:                   stmtPrivModelled,
	Cancel:                 stmtPrivUnmodelled,
	Ack:                    stmtPrivUnmodelled,
	Nak:                    stmtPrivUnmodelled,
	Defer:                  stmtPrivUnmodelled,
	Term:                   stmtPrivUnmodelled,
	InsertIntoDeadLetters:  stmtPrivUnmodelled,
	RedriveFromDeadLetters: stmtPrivUnmodelled,
	DeleteFromDeadLetters:  stmtPrivUnmodelled,
	SeekConsumer:           stmtPrivUnmodelled,
	TruncateStream:         stmtPrivUnmodelled,
	TruncateQueue:          stmtPrivUnmodelled,
	TriggerSchedule:        stmtPrivUnmodelled,
	PurgeTenant:            stmtPrivUnmodelled,
	FenceTenant:            stmtPrivUnmodelled,
	UnfenceTenant:          stmtPrivUnmodelled,
	CreateSchema:           stmtPrivModelled,
	DropSchema:             stmtPrivModelled,
	CreateType:             stmtPrivModelled,
	DropType:               stmtPrivModelled,
	CreateTable:            stmtPrivModelled,
	AlterTable:             stmtPrivModelled,
	DropTable:              stmtPrivModelled,
	CreateStream:           stmtPrivModelled,
	AlterStream:            stmtPrivModelled,
	DropStream:             stmtPrivModelled,
	CreateQueue:            stmtPrivModelled,
	AlterQueue:             stmtPrivModelled,
	DropQueue:              stmtPrivModelled,
	CreateConsumer:         stmtPrivModelled,
	AlterConsumer:          stmtPrivModelled,
	DropConsumer:           stmtPrivModelled,
	CreateSchedule:         stmtPrivModelled,
	AlterSchedule:          stmtPrivModelled,
	DropSchedule:           stmtPrivModelled,
	CreateRole:             stmtPrivModelled,
	DropRole:               stmtPrivModelled,
	Grant:                  stmtPrivModelled,
	Revoke:                 stmtPrivModelled,
	CreateToken:            stmtPrivModelled,
	AlterToken:             stmtPrivModelled,
	DropToken:              stmtPrivModelled,
	CreateTokenIssuer:      stmtPrivUnmodelled,
	AlterTokenIssuer:       stmtPrivUnmodelled,
	DropTokenIssuer:        stmtPrivUnmodelled,
	StartJob:               stmtPrivUnmodelled,
	PauseJob:               stmtPrivUnmodelled,
	ResumeJob:              stmtPrivUnmodelled,
	KillJob:                stmtPrivUnmodelled,
	PauseConsumer:          stmtPrivUnmodelled,
	ResumeConsumer:         stmtPrivUnmodelled,
	PauseQueue:             stmtPrivUnmodelled,
	ResumeQueue:            stmtPrivUnmodelled,
	PauseSchedule:          stmtPrivUnmodelled,
	ResumeSchedule:         stmtPrivUnmodelled,
	PauseOutbox:            stmtPrivUnmodelled,
	ResumeOutbox:           stmtPrivUnmodelled,
	DropOutbox:             stmtPrivUnmodelled,
	KillQuery:              stmtPrivUnmodelled,
	AlterCluster:           stmtPrivUnmodelled,
	Begin:                  stmtPrivUnmodelled,
	Commit:                 stmtPrivUnmodelled,
	Rollback:               stmtPrivUnmodelled,
	ExtendOn:               stmtPrivUnmodelled,
})

func combinePriv(a, b checkcore.PrivilegeOutcome) checkcore.PrivilegeOutcome {
	if a == checkcore.PrivilegeDenied || b == checkcore.PrivilegeDenied {
		return checkcore.PrivilegeDenied
	}
	if a == checkcore.PrivilegeNotModelled || b == checkcore.PrivilegeNotModelled {
		return checkcore.PrivilegeNotModelled
	}
	return checkcore.PrivilegeAllowed
}

func privilegeOutcome(sn authObsSnapshot, roles []authz.RoleName, allStmts [][]syntax.Statement, i int, op history.Op, layout sqlmodel.TenantLayout) checkcore.PrivilegeOutcome {
	if i >= len(allStmts) || len(allStmts[i]) == 0 {
		return checkcore.PrivilegeNotModelled
	}
	hasAdmin := slices.Contains(roles, authz.RoleAdmin())
	out := checkcore.PrivilegeAllowed
	if op.Request != nil && !hasAdmin {
		if tnRef, hasTn := op.Request.Tenant.Get(); hasTn && tnRef != "" {
			typeID := layout.TypeOf(tnRef)
			if typeID == 0 || !sn.snap.HasPrivilege(roles, authz.RequiredPrivilege{
				Privilege: authz.PrivAnyTenant,
				Target:    authz.TenantTypeTarget(typeID),
			}) {
				out = combinePriv(out, checkcore.PrivilegeNotModelled)
			}
		}
	}
	for _, st := range allStmts[i] {
		out = combinePriv(out, stmtPriv(sn, roles, hasAdmin, st))
		if out == checkcore.PrivilegeDenied {
			return checkcore.PrivilegeDenied
		}
	}
	return out
}

func stmtPriv(sn authObsSnapshot, roles []authz.RoleName, hasAdmin bool, st syntax.Statement) checkcore.PrivilegeOutcome {
	if st == nil {
		return checkcore.PrivilegeNotModelled
	}
	if statementPrivModes.Get(st.Kind()) == stmtPrivUnmodelled {
		return checkcore.PrivilegeNotModelled
	}
	snap := sn.snap
	switch s := st.(type) {
	case *syntax.Explain:
		return stmtPriv(sn, roles, hasAdmin, s.Statement)
	case *syntax.Query:
		if s.CrossTenant || len(s.With) > 0 {
			return checkcore.PrivilegeNotModelled
		}
		if len(s.Selects) == 1 {
			sel := s.Selects[0]
			tblName, tblAlias, unmodelled := selectSource(sel)
			if unmodelled || stmtHasUnmodelled(s, s, nil, refScope{table: tblName, alias: tblAlias, checkRefs: true}) {
				return checkcore.PrivilegeNotModelled
			}
			if sel != nil && selectItemsHaveUnmodelledStar(sel.Items, tblName, tblAlias) {
				return checkcore.PrivilegeNotModelled
			}
			if tblName == nil {
				return checkcore.PrivilegeAllowed
			}
			return selectTargetOutcome(sn, roles, tblName)
		}
		tail := *s
		tail.Selects = nil
		if stmtHasUnmodelled(&tail, &tail, nil, refScope{checkRefs: true}) {
			return checkcore.PrivilegeNotModelled
		}
		out := checkcore.PrivilegeAllowed
		for _, sel := range s.Selects {
			tblName, tblAlias, unmodelled := selectSource(sel)
			if unmodelled {
				return checkcore.PrivilegeNotModelled
			}
			if sel != nil {
				branch := &syntax.Query{Selects: []*syntax.Select{sel}}
				if stmtHasUnmodelled(branch, branch, nil, refScope{table: tblName, alias: tblAlias, checkRefs: true}) ||
					selectItemsHaveUnmodelledStar(sel.Items, tblName, tblAlias) {
					return checkcore.PrivilegeNotModelled
				}
			}
			if tblName != nil {
				out = combinePriv(out, selectTargetOutcome(sn, roles, tblName))
			}
		}
		return out
	case *syntax.Insert:
		if s.DeadLetters != nil {
			return checkcore.PrivilegeNotModelled
		}
		base := *s
		base.OnConflict = nil
		if stmtHasUnmodelled(&base, nil, s.Query, refScope{table: s.Table, checkRefs: true}) ||
			selectItemsHaveUnmodelledStar(s.Returning, s.Table, nil) {
			return checkcore.PrivilegeNotModelled
		}
		if s.OnConflict != nil {
			conflict := &syntax.Insert{Table: s.Table, OnConflict: s.OnConflict}
			if stmtHasUnmodelled(conflict, nil, nil, refScope{table: s.Table, allowExcluded: !s.OnConflict.DoNothing, checkRefs: true}) {
				return checkcore.PrivilegeNotModelled
			}
		}
		queryOut := checkcore.PrivilegeAllowed
		if s.Query != nil {
			queryOut = stmtPriv(sn, roles, hasAdmin, s.Query)
			if queryOut == checkcore.PrivilegeNotModelled {
				return checkcore.PrivilegeNotModelled
			}
		}
		out := combinePriv(objectReqOutcome(snap, roles, authz.PrivInsert, authz.TableTarget, s.Table), queryOut)
		if s.OnConflict != nil && !s.OnConflict.DoNothing {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivUpdate, authz.TableTarget, s.Table))
			if selectItemsHaveTableColumnRef(s.Returning, false) || exprHasTableColumnRef(s.OnConflict.Where, true) || assignmentsHaveTableColumnRef(s.OnConflict.Set, true) {
				out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSelect, authz.TableTarget, s.Table))
			}
		}
		return out
	}
	if stmtHasUnmodelled(st, nil, nil, statementRefScope(st)) {
		return checkcore.PrivilegeNotModelled
	}
	switch s := st.(type) {
	case *syntax.Update:
		if selectItemsHaveUnmodelledStar(s.Returning, s.Table, s.Alias) {
			return checkcore.PrivilegeNotModelled
		}
		out := objectReqOutcome(snap, roles, authz.PrivUpdate, authz.TableTarget, s.Table)
		if exprHasTableColumnRef(s.Where, false) || assignmentsHaveTableColumnRef(s.Set, false) || orderHasColumnRef(s.OrderBy, s.OrderSwitch) || selectItemsHaveTableColumnRef(s.Returning, false) {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSelect, authz.TableTarget, s.Table))
		}
		return out
	case *syntax.Delete:
		if s.DeadLetters != nil || selectItemsHaveUnmodelledStar(s.Returning, s.Table, s.Alias) {
			return checkcore.PrivilegeNotModelled
		}
		out := objectReqOutcome(snap, roles, authz.PrivDelete, authz.TableTarget, s.Table)
		if exprHasTableColumnRef(s.Where, false) || orderHasColumnRef(s.OrderBy, s.OrderSwitch) || selectItemsHaveTableColumnRef(s.Returning, false) {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSelect, authz.TableTarget, s.Table))
		}
		return out
	case *syntax.TruncateTable:
		return objectReqOutcome(snap, roles, authz.PrivTruncate, authz.TableTarget, s.Table)
	case *syntax.Emit:
		if s.From != nil || selectItemsHaveUnmodelledStar(s.Returning, s.Stream, nil) {
			return checkcore.PrivilegeNotModelled
		}
		priv := authz.PrivEmit
		if s.Async {
			priv = authz.PrivEmitAsync
		}
		target, ok := eventTargetIn(sn.events, s.Stream)
		if !ok {
			return checkcore.PrivilegeNotModelled
		}
		return reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: priv, Target: target})
	case *syntax.CreateSchema:
		return reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: authz.PrivCreateSchema, Target: authz.InstanceTarget()})
	case *syntax.DropSchema:
		if s.Name == nil {
			return checkcore.PrivilegeNotModelled
		}
		snName, err := types.ParseName("schema", s.Name.Name)
		if err != nil {
			return checkcore.PrivilegeNotModelled
		}
		out := reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: authz.PrivDrop, Target: authz.SchemaTarget(snName)})
		if s.Cascade {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateTable:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if len(s.Links) > 0 || createTableHasTTL(s) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateType:
		return schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateStream:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if len(s.Links) > 0 {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateQueue:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if len(s.Links) > 0 {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateConsumer:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if s.Stream != nil {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSubscribe, authz.StreamTarget, s.Stream))
		}
		return out
	case *syntax.CreateSchedule:
		return schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.AlterTable:
		out := schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
		if s.Action == syntax.AlterAddLink || alterHasTTL(&s.SchemaAlteration) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.AlterStream:
		out := schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
		if s.Alter != nil && (s.Alter.Action == syntax.AlterAddLink || alterHasTTL(s.Alter)) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.AlterQueue:
		out := schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
		if s.Alter != nil && (s.Alter.Action == syntax.AlterAddLink || alterHasTTL(s.Alter)) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.AlterConsumer:
		return schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
	case *syntax.AlterSchedule:
		return schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
	case *syntax.DropTable:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropType:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropStream:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropQueue:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropConsumer:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropSchedule:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.CreateRole, *syntax.DropRole, *syntax.Grant, *syntax.Revoke,
		*syntax.CreateToken, *syntax.AlterToken, *syntax.DropToken:
		if hasAdmin {
			return checkcore.PrivilegeAllowed
		}
		return checkcore.PrivilegeDenied
	default:
		return checkcore.PrivilegeNotModelled
	}
}

func reqOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, req authz.RequiredPrivilege) checkcore.PrivilegeOutcome {
	if snap.HasPrivilege(roles, req) {
		return checkcore.PrivilegeAllowed
	}
	return checkcore.PrivilegeDenied
}

func objectReq(priv authz.Privilege, target func(schema, name types.ValidName) authz.PrivilegeTarget, obj *syntax.ObjectName) (authz.RequiredPrivilege, bool) {
	if obj == nil || obj.Name == nil {
		return authz.RequiredPrivilege{}, false
	}
	schema := catalog.PublicName
	if obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err1 := types.ParseName("schema", schema)
	on, err2 := types.ParseName("object", obj.Name.Name)
	if err1 != nil || err2 != nil {
		return authz.RequiredPrivilege{}, false
	}
	return authz.RequiredPrivilege{Privilege: priv, Target: target(sn, on)}, true
}

func objectReqOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, priv authz.Privilege, target func(schema, name types.ValidName) authz.PrivilegeTarget, obj *syntax.ObjectName) checkcore.PrivilegeOutcome {
	req, ok := objectReq(priv, target, obj)
	if !ok {
		return checkcore.PrivilegeNotModelled
	}
	return reqOutcome(snap, roles, req)
}

func schemaReqOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, priv authz.Privilege, obj *syntax.ObjectName) checkcore.PrivilegeOutcome {
	schema := catalog.PublicName
	if obj != nil && obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return checkcore.PrivilegeNotModelled
	}
	return reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: priv, Target: authz.SchemaTarget(sn)})
}

func dropSchemaOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, obj *syntax.ObjectName, cascade bool) checkcore.PrivilegeOutcome {
	out := schemaReqOutcome(snap, roles, authz.PrivDrop, obj)
	if cascade {
		out = combinePriv(out, checkcore.PrivilegeNotModelled)
	}
	return out
}

func snapshotEventTargets(kv map[string][]byte) ([]eventTargetEntry, error) {
	get := catalog.Get(func(k []byte) ([]byte, bool, error) {
		v, ok := kv[string(k)]
		return v, ok, nil
	})
	var out []eventTargetEntry
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		kb := []byte(k)
		if !bytes.HasPrefix(kb, keys.Name.Tag()) {
			continue
		}
		nsID, name, err := catalog.DecodeNameKey(kb)
		if err != nil || nsID == catalog.NoNamespace {
			continue
		}
		nt, err := catalog.DecodeNameTarget(kv[k])
		if err != nil {
			continue
		}
		if nt.Kind != catalog.KindStream && nt.Kind != catalog.KindQueue {
			continue
		}
		schema, found, err := schemaNameOf(kv, nsID)
		if err != nil || !found {
			continue
		}
		desc, found, err := get.Descriptor(nt.ID)
		if err != nil || !found {
			continue
		}
		switch desc.(type) {
		case *catalog.Stream:
			out = append(out, eventTargetEntry{schema: schema, name: name, isQueue: false})
		case *catalog.Queue:
			out = append(out, eventTargetEntry{schema: schema, name: name, isQueue: true})
		}
	}
	return out, nil
}

func schemaNameOf(kv map[string][]byte, id catalog.ObjectID) (string, bool, error) {
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		kb := []byte(k)
		if !bytes.HasPrefix(kb, keys.Name.Tag()) {
			continue
		}
		nsID, name, err := catalog.DecodeNameKey(kb)
		if err != nil || nsID != catalog.NoNamespace {
			continue
		}
		nt, err := catalog.DecodeNameTarget(kv[k])
		if err != nil {
			continue
		}
		if nt.Kind == catalog.KindNamespace && nt.ID == id {
			return name, true, nil
		}
	}
	return "", false, nil
}

func eventTargetIn(events []eventTargetEntry, obj *syntax.ObjectName) (authz.PrivilegeTarget, bool) {
	if obj == nil || obj.Name == nil {
		return authz.PrivilegeTarget{}, false
	}
	schema := catalog.PublicName
	if obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err1 := types.ParseName("schema", schema)
	on, err2 := types.ParseName("object", obj.Name.Name)
	if err1 != nil || err2 != nil {
		return authz.PrivilegeTarget{}, false
	}
	for _, ev := range events {
		if ev.schema == schema && ev.name == obj.Name.Name {
			if ev.isQueue {
				return authz.QueueTarget(sn, on), true
			}
			return authz.StreamTarget(sn, on), true
		}
	}
	return authz.PrivilegeTarget{}, false
}

func createTableHasTTL(s *syntax.CreateTable) bool {
	if len(s.InTupleTTLs) > 0 {
		return true
	}
	for _, c := range s.Columns {
		if c != nil && (c.TTL != nil || c.TTLSet != nil) {
			return true
		}
	}
	return false
}

func alterHasTTL(a *syntax.SchemaAlteration) bool {
	if a == nil {
		return false
	}
	switch a.Action {
	case syntax.AlterSetTTL, syntax.AlterSetColumnTTL:
		return true
	case syntax.AlterAddColumn:
		return a.ColumnDef != nil && (a.ColumnDef.TTL != nil || a.ColumnDef.TTLSet != nil)
	case syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType,
		syntax.AlterDropExpression, syntax.AlterAddField, syntax.AlterRenameField,
		syntax.AlterDropField, syntax.AlterDropColumnTTL, syntax.AlterAddIndex,
		syntax.AlterDropIndex, syntax.AlterRebuildIndex, syntax.AlterAddConstraint,
		syntax.AlterDropConstraint, syntax.AlterRebuildConstraint, syntax.AlterDropTTL,
		syntax.AlterAddLink, syntax.AlterDropLink:
		return false
	}
	return false
}

type refScope struct {
	table         *syntax.ObjectName
	alias         *syntax.Ident
	allowExcluded bool
	checkRefs     bool
}

func statementRefScope(st syntax.Statement) refScope {
	switch s := st.(type) {
	case *syntax.Update:
		return refScope{table: s.Table, alias: s.Alias, checkRefs: true}
	case *syntax.Delete:
		return refScope{table: s.Table, alias: s.Alias, checkRefs: true}
	case *syntax.Emit:
		return refScope{table: s.Stream, checkRefs: true}
	default:
		return refScope{checkRefs: true}
	}
}

func selectSource(sel *syntax.Select) (tblName *syntax.ObjectName, tblAlias *syntax.Ident, unmodelled bool) {
	if sel == nil || sel.From == nil {
		return nil, nil, false
	}
	if sel.From.Unnest != nil {
		return nil, nil, true
	}
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name == nil || tn.Name.Name == nil {
		return nil, nil, true
	}
	if tn.Name.Schema != nil && tn.Name.Schema.Name == catalog.SystemName {
		return nil, nil, true
	}
	return tn.Name, tn.Alias, false
}

func selectTargetOutcome(sn authObsSnapshot, roles []authz.RoleName, tblName *syntax.ObjectName) checkcore.PrivilegeOutcome {
	if evTarget, isEv := eventTargetIn(sn.events, tblName); isEv {
		return reqOutcome(sn.snap, roles, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: evTarget})
	}
	return objectReqOutcome(sn.snap, roles, authz.PrivSelect, authz.TableTarget, tblName)
}

func isUnmodelledFold(f *syntax.Fold) bool {
	for _, step := range f.Steps {
		if step.Op == syntax.OpField || step.Op == syntax.OpProject {
			return true
		}
	}
	return false
}

// stmtHasUnmodelled walks the entire statement once before object checks.
// Any nested Query (other than selfQuery or allowedSubquery), any field or
// projection operator, or (when scope.checkRefs is true) any ColumnRef
// outside scope makes the statement unmodelled without maintaining per-field
// lists.
func stmtHasUnmodelled(st syntax.Statement, selfQuery, allowedSubquery *syntax.Query, scope refScope) bool {
	found := false
	syntax.Walk(st, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			if x == selfQuery {
				return syntax.WalkContinue
			}
			if x == allowedSubquery {
				return syntax.WalkSkip
			}
			found = true
			return syntax.WalkStop
		case *syntax.Fold:
			if isUnmodelledFold(x) {
				found = true
				return syntax.WalkStop
			}
		case *syntax.ColumnRef:
			if scope.checkRefs && !refQualifierAllowed(x.Parts, scope.table, scope.alias, scope.allowExcluded) {
				found = true
				return syntax.WalkStop
			}
		}
		return syntax.WalkContinue
	})
	return found
}

func exprHasTableColumnRef(e syntax.Expr, allowExcluded bool) bool {
	if e == nil {
		return false
	}
	found := false
	syntax.Walk(e, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			return syntax.WalkSkip
		case *syntax.ColumnRef:
			if allowExcluded && len(x.Parts) == 2 && x.Parts[0].Name == "excluded" {
				return syntax.WalkContinue
			}
			found = true
			return syntax.WalkStop
		}
		return syntax.WalkContinue
	})
	return found
}

func selectItemsHaveTableColumnRef(items []*syntax.SelectItem, allowExcluded bool) bool {
	for _, it := range items {
		if it == nil {
			continue
		}
		if it.Star || exprHasTableColumnRef(it.Expr, allowExcluded) {
			return true
		}
	}
	return false
}

func selectItemsHaveUnmodelledStar(items []*syntax.SelectItem, table *syntax.ObjectName, alias *syntax.Ident) bool {
	for _, it := range items {
		if it != nil && it.Star && it.Table != nil && !starTableAllowed(it.Table, table, alias) {
			return true
		}
	}
	return false
}

func refQualifierAllowed(parts []*syntax.Ident, table *syntax.ObjectName, alias *syntax.Ident, allowExcluded bool) bool {
	switch len(parts) {
	case 1:
		return true
	case 2:
		first := parts[0].Name
		if allowExcluded && first == "excluded" {
			return true
		}
		if alias != nil {
			return first == alias.Name
		}
		return table != nil && table.Name != nil && first == table.Name.Name
	default:
		return false
	}
}

func starTableAllowed(starTbl, table *syntax.ObjectName, alias *syntax.Ident) bool {
	if starTbl == nil || starTbl.Name == nil {
		return false
	}
	if alias != nil {
		return starTbl.Schema == nil && starTbl.Name.Name == alias.Name
	}
	if table == nil || table.Name == nil || starTbl.Name.Name != table.Name.Name {
		return false
	}
	if starTbl.Schema == nil {
		return true
	}
	tblSchema := catalog.PublicName
	if table.Schema != nil {
		tblSchema = table.Schema.Name
	}
	return starTbl.Schema.Name == tblSchema
}

func assignmentsHaveTableColumnRef(as []*syntax.Assignment, allowExcluded bool) bool {
	for _, a := range as {
		if a != nil && exprHasTableColumnRef(a.Value, allowExcluded) {
			return true
		}
	}
	return false
}

func orderHasColumnRef(items []*syntax.OrderItem, sw *syntax.OrderSwitch) bool {
	for _, it := range items {
		if it != nil && exprHasTableColumnRef(it.Expr, false) {
			return true
		}
	}
	if sw == nil {
		return false
	}
	if exprHasTableColumnRef(sw.Param, false) || exprHasTableColumnRef(sw.Default, false) {
		return true
	}
	for _, br := range sw.Branches {
		if br != nil && (exprHasTableColumnRef(br.Label, false) || orderHasColumnRef(br.OrderBy, nil)) {
			return true
		}
	}
	return false
}
