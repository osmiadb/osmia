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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type authObsSnapshot struct {
	lsn    logentry.LSN
	at     time.Time
	snap   catalog.AuthSnapshot
	tokens []authz.TokenEntry
}

// buildAuthObs reconstructs non-secret per-operation AuthObservation entries
// from committed Meta role, grant, token, and token_hash mutations so
// authcheck verifies AU-1 against real token lifecycle, expiration, and
// privilege state across each operation's concurrency window [lower, upper].
func buildAuthObs(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, commits []history.Commit) (map[int]checkcore.AuthObservation, error) {
	if hi == nil || len(hi.Ops) == 0 || len(commits) == 0 {
		return nil, nil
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
			return nil, fmt.Errorf("buildAuthObs decode entry at LSN %d: %w", cm.LSN, err)
		}
		changed := false
		for _, m := range e.Mutations {
			switch mut := m.(type) {
			case logentry.TablePut:
				c, err := applyAuthPut(cm.LSN, mut.Key, mut.Value, authKV, liveTokens, tokenNameByID)
				if err != nil {
					return nil, err
				}
				changed = changed || c
			case logentry.TableDelete:
				c, err := applyAuthDelete(cm.LSN, mut.Key, authKV, liveTokens, tokenNameByID)
				if err != nil {
					return nil, err
				}
				changed = changed || c
			}
		}
		if !changed {
			continue
		}
		snap, err := catalog.LoadAuthSnapshot(scanAuthKV(authKV))
		if err != nil {
			return nil, fmt.Errorf("buildAuthObs load auth snapshot at LSN %d: %w", cm.LSN, err)
		}
		snap = snap.WithAuthEnabled(true)
		tokens := make([]authz.TokenEntry, 0, len(liveTokens))
		for _, name := range slices.Sorted(maps.Keys(liveTokens)) {
			tokens = append(tokens, liveTokens[name])
		}
		snaps = append(snaps, authObsSnapshot{
			lsn:    cm.LSN,
			at:     e.LeaderTime,
			snap:   snap,
			tokens: tokens,
		})
	}
	if len(snaps) == 0 {
		return nil, nil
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
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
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

func obsFromSnapshot(sn authObsSnapshot, obsAt time.Time, op history.Op, tokName string, privDenied bool) checkcore.AuthObservation {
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
		Credential:      cred,
		CatalogVersion:  sn.lsn,
		ObservedAt:      obsAt,
		TokenLive:       isLive,
		PrivilegeDenied: privDenied,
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
				return obsFromSnapshot(sn, obsAt, op, tokName, false)
			}
			if exp, ok := entry.ExpiresAt.Get(); ok {
				if !obsAt.Before(exp) {
					expiredObs = opt.Some(obsFromSnapshot(sn, obsAt, op, tokName, false))
				} else if k == endIdx && !upperTime.IsZero() && !upperTime.Before(exp) {
					expiredObs = opt.Some(obsFromSnapshot(sn, upperTime, op, tokName, false))
				}
			}
		}
		if obs, ok := expiredObs.Get(); ok {
			return obs
		}
	}
	if op.Outcome == history.Fail && op.Code == "permission_denied" {
		first := max(startIdx, 0)
		var nonAdminObs opt.Val[checkcore.AuthObservation]
		for k := first; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, isLive := lookupToken(sn.tokens, tokName)
			if !isLive {
				continue
			}
			roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
			if isPrivilegeDenied(sn.snap, roles, hi.Statements, i) {
				return obsFromSnapshot(sn, obsAt, op, tokName, true)
			}
			if !slices.Contains(roles, authz.RoleAdmin()) && !nonAdminObs.IsSome() {
				nonAdminObs = opt.Some(obsFromSnapshot(sn, obsAt, op, tokName, false))
			}
		}
		if obs, ok := nonAdminObs.Get(); ok {
			return obs
		}
	}
	sn := snaps[endIdx]
	obsAt := upperTime
	if obsAt.IsZero() {
		obsAt = snapObservedAt(hi, sn, upper)
	}
	return obsFromSnapshot(sn, obsAt, op, tokName, false)
}

func isPrivilegeDenied(snap catalog.AuthSnapshot, roles []authz.RoleName, allStmts [][]syntax.Statement, i int) bool {
	if i >= len(allStmts) {
		return false
	}
	hasAdmin := slices.Contains(roles, authz.RoleAdmin())
	for _, st := range allStmts[i] {
		if stmtDenied(snap, roles, hasAdmin, st) {
			return true
		}
	}
	return false
}

func stmtDenied(snap catalog.AuthSnapshot, roles []authz.RoleName, hasAdmin bool, st syntax.Statement) bool {
	switch s := st.(type) {
	case *syntax.Explain:
		return stmtDenied(snap, roles, hasAdmin, s.Statement)
	case *syntax.Query:
		for _, sel := range s.Selects {
			if sel == nil || sel.From == nil {
				continue
			}
			tn, ok := sel.From.First.(*syntax.TableName)
			if !ok || tn.Name == nil || tn.Name.Name == nil {
				continue
			}
			if tn.Name.Schema != nil && tn.Name.Schema.Name == catalog.SystemName {
				continue
			}
			if req, ok := objectReq(authz.PrivSelect, authz.TableTarget, tn.Name); ok && !snap.HasPrivilege(roles, req) {
				return true
			}
		}
	case *syntax.Insert:
		if s.Table != nil {
			if req, ok := objectReq(authz.PrivInsert, authz.TableTarget, s.Table); ok && !snap.HasPrivilege(roles, req) {
				return true
			}
		}
	case *syntax.Update:
		if s.Table != nil {
			if req, ok := objectReq(authz.PrivUpdate, authz.TableTarget, s.Table); ok && !snap.HasPrivilege(roles, req) {
				return true
			}
		}
	case *syntax.Delete:
		if s.Table != nil {
			if req, ok := objectReq(authz.PrivDelete, authz.TableTarget, s.Table); ok && !snap.HasPrivilege(roles, req) {
				return true
			}
		}
	case *syntax.TruncateTable:
		if s.Table != nil {
			if req, ok := objectReq(authz.PrivTruncate, authz.TableTarget, s.Table); ok && !snap.HasPrivilege(roles, req) {
				return true
			}
		}
	case *syntax.CreateSchema:
		return !snap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivCreateSchema, Target: authz.InstanceTarget()})
	case *syntax.DropSchema:
		if s.Name != nil {
			if sn, err := types.ParseName("schema", s.Name.Name); err == nil {
				return !snap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: authz.PrivDrop, Target: authz.SchemaTarget(sn)})
			}
		}
	case *syntax.CreateTable:
		return schemaReqDenied(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateType:
		return schemaReqDenied(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateStream:
		return schemaReqDenied(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateQueue:
		return schemaReqDenied(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateConsumer:
		return schemaReqDenied(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateSchedule:
		return schemaReqDenied(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.AlterTable:
		return objectReqDenied(snap, roles, authz.PrivAlter, authz.TableTarget, s.Name)
	case *syntax.AlterStream:
		return objectReqDenied(snap, roles, authz.PrivAlter, authz.StreamTarget, s.Name)
	case *syntax.AlterQueue:
		return objectReqDenied(snap, roles, authz.PrivAlter, authz.QueueTarget, s.Name)
	case *syntax.AlterConsumer:
		return objectReqDenied(snap, roles, authz.PrivAlter, authz.ConsumerTarget, s.Name)
	case *syntax.AlterSchedule:
		return objectReqDenied(snap, roles, authz.PrivAlter, authz.ScheduleTarget, s.Name)
	case *syntax.DropTable:
		return objectReqDenied(snap, roles, authz.PrivDrop, authz.TableTarget, s.Name)
	case *syntax.DropStream:
		return objectReqDenied(snap, roles, authz.PrivDrop, authz.StreamTarget, s.Name)
	case *syntax.DropQueue:
		return objectReqDenied(snap, roles, authz.PrivDrop, authz.QueueTarget, s.Name)
	case *syntax.DropConsumer:
		return objectReqDenied(snap, roles, authz.PrivDrop, authz.ConsumerTarget, s.Name)
	case *syntax.DropSchedule:
		return objectReqDenied(snap, roles, authz.PrivDrop, authz.ScheduleTarget, s.Name)
	case *syntax.CreateRole, *syntax.DropRole, *syntax.Grant, *syntax.Revoke,
		*syntax.CreateToken, *syntax.AlterToken, *syntax.DropToken:
		return !hasAdmin
	}
	return false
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

func objectReqDenied(snap catalog.AuthSnapshot, roles []authz.RoleName, priv authz.Privilege, target func(schema, name types.ValidName) authz.PrivilegeTarget, obj *syntax.ObjectName) bool {
	req, ok := objectReq(priv, target, obj)
	return ok && !snap.HasPrivilege(roles, req)
}

func schemaReqDenied(snap catalog.AuthSnapshot, roles []authz.RoleName, priv authz.Privilege, obj *syntax.ObjectName) bool {
	schema := catalog.PublicName
	if obj != nil && obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return false
	}
	return !snap.HasPrivilege(roles, authz.RequiredPrivilege{Privilege: priv, Target: authz.SchemaTarget(sn)})
}
