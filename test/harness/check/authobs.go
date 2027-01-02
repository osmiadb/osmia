package check

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

type consumeTargetEntry struct {
	key        string
	target     authz.PrivilegeTarget
	tenantType opt.Val[ids.TenantTypeID]
}

type tableAuthInfo struct {
	key   string
	links []catalog.Link
	cols  []string
}

func (t tableAuthInfo) linkByName(name string) (catalog.Link, bool) {
	for _, lnk := range t.links {
		if lnk.Name == name {
			return lnk, true
		}
	}
	return catalog.Link{}, false
}

func (t tableAuthInfo) hasColumn(name string) bool {
	return slices.Contains(t.cols, name)
}

type authObsSnapshot struct {
	lsn            logentry.LSN
	at             time.Time
	snap           catalog.AuthSnapshot
	tokens         []authz.TokenEntry
	issuers        []authz.IssuerEntry
	events         []eventTargetEntry
	consumeTargets []consumeTargetEntry
	tables         []tableAuthInfo
}

type authObsState struct {
	snaps        []authObsSnapshot
	issuerEpochs [][]issuerSnapEpoch
	keyCache     issuerKeyCacheIndex
}

func lookupConsumeTarget(targets []consumeTargetEntry, key string) (consumeTargetEntry, bool) {
	idx, ok := slices.BinarySearchFunc(targets, key, func(t consumeTargetEntry, target string) int {
		return strings.Compare(t.key, target)
	})
	if !ok {
		return consumeTargetEntry{}, false
	}
	return targets[idx], true
}

func lookupTableAuth(tables []tableAuthInfo, key string) (tableAuthInfo, bool) {
	idx, ok := slices.BinarySearchFunc(tables, key, func(t tableAuthInfo, target string) int {
		return strings.Compare(t.key, target)
	})
	if !ok {
		return tableAuthInfo{}, false
	}
	return tables[idx], true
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
	obs, opAllows, _, err := buildAuthObsState(hi, idem, commits)
	return obs, opAllows, err
}

func buildAuthObsState(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, commits []history.Commit) (map[int]checkcore.AuthObservation, authcheck.OpGrantFunc, authObsState, error) {
	if hi == nil || len(commits) == 0 {
		return nil, nil, authObsState{}, nil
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
			return nil, nil, authObsState{}, fmt.Errorf("buildAuthObs decode entry at LSN %d: %w", cm.LSN, err)
		}
		changed := false
		for _, m := range e.Mutations {
			switch mut := m.(type) {
			case logentry.TablePut:
				c, err := applyAuthPut(cm.LSN, mut.Key, mut.Value, authKV, liveTokens, tokenNameByID)
				if err != nil {
					return nil, nil, authObsState{}, err
				}
				changed = changed || c
			case logentry.TableDelete:
				c, err := applyAuthDelete(cm.LSN, mut.Key, authKV, liveTokens, tokenNameByID)
				if err != nil {
					return nil, nil, authObsState{}, err
				}
				changed = changed || c
			}
		}
		if !changed {
			continue
		}
		snap, err := catalog.LoadAuthSnapshot(scanAuthKV(authKV))
		if err != nil {
			return nil, nil, authObsState{}, fmt.Errorf("buildAuthObs load auth snapshot at LSN %d: %w", cm.LSN, err)
		}
		snap = snap.WithAuthEnabled(true)
		tokens := make([]authz.TokenEntry, 0, len(liveTokens))
		for _, name := range slices.Sorted(maps.Keys(liveTokens)) {
			tokens = append(tokens, liveTokens[name])
		}
		events, consumeTargets, tables, err := snapshotObjects(authKV)
		if err != nil {
			return nil, nil, authObsState{}, fmt.Errorf("buildAuthObs load objects at LSN %d: %w", cm.LSN, err)
		}
		snaps = append(snaps, authObsSnapshot{
			lsn:            cm.LSN,
			at:             e.EntryDate().Time(),
			snap:           snap,
			tokens:         tokens,
			issuers:        snap.Issuers(),
			events:         events,
			consumeTargets: consumeTargets,
			tables:         tables,
		})
	}
	if len(snaps) == 0 || len(hi.Ops) == 0 {
		return nil, nil, authObsState{snaps: snaps}, nil
	}
	done := hi.Done()
	issuerEpochs := computeIssuerEpochs(snaps)
	keyCache := collectIssuerKeyCache(hi, idem, snaps, issuerEpochs, done)
	state := authObsState{
		snaps:        snaps,
		issuerEpochs: issuerEpochs,
		keyCache:     keyCache,
	}
	out := map[int]checkcore.AuthObservation{}
	for i, op := range hi.Ops {
		if op.Request == nil {
			continue
		}
		if op.Request.HasJWT() {
			lower, upper, _ := hi.Window(idem, i, done)
			startIdx := lastSnapAtOrBefore(snaps, lower)
			endIdx := lastSnapAtOrBefore(snaps, upper)
			out[i] = observeJWTOp(hi, idem, snaps, issuerEpochs, keyCache, startIdx, endIdx, lower, upper, i, op)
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
			if (op.Outcome == history.Fail && op.Code == "unauthenticated") || hi.Admitted(idem, i) {
				out[i] = checkcore.AuthObservation{
					Credential:     checkcore.CredentialIncarnation{RoleNames: slices.Clone(op.Request.RoleNames)},
					CatalogVersion: 0,
					ObservedAt:     hi.LeaderTime[upper],
					TokenLive:      false,
				}
			}
			continue
		}
		out[i] = observeAuthOp(hi, idem, snaps, startIdx, endIdx, lower, upper, i, op, tokName)
	}
	opAllows := func(opIdx int, _ []authz.RoleName, req authz.RequiredPrivilege) bool {
		if opIdx < 0 || opIdx >= len(hi.Ops) {
			return true
		}
		op := hi.Ops[opIdx]
		if op.Request == nil {
			return true
		}
		lower, upper, _ := hi.Window(idem, opIdx, done)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		if endIdx < 0 {
			return true
		}
		if op.Request.HasJWT() {
			sawLive := false
			for k := max(startIdx, 0); k <= endIdx; k++ {
				sn := snaps[k]
				entry, isLive := lookupIssuer(sn.issuers, op.Request)
				if !isLive {
					continue
				}
				if _, ok := effectiveBoundTenant(entry, op.Request); !ok {
					continue
				}
				sawLive = true
				if eff, ok := effectiveJWTRoles(entry, op.Request); ok {
					roles := sn.snap.ExpandRoles(eff)
					if sn.snap.HasPrivilege(roles, req) {
						return true
					}
				}
			}
			return !sawLive
		}
		tokName, hasTok := op.Request.TokenName.Get()
		if !hasTok {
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
			if sn.snap.HasPrivilege(roles, req) {
				return true
			}
		}
		return !sawLive
	}
	if len(out) == 0 {
		return nil, opAllows, state, nil
	}
	return out, opAllows, state, nil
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
	case bytes.HasPrefix(key, keys.Issuer.Tag()):
		if _, err := catalog.DecodeIssuerKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode issuer key at LSN %d: %w", lsn, err)
		}
		if _, err := catalog.DecodeTokenIssuerRecord(value); err != nil {
			return false, fmt.Errorf("buildAuthObs decode issuer record at LSN %d: %w", lsn, err)
		}
		authKV[string(key)] = bytes.Clone(value)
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
	case bytes.HasPrefix(key, keys.Issuer.Tag()):
		if _, err := catalog.DecodeIssuerKey(key); err != nil {
			return false, fmt.Errorf("buildAuthObs decode deleted issuer key at LSN %d: %w", lsn, err)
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

func observeAuthOp(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, snaps []authObsSnapshot, startIdx, endIdx int, lower, upper logentry.LSN, i int, op history.Op, tokName string) checkcore.AuthObservation {
	lowerTime := hi.LeaderTime[lower]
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
		reqGen, hasReqGen := op.Request.TokenGen.Get()
		var expiredObs opt.Val[checkcore.AuthObservation]
		var rotatedObs opt.Val[checkcore.AuthObservation]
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
			if hasReqGen && uint64(entry.Generation) != uint64(reqGen) && !rotatedObs.IsSome() {
				rotatedObs = opt.Some(obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed))
			}
		}
		if obs, ok := expiredObs.Get(); ok {
			return obs
		}
		if obs, ok := rotatedObs.Get(); ok {
			return obs
		}
		sn := snaps[endIdx]
		obsAt := upperTime
		if obsAt.IsZero() {
			obsAt = snapObservedAt(hi, sn, upper)
		}
		return obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed)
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
			switch privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout, opt.None[history.TenantRef]()) {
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
	admitted := hi.Admitted(idem, i)
	if admitted {
		reqGen, hasReqGen := op.Request.TokenGen.Get()
		var validObs opt.Val[checkcore.AuthObservation]
		var invalidObs opt.Val[checkcore.AuthObservation]
		allDenied := true
		for k := max(startIdx, 0); k <= endIdx; k++ {
			sn := snaps[k]
			intervalStart := snapObservedAt(hi, sn, upper)
			if k == startIdx && !lowerTime.IsZero() && lowerTime.After(intervalStart) {
				intervalStart = lowerTime
			}
			entry, isLive := lookupToken(sn.tokens, tokName)
			expired := false
			if isLive {
				if exp, ok := entry.ExpiresAt.Get(); ok && !intervalStart.Before(exp) {
					expired = true
				}
			}
			genMismatch := isLive && hasReqGen && uint64(entry.Generation) != uint64(reqGen)
			if isLive && !expired && !genMismatch {
				validObs = opt.Some(obsFromSnapshot(sn, intervalStart, op, tokName, checkcore.PrivilegeAllowed))
				if allDenied {
					roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
					if privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout, opt.None[history.TenantRef]()) != checkcore.PrivilegeDenied {
						allDenied = false
					}
				}
				continue
			}
			invalidObs = opt.Some(obsFromSnapshot(sn, intervalStart, op, tokName, checkcore.PrivilegeAllowed))
		}
		if obs, ok := validObs.Get(); ok {
			if allDenied {
				obs.Privilege = checkcore.PrivilegeDenied
			}
			return obs
		}
		if obs, ok := invalidObs.Get(); ok {
			return obs
		}
	}
	sn := snaps[endIdx]
	obsAt := upperTime
	if obsAt.IsZero() {
		obsAt = snapObservedAt(hi, sn, upper)
	}
	return obsFromSnapshot(sn, obsAt, op, tokName, checkcore.PrivilegeAllowed)
}

func snapshotObjects(kv map[string][]byte) ([]eventTargetEntry, []consumeTargetEntry, []tableAuthInfo, error) {
	get := catalog.Get(func(k []byte) ([]byte, bool, error) {
		v, ok := kv[string(k)]
		return v, ok, nil
	})
	var events []eventTargetEntry
	var consumeTargets []consumeTargetEntry
	var tables []tableAuthInfo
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
		if nt.Kind != catalog.KindStream && nt.Kind != catalog.KindQueue && nt.Kind != catalog.KindConsumer && nt.Kind != catalog.KindSchedule && nt.Kind != catalog.KindTable {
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
		switch d := desc.(type) {
		case *catalog.Stream:
			events = append(events, eventTargetEntry{schema: schema, name: name, isQueue: false})
		case *catalog.Queue:
			events = append(events, eventTargetEntry{schema: schema, name: name, isQueue: true})
			sv, err1 := types.ParseName("schema", schema)
			ov, err2 := types.ParseName("queue", name)
			if err1 == nil && err2 == nil {
				tt := opt.None[ids.TenantTypeID]()
				if d.Schema.TenantType != 0 {
					tt = opt.Some(d.Schema.TenantType)
				}
				consumeTargets = append(consumeTargets, consumeTargetEntry{
					key:        schema + "." + name,
					target:     authz.QueueTarget(sv, ov),
					tenantType: tt,
				})
			}
		case *catalog.Consumer:
			sv, err1 := types.ParseName("schema", schema)
			ov, err2 := types.ParseName("consumer", name)
			if err1 == nil && err2 == nil {
				tt := opt.None[ids.TenantTypeID]()
				if sd, ok, derr := get.Descriptor(d.Stream); derr == nil && ok {
					if st, isSt := sd.(*catalog.Stream); isSt && st.Schema.TenantType != 0 {
						tt = opt.Some(st.Schema.TenantType)
					}
				}
				consumeTargets = append(consumeTargets, consumeTargetEntry{
					key:        schema + "." + name,
					target:     authz.ConsumerTarget(sv, ov),
					tenantType: tt,
				})
			}
		case *catalog.Schedule:
			sv, err1 := types.ParseName("schema", schema)
			ov, err2 := types.ParseName("schedule", name)
			if err1 == nil && err2 == nil {
				consumeTargets = append(consumeTargets, consumeTargetEntry{
					key:    schema + "." + name,
					target: authz.ScheduleTarget(sv, ov),
				})
			}
		case *catalog.Table:
			cols := make([]string, len(d.Columns))
			for i, col := range d.Columns {
				cols[i] = col.Name
			}
			tables = append(tables, tableAuthInfo{
				key:   schema + "." + name,
				links: slices.Clone(d.Links),
				cols:  cols,
			})
		case *catalog.Namespace, *catalog.NominalType, *catalog.Event:
		}
	}
	slices.SortFunc(consumeTargets, func(a, b consumeTargetEntry) int {
		return strings.Compare(a.key, b.key)
	})
	slices.SortFunc(tables, func(a, b tableAuthInfo) int {
		return strings.Compare(a.key, b.key)
	})
	return events, consumeTargets, tables, nil
}

// eventWindow returns the committed LSN bounds visible to a Consume event
// spanning history event counts [invoked, at). Because invoked and at are
// counts of prior events (a record lies after event count-1 and before event
// count), an operation ending at invoked ended after invocation and a commit
// whose operation started at at started after completion.
func eventWindow(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, done []int, invoked, at int) (lower, upper logentry.LSN) {
	for _, d := range done {
		if hi.Ops[d].Ended >= invoked {
			break
		}
		if lsn := hi.Committed[d][0]; lsn > lower {
			lower = lsn
		}
	}
	for _, lsn := range hi.LSNs {
		if j, ok := hi.CommitOp[lsn]; ok && at >= 0 && idem.Started(hi.Ops, j) >= at {
			if !hi.MultiShard || hi.ShardOf[lsn] == shardmap.MetaID {
				break
			}
			continue
		}
		upper = max(upper, lsn)
	}
	return lower, max(upper, lower)
}

func canonicalConsumerKey(name string) string {
	if strings.Contains(name, ".") {
		return name
	}
	return catalog.PublicName + "." + name
}

func consumeAllowedAt(sn authObsSnapshot, scope authz.Scope, roles []authz.RoleName, rc history.ConsumeRecord, layout sqlmodel.TenantLayout) (allowed, modelled bool) {
	tgt, ok := lookupConsumeTarget(sn.consumeTargets, canonicalConsumerKey(rc.Consumer))
	if !ok {
		return false, false
	}
	tnOpt := opt.None[tenant.Key]()
	if rc.OneTenant != "" {
		kt := layout.Keyspace(rc.OneTenant)
		id, hasID := kt.ID()
		if !hasID {
			return false, false
		}
		key, err := tenant.Parse(kt.TypeID(), id, "Consume")
		if err != nil {
			return false, false
		}
		tnOpt = opt.Some(key)
	}
	op := authcheck.ConsumeOp{
		Target:           tgt.target,
		TargetTenantType: tgt.tenantType,
		Tenant:           tnOpt,
	}
	caller := authcheck.RPCCaller{
		Scope: scope,
		Roles: roles,
	}
	return authcheck.CheckConsume(caller, op, func(rs []authz.RoleName, req authz.RequiredPrivilege) bool {
		return sn.snap.HasPrivilege(rs, req)
	}), true
}

func checkConsumeAuth(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, consumes []history.ConsumeRecord, state authObsState, findings *checkcore.Findings) {
	if hi == nil || findings == nil || len(consumes) == 0 {
		return
	}
	snaps := state.snaps
	done := hi.Done()
	for _, rc := range consumes {
		if rc.HasJWT() {
			checkJWTConsumeAuth(hi, idem, done, rc, state, findings)
			continue
		}
		switch rc.Kind {
		case history.ConsumeSubscribed:
			tokName, hasTok := rc.TokenName.Get()
			if !hasTok || rc.Subscribed == nil {
				continue
			}
			lower, upper := eventWindow(hi, idem, done, rc.Subscribed.Invoked, rc.At)
			startIdx := lastSnapAtOrBefore(snaps, lower)
			endIdx := lastSnapAtOrBefore(snaps, upper)
			if endIdx < 0 {
				findings.AddViolation("AU-1", "consume %d on %q succeeded with %q before any auth snapshot", rc.Index, rc.Consumer, tokName)
				continue
			}
			lowerTime := hi.LeaderTime[lower]
			reqGen, hasReqGen := rc.TokenGen.Get()
			sawValid := false
			allDenied := true
			for k := max(startIdx, 0); k <= endIdx; k++ {
				sn := snaps[k]
				intervalStart := snapObservedAt(hi, sn, upper)
				if k == startIdx && !lowerTime.IsZero() && lowerTime.After(intervalStart) {
					intervalStart = lowerTime
				}
				entry, isLive := lookupToken(sn.tokens, tokName)
				expired := false
				if isLive {
					if exp, ok := entry.ExpiresAt.Get(); ok && !intervalStart.Before(exp) {
						expired = true
					}
				}
				genMismatch := isLive && hasReqGen && uint64(entry.Generation) != uint64(reqGen)
				if !isLive || expired || genMismatch {
					continue
				}
				sawValid = true
				roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
				allowed, modelled := consumeAllowedAt(sn, authz.UnboundScope(), roles, rc, hi.TenantLayout)
				if !modelled || allowed {
					allDenied = false
				}
			}
			if !sawValid {
				findings.AddViolation("AU-1", "consume %d on %q succeeded with invalid, expired, or rotated token %q", rc.Index, rc.Consumer, tokName)
			} else if allDenied {
				findings.AddViolation("TN-3", "consume %d on %q succeeded with %q without required CONSUME/ANY TENANT privilege", rc.Index, rc.Consumer, tokName)
			}
		case history.ConsumeSubscribeFailed:
			f := rc.SubscribeFailure
			if f == nil {
				continue
			}
			if f.Code == "internal" {
				findings.AddViolation("AU-1", "consume %d on %q failed with internal error: %s", rc.Index, rc.Consumer, f.Error)
				continue
			}
			tokName, hasTok := rc.TokenName.Get()
			if !hasTok {
				continue
			}
			lower, upper := eventWindow(hi, idem, done, f.Invoked, rc.At)
			startIdx := lastSnapAtOrBefore(snaps, lower)
			endIdx := lastSnapAtOrBefore(snaps, upper)
			upperTime := hi.LeaderTime[upper]
			reqGen, hasReqGen := rc.TokenGen.Get()
			switch f.Code {
			case "unauthenticated":
				if startIdx < 0 || endIdx < 0 {
					continue
				}
				sawInvalid := false
				for k := startIdx; k <= endIdx; k++ {
					sn := snaps[k]
					obsAt := snapObservedAt(hi, sn, upper)
					entry, isLive := lookupToken(sn.tokens, tokName)
					if !isLive {
						sawInvalid = true
						break
					}
					if hasReqGen && uint64(entry.Generation) != uint64(reqGen) {
						sawInvalid = true
						break
					}
					if exp, ok := entry.ExpiresAt.Get(); ok {
						intervalEnd := upperTime
						if k < endIdx {
							intervalEnd = snapObservedAt(hi, snaps[k+1], upper)
							if !upperTime.IsZero() && upperTime.Before(intervalEnd) {
								intervalEnd = upperTime
							}
						}
						if !obsAt.Before(exp) || (!intervalEnd.IsZero() && !intervalEnd.Before(exp)) {
							sawInvalid = true
							break
						}
					}
				}
				if !sawInvalid {
					findings.AddViolation("AU-1", "consume %d on %q failed with unauthenticated for live unexpired caller %q", rc.Index, rc.Consumer, tokName)
				}
			case "permission_denied":
				if endIdx < 0 {
					continue
				}
				sawLive := false
				allAllowed := true
				for k := max(startIdx, 0); k <= endIdx; k++ {
					sn := snaps[k]
					entry, isLive := lookupToken(sn.tokens, tokName)
					if !isLive {
						continue
					}
					sawLive = true
					roles := sn.snap.ExpandRoles([]authz.RoleName{entry.Role})
					if slices.Contains(roles, authz.RoleAdmin()) {
						continue
					}
					allowed, modelled := consumeAllowedAt(sn, authz.UnboundScope(), roles, rc, hi.TenantLayout)
					if !modelled || !allowed {
						allAllowed = false
						break
					}
				}
				if sawLive && allAllowed {
					findings.AddViolation("AU-1", "consume %d on %q failed with permission_denied for authorized caller %q", rc.Index, rc.Consumer, tokName)
				}
			}
		}
	}
}
