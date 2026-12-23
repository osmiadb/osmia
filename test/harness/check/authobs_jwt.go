package check

import (
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type issuerURLKey struct {
	id      ids.ObjectID
	jwksURL string
}

type issuerKidKey struct {
	id      ids.ObjectID
	jwksURL string
	kid     string
}

func collectIssuerKeyCache(
	hi *checkcore.HistoryIndex,
	idem *checkcore.IdempotencyIndex,
	snaps []authObsSnapshot,
	done []int,
) (firstFetched map[issuerURLKey]int, firstKid map[issuerKidKey]int) {
	firstFetched = map[issuerURLKey]int{}
	firstKid = map[issuerKidKey]int{}
	for i, op := range hi.Ops {
		if op.Request == nil || !op.Request.HasJWT() || op.Outcome != history.OK || op.Ended < 0 {
			continue
		}
		lower, upper, _ := hi.Window(idem, i, done)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		if endIdx < 0 {
			continue
		}
		for k := max(startIdx, 0); k <= endIdx; k++ {
			entry, ok := lookupIssuer(snaps[k].issuers, op.Request)
			if !ok {
				continue
			}
			uk := issuerURLKey{id: entry.ID, jwksURL: entry.JWKSURL.String()}
			if prev, exists := firstFetched[uk]; !exists || op.Ended < prev {
				firstFetched[uk] = op.Ended
			}
			if kid, hasKid := op.Request.KeyID.Get(); hasKid && kid != "" {
				kk := issuerKidKey{id: entry.ID, jwksURL: entry.JWKSURL.String(), kid: kid}
				if prev, exists := firstKid[kk]; !exists || op.Ended < prev {
					firstKid[kk] = op.Ended
				}
			}
		}
	}
	return firstFetched, firstKid
}

func lookupIssuer(issuers []authz.IssuerEntry, req *history.Request) (authz.IssuerEntry, bool) {
	reqID, hasID := req.TokenIssuerID.Get()
	reqName, hasName := req.TokenIssuerName.Get()
	for _, entry := range issuers {
		if hasID && uint64(entry.ID) != reqID {
			continue
		}
		if hasName && entry.Name.String() != reqName {
			continue
		}
		if !hasID && !hasName {
			continue
		}
		return entry, true
	}
	return authz.IssuerEntry{}, false
}

func effectiveJWTRoles(entry authz.IssuerEntry, claimed []string) []authz.RoleName {
	if !entry.RoleClaim.IsSome() {
		return slices.Clone(entry.Roles)
	}
	var out []authz.RoleName
	for _, raw := range claimed {
		rn, err := authz.ParseRoleName(raw)
		if err != nil {
			continue
		}
		if slices.Contains(entry.Roles, rn) && !slices.Contains(out, rn) {
			out = append(out, rn)
		}
	}
	return out
}

func jwtCredentialFromRequest(req *history.Request) checkcore.CredentialIncarnation {
	var cred checkcore.CredentialIncarnation
	if id, ok := req.TokenIssuerID.Get(); ok {
		cred.IssuerID = opt.Some(ids.ObjectID(id))
	}
	if gen, ok := req.IssuerGeneration.Get(); ok {
		cred.IssuerGeneration = opt.Some(authz.IssuerGeneration(gen))
	}
	cred.IssuerName = req.TokenIssuerName
	cred.Subject = req.Subject
	cred.BoundTenant = req.BoundTenant
	if expMicros, ok := req.ExpiresAtMicros.Get(); ok {
		cred.ExpiresAt = opt.Some(ids.EpochMicros(expMicros).Time())
	}
	cred.RoleNames = slices.Clone(req.RoleNames)
	return cred
}

func obsFromJWTSnapshot(
	sn authObsSnapshot,
	obsAt time.Time,
	op history.Op,
	fetchedByURL map[issuerURLKey]int,
	cachedKids map[issuerKidKey]int,
	priv checkcore.PrivilegeOutcome,
) checkcore.AuthObservation {
	cred := jwtCredentialFromRequest(op.Request)
	entry, isLive := lookupIssuer(sn.issuers, op.Request)
	cacheObs := opt.None[checkcore.IssuerKeyCacheObs]()
	if isLive {
		cred.IssuerID = opt.Some(entry.ID)
		cred.IssuerGeneration = opt.Some(entry.Generation)
		cred.IssuerName = opt.Some(entry.Name.String())
		eff := effectiveJWTRoles(entry, op.Request.RoleNames)
		roleNames := make([]string, len(eff))
		for i, r := range eff {
			roleNames[i] = r.String()
		}
		cred.RoleNames = roleNames
		curURL := entry.JWKSURL.String()
		prevFetched := false
		if endIdx, ok := fetchedByURL[issuerURLKey{id: entry.ID, jwksURL: curURL}]; ok && endIdx < op.Invoked {
			prevFetched = true
		}
		kidValid := false
		if kid, hasKid := op.Request.KeyID.Get(); hasKid && kid != "" {
			if endIdx, ok := cachedKids[issuerKidKey{id: entry.ID, jwksURL: curURL, kid: kid}]; ok && endIdx < op.Invoked {
				kidValid = true
			}
		}
		cacheObs = opt.Some(checkcore.IssuerKeyCacheObs{
			PreviouslyFetched: prevFetched,
			JWKSURLUnchanged:  prevFetched,
			CachedKeyValid:    kidValid,
		})
	}
	return checkcore.AuthObservation{
		Credential:     cred,
		CatalogVersion: sn.lsn,
		ObservedAt:     obsAt,
		TokenLive:      isLive,
		Privilege:      priv,
		IssuerKeyCache: cacheObs,
	}
}

func observeJWTOp(
	hi *checkcore.HistoryIndex,
	snaps []authObsSnapshot,
	fetchedByURL map[issuerURLKey]int,
	cachedKids map[issuerKidKey]int,
	startIdx, endIdx int,
	lower, upper logentry.LSN,
	i int,
	op history.Op,
) checkcore.AuthObservation {
	lowerTime := hi.LeaderTime[lower]
	upperTime := hi.LeaderTime[upper]
	if endIdx < 0 {
		return checkcore.AuthObservation{
			Credential:     jwtCredentialFromRequest(op.Request),
			CatalogVersion: 0,
			ObservedAt:     upperTime,
			TokenLive:      false,
		}
	}
	reqGen, hasReqGen := op.Request.IssuerGeneration.Get()
	reqExpMicros, hasReqExp := op.Request.ExpiresAtMicros.Get()
	var reqExp time.Time
	if hasReqExp {
		reqExp = ids.EpochMicros(reqExpMicros).Time()
	}
	isUnauth := op.Outcome == history.Fail && op.Code == "unauthenticated"
	isPerm := op.Outcome == history.Fail && op.Code == "permission_denied"
	if isUnauth {
		if startIdx < 0 {
			return checkcore.AuthObservation{
				Credential:     jwtCredentialFromRequest(op.Request),
				CatalogVersion: 0,
				ObservedAt:     snapObservedAt(hi, snaps[0], upper),
				TokenLive:      false,
			}
		}
		var expiredObs opt.Val[checkcore.AuthObservation]
		var rotatedObs opt.Val[checkcore.AuthObservation]
		for k := startIdx; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, isLive := lookupIssuer(sn.issuers, op.Request)
			if !isLive {
				return obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed)
			}
			if hasReqGen && uint64(entry.Generation) != reqGen {
				rotatedObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed))
				continue
			}
			if hasReqExp {
				intervalEnd := upperTime
				if k < endIdx {
					intervalEnd = snapObservedAt(hi, snaps[k+1], upper)
					if !upperTime.IsZero() && upperTime.Before(intervalEnd) {
						intervalEnd = upperTime
					}
				}
				if !obsAt.Before(reqExp) {
					expiredObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed))
				} else if !intervalEnd.IsZero() && !intervalEnd.Before(reqExp) {
					expiredObs = opt.Some(obsFromJWTSnapshot(sn, intervalEnd, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed))
				}
			}
		}
		if obs, ok := rotatedObs.Get(); ok {
			return obs
		}
		if obs, ok := expiredObs.Get(); ok {
			return obs
		}
	}
	if isPerm {
		first := max(startIdx, 0)
		var notModelledObs opt.Val[checkcore.AuthObservation]
		var nonAdminObs opt.Val[checkcore.AuthObservation]
		for k := first; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, isLive := lookupIssuer(sn.issuers, op.Request)
			if !isLive {
				continue
			}
			roles := sn.snap.ExpandRoles(effectiveJWTRoles(entry, op.Request.RoleNames))
			switch privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout) {
			case checkcore.PrivilegeDenied:
				return obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeDenied)
			case checkcore.PrivilegeNotModelled:
				if !notModelledObs.IsSome() {
					notModelledObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeNotModelled))
				}
			case checkcore.PrivilegeAllowed:
				if !slices.Contains(roles, authz.RoleAdmin()) && !nonAdminObs.IsSome() {
					nonAdminObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed))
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
	admitted := op.Outcome == history.OK || len(hi.Committed[i]) > 0
	if admitted {
		var validObs opt.Val[checkcore.AuthObservation]
		var invalidObs opt.Val[checkcore.AuthObservation]
		allDenied := true
		for k := max(startIdx, 0); k <= endIdx; k++ {
			sn := snaps[k]
			intervalStart := snapObservedAt(hi, sn, upper)
			if k == startIdx && !lowerTime.IsZero() && lowerTime.After(intervalStart) {
				intervalStart = lowerTime
			}
			entry, isLive := lookupIssuer(sn.issuers, op.Request)
			expired := isLive && hasReqExp && !intervalStart.Before(reqExp)
			genMismatch := isLive && hasReqGen && uint64(entry.Generation) != reqGen
			if isLive && !expired && !genMismatch {
				validObs = opt.Some(obsFromJWTSnapshot(sn, intervalStart, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed))
				if allDenied {
					roles := sn.snap.ExpandRoles(effectiveJWTRoles(entry, op.Request.RoleNames))
					if privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout) != checkcore.PrivilegeDenied {
						allDenied = false
					}
				}
				continue
			}
			invalidObs = opt.Some(obsFromJWTSnapshot(sn, intervalStart, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed))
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
	return obsFromJWTSnapshot(sn, obsAt, op, fetchedByURL, cachedKids, checkcore.PrivilegeAllowed)
}

func checkJWTConsumeAuth(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, done []int, rc history.ConsumeRecord, snaps []authObsSnapshot, findings *checkcore.Findings) {
	issName, _ := rc.TokenIssuerName.Get()
	req := &history.Request{JWTCredential: rc.JWTCredential, RoleNames: rc.RoleNames}
	switch rc.Kind {
	case history.ConsumeSubscribed:
		if rc.Subscribed == nil {
			return
		}
		if bt, bound := rc.BoundTenant.Get(); bound {
			if rc.OneTenant == "" || !checkcore.BoundTenantMatches(hi.TenantLayout, bt, opt.Some(rc.OneTenant)) {
				findings.AddViolation("TN-3", "consume %d on %q succeeded for tenant-bound JWT issuer %q with tenant %q outside bound tenant %s/%s", rc.Index, rc.Consumer, issName, rc.OneTenant, bt.Type, bt.ID)
			}
		}
		lower, upper := eventWindow(hi, idem, done, rc.Subscribed.Invoked, rc.At)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		if endIdx < 0 {
			findings.AddViolation("AU-1", "consume %d on %q succeeded with JWT issuer %q before any auth snapshot", rc.Index, rc.Consumer, issName)
			return
		}
		reqGen, hasReqGen := rc.IssuerGeneration.Get()
		reqExpMicros, hasReqExp := rc.ExpiresAtMicros.Get()
		sawValid := false
		for k := max(startIdx, 0); k <= endIdx; k++ {
			sn := snaps[k]
			intervalStart := snapObservedAt(hi, sn, upper)
			entry, isLive := lookupIssuer(sn.issuers, req)
			if !isLive {
				continue
			}
			if hasReqGen && uint64(entry.Generation) != reqGen {
				continue
			}
			if hasReqExp && !intervalStart.Before(ids.EpochMicros(reqExpMicros).Time()) {
				continue
			}
			sawValid = true
			break
		}
		if !sawValid {
			findings.AddViolation("AU-1", "consume %d on %q succeeded with invalid, expired, or altered JWT issuer %q", rc.Index, rc.Consumer, issName)
		}
	}
}
