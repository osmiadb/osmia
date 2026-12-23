package check

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type issuerSnapEpoch struct {
	id    ids.ObjectID
	epoch uint64
}

type issuerEpochKey struct {
	life  int
	id    ids.ObjectID
	epoch uint64
}

type issuerKidEpochKey struct {
	life  int
	id    ids.ObjectID
	epoch uint64
	kid   string
}

type issuerEpochEntry struct {
	key      issuerEpochKey
	firstEnd int
}

type issuerKidEpochEntry struct {
	key      issuerKidEpochKey
	firstEnd int
	lastInv  int
}

type issuerKeyCacheIndex struct {
	fetched []issuerEpochEntry
	kids    []issuerKidEpochEntry
}

func compareIssuerEpochKey(a, b issuerEpochKey) int {
	if c := cmp.Compare(a.life, b.life); c != 0 {
		return c
	}
	if c := cmp.Compare(a.id, b.id); c != 0 {
		return c
	}
	return cmp.Compare(a.epoch, b.epoch)
}

func compareIssuerKidEpochKey(a, b issuerKidEpochKey) int {
	if c := cmp.Compare(a.life, b.life); c != 0 {
		return c
	}
	if c := cmp.Compare(a.id, b.id); c != 0 {
		return c
	}
	if c := cmp.Compare(a.epoch, b.epoch); c != 0 {
		return c
	}
	return cmp.Compare(a.kid, b.kid)
}

// computeIssuerEpochs assigns a contiguous same-jwks_url epoch per issuer
// ObjectID across snaps. The epoch increments whenever jwks_url changes or
// the issuer reappears after being absent (invalidating A -> B -> A and
// drop/recreate reuse).
func computeIssuerEpochs(snaps []authObsSnapshot) []map[ids.ObjectID]uint64 {
	out := make([]map[ids.ObjectID]uint64, len(snaps))
	nextEpoch := map[ids.ObjectID]uint64{}
	var prev map[ids.ObjectID]authz.JWKSURL
	for k, sn := range snaps {
		cur := make(map[ids.ObjectID]authz.JWKSURL, len(sn.issuers))
		epMap := make(map[ids.ObjectID]uint64, len(sn.issuers))
		for _, entry := range sn.issuers {
			cur[entry.ID] = entry.JWKSURL
			if prevURL, ok := prev[entry.ID]; ok && prevURL == entry.JWKSURL {
				epMap[entry.ID] = out[k-1][entry.ID]
				continue
			}
			nextEpoch[entry.ID]++
			epMap[entry.ID] = nextEpoch[entry.ID]
		}
		prev = cur
		out[k] = epMap
	}
	return out
}

// unambiguousIssuerEpoch returns the single (ObjectID, urlEpoch) matching req
// across every snapshot in [startIdx, endIdx], or false when startIdx < 0, the
// issuer is absent in any snapshot, or its ObjectID or jwks_url epoch changes
// inside the window.
func unambiguousIssuerEpoch(snaps []authObsSnapshot, epochs []map[ids.ObjectID]uint64, startIdx, endIdx int, req *history.Request) (issuerSnapEpoch, bool) {
	if startIdx < 0 || endIdx < startIdx || endIdx >= len(snaps) {
		return issuerSnapEpoch{}, false
	}
	var chosen issuerSnapEpoch
	for k := startIdx; k <= endIdx; k++ {
		entry, ok := lookupIssuer(snaps[k].issuers, req)
		if !ok {
			return issuerSnapEpoch{}, false
		}
		cur := issuerSnapEpoch{id: entry.ID, epoch: epochs[k][entry.ID]}
		if k == startIdx {
			chosen = cur
			continue
		}
		if cur != chosen {
			return issuerSnapEpoch{}, false
		}
	}
	return chosen, true
}

func collectIssuerKeyCache(
	hi *checkcore.HistoryIndex,
	idem *checkcore.IdempotencyIndex,
	snaps []authObsSnapshot,
	epochs []map[ids.ObjectID]uint64,
	done []int,
) issuerKeyCacheIndex {
	firstFetched := map[issuerEpochKey]int{}
	kidFirstOK := map[issuerKidEpochKey]int{}
	kidLastOK := map[issuerKidEpochKey]int{}
	for i, op := range hi.Ops {
		if op.Request == nil || !op.Request.HasJWT() || op.Outcome != history.OK || op.Ended < 0 {
			continue
		}
		lower, upper, _ := hi.Window(idem, i, done)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		se, ok := unambiguousIssuerEpoch(snaps, epochs, startIdx, endIdx, op.Request)
		if !ok {
			continue
		}
		ek := issuerEpochKey{life: op.Request.Life, id: se.id, epoch: se.epoch}
		if prev, exists := firstFetched[ek]; !exists || op.Ended < prev {
			firstFetched[ek] = op.Ended
		}
		if kid, hasKid := op.Request.KeyID.Get(); hasKid && kid != "" {
			kk := issuerKidEpochKey{life: op.Request.Life, id: se.id, epoch: se.epoch, kid: kid}
			if prev, exists := kidFirstOK[kk]; !exists || op.Ended < prev {
				kidFirstOK[kk] = op.Ended
			}
			if prev, exists := kidLastOK[kk]; !exists || op.Invoked > prev {
				kidLastOK[kk] = op.Invoked
			}
		}
	}
	fetched := make([]issuerEpochEntry, 0, len(firstFetched))
	for _, k := range slices.SortedFunc(maps.Keys(firstFetched), compareIssuerEpochKey) {
		fetched = append(fetched, issuerEpochEntry{key: k, firstEnd: firstFetched[k]})
	}
	kids := make([]issuerKidEpochEntry, 0, len(kidFirstOK))
	for _, k := range slices.SortedFunc(maps.Keys(kidFirstOK), compareIssuerKidEpochKey) {
		kids = append(kids, issuerKidEpochEntry{key: k, firstEnd: kidFirstOK[k], lastInv: kidLastOK[k]})
	}
	return issuerKeyCacheIndex{fetched: fetched, kids: kids}
}

func (idx issuerKeyCacheIndex) stateFor(
	snaps []authObsSnapshot,
	epochs []map[ids.ObjectID]uint64,
	startIdx, endIdx int,
	op history.Op,
) checkcore.IssuerKeyCacheState {
	se, ok := unambiguousIssuerEpoch(snaps, epochs, startIdx, endIdx, op.Request)
	if !ok {
		return checkcore.IssuerKeysNotFetched()
	}
	ek := issuerEpochKey{life: op.Request.Life, id: se.id, epoch: se.epoch}
	fi, fetched := slices.BinarySearchFunc(idx.fetched, ek, func(e issuerEpochEntry, k issuerEpochKey) int {
		return compareIssuerEpochKey(e.key, k)
	})
	if !fetched || idx.fetched[fi].firstEnd >= op.Invoked {
		return checkcore.IssuerKeysNotFetched()
	}
	kid, hasKid := op.Request.KeyID.Get()
	if !hasKid || kid == "" {
		return checkcore.IssuerKeysFetchedOtherKid()
	}
	kk := issuerKidEpochKey{life: op.Request.Life, id: se.id, epoch: se.epoch, kid: kid}
	ki, hasFirst := slices.BinarySearchFunc(idx.kids, kk, func(e issuerKidEpochEntry, k issuerKidEpochKey) int {
		return compareIssuerKidEpochKey(e.key, k)
	})
	if !hasFirst || idx.kids[ki].firstEnd >= op.Invoked {
		return checkcore.IssuerKeysFetchedOtherKid()
	}
	if op.Ended >= 0 && idx.kids[ki].lastInv > op.Ended {
		return checkcore.IssuerKeysKidPublished()
	}
	return checkcore.IssuerKeysKidCached()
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

// jwtMatchesIssuerClaims checks whether a JWT request's non-secret claims
// match the live issuer fields evaluated on unary authentication (identity,
// audience, pinned subject, and tenant binding). IssuerGeneration is excluded
// here because JWTs do not carry it; Consume eviction checks it separately.
func jwtMatchesIssuerClaims(entry authz.IssuerEntry, req *history.Request) bool {
	if reqID, hasID := req.TokenIssuerID.Get(); hasID && uint64(entry.ID) != reqID {
		return false
	}
	if reqAud, hasAud := req.Audience.Get(); hasAud && entry.Audience.String() != reqAud {
		return false
	}
	if pin, hasPin := entry.Subject.Get(); hasPin {
		reqSub, hasSub := req.Subject.Get()
		if !hasSub || !pin.EqualString(reqSub) {
			return false
		}
	}
	if tb, hasTB := entry.TenantBinding.Get(); hasTB {
		bt, hasBT := req.BoundTenant.Get()
		if !hasBT || strings.TrimPrefix(bt.Type, "public.") != strings.TrimPrefix(tb.TypeName, "public.") {
			return false
		}
	}
	return true
}

// jwtMatchesLiveIssuer checks issuer claims and Stage 15 (non-empty expanded
// role_claim intersection).
func jwtMatchesLiveIssuer(entry authz.IssuerEntry, req *history.Request, snap catalog.AuthSnapshot) ([]authz.RoleName, bool) {
	if !jwtMatchesIssuerClaims(entry, req) {
		return nil, false
	}
	eff := effectiveJWTRoles(entry, req.RoleNames)
	if len(eff) == 0 {
		return nil, false
	}
	expanded := snap.ExpandRoles(eff)
	if len(expanded) == 0 {
		return nil, false
	}
	return expanded, true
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
	cred.Audience = req.Audience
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
	cacheState opt.Val[checkcore.IssuerKeyCacheState],
	priv checkcore.PrivilegeOutcome,
) checkcore.AuthObservation {
	cred := jwtCredentialFromRequest(op.Request)
	entry, found := lookupIssuer(sn.issuers, op.Request)
	live := false
	if found {
		cred.IssuerID = opt.Some(entry.ID)
		cred.IssuerGeneration = opt.Some(entry.Generation)
		cred.IssuerName = opt.Some(entry.Name.String())
		cred.Audience = opt.Some(entry.Audience.String())
		eff := effectiveJWTRoles(entry, op.Request.RoleNames)
		roleNames := make([]string, len(eff))
		for i, r := range eff {
			roleNames[i] = r.String()
		}
		cred.RoleNames = roleNames
		_, live = jwtMatchesLiveIssuer(entry, op.Request, sn.snap)
	}
	return checkcore.AuthObservation{
		Credential:     cred,
		CatalogVersion: sn.lsn,
		ObservedAt:     obsAt,
		TokenLive:      live,
		Privilege:      priv,
		IssuerKeyCache: cacheState,
	}
}

func observeJWTOp(
	hi *checkcore.HistoryIndex,
	snaps []authObsSnapshot,
	epochs []map[ids.ObjectID]uint64,
	keyCache issuerKeyCacheIndex,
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
			IssuerKeyCache: opt.Some(checkcore.IssuerKeysNotFetched()),
		}
	}
	isKeysUnavail := op.Outcome == history.Fail && op.Code == "unavailable" && op.Reason == "ISSUER_KEYS_UNAVAILABLE"
	if isKeysUnavail {
		if startIdx < 0 {
			return checkcore.AuthObservation{
				Credential:     jwtCredentialFromRequest(op.Request),
				CatalogVersion: 0,
				ObservedAt:     snapObservedAt(hi, snaps[0], upper),
				TokenLive:      false,
				IssuerKeyCache: opt.Some(checkcore.IssuerKeysNotFetched()),
			}
		}
		cacheState := keyCache.stateFor(snaps, epochs, startIdx, endIdx, op)
		sn := snaps[endIdx]
		obsAt := upperTime
		if obsAt.IsZero() {
			obsAt = snapObservedAt(hi, sn, upper)
		}
		cred := jwtCredentialFromRequest(op.Request)
		entry, found := lookupIssuer(sn.issuers, op.Request)
		if found {
			cred.IssuerID = opt.Some(entry.ID)
			cred.IssuerGeneration = opt.Some(entry.Generation)
			cred.IssuerName = opt.Some(entry.Name.String())
			cred.Audience = opt.Some(entry.Audience.String())
		}
		return checkcore.AuthObservation{
			Credential:     cred,
			CatalogVersion: sn.lsn,
			ObservedAt:     obsAt,
			TokenLive:      found,
			Privilege:      checkcore.PrivilegeAllowed,
			IssuerKeyCache: opt.Some(cacheState),
		}
	}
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
		cacheOpt := opt.Some(keyCache.stateFor(snaps, epochs, startIdx, endIdx, op))
		var expiredObs opt.Val[checkcore.AuthObservation]
		for k := startIdx; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, found := lookupIssuer(sn.issuers, op.Request)
			if !found {
				return obsFromJWTSnapshot(sn, obsAt, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed)
			}
			if _, valid := jwtMatchesLiveIssuer(entry, op.Request, sn.snap); !valid {
				return obsFromJWTSnapshot(sn, obsAt, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed)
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
					expiredObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, cacheOpt, checkcore.PrivilegeAllowed))
				} else if !intervalEnd.IsZero() && !intervalEnd.Before(reqExp) {
					expiredObs = opt.Some(obsFromJWTSnapshot(sn, intervalEnd, op, cacheOpt, checkcore.PrivilegeAllowed))
				}
			}
		}
		if obs, ok := expiredObs.Get(); ok {
			return obs
		}
		sn := snaps[endIdx]
		obsAt := upperTime
		if obsAt.IsZero() {
			obsAt = snapObservedAt(hi, sn, upper)
		}
		return obsFromJWTSnapshot(sn, obsAt, op, cacheOpt, checkcore.PrivilegeAllowed)
	}
	if isPerm {
		first := max(startIdx, 0)
		var notModelledObs opt.Val[checkcore.AuthObservation]
		var nonAdminObs opt.Val[checkcore.AuthObservation]
		for k := first; k <= endIdx; k++ {
			sn := snaps[k]
			obsAt := snapObservedAt(hi, sn, upper)
			entry, found := lookupIssuer(sn.issuers, op.Request)
			if !found {
				continue
			}
			roles, valid := jwtMatchesLiveIssuer(entry, op.Request, sn.snap)
			if !valid {
				continue
			}
			switch privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout) {
			case checkcore.PrivilegeDenied:
				return obsFromJWTSnapshot(sn, obsAt, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeDenied)
			case checkcore.PrivilegeNotModelled:
				if !notModelledObs.IsSome() {
					notModelledObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeNotModelled))
				}
			case checkcore.PrivilegeAllowed:
				if !slices.Contains(roles, authz.RoleAdmin()) && !nonAdminObs.IsSome() {
					nonAdminObs = opt.Some(obsFromJWTSnapshot(sn, obsAt, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed))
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
			entry, found := lookupIssuer(sn.issuers, op.Request)
			var roles []authz.RoleName
			var live bool
			if found {
				roles, live = jwtMatchesLiveIssuer(entry, op.Request, sn.snap)
			}
			expired := live && hasReqExp && !intervalStart.Before(reqExp)
			if live && !expired {
				validObs = opt.Some(obsFromJWTSnapshot(sn, intervalStart, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed))
				if allDenied {
					if privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout) != checkcore.PrivilegeDenied {
						allDenied = false
					}
				}
				continue
			}
			invalidObs = opt.Some(obsFromJWTSnapshot(sn, intervalStart, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed))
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
	return obsFromJWTSnapshot(sn, obsAt, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed)
}

func boundScopeOf(layout sqlmodel.TenantLayout, bt history.TenantRef) (authz.Scope, bool) {
	tName := strings.TrimPrefix(bt.Type, "public.")
	ref := bt.ID
	if tName != sqlmodel.TenantTypeName {
		ref = tName + sqlmodel.TenantRefSep + bt.ID
	}
	kt := layout.Keyspace(ref)
	id, hasID := kt.ID()
	if !hasID {
		return authz.Scope{}, false
	}
	key, err := tenant.Parse(kt.TypeID(), id, "Consume")
	if err != nil {
		return authz.Scope{}, false
	}
	return authz.TenantScope(key), true
}

func isGlobalConsumeTarget(sn authObsSnapshot, consumer string) (isGlobal, found bool) {
	tgt, ok := lookupConsumeTarget(sn.consumeTargets, canonicalConsumerKey(consumer))
	if !ok {
		return false, false
	}
	return !tgt.tenantType.IsSome(), true
}

func checkJWTConsumeAuth(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, done []int, rc history.ConsumeRecord, snaps []authObsSnapshot, findings *checkcore.Findings) {
	issName, _ := rc.TokenIssuerName.Get()
	req := &history.Request{JWTCredential: rc.JWTCredential, RoleNames: rc.RoleNames}
	reqGen, hasReqGen := rc.IssuerGeneration.Get()
	reqExpMicros, hasReqExp := rc.ExpiresAtMicros.Get()
	bt, isBound := rc.BoundTenant.Get()
	scope := authz.UnboundScope()
	if isBound {
		s, ok := boundScopeOf(hi.TenantLayout, bt)
		if ok {
			scope = s
		}
	}
	switch rc.Kind {
	case history.ConsumeSubscribeIntent:
		// Pre-send intent survives crash truncation without asserting an outcome.
		return
	case history.ConsumeSubscribed:
		if rc.Subscribed == nil {
			return
		}
		if isBound && (rc.OneTenant == "" || !checkcore.BoundTenantMatches(hi.TenantLayout, bt, opt.Some(rc.OneTenant))) {
			findings.AddViolation("TN-3", "consume %d on %q succeeded for tenant-bound JWT issuer %q with tenant %q outside bound tenant %s/%s", rc.Index, rc.Consumer, issName, rc.OneTenant, bt.Type, bt.ID)
		}
		lower, upper := eventWindow(hi, idem, done, rc.Subscribed.Invoked, rc.At)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		if endIdx < 0 {
			findings.AddViolation("AU-1", "consume %d on %q succeeded with JWT issuer %q before any auth snapshot", rc.Index, rc.Consumer, issName)
			return
		}
		lowerTime := hi.LeaderTime[lower]
		sawValid := false
		sawTarget := false
		allGlobal := true
		allDenied := true
		for k := max(startIdx, 0); k <= endIdx; k++ {
			sn := snaps[k]
			intervalStart := snapObservedAt(hi, sn, upper)
			if k == startIdx && !lowerTime.IsZero() && lowerTime.After(intervalStart) {
				intervalStart = lowerTime
			}
			entry, found := lookupIssuer(sn.issuers, req)
			if !found {
				continue
			}
			if hasReqGen && uint64(entry.Generation) != reqGen {
				continue
			}
			roles, valid := jwtMatchesLiveIssuer(entry, req, sn.snap)
			if !valid {
				continue
			}
			if hasReqExp && !intervalStart.Before(ids.EpochMicros(reqExpMicros).Time()) {
				continue
			}
			sawValid = true
			if isBound {
				if isGlob, hasTgt := isGlobalConsumeTarget(sn, rc.Consumer); hasTgt {
					sawTarget = true
					if !isGlob {
						allGlobal = false
					} else {
						continue
					}
				} else {
					allGlobal = false
				}
			} else {
				allGlobal = false
			}
			allowed, modelled := consumeAllowedAt(sn, scope, roles, rc, hi.TenantLayout)
			if !modelled || allowed {
				allDenied = false
			}
		}
		if !sawValid {
			findings.AddViolation("AU-1", "consume %d on %q succeeded with invalid, expired, or altered JWT issuer %q", rc.Index, rc.Consumer, issName)
		} else if isBound && sawTarget && allGlobal {
			findings.AddViolation("TN-3", "consume %d on global target %q succeeded for tenant-bound JWT issuer %q", rc.Index, rc.Consumer, issName)
		} else if allDenied {
			findings.AddViolation("TN-3", "consume %d on %q succeeded with JWT issuer %q without required CONSUME/ANY TENANT privilege", rc.Index, rc.Consumer, issName)
		}
	case history.ConsumeSubscribeFailed:
		f := rc.SubscribeFailure
		if f == nil {
			return
		}
		if f.Code == "internal" {
			findings.AddViolation("AU-1", "consume %d on %q failed with internal error: %s", rc.Index, rc.Consumer, f.Error)
			return
		}
		lower, upper := eventWindow(hi, idem, done, f.Invoked, rc.At)
		startIdx := lastSnapAtOrBefore(snaps, lower)
		endIdx := lastSnapAtOrBefore(snaps, upper)
		upperTime := hi.LeaderTime[upper]
		switch f.Code {
		case "unauthenticated":
			if startIdx < 0 || endIdx < 0 {
				return
			}
			sawInvalid := false
			for k := startIdx; k <= endIdx; k++ {
				sn := snaps[k]
				obsAt := snapObservedAt(hi, sn, upper)
				entry, found := lookupIssuer(sn.issuers, req)
				if !found {
					sawInvalid = true
					break
				}
				if hasReqGen && uint64(entry.Generation) != reqGen {
					sawInvalid = true
					break
				}
				if _, valid := jwtMatchesLiveIssuer(entry, req, sn.snap); !valid {
					sawInvalid = true
					break
				}
				if hasReqExp {
					exp := ids.EpochMicros(reqExpMicros).Time()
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
				findings.AddViolation("AU-1", "consume %d on %q failed with unauthenticated for live unexpired JWT issuer %q", rc.Index, rc.Consumer, issName)
			}
		case "permission_denied":
			if endIdx < 0 {
				return
			}
			if isBound && (rc.OneTenant == "" || !checkcore.BoundTenantMatches(hi.TenantLayout, bt, opt.Some(rc.OneTenant))) {
				return
			}
			sawLive := false
			allAllowed := true
			for k := max(startIdx, 0); k <= endIdx; k++ {
				sn := snaps[k]
				entry, found := lookupIssuer(sn.issuers, req)
				if !found {
					continue
				}
				if hasReqGen && uint64(entry.Generation) != reqGen {
					continue
				}
				roles, valid := jwtMatchesLiveIssuer(entry, req, sn.snap)
				if !valid {
					continue
				}
				sawLive = true
				if isBound {
					if isGlob, hasTgt := isGlobalConsumeTarget(sn, rc.Consumer); hasTgt && isGlob {
						allAllowed = false
						break
					}
				}
				if slices.Contains(roles, authz.RoleAdmin()) && !isBound {
					continue
				}
				allowed, modelled := consumeAllowedAt(sn, scope, roles, rc, hi.TenantLayout)
				if !modelled || !allowed {
					allAllowed = false
					break
				}
			}
			if sawLive && allAllowed {
				findings.AddViolation("AU-1", "consume %d on %q failed with permission_denied for authorized JWT issuer %q", rc.Index, rc.Consumer, issName)
			}
		}
	}
}
