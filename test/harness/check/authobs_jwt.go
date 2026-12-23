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
// ObjectID across snaps, returning one id-sorted slice per snapshot. The epoch
// increments whenever jwks_url changes or the issuer reappears after being
// absent (invalidating A -> B -> A and drop/recreate reuse).
func computeIssuerEpochs(snaps []authObsSnapshot) [][]issuerSnapEpoch {
	out := make([][]issuerSnapEpoch, len(snaps))
	nextEpoch := map[ids.ObjectID]uint64{}
	var prev map[ids.ObjectID]authz.JWKSURL
	var prevEpoch map[ids.ObjectID]uint64
	for k, sn := range snaps {
		cur := make(map[ids.ObjectID]authz.JWKSURL, len(sn.issuers))
		curEpoch := make(map[ids.ObjectID]uint64, len(sn.issuers))
		epSlice := make([]issuerSnapEpoch, 0, len(sn.issuers))
		for _, entry := range sn.issuers {
			cur[entry.ID] = entry.JWKSURL
			var ep uint64
			if prevURL, ok := prev[entry.ID]; ok && prevURL == entry.JWKSURL {
				ep = prevEpoch[entry.ID]
			} else {
				nextEpoch[entry.ID]++
				ep = nextEpoch[entry.ID]
			}
			curEpoch[entry.ID] = ep
			epSlice = append(epSlice, issuerSnapEpoch{id: entry.ID, epoch: ep})
		}
		slices.SortFunc(epSlice, func(a, b issuerSnapEpoch) int {
			return cmp.Compare(a.id, b.id)
		})
		prev = cur
		prevEpoch = curEpoch
		out[k] = epSlice
	}
	return out
}

func lookupIssuerEpoch(ep []issuerSnapEpoch, id ids.ObjectID) (uint64, bool) {
	idx, ok := slices.BinarySearchFunc(ep, id, func(e issuerSnapEpoch, target ids.ObjectID) int {
		return cmp.Compare(e.id, target)
	})
	if !ok {
		return 0, false
	}
	return ep[idx].epoch, true
}

// unambiguousIssuerEpoch returns the single (ObjectID, urlEpoch) matching req
// across every snapshot in [startIdx, endIdx], or false when startIdx < 0, the
// issuer is absent in any snapshot, or its ObjectID or jwks_url epoch changes
// inside the window.
func unambiguousIssuerEpoch(snaps []authObsSnapshot, epochs [][]issuerSnapEpoch, startIdx, endIdx int, req *history.Request) (issuerSnapEpoch, bool) {
	if startIdx < 0 || endIdx < startIdx || endIdx >= len(snaps) {
		return issuerSnapEpoch{}, false
	}
	var chosen issuerSnapEpoch
	for k := startIdx; k <= endIdx; k++ {
		entry, ok := lookupIssuer(snaps[k].issuers, req)
		if !ok {
			return issuerSnapEpoch{}, false
		}
		ep, hasEp := lookupIssuerEpoch(epochs[k], entry.ID)
		if !hasEp {
			return issuerSnapEpoch{}, false
		}
		cur := issuerSnapEpoch{id: entry.ID, epoch: ep}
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
	epochs [][]issuerSnapEpoch,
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
	epochs [][]issuerSnapEpoch,
	startIdx, endIdx int,
	op history.Op,
) checkcore.IssuerKeyCacheState {
	return idx.stateForAt(snaps, epochs, startIdx, endIdx, op.Request.Life, op.Invoked, op.Ended, op.Request)
}

func (idx issuerKeyCacheIndex) stateForAt(
	snaps []authObsSnapshot,
	epochs [][]issuerSnapEpoch,
	startIdx, endIdx int,
	life, invoked, ended int,
	req *history.Request,
) checkcore.IssuerKeyCacheState {
	se, ok := unambiguousIssuerEpoch(snaps, epochs, startIdx, endIdx, req)
	if !ok {
		return checkcore.IssuerKeysNotFetched()
	}
	ek := issuerEpochKey{life: life, id: se.id, epoch: se.epoch}
	fi, fetched := slices.BinarySearchFunc(idx.fetched, ek, func(e issuerEpochEntry, k issuerEpochKey) int {
		return compareIssuerEpochKey(e.key, k)
	})
	if !fetched || idx.fetched[fi].firstEnd >= invoked {
		return checkcore.IssuerKeysNotFetched()
	}
	kid, hasKid := req.KeyID.Get()
	if !hasKid || kid == "" {
		return checkcore.IssuerKeysFetchedOtherKid()
	}
	kk := issuerKidEpochKey{life: life, id: se.id, epoch: se.epoch, kid: kid}
	ki, hasFirst := slices.BinarySearchFunc(idx.kids, kk, func(e issuerKidEpochEntry, k issuerKidEpochKey) int {
		return compareIssuerKidEpochKey(e.key, k)
	})
	if !hasFirst || idx.kids[ki].firstEnd >= invoked {
		return checkcore.IssuerKeysFetchedOtherKid()
	}
	if ended >= 0 && idx.kids[ki].lastInv > ended {
		return checkcore.IssuerKeysKidPublished()
	}
	return checkcore.IssuerKeysKidCached()
}

// lookupIssuer resolves the single live issuer matching req's wire claims
// (iss, aud, sub). Unpinned issuers match any subject; zero or multiple
// matches fail resolution.
func lookupIssuer(issuers []authz.IssuerEntry, req *history.Request) (authz.IssuerEntry, bool) {
	reqIss, hasIss := req.IssuerClaim.Get()
	reqAud, hasAud := req.Audience.Get()
	reqSub, hasSub := req.Subject.Get()
	if !hasIss || reqIss == "" || !hasAud || reqAud == "" || !hasSub || reqSub == "" {
		return authz.IssuerEntry{}, false
	}
	var matched []authz.IssuerEntry
	for _, entry := range issuers {
		if entry.Issuer.String() != reqIss {
			continue
		}
		if entry.Audience.String() != reqAud {
			continue
		}
		if pin, hasPin := entry.Subject.Get(); hasPin && !pin.EqualString(reqSub) {
			continue
		}
		matched = append(matched, entry)
	}
	if len(matched) != 1 {
		return authz.IssuerEntry{}, false
	}
	return matched[0], true
}

// effectiveBoundTenant derives the tenant scope binding from the live issuer's
// TenantBinding and the recorded raw keyed JWT tenant claim. It returns
// ok=false when the issuer requires a tenant claim that is absent, uses a
// different claim key, is empty, or fails to parse.
func effectiveBoundTenant(entry authz.IssuerEntry, req *history.Request) (opt.Val[history.TenantRef], bool) {
	tb, hasTB := entry.TenantBinding.Get()
	if !hasTB {
		return opt.None[history.TenantRef](), true
	}
	tc, hasTC := req.TenantClaim.Get()
	if !hasTC || tc.Key != tb.Claim.String() || tc.ID == "" {
		return opt.None[history.TenantRef](), false
	}
	if _, err := tenant.ParseOfKind(tb.TypeID, tb.BaseKind, tc.ID, "the tenant claim of the JWT"); err != nil {
		return opt.None[history.TenantRef](), false
	}
	return opt.Some(history.TenantRef{Type: tb.TypeName, ID: tc.ID}), true
}

// effectiveJWTRoles computes the direct roles granted by entry to req using
// the recorded raw keyed JWT role claim. It returns ok=false when the live
// issuer requires a role claim that is absent, uses a different claim key, or
// holds no role values.
func effectiveJWTRoles(entry authz.IssuerEntry, req *history.Request) ([]authz.RoleName, bool) {
	wantKey, hasRoleClaim := entry.RoleClaim.Get()
	if !hasRoleClaim {
		return slices.Clone(entry.Roles), true
	}
	rc, hasRC := req.RoleClaim.Get()
	if !hasRC || rc.Key != wantKey.String() || len(rc.Values) == 0 {
		return nil, false
	}
	var out []authz.RoleName
	for _, r := range entry.Roles {
		if slices.Contains(rc.Values, r.String()) {
			out = append(out, r)
		}
	}
	return out, true
}

// jwtMatchesIssuerClaims checks whether a JWT request's non-secret wire claims
// match the live issuer fields evaluated on authentication (iss, aud, pinned
// subject, and keyed tenant claim). Catalog ObjectID and IssuerGeneration are
// excluded because JWTs do not carry them; open-stream eviction checks them
// separately after Subscribe succeeds.
func jwtMatchesIssuerClaims(entry authz.IssuerEntry, req *history.Request) bool {
	reqIss, hasIss := req.IssuerClaim.Get()
	if !hasIss || entry.Issuer.String() != reqIss {
		return false
	}
	reqAud, hasAud := req.Audience.Get()
	if !hasAud || entry.Audience.String() != reqAud {
		return false
	}
	reqSub, hasSub := req.Subject.Get()
	if !hasSub || reqSub == "" {
		return false
	}
	if pin, hasPin := entry.Subject.Get(); hasPin && !pin.EqualString(reqSub) {
		return false
	}
	if _, ok := effectiveBoundTenant(entry, req); !ok {
		return false
	}
	return true
}

// jwtMatchesLiveIssuer checks issuer claims, keyed role claim, and non-empty
// expanded role intersection.
func jwtMatchesLiveIssuer(entry authz.IssuerEntry, req *history.Request, snap catalog.AuthSnapshot) ([]authz.RoleName, bool) {
	if !jwtMatchesIssuerClaims(entry, req) {
		return nil, false
	}
	eff, ok := effectiveJWTRoles(entry, req)
	if !ok || len(eff) == 0 {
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
		effBT, _ := effectiveBoundTenant(entry, op.Request)
		cred.BoundTenant = effBT
		eff, _ := effectiveJWTRoles(entry, op.Request)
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
	epochs [][]issuerSnapEpoch,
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
			effBT, _ := effectiveBoundTenant(entry, op.Request)
			switch privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout, effBT) {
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
		var allowedObs opt.Val[checkcore.AuthObservation]
		var validObs opt.Val[checkcore.AuthObservation]
		var invalidObs opt.Val[checkcore.AuthObservation]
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
				effBT, _ := effectiveBoundTenant(entry, op.Request)
				obs := obsFromJWTSnapshot(sn, intervalStart, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed)
				if privilegeOutcome(sn, roles, hi.Statements, i, op, hi.TenantLayout, effBT) != checkcore.PrivilegeDenied {
					allowedObs = opt.Some(obs)
				} else if !validObs.IsSome() {
					validObs = opt.Some(obs)
				}
				continue
			}
			invalidObs = opt.Some(obsFromJWTSnapshot(sn, intervalStart, op, opt.None[checkcore.IssuerKeyCacheState](), checkcore.PrivilegeAllowed))
		}
		if obs, ok := allowedObs.Get(); ok {
			return obs
		}
		if obs, ok := validObs.Get(); ok {
			obs.Privilege = checkcore.PrivilegeDenied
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

func checkJWTConsumeAuth(hi *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, done []int, rc history.ConsumeRecord, state authObsState, findings *checkcore.Findings) {
	snaps := state.snaps
	issName, _ := rc.TokenIssuerName.Get()
	req := &history.Request{Life: rc.Life, JWTCredential: rc.JWTCredential, RoleNames: rc.RoleNames}
	reqExpMicros, hasReqExp := rc.ExpiresAtMicros.Get()
	ended := -1
	if rc.At > 0 {
		ended = rc.At - 1
	}
	switch rc.Kind {
	case history.ConsumeSubscribeIntent:
		// Pre-send intent survives crash truncation without asserting an outcome.
		return
	case history.ConsumeSubscribed:
		if rc.Subscribed == nil {
			return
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
		sawBoundMismatch := false
		sawBoundTarget := false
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
			roles, valid := jwtMatchesLiveIssuer(entry, req, sn.snap)
			if !valid {
				continue
			}
			if hasReqExp && !intervalStart.Before(ids.EpochMicros(reqExpMicros).Time()) {
				continue
			}
			effBT, _ := effectiveBoundTenant(entry, req)
			scope := authz.UnboundScope()
			if bt, isBound := effBT.Get(); isBound {
				if rc.OneTenant == "" || !checkcore.BoundTenantMatches(hi.TenantLayout, bt, opt.Some(rc.OneTenant)) {
					sawBoundMismatch = true
					continue
				}
				if s, ok := boundScopeOf(hi.TenantLayout, bt); ok {
					scope = s
				}
				if isGlob, hasTgt := isGlobalConsumeTarget(sn, rc.Consumer); hasTgt {
					sawBoundTarget = true
					if !isGlob {
						allGlobal = false
					} else {
						sawValid = true
						continue
					}
				} else {
					allGlobal = false
				}
			} else {
				allGlobal = false
			}
			sawValid = true
			allowed, modelled := consumeAllowedAt(sn, scope, roles, rc, hi.TenantLayout)
			if !modelled || allowed {
				allDenied = false
			}
		}
		if !sawValid {
			if sawBoundMismatch {
				findings.AddViolation("TN-3", "consume %d on %q succeeded for tenant-bound JWT issuer %q with tenant %q outside bound tenant", rc.Index, rc.Consumer, issName, rc.OneTenant)
				return
			}
			findings.AddViolation("AU-1", "consume %d on %q succeeded with invalid, expired, or altered JWT issuer %q", rc.Index, rc.Consumer, issName)
		} else if sawBoundTarget && allGlobal {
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
		case "unavailable":
			if f.Reason != "ISSUER_KEYS_UNAVAILABLE" || startIdx < 0 || endIdx < 0 {
				return
			}
			kc := state.keyCache.stateForAt(snaps, state.issuerEpochs, startIdx, endIdx, rc.Life, f.Invoked, ended, req)
			cached := kc.Match(checkcore.IssuerKeyCacheCases[bool]{
				NotFetched:      func() bool { return false },
				FetchedOtherKid: func() bool { return true },
				KidCached:       func() bool { return true },
				KidPublished:    func() bool { return true },
			})
			if cached {
				findings.AddViolation("JWKS-CACHE-1", "consume %d on %q failed with ISSUER_KEYS_UNAVAILABLE for previously fetched issuer %q in the same jwks_url epoch", rc.Index, rc.Consumer, issName)
			}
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
				kc := state.keyCache.stateForAt(snaps, state.issuerEpochs, startIdx, endIdx, rc.Life, f.Invoked, ended, req)
				kc.Match(checkcore.IssuerKeyCacheCases[struct{}]{
					NotFetched: func() struct{} {
						if kid, hasKid := req.KeyID.Get(); !hasKid || kid == "" {
							findings.AddViolation("AU-1", "consume %d on %q failed with unauthenticated for live unexpired JWT issuer %q", rc.Index, rc.Consumer, issName)
						}
						return struct{}{}
					},
					FetchedOtherKid: func() struct{} { return struct{}{} },
					KidCached:       func() struct{} { return struct{}{} },
					KidPublished: func() struct{} {
						findings.AddViolation("JWKS-CACHE-1", "consume %d on %q failed with unauthenticated for still-published cached kid of issuer %q", rc.Index, rc.Consumer, issName)
						return struct{}{}
					},
				})
			}
		case "permission_denied":
			if endIdx < 0 {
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
				roles, valid := jwtMatchesLiveIssuer(entry, req, sn.snap)
				if !valid {
					continue
				}
				sawLive = true
				effBT, _ := effectiveBoundTenant(entry, req)
				scope := authz.UnboundScope()
				bt, isBound := effBT.Get()
				if isBound {
					if rc.OneTenant == "" || !checkcore.BoundTenantMatches(hi.TenantLayout, bt, opt.Some(rc.OneTenant)) {
						allAllowed = false
						break
					}
					if isGlob, hasTgt := isGlobalConsumeTarget(sn, rc.Consumer); hasTgt && isGlob {
						allAllowed = false
						break
					}
					if s, ok := boundScopeOf(hi.TenantLayout, bt); ok {
						scope = s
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
