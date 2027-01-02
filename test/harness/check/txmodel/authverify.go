package txmodel

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func reportAuth(add func(invariant, format string, args ...any), aw AuthWrite) {
	if aw.Deleted {
		add("TX-2", "deletes the auth key %x, which no statement of the batch deletes", aw.Key)
		return
	}
	add("TX-2", "writes the auth key %x, which no statement of the batch writes", aw.Key)
}

func reportMissingAuth(add func(invariant, format string, args ...any), deleted bool, what string, args ...any) {
	verb := "write"
	if deleted {
		verb = "delete"
	}
	add("TX-2", "does not %s %s of its statements", verb, fmt.Sprintf(what, args...))
}

type authKeyKind uint8

const (
	authKeyOther authKeyKind = iota
	authKeyRole
	authKeyGrant
	authKeyToken
	authKeyIssuer
	authKeyTokenHash
)

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var authKeyKinds = keys.NewTable(keys.Cases[authKeyKind]{
	TableRow:          authKeyOther,
	IndexEntry:        authKeyOther,
	UniqueEntry:       authKeyOther,
	AutoIncrement:     authKeyOther,
	IdempotencyKey:    authKeyOther,
	Job:               authKeyOther,
	StatementStats:    authKeyOther,
	Descriptor:        authKeyOther,
	Name:              authKeyOther,
	IdCounter:         authKeyOther,
	ConsumerState:     authKeyOther,
	Role:              authKeyRole,
	Grant:             authKeyGrant,
	Token:             authKeyToken,
	Issuer:            authKeyIssuer,
	TokenHash:         authKeyTokenHash,
	ClusterState:      authKeyOther,
	StreamEnd:         authKeyOther,
	ColumnarPart:      authKeyOther,
	ColumnarWatermark: authKeyOther,
	ShardMap:          authKeyOther,
	RowIdCounter:      authKeyOther,
	RowIdMap:          authKeyOther,
	ColumnarMark:      authKeyOther,
	StreamEvent:       authKeyOther,
	StreamMeta:        authKeyOther,
	ScheduleState:     authKeyOther,
	TenantFence:       authKeyOther,
	OutboxMeta:        authKeyOther,
	OutboxPayload:     authKeyOther,
	InboxDedup:        authKeyOther,
	RetiredDedup:      authKeyOther,
	ControlState:      authKeyOther,
	DatabaseId:        authKeyOther,
	TenantStats:       authKeyOther,
	JobProgress:       authKeyOther,
	TenantJob:         authKeyOther,
	TableJobLease:     authKeyOther,
	ActiveDmlJob:      authKeyOther,
	JobData:           authKeyOther,
	RowCell:           authKeyOther,
	StampSigningKey:   authKeyOther,
	EventEntry:        authKeyOther,
	EventMeta:         authKeyOther,
})

func classifyAuthKey(key []byte) authKeyKind {
	k, ok := keys.KindOf(key)
	if !ok {
		return authKeyOther
	}
	return authKeyKinds.Get(k)
}

func sameRoleRecord(got, want catalog.RoleRecord) bool {
	if want.RoleID.IsSome() && got.RoleID != want.RoleID {
		return false
	}
	return got.Name == want.Name && got.BuiltIn == want.BuiltIn && slices.Equal(got.MemberOf, want.MemberOf)
}

func sameTokenSpec(rec catalog.TokenRecord, want tokenSpec) bool {
	if rec.Name != want.name || rec.Role != want.role || rec.Digest != want.digest || rec.Generation != want.generation {
		return false
	}
	if wantCreated, wantHasCreated := want.createdAt.Get(); wantHasCreated && !rec.CreatedAt.Equal(wantCreated) {
		return false
	}
	wantExp, wantHas := want.expiresAt.Get()
	gotExp, gotHas := rec.ExpiresAt.Get()
	return wantHas == gotHas && (!wantHas || gotExp.Equal(wantExp))
}

func (e *authExpect) check(writes []AuthWrite, add func(invariant, format string, args ...any)) {
	hasExpected := len(e.roleWrites) > 0 || len(e.grantWrites) > 0 || len(e.committedTokenWrites) > 0 || len(e.freshTokenWrites) > 0 || len(e.hashWrites) > 0 || len(e.committedIssuerWrites) > 0 || len(e.freshIssuerWrites) > 0
	if len(writes) == 0 && !hasExpected {
		return
	}

	seenKeys := make(map[string]bool, len(writes))
	rolePuts := map[string]catalog.RoleRecord{}
	roleDels := map[string]bool{}
	grantPuts := map[authGrantEntry]bool{}
	grantDels := map[authGrantEntry]bool{}
	tokPuts := map[ids.ObjectID]catalog.TokenRecord{}
	tokDels := map[ids.ObjectID]bool{}
	tokRaw := map[ids.ObjectID]AuthWrite{}
	roleRaw := map[string]AuthWrite{}
	grantRaw := map[authGrantEntry]AuthWrite{}
	hashPuts := map[[32]byte]ids.ObjectID{}
	hashDels := map[[32]byte]bool{}
	hashRaw := map[[32]byte]AuthWrite{}
	issPuts := map[ids.ObjectID]catalog.TokenIssuerRecord{}
	issDels := map[ids.ObjectID]bool{}
	issRaw := map[ids.ObjectID]AuthWrite{}

	for _, aw := range writes {
		ks := string(aw.Key)
		if seenKeys[ks] {
			reportAuth(add, aw)
			continue
		}
		seenKeys[ks] = true
		switch classifyAuthKey(aw.Key) {
		case authKeyRole:
			role, err := catalog.DecodeRoleKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			name := role.String()
			roleRaw[name] = aw
			if aw.Deleted {
				roleDels[name] = true
				continue
			}
			rec, err := catalog.DecodeRoleRecord(aw.Value)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			rolePuts[name] = rec
		case authKeyGrant:
			g, err := catalog.DecodeGrantKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			ge := authGrantEntry{role: g.Role.String(), privilege: g.Privilege, target: grantTargetFromCatalog(g.Target)}
			grantRaw[ge] = aw
			if aw.Deleted {
				grantDels[ge] = true
			} else {
				grantPuts[ge] = true
			}
		case authKeyToken:
			id, err := catalog.DecodeTokenKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			tokRaw[id] = aw
			if aw.Deleted {
				tokDels[id] = true
				continue
			}
			rec, err := catalog.DecodeTokenRecord(aw.Value)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			tokPuts[id] = rec
		case authKeyTokenHash:
			dg, err := catalog.DecodeTokenHashKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			sum := dg.Sum()
			hashRaw[sum] = aw
			if aw.Deleted {
				hashDels[sum] = true
				continue
			}
			hr, err := catalog.DecodeTokenHashRecord(aw.Value)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			hashPuts[sum] = hr.TokenID
		case authKeyIssuer:
			id, err := catalog.DecodeIssuerKey(aw.Key)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			issRaw[id] = aw
			if aw.Deleted {
				issDels[id] = true
				continue
			}
			rec, err := catalog.DecodeTokenIssuerRecord(aw.Value)
			if err != nil {
				reportAuth(add, aw)
				continue
			}
			issPuts[id] = rec
		case authKeyOther:
			reportAuth(add, aw)
		}
	}

	e.checkRoles(rolePuts, roleDels, roleRaw, add)
	e.checkGrants(grantPuts, grantDels, grantRaw, add)
	freshIDOf := e.checkTokens(tokPuts, tokDels, tokRaw, add)
	e.checkHashes(hashPuts, hashDels, hashRaw, freshIDOf, add)
	e.checkIssuers(issPuts, issDels, issRaw, add)
}

func (e *authExpect) checkRoles(
	puts map[string]catalog.RoleRecord,
	dels map[string]bool,
	raw map[string]AuthWrite,
	add func(invariant, format string, args ...any),
) {
	for _, name := range slices.Sorted(maps.Keys(e.roleWrites)) {
		want, isPut := e.roleWrites[name].Get()
		if isPut {
			got, ok := puts[name]
			if !ok {
				if !dels[name] {
					if _, badVal := raw[name]; !badVal {
						reportMissingAuth(add, false, "the auth role %s", name)
					}
				}
				continue
			}
			if !sameRoleRecord(got, want) {
				reportAuth(add, raw[name])
			}
			continue
		}
		if !dels[name] {
			reportMissingAuth(add, true, "the auth role %s", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(puts)) {
		if wantOpt, ok := e.roleWrites[name]; !ok || !wantOpt.IsSome() {
			reportAuth(add, raw[name])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(dels)) {
		if wantOpt, ok := e.roleWrites[name]; !ok || wantOpt.IsSome() {
			reportAuth(add, raw[name])
		}
	}
}

func (e *authExpect) checkGrants(
	puts, dels map[authGrantEntry]bool,
	raw map[authGrantEntry]AuthWrite,
	add func(invariant, format string, args ...any),
) {
	for _, ge := range slices.SortedFunc(maps.Keys(e.grantWrites), compareGrantEntry) {
		wantPut := e.grantWrites[ge]
		if wantPut {
			if !puts[ge] {
				reportMissingAuth(add, false, "the auth grant %s %s %s", ge.role, ge.privilege, formatGrantTarget(ge.target))
			}
			continue
		}
		if !dels[ge] {
			reportMissingAuth(add, true, "the auth grant %s %s %s", ge.role, ge.privilege, formatGrantTarget(ge.target))
		}
	}
	for _, ge := range slices.SortedFunc(maps.Keys(puts), compareGrantEntry) {
		if wantPut, ok := e.grantWrites[ge]; !ok || !wantPut {
			reportAuth(add, raw[ge])
		}
	}
	for _, ge := range slices.SortedFunc(maps.Keys(dels), compareGrantEntry) {
		if wantPut, ok := e.grantWrites[ge]; !ok || wantPut {
			reportAuth(add, raw[ge])
		}
	}
}

func (e *authExpect) checkTokens(
	puts map[ids.ObjectID]catalog.TokenRecord,
	dels map[ids.ObjectID]bool,
	raw map[ids.ObjectID]AuthWrite,
	add func(invariant, format string, args ...any),
) map[uint64]ids.ObjectID {
	type freshSlot struct {
		seq  uint64
		spec tokenSpec
	}
	freshByName := map[string]freshSlot{}
	expectedFreshDels := 0
	for _, seq := range slices.Sorted(maps.Keys(e.freshTokenWrites)) {
		spec, isPut := e.freshTokenWrites[seq].Get()
		if !isPut {
			expectedFreshDels++
			continue
		}
		freshByName[spec.name.String()] = freshSlot{seq: seq, spec: spec}
	}

	freshIDOf := map[uint64]ids.ObjectID{}
	for _, id := range slices.Sorted(maps.Keys(puts)) {
		rec := puts[id]
		if wantOpt, inCommitted := e.committedTokenWrites[id]; inCommitted {
			want, isPut := wantOpt.Get()
			if !isPut || !sameTokenSpec(rec, want) {
				reportAuth(add, raw[id])
			}
			continue
		}
		if e.model != nil {
			if _, exists := e.model.tokens[id]; exists {
				reportAuth(add, raw[id])
				continue
			}
		}
		slot, ok := freshByName[rec.Name.String()]
		if !ok {
			reportAuth(add, raw[id])
			continue
		}
		if _, alreadyBound := freshIDOf[slot.seq]; alreadyBound {
			reportAuth(add, raw[id])
			continue
		}
		freshIDOf[slot.seq] = id
		if !sameTokenSpec(rec, slot.spec) {
			reportAuth(add, raw[id])
		}
	}

	for _, id := range slices.Sorted(maps.Keys(e.committedTokenWrites)) {
		if e.committedTokenWrites[id].IsSome() {
			if _, ok := puts[id]; !ok {
				if _, badVal := raw[id]; !badVal || dels[id] {
					reportMissingAuth(add, false, "the auth token %d", id)
				}
			}
			continue
		}
		if !dels[id] {
			reportMissingAuth(add, true, "the auth token %d", id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(freshByName)) {
		slot := freshByName[name]
		if _, ok := freshIDOf[slot.seq]; !ok {
			reportMissingAuth(add, false, "the auth token %s", name)
		}
	}

	var freshDelIDs []ids.ObjectID
	for _, id := range slices.Sorted(maps.Keys(dels)) {
		if wantOpt, inCommitted := e.committedTokenWrites[id]; inCommitted {
			if wantOpt.IsSome() {
				reportAuth(add, raw[id])
			}
			continue
		}
		if e.model != nil {
			if _, exists := e.model.tokens[id]; exists {
				reportAuth(add, raw[id])
				continue
			}
		}
		freshDelIDs = append(freshDelIDs, id)
	}
	if len(freshDelIDs) > expectedFreshDels {
		for _, id := range freshDelIDs[expectedFreshDels:] {
			reportAuth(add, raw[id])
		}
	} else if len(freshDelIDs) < expectedFreshDels {
		for range expectedFreshDels - len(freshDelIDs) {
			reportMissingAuth(add, true, "a created auth token")
		}
	}
	return freshIDOf
}

func (e *authExpect) checkHashes(
	puts map[[32]byte]ids.ObjectID,
	dels map[[32]byte]bool,
	raw map[[32]byte]AuthWrite,
	freshIDOf map[uint64]ids.ObjectID,
	add func(invariant, format string, args ...any),
) {
	resolve := func(tid tokenIdentity) (ids.ObjectID, bool) {
		switch id := tid.id.(type) {
		case committedTokenID:
			return ids.ObjectID(id), true
		case freshTokenID:
			oid, ok := freshIDOf[uint64(id)]
			return oid, ok
		default:
			return 0, false
		}
	}
	for _, sum := range slices.SortedFunc(maps.Keys(e.hashWrites), compareDigest) {
		wantTok, isPut := e.hashWrites[sum].Get()
		if isPut {
			gotID, ok := puts[sum]
			if !ok {
				if _, badVal := raw[sum]; !badVal || dels[sum] {
					reportMissingAuth(add, false, "the auth token hash %x", sum)
				}
				continue
			}
			if wantID, bound := resolve(wantTok); !bound || gotID != wantID {
				reportAuth(add, raw[sum])
			}
			continue
		}
		if !dels[sum] {
			reportMissingAuth(add, true, "the auth token hash %x", sum)
		}
	}
	for _, sum := range slices.SortedFunc(maps.Keys(puts), compareDigest) {
		if wantOpt, ok := e.hashWrites[sum]; !ok || !wantOpt.IsSome() {
			reportAuth(add, raw[sum])
		}
	}
	for _, sum := range slices.SortedFunc(maps.Keys(dels), compareDigest) {
		if wantOpt, ok := e.hashWrites[sum]; !ok || wantOpt.IsSome() {
			reportAuth(add, raw[sum])
		}
	}
}

func compareGrantEntry(a, b authGrantEntry) int {
	return cmp.Or(cmp.Compare(a.role, b.role), cmp.Compare(a.privilege, b.privilege), compareGrantTarget(a.target, b.target))
}

func compareGrantTarget(a, b authGrantTarget) int {
	return cmp.Or(cmp.Compare(a.kind, b.kind), cmp.Compare(a.schema, b.schema), cmp.Compare(a.object, b.object))
}

func compareDigest(a, b [32]byte) int {
	return bytes.Compare(a[:], b[:])
}

func formatGrantTarget(t authGrantTarget) string {
	switch t.kind {
	case catalog.GrantTargetInstance:
		return "INSTANCE"
	case catalog.GrantTargetSchema:
		return t.schema
	case catalog.GrantTargetUnspecified, catalog.GrantTargetTenantType, catalog.GrantTargetTable,
		catalog.GrantTargetStream, catalog.GrantTargetQueue, catalog.GrantTargetConsumer, catalog.GrantTargetSchedule, catalog.GrantTargetEvent:
		return t.schema + "." + t.object
	}
	return fmt.Sprintf("%s:%s.%s", t.kind, t.schema, t.object)
}
