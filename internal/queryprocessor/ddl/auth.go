package ddl

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// TokenPatch holds the fields updated by ALTER TOKEN.
type TokenPatch struct {
	Role   opt.Val[authz.RoleName]
	Digest opt.Val[authz.TokenDigest]
	Expiry catalog.TokenExpiry
}

func txScan(tx Txn) catalog.Scan {
	return func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
}

// putAuthValue writes value at key while enforcing AuthValueMaxBytes and
// CatalogMaxBytes growth limits.
func putAuthValue(tx Txn, key, value []byte) error {
	if len(value) > catalog.AuthValueMaxBytes {
		return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("auth catalog entry has %d bytes, more than the limit of %d bytes of a definition", len(value), catalog.AuthValueMaxBytes),
			dberr.Field(reasons.MetadataLimit, "definition"))
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	old, found, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	after := before + int64(len(value))
	if found {
		after -= int64(len(old))
	}
	if err := catalog.CheckGrowth(before, after); err != nil {
		return err
	}
	return tx.Put(key, value)
}

func lookupRole(tx Txn, role authz.RoleName) (catalog.RoleRecord, bool, error) {
	if role.IsBuiltin() {
		return catalog.RoleRecord{Name: role, BuiltIn: true}, true, nil
	}
	raw, found, err := tx.Get(nil, catalog.RoleKey(role))
	if err != nil || !found {
		return catalog.RoleRecord{}, false, err
	}
	rec, err := catalog.DecodeRoleRecord(raw)
	if err != nil {
		return catalog.RoleRecord{}, false, err
	}
	return rec, true, nil
}

func roleNotFound(role authz.RoleName) error {
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the role %s does not exist", dberr.IdentOf(role)),
		dberr.Field(reasons.MetadataObjectType, "ROLE"),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(role)))
}

// CreateRole writes a new non-built-in role record with no privileges.
func CreateRole(tx Txn, role authz.RoleName, ifNotExists bool) error {
	if role == (authz.RoleName{}) {
		return errors.New("create role: empty role name")
	}
	_, found, err := lookupRole(tx, role)
	if err != nil {
		return err
	}
	if found {
		if ifNotExists {
			return nil
		}
		return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the role %s already exists", dberr.IdentOf(role)),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(role)))
	}
	roleID, err := tx.NewObjectID()
	if err != nil {
		return err
	}
	encoded, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: role, RoleID: opt.Some(roleID)})
	if err != nil {
		return err
	}
	return putAuthValue(tx, catalog.RoleKey(role), encoded)
}

// DropRole removes role when it is not built in and has no dependent tokens
// or inheriting roles. Any grants held directly by role are deleted.
func DropRole(tx Txn, role authz.RoleName, ifExists bool) error {
	if role.IsBuiltin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be dropped", dberr.IdentOf(role)))
	}
	_, found, err := lookupRole(tx, role)
	if err != nil {
		return err
	}
	if !found {
		if ifExists {
			return nil
		}
		return roleNotFound(role)
	}
	roles, err := catalog.LoadRoles(txScan(tx))
	if err != nil {
		return err
	}
	for _, r := range catalog.SortedRoles(roles) {
		if slices.Contains(r.MemberOf, role) {
			return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the role %s is granted to role %s; revoke it first", dberr.IdentOf(role), dberr.IdentOf(r.Name)),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(r.Name)))
		}
	}
	tspan := catalog.TokenSpan()
	if err := tx.Scan(nil, tspan.Start, tspan.End, func(key, value []byte) error {
		if _, err := catalog.DecodeTokenKey(key); err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if rec.Role == role {
			return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the role %s is used by token %s; drop or alter that token first", dberr.IdentOf(role), dberr.IdentOf(rec.Name)),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(rec.Name)))
		}
		return nil
	}); err != nil {
		return err
	}
	if err := checkNoIssuerReferencesRole(tx, role); err != nil {
		return err
	}
	gspan := catalog.GrantRoleSpan(role)
	var grantKeys [][]byte
	if err := tx.Scan(nil, gspan.Start, gspan.End, func(key, _ []byte) error {
		grantKeys = append(grantKeys, slices.Clone(key))
		return nil
	}); err != nil {
		return err
	}
	for _, k := range grantKeys {
		if err := tx.Delete(k); err != nil {
			return err
		}
	}
	return tx.Delete(catalog.RoleKey(role))
}

// GrantRole grants membership of member to recipient role to.
func GrantRole(tx Txn, member, to authz.RoleName) error {
	if to.IsBuiltin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(to)))
	}
	roles, err := catalog.LoadRoles(txScan(tx))
	if err != nil {
		return err
	}
	if _, ok := roles[member]; !ok {
		return roleNotFound(member)
	}
	rec, ok := roles[to]
	if !ok {
		return roleNotFound(to)
	}
	if slices.Contains(rec.MemberOf, member) {
		return nil
	}
	rec.MemberOf = append(slices.Clone(rec.MemberOf), member)
	slices.SortFunc(rec.MemberOf, func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
	roles[to] = rec
	depth, acyclic := catalog.RoleGraphMaxDepth(roles)
	if !acyclic {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("granting role %s to %s creates a cycle", dberr.IdentOf(member), dberr.IdentOf(to)))
	}
	if depth > catalog.RoleNestingMaxDepth {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("role nesting depth %d exceeds the limit of %d", depth, catalog.RoleNestingMaxDepth))
	}
	encoded, err := catalog.EncodeRoleRecord(rec)
	if err != nil {
		return err
	}
	return putAuthValue(tx, catalog.RoleKey(to), encoded)
}

// RevokeRole removes membership of member from role from.
func RevokeRole(tx Txn, member, from authz.RoleName) error {
	if from.IsBuiltin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(from)))
	}
	if _, found, err := lookupRole(tx, member); err != nil {
		return err
	} else if !found {
		return roleNotFound(member)
	}
	rec, found, err := lookupRole(tx, from)
	if err != nil {
		return err
	}
	if !found {
		return roleNotFound(from)
	}
	i := slices.Index(rec.MemberOf, member)
	if i < 0 {
		return nil
	}
	rec.MemberOf = slices.Delete(slices.Clone(rec.MemberOf), i, i+1)
	encoded, err := catalog.EncodeRoleRecord(rec)
	if err != nil {
		return err
	}
	return putAuthValue(tx, catalog.RoleKey(from), encoded)
}

// GrantPrivilege writes g to the grant catalog (0x0e).
func GrantPrivilege(tx Txn, g catalog.GrantRecord) error {
	if g.Role.IsBuiltin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(g.Role)))
	}
	if _, found, err := lookupRole(tx, g.Role); err != nil {
		return err
	} else if !found {
		return roleNotFound(g.Role)
	}
	if !catalog.PrivilegeAllowedOn(g.Privilege, g.Target.Kind()) {
		return dberr.New(reasons.InvalidRequest, "the privilege is not valid for the target object kind")
	}
	key, err := catalog.GrantKey(g)
	if err != nil {
		return err
	}
	encoded, err := catalog.EncodeGrantRecord(g)
	if err != nil {
		return err
	}
	return putAuthValue(tx, key, encoded)
}

// RevokePrivilege deletes g from the grant catalog (0x0e).
func RevokePrivilege(tx Txn, g catalog.GrantRecord) error {
	if g.Role.IsBuiltin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(g.Role)))
	}
	if _, found, err := lookupRole(tx, g.Role); err != nil {
		return err
	} else if !found {
		return roleNotFound(g.Role)
	}
	if !catalog.PrivilegeAllowedOn(g.Privilege, g.Target.Kind()) {
		return dberr.New(reasons.InvalidRequest, "the privilege is not valid for the target object kind")
	}
	key, err := catalog.GrantKey(g)
	if err != nil {
		return err
	}
	return tx.Delete(key)
}

func findTokenByName(tx Txn, name authz.TokenName) (ids.ObjectID, catalog.TokenRecord, bool, error) {
	tspan := catalog.TokenSpan()
	var (
		foundID  ids.ObjectID
		foundRec catalog.TokenRecord
		found    bool
	)
	err := tx.Scan(nil, tspan.Start, tspan.End, func(key, value []byte) error {
		id, err := catalog.DecodeTokenKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenRecord(value)
		if err != nil {
			return err
		}
		if rec.Name == name {
			foundID, foundRec, found = id, rec, true
		}
		return nil
	})
	return foundID, foundRec, found, err
}

func tokenNotFound(name authz.TokenName) error {
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the token %s does not exist", dberr.IdentOf(name)),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(name)))
}

// CreateToken writes a new static token record (0x0f) with generation 1 and
// its sha256 reverse-index record (0x11).
func CreateToken(tx Txn, id ids.ObjectID, rec catalog.TokenRecord, ifNotExists bool) error {
	if rec.Name.IsReservedAdmin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the token name %s is reserved for the initial admin token", dberr.IdentOf(rec.Name)))
	}
	if _, _, exists, err := findTokenByName(tx, rec.Name); err != nil {
		return err
	} else if exists {
		if ifNotExists {
			return nil
		}
		return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the token %s already exists", dberr.IdentOf(rec.Name)),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(rec.Name)))
	}
	if _, found, err := lookupRole(tx, rec.Role); err != nil {
		return err
	} else if !found {
		return roleNotFound(rec.Role)
	}
	if _, dup, err := tx.Get(nil, catalog.TokenHashKey(rec.Digest)); err != nil {
		return err
	} else if dup {
		return dberr.New(reasons.InvalidRequest, "another token already uses the same sha256 digest")
	}
	rec.Generation = authz.TokenGeneration(1)
	tokBytes, err := catalog.EncodeTokenRecord(rec)
	if err != nil {
		return err
	}
	hashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: id})
	if err != nil {
		return err
	}
	if err := putAuthValue(tx, catalog.TokenKey(id), tokBytes); err != nil {
		return err
	}
	return putAuthValue(tx, catalog.TokenHashKey(rec.Digest), hashBytes)
}

// AlterToken updates an existing non-reserved static token and increments its
// generation counter.
func AlterToken(tx Txn, name authz.TokenName, patch TokenPatch) error {
	if name.IsReservedAdmin() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the token name %s is reserved and cannot be altered", dberr.IdentOf(name)))
	}
	id, rec, found, err := findTokenByName(tx, name)
	if err != nil {
		return err
	}
	if !found {
		return tokenNotFound(name)
	}
	if role, ok := patch.Role.Get(); ok {
		if _, exists, err := lookupRole(tx, role); err != nil {
			return err
		} else if !exists {
			return roleNotFound(role)
		}
		rec.Role = role
	}
	if newDigest, ok := patch.Digest.Get(); ok && newDigest != rec.Digest {
		if _, dup, err := tx.Get(nil, catalog.TokenHashKey(newDigest)); err != nil {
			return err
		} else if dup {
			return dberr.New(reasons.InvalidRequest, "another token already uses the same sha256 digest")
		}
		if err := tx.Delete(catalog.TokenHashKey(rec.Digest)); err != nil {
			return err
		}
		hashBytes, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: id})
		if err != nil {
			return err
		}
		if err := putAuthValue(tx, catalog.TokenHashKey(newDigest), hashBytes); err != nil {
			return err
		}
		rec.Digest = newDigest
	}
	switch e := patch.Expiry.(type) {
	case catalog.TokenExpiryKeep:
	case catalog.TokenExpiryClear:
		rec.ExpiresAt = opt.None[time.Time]()
	case catalog.TokenExpirySet:
		rec.ExpiresAt = opt.Some(e.At)
	default:
		return fmt.Errorf("alter token: missing or invalid expiry update %T", e)
	}
	rec.Generation++
	tokBytes, err := catalog.EncodeTokenRecord(rec)
	if err != nil {
		return err
	}
	return putAuthValue(tx, catalog.TokenKey(id), tokBytes)
}

// DropToken removes a static token (including the reserved admin token) and
// its sha256 reverse-index record.
func DropToken(tx Txn, name authz.TokenName, ifExists bool) error {
	id, rec, found, err := findTokenByName(tx, name)
	if err != nil {
		return err
	}
	if !found {
		if ifExists {
			return nil
		}
		return tokenNotFound(name)
	}
	if err := tx.Delete(catalog.TokenHashKey(rec.Digest)); err != nil {
		return err
	}
	return tx.Delete(catalog.TokenKey(id))
}

// CountUnboundAdminCredentials counts unexpired static tokens plus unscoped
// TOKEN ISSUERs whose effective role closure includes admin in tx at now.
func CountUnboundAdminCredentials(tx Txn, now clock.Wall) (int, error) {
	return catalog.CountUnboundAdminCredentials(txScan(tx), now)
}

// deleteGrantsForTarget point-deletes every grant record targeting target.
// It scans 0x0e in O(grants), bounded by CatalogMaxBytes (64 MiB).
func deleteGrantsForTarget(tx Txn, target catalog.GrantTarget) error {
	gspan := catalog.GrantSpan()
	var toDelete [][]byte
	if err := tx.Scan(nil, gspan.Start, gspan.End, func(key, _ []byte) error {
		g, err := catalog.DecodeGrantKey(key)
		if err != nil {
			return err
		}
		if g.Target == target {
			toDelete = append(toDelete, slices.Clone(key))
		}
		return nil
	}); err != nil {
		return err
	}
	for _, k := range toDelete {
		if err := tx.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func deleteObjectGrants(tx Txn, kind catalog.ObjectKind, schema, object string) error {
	tk, ok := catalog.GrantTargetKindOf(kind)
	if !ok {
		return nil
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return err
	}
	if tk == catalog.GrantTargetSchema {
		return deleteGrantsForTarget(tx, catalog.SchemaGrantTarget(sn))
	}
	on, err := types.ParseName("object", object)
	if err != nil {
		return err
	}
	target, ok := catalog.ObjectGrantTarget(tk, sn, on)
	if !ok {
		return nil
	}
	return deleteGrantsForTarget(tx, target)
}

// renameObjectGrants moves every grant record targeting (kind, schema, from)
// to (kind, schema, to). It scans 0x0e in O(grants), bounded by
// CatalogMaxBytes (64 MiB).
func renameObjectGrants(tx Txn, kind catalog.ObjectKind, schema, from, to string) error {
	if from == to {
		return nil
	}
	tk, ok := catalog.GrantTargetKindOf(kind)
	if !ok || tk == catalog.GrantTargetSchema {
		return nil
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return err
	}
	fromObj, err := types.ParseName("object", from)
	if err != nil {
		return err
	}
	toObj, err := types.ParseName("object", to)
	if err != nil {
		return err
	}
	oldTarget, ok := catalog.ObjectGrantTarget(tk, sn, fromObj)
	if !ok {
		return fmt.Errorf("rename object grants: invalid source target for %s", tk)
	}
	newTarget, ok := catalog.ObjectGrantTarget(tk, sn, toObj)
	if !ok {
		return fmt.Errorf("rename object grants: invalid destination target for %s", tk)
	}
	type grantMove struct {
		oldKey []byte
		newKey []byte
		rec    catalog.GrantRecord
	}
	gspan := catalog.GrantSpan()
	var moves []grantMove
	if err := tx.Scan(nil, gspan.Start, gspan.End, func(key, _ []byte) error {
		g, err := catalog.DecodeGrantKey(key)
		if err != nil {
			return err
		}
		if g.Target != oldTarget {
			return nil
		}
		moved := catalog.GrantRecord{
			Role:      g.Role,
			Privilege: g.Privilege,
			Target:    newTarget,
		}
		newKey, err := catalog.GrantKey(moved)
		if err != nil {
			return err
		}
		moves = append(moves, grantMove{
			oldKey: slices.Clone(key),
			newKey: newKey,
			rec:    moved,
		})
		return nil
	}); err != nil {
		return err
	}
	for _, mv := range moves {
		encoded, err := catalog.EncodeGrantRecord(mv.rec)
		if err != nil {
			return err
		}
		// Delete old key first so CatalogMaxBytes counts only the size delta.
		if err := tx.Delete(mv.oldKey); err != nil {
			return err
		}
		if err := putAuthValue(tx, mv.newKey, encoded); err != nil {
			return err
		}
	}
	return nil
}
