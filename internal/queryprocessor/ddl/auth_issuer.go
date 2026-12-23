package ddl

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

const (
	objectTypeTokenIssuer = "TOKEN_ISSUER"
	objectTypeRole        = "ROLE"
)

// TokenIssuerPatch holds the fields updated by ALTER TOKEN ISSUER.
type TokenIssuerPatch struct {
	JWKSURL     opt.Val[authz.JWKSURL]
	Audience    opt.Val[authz.Audience]
	Subject     catalog.IssuerOptionalUpdate[authz.Subject]
	Roles       opt.Val[[]authz.RoleName]
	RoleClaim   catalog.IssuerOptionalUpdate[authz.ClaimKey]
	TenantType  catalog.IssuerOptionalUpdate[catalog.IssuerTenantTypeName]
	TenantClaim catalog.IssuerOptionalUpdate[authz.ClaimKey]
}

type existingIssuer struct {
	id  ids.ObjectID
	rec catalog.TokenIssuerRecord
}

func loadIssuers(tx Txn) ([]existingIssuer, error) {
	span := catalog.IssuerSpan()
	var out []existingIssuer
	err := tx.Scan(nil, span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeIssuerKey(key)
		if err != nil {
			return err
		}
		rec, err := catalog.DecodeTokenIssuerRecord(value)
		if err != nil {
			return err
		}
		out = append(out, existingIssuer{id: id, rec: rec})
		return nil
	})
	return out, err
}

func issuerNotFound(name authz.IssuerName) error {
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the token issuer %s does not exist", dberr.IdentOf(name)),
		dberr.Field(reasons.MetadataObjectType, objectTypeTokenIssuer),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(name)))
}

func issuerAlreadyExists(name authz.IssuerName) error {
	return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the token issuer %s already exists", dberr.IdentOf(name)),
		dberr.Field(reasons.MetadataObjectType, objectTypeTokenIssuer),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(name)))
}

func issuerRoleNotFound(role authz.RoleName) error {
	return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the role %s does not exist", dberr.IdentOf(role)),
		dberr.Field(reasons.MetadataObjectType, objectTypeRole),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(role)))
}

func checkIssuerRolesExist(tx Txn, roles []authz.RoleName) error {
	for _, role := range roles {
		_, found, err := lookupRole(tx, role)
		if err != nil {
			return err
		}
		if !found {
			return issuerRoleNotFound(role)
		}
	}
	return nil
}

func checkIssuerTenantType(tx Txn, tn catalog.IssuerTenantTypeName) error {
	r := catalog.Get(unnamed(tx))
	nsTarget, found, err := r.Name(catalog.NoNamespace, tn.Schema.String())
	if err != nil {
		return err
	}
	if !found || nsTarget.Kind != catalog.KindNamespace {
		return catalog.NotFound(catalog.ObjectSchema, dberr.IdentOf(tn.Schema))
	}
	tTarget, found, err := r.Name(nsTarget.ID, tn.Type.String())
	if err != nil {
		return err
	}
	fullIdent := dberr.Qualified(dberr.IdentOf(tn.Schema), dberr.IdentOf(tn.Type))
	if !found || tTarget.Kind != catalog.KindType {
		return catalog.NotFound(catalog.ObjectNominalType, fullIdent)
	}
	desc, found, err := r.Descriptor(tTarget.ID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("the type %d has a name and no descriptor", tTarget.ID)
	}
	nt, ok := desc.(*catalog.NominalType)
	if !ok {
		return fmt.Errorf("the name of the type %d names a descriptor of a %s", tTarget.ID, desc.Object().Kind)
	}
	if !nt.IsTenant {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type %s is not a tenant type", fullIdent))
	}
	return nil
}

func checkIssuerExclusivity(existing []existingIssuer, selfID ids.ObjectID, rec catalog.TokenIssuerRecord) error {
	for _, other := range existing {
		if other.id == selfID {
			continue
		}
		if other.rec.Issuer != rec.Issuer || other.rec.Audience != rec.Audience {
			continue
		}
		otherSub, otherPinned := other.rec.Subject.Get()
		recSub, recPinned := rec.Subject.Get()
		if !otherPinned || !recPinned {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("token issuer %s conflicts with token issuer %s for the same issuer and audience: an unpinned subject cannot coexist with another issuer", dberr.IdentOf(rec.Name), dberr.IdentOf(other.rec.Name)))
		}
		if otherSub == recSub {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("token issuer %s conflicts with token issuer %s for the same issuer, audience, and subject", dberr.IdentOf(rec.Name), dberr.IdentOf(other.rec.Name)))
		}
	}
	return nil
}

func applyOptionalUpdate[T any](cur opt.Val[T], upd catalog.IssuerOptionalUpdate[T], field string) (opt.Val[T], error) {
	switch u := upd.(type) {
	case catalog.IssuerKeep[T]:
		return cur, nil
	case catalog.IssuerClear[T]:
		return opt.None[T](), nil
	case catalog.IssuerSet[T]:
		return opt.Some(u.Value), nil
	default:
		return opt.None[T](), fmt.Errorf("alter token issuer: missing or invalid %s update %T", field, upd)
	}
}

// CreateTokenIssuer writes a new external JWT token issuer record (0x10) with
// generation 1 after checking uniqueness, the 64-issuer limit, referenced
// roles and tenant type, and (issuer, audience) subject exclusivity against
// tx's current view (including uncommitted writes in the same transaction).
func CreateTokenIssuer(tx Txn, id ids.ObjectID, rec catalog.TokenIssuerRecord, ifNotExists bool) error {
	existing, err := loadIssuers(tx)
	if err != nil {
		return err
	}
	for _, other := range existing {
		if other.rec.Name == rec.Name {
			if ifNotExists {
				return nil
			}
			return issuerAlreadyExists(rec.Name)
		}
	}
	if err := catalog.CheckTokenIssuers(len(existing), len(existing)+1); err != nil {
		return err
	}
	if err := checkIssuerRolesExist(tx, rec.Roles); err != nil {
		return err
	}
	if ten, ok := rec.Tenant.Get(); ok {
		if err := checkIssuerTenantType(tx, ten.TypeName); err != nil {
			return err
		}
	}
	if err := checkIssuerExclusivity(existing, 0, rec); err != nil {
		return err
	}
	rec.Generation = authz.IssuerGeneration(1)
	encoded, err := catalog.EncodeTokenIssuerRecord(rec)
	if err != nil {
		return err
	}
	return putAuthValue(tx, catalog.IssuerKey(id), encoded)
}

// AlterTokenIssuer updates an existing external JWT token issuer, enforces
// post-patch tenant_type/tenant_claim symmetry and (issuer, audience) subject
// exclusivity across tx's current view, and increments its generation counter.
func AlterTokenIssuer(tx Txn, name authz.IssuerName, patch TokenIssuerPatch) error {
	existing, err := loadIssuers(tx)
	if err != nil {
		return err
	}
	var (
		selfID ids.ObjectID
		rec    catalog.TokenIssuerRecord
		found  bool
	)
	for _, other := range existing {
		if other.rec.Name == name {
			selfID, rec, found = other.id, other.rec, true
			break
		}
	}
	if !found {
		return issuerNotFound(name)
	}
	if u, ok := patch.JWKSURL.Get(); ok {
		rec.JWKSURL = u
	}
	if aud, ok := patch.Audience.Get(); ok {
		rec.Audience = aud
	}
	rec.Subject, err = applyOptionalUpdate(rec.Subject, patch.Subject, "subject")
	if err != nil {
		return err
	}
	if roles, ok := patch.Roles.Get(); ok {
		if err := checkIssuerRolesExist(tx, roles); err != nil {
			return err
		}
		rec.Roles = slices.Clone(roles)
	}
	rec.RoleClaim, err = applyOptionalUpdate(rec.RoleClaim, patch.RoleClaim, "role_claim")
	if err != nil {
		return err
	}
	var (
		curType  opt.Val[catalog.IssuerTenantTypeName]
		curClaim opt.Val[authz.ClaimKey]
	)
	if ten, ok := rec.Tenant.Get(); ok {
		curType = opt.Some(ten.TypeName)
		curClaim = opt.Some(ten.Claim)
	}
	nextType, err := applyOptionalUpdate(curType, patch.TenantType, "tenant_type")
	if err != nil {
		return err
	}
	nextClaim, err := applyOptionalUpdate(curClaim, patch.TenantClaim, "tenant_claim")
	if err != nil {
		return err
	}
	if nextType.IsSome() != nextClaim.IsSome() {
		return dberr.New(reasons.InvalidRequest, "tenant_type and tenant_claim must both be set or both be NULL")
	}
	if tn, ok := nextType.Get(); ok {
		if err := checkIssuerTenantType(tx, tn); err != nil {
			return err
		}
		claim, _ := nextClaim.Get()
		rec.Tenant = opt.Some(catalog.IssuerTenantSpec{TypeName: tn, Claim: claim})
	} else {
		rec.Tenant = opt.None[catalog.IssuerTenantSpec]()
	}
	if err := checkIssuerExclusivity(existing, selfID, rec); err != nil {
		return err
	}
	rec.Generation++
	encoded, err := catalog.EncodeTokenIssuerRecord(rec)
	if err != nil {
		return err
	}
	return putAuthValue(tx, catalog.IssuerKey(selfID), encoded)
}

// DropTokenIssuer removes an external JWT token issuer record (0x10).
func DropTokenIssuer(tx Txn, name authz.IssuerName, ifExists bool) error {
	existing, err := loadIssuers(tx)
	if err != nil {
		return err
	}
	for _, other := range existing {
		if other.rec.Name == name {
			return tx.Delete(catalog.IssuerKey(other.id))
		}
	}
	if ifExists {
		return nil
	}
	return issuerNotFound(name)
}

func checkNoIssuerReferencesRole(tx Txn, role authz.RoleName) error {
	existing, err := loadIssuers(tx)
	if err != nil {
		return err
	}
	for _, other := range existing {
		if slices.Contains(other.rec.Roles, role) {
			return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the role %s is used by token issuer %s; drop or alter that token issuer first", dberr.IdentOf(role), dberr.IdentOf(other.rec.Name)),
				dberr.Field(reasons.MetadataObjectType, objectTypeTokenIssuer),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(other.rec.Name)))
		}
	}
	return nil
}

func checkNoIssuerReferencesTenantType(tx Txn, full string) error {
	existing, err := loadIssuers(tx)
	if err != nil {
		return err
	}
	for _, other := range existing {
		if ten, ok := other.rec.Tenant.Get(); ok && ten.TypeName.QualifiedName() == full {
			return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("the tenant type %s is used by token issuer %s; drop or alter that token issuer first", qualifiedIdent(full), dberr.IdentOf(other.rec.Name)),
				dberr.Field(reasons.MetadataObjectType, objectTypeTokenIssuer),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.IdentOf(other.rec.Name)))
		}
	}
	return nil
}
