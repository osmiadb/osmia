package bind

import (
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// DropOutbox is a DROP OUTBOX. To is true for TO, and false for FROM.
// TenantType is the object ID of the tenant type of TENANT, and Tenant the
// expression of the tenant ID, of that type; both are zero for GLOBAL.
// Target is the Stream or the Queue of ON, or nil without ON.
type DropOutbox struct {
	To         bool
	TenantType uint64
	Tenant     *Expr
	Target     *catalog.StreamRef
}

func (*DropOutbox) bound() {}

// bindDropOutbox binds DROP OUTBOX { FROM | TO } { TENANT <type> <expr> |
// GLOBAL } [ON <stream|queue>]. The type is a tenant type: a schema that
// does not exist or a name of no type fails with OBJECT_NOT_FOUND, and a
// built-in type or a nominal type that is not a tenant type with
// INVALID_REQUEST. The expression takes the tenant type, as a
// value that an INSERT writes to a column of the type does. It reads no
// column, and a subquery in it fails with INVALID_REQUEST. It also takes
// NULL, which the statement checks when it runs.
//
// The target of ON is a Stream or a Queue, of any partition for FROM. For
// TO, it is a Stream or a Queue of the receiver: one without TENANT KEY for
// GLOBAL, and one with TENANT KEY of the tenant type for TENANT. Another
// target fails with INVALID_REQUEST.
func (b *binder) bindDropOutbox(s *syntax.DropOutbox) (Statement, error) {
	out := &DropOutbox{To: s.To}
	if s.TenantType != nil {
		if _, _, err := namespace(s.TenantType.Schema, b.catalog.Uses); err != nil {
			return nil, err
		}
		if name := s.TenantType.Name.Name; isBuiltInTypeName(name) {
			//msgcheck:allow the name of a built-in type is a constant of the list of the types
			return nil, dberr.New(reasons.InvalidRequest, "the type of DROP OUTBOX is the built-in type "+strings.ToUpper(name)+"; name a tenant type, which CREATE TENANT TYPE defines")
		}
		nt, _, nsName, err := nominalTypeDesc(s.TenantType, b.catalog.Uses)
		if err != nil {
			return nil, err
		}
		full := nsName + "." + s.TenantType.Name.Name
		if !nt.IsTenant {
			//msgcheck:allow the message holds the name of a type, which the rule allows
			return nil, dberr.New(reasons.InvalidRequest, "the type "+full+" of DROP OUTBOX is not a tenant type; name a tenant type, which CREATE TENANT TYPE defines")
		}
		typ := types.NominalOf(types.NominalTarget{ID: uint64(nt.ID), Schema: nsName, Name: s.TenantType.Name.Name, IsTenant: true}, nt.Base)
		x, err := b.compileAs(s.Tenant, &scope{}, expect{t: typ})
		if err != nil {
			return nil, err
		}
		if x.Queries {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the tenant of DROP OUTBOX at the offset %d has a subquery; write a constant expression or a parameter", s.Tenant.Pos()))
		}
		if !typ.Accepts(x.typ) {
			return nil, mismatch(s.Tenant.Pos(), fmt.Sprintf("the tenant of DROP OUTBOX takes the tenant type %s, and the expression has the type %s", full, x.typ))
		}
		out.TenantType, out.Tenant = uint64(nt.ID), x
	}
	if s.On == nil {
		return out, nil
	}
	target, err := b.asyncTarget(s.On, catalog.ObjectStream, catalog.KindStream, catalog.KindQueue)
	if err != nil {
		return nil, err
	}
	ref := target.StreamRef
	word := strings.ToLower(ref.ObjectType())
	switch e := ref.Events; {
	case !s.To:
	case out.Tenant == nil && e.HasTenant():
		//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("DROP OUTBOX TO GLOBAL discards the events for the Streams and the Queues without TENANT KEY, and the %s %s has TENANT KEY", word, ref.Name))
	case out.Tenant != nil && !e.HasTenant():
		//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("DROP OUTBOX TO TENANT discards the events for a tenant, and the %s %s has no TENANT KEY", word, ref.Name))
	case out.Tenant != nil && uint64(e.TenantType) != out.TenantType:
		//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the TENANT KEY %s %s has another tenant type than the tenant of DROP OUTBOX TO TENANT", word, ref.Name))
	}
	out.Target = &ref
	return out, nil
}
