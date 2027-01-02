package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// DropOutbox is a bound DROP OUTBOX control statement. To is true for TO, and
// false for FROM. TenantType is the tenant type ID of TENANT, and Tenant the
// expression of the tenant ID, of that type; both are zero for GLOBAL.
// Target is the Stream or the Queue of ON, or nil without ON.
type DropOutbox struct {
	To         bool
	TenantType ids.TenantTypeID
	Tenant     *Expr
	Target     *catalog.StreamRef
}

// BindDropOutbox binds a DROP OUTBOX control statement in c and returns the
// bound statement together with its statically inferred parameter table.
// DROP OUTBOX is not a Statement for Bind or plan.Build.
func BindDropOutbox(p *syntax.Parsed, c Catalog) (*DropOutbox, ParamTable, error) {
	s, ok := p.Statement.(*syntax.DropOutbox)
	if !ok {
		return nil, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("expected %s, found %s", dberr.IdentOf(statements.DropOutbox), dberr.IdentOf(p.Statement.Kind())))
	}
	b := newBinder(configOf(c, Request{}), p.ParamNames, p.Params)
	out, err := b.bindDropOutbox(s)
	if err != nil {
		return nil, nil, err
	}
	params, err := b.s.out.paramTable()
	if err != nil {
		return nil, nil, err
	}
	return out, params, nil
}

// ResolveDropOutboxTenantType resolves the tenant type named by DROP OUTBOX
// TENANT without binding the tenant expression or ON target. A schema that does
// not exist or a name of no type fails with OBJECT_NOT_FOUND, and a built-in
// type or a nominal type that is not a tenant type fails with INVALID_REQUEST.
func ResolveDropOutboxTenantType(name *syntax.ObjectName, c catalog.Reader) (ids.TenantTypeID, error) {
	_, id, _, err := resolveDropOutboxTenantType(name, c)
	return id, err
}

func resolveDropOutboxTenantType(name *syntax.ObjectName, c catalog.Reader) (types.Type, ids.TenantTypeID, dberr.Ident, error) {
	if _, _, err := namespace(name.Schema, c); err != nil {
		return types.Type{}, 0, dberr.Ident{}, err
	}
	if rawName := name.Name.Name; isBuiltInTypeName(rawName) {
		upper, _ := builtInTypeUpperMsg(rawName)
		return types.Type{}, 0, dberr.Ident{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type of DROP OUTBOX is the built-in type %s; name a tenant type, which CREATE TENANT TYPE defines", upper))
	}
	nt, _, nsName, err := nominalTypeDesc(name, c)
	if err != nil {
		return types.Type{}, 0, dberr.Ident{}, err
	}
	fullID := dberr.Qualified(schemaIdent(name.Schema), dberr.IdentOf(name.Name))
	if !nt.IsTenant {
		return types.Type{}, 0, dberr.Ident{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type %s of DROP OUTBOX is not a tenant type; name a tenant type, which CREATE TENANT TYPE defines", fullID))
	}
	typ := types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: nsName, Name: name.Name.Name, IsTenant: true}, nt.Base)
	return typ, ids.TenantTypeID(nt.ID), fullID, nil
}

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
func (b binder) bindDropOutbox(s *syntax.DropOutbox) (*DropOutbox, error) {
	out := &DropOutbox{To: s.To}
	if s.TenantType != nil {
		typ, ttID, fullID, err := resolveDropOutboxTenantType(s.TenantType, b.s.cfg.catalog.Uses)
		if err != nil {
			return nil, err
		}
		x, err := b.compileAs(s.Tenant, &scope{}, typerule.Expect{T: typ})
		if err != nil {
			return nil, err
		}
		if x.Queries {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the tenant of DROP OUTBOX at the offset %d has a subquery; write a constant expression or a parameter", s.Tenant.Pos()))
		}
		if !typ.Accepts(x.typ) {
			return nil, typerule.Mismatch(s.Tenant.Pos(), dberr.Sprintf("the tenant of DROP OUTBOX takes the tenant type %s, and the expression has the type %s", fullID, dberr.IdentOf(x.typ)))
		}
		out.TenantType, out.Tenant = ttID, x
	}
	if s.On == nil {
		return out, nil
	}
	if err := b.noEventLog(s.On, "DROP OUTBOX"); err != nil {
		return nil, err
	}
	target, err := b.asyncTarget(s.On, catalog.ObjectStream, catalog.KindStream, catalog.KindQueue)
	if err != nil {
		return nil, err
	}
	ref := target.StreamRef
	word := objectKindWord(ref.Kind)
	refID := qualifiedIdent(ref.Name)
	switch e := ref.Events; {
	case !s.To:
	case out.Tenant == nil && e.HasTenant():
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("DROP OUTBOX TO GLOBAL discards the events for the Streams and the Queues without TENANT KEY, and the %s %s has TENANT KEY", word, refID))
	case out.Tenant != nil && !e.HasTenant():
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("DROP OUTBOX TO TENANT discards the events for a tenant, and the %s %s has no TENANT KEY", word, refID))
	case out.Tenant != nil && e.TenantType != out.TenantType:
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the TENANT KEY %s %s has another tenant type than the tenant of DROP OUTBOX TO TENANT", word, refID))
	}
	out.Target = &ref
	return out, nil
}
