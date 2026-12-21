package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// FenceTenant is a FENCE TENANT of the tenant of the request. Replace is the
// expression of REPLACE, of the type UUID or of a nominal type over UUID,
// or nil without REPLACE.
type FenceTenant struct {
	Nested
	Replace *Expr
	Force   bool
}

// UnfenceTenant is an UNFENCE TENANT of the tenant of the request.
type UnfenceTenant struct {
	Force bool
}

func (*FenceTenant) bound()                                                            {}
func (*UnfenceTenant) bound()                                                          {}
func (*UnfenceTenant) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}

// bindFenceTenant binds FENCE TENANT [REPLACE <expr> | FORCE]. The
// statement fences the tenant of the request, which exec.Check requires,
// and names none itself. The expression of REPLACE takes UUID, or a nominal
// type over UUID, and a bare parameter takes UUID. It also takes NULL,
// which the statement checks when it runs.
func (b binder) bindFenceTenant(s *syntax.FenceTenant) (Statement, error) {
	out := &FenceTenant{Force: s.Force}
	if s.Replace == nil {
		return out, nil
	}
	x, err := b.compileAs(s.Replace, &scope{}, expect{t: types.Of(types.UUID)})
	if err != nil {
		return nil, err
	}
	if t := x.typ.ValueType(); !isNull(x.typ) && t.Kind() != types.UUID {
		return nil, mismatch(s.Replace.Pos(), dberr.Sprintf("FENCE TENANT REPLACE takes the fence ID, a UUID, and the expression has the type %s", dberr.IdentOf(x.typ)))
	}
	out.Replace = x
	return out, nil
}

// bindUnfenceTenant binds UNFENCE TENANT [FORCE], which removes the fence
// of the tenant of the request.
func (b binder) bindUnfenceTenant(s *syntax.UnfenceTenant) (Statement, error) {
	return &UnfenceTenant{Force: s.Force}, nil
}
