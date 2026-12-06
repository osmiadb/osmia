package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
)

// SystemView is the source of an item of FROM that names a view of the
// namespace system: the rows of the view, which package sysview reads.
type SystemView struct {
	View systemviews.View
}

func (*SystemView) source() {}

// systemView binds the item name of FROM, which names an object of the
// namespace system, and adds its relation to the scope sc. The columns of
// the relation are the columns of the view in the list of the views. A name
// that no view has fails with OBJECT_NOT_FOUND, as a table that does not
// exist does, and a view that this server does not build fails with
// UNIMPLEMENTED.
func (b *binder) systemView(name *syntax.TableName, sc *scope) (Source, error) {
	object := name.Name.Name.Name
	v, ok := systemviews.Lookup(object)
	if !ok {
		return nil, notFound("table", catalog.SystemName+"."+object)
	}
	if !sysview.Built(v) {
		return nil, notBuilt("this server does not build the view " + v.String())
	}
	if v.Access() == systemviews.AccessTenant {
		if _, ok := b.tenant.Get(); !ok && !b.query {
			//msgcheck:allow the name of a view is a constant of the list of the views
			return nil, dberr.New(reasons.InvalidRequest, "a transaction without a tenant ID cannot read "+v.String()+"; specify a tenant ID on the request or read it with Query")
		}
	}
	r := &relation{name: object, columns: ListColumns(v.Columns())}
	if name.Alias != nil {
		r.name = name.Alias.Name
		r.qualifiers = []qualifier{{name: name.Alias.Name}}
	} else {
		r.qualifiers = []qualifier{{name: object}, {schema: catalog.SystemName, name: object}}
	}
	if err := sc.add(r, name.Pos()); err != nil {
		return nil, err
	}
	return &SystemView{View: v}, nil
}
