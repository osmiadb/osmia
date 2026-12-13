package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
// UNIMPLEMENTED. A view in a statement of a transaction, and not of Query,
// fails with INVALID_REQUEST: no view records the commits that change its
// rows, so a transaction cannot check that its read stays true.
//
// A view of the tenants, which has rows of the tenants, is a target of a
// CROSS TENANT query, which reads no other view. A query without a tenant
// and without CROSS TENANT cannot read a view with a row for each tenant:
// table_tenants, stream_tenants, and consumer_tenants.
func (b *binder) systemView(name *syntax.TableName, sc *scope) (Source, error) {
	object := name.Name.Name.Name
	v, ok := systemviews.Lookup(object)
	if !ok {
		return nil, notFound(catalog.ObjectTable, catalog.SystemName+"."+object)
	}
	if !catalog.SystemViewBuilt(v) {
		return nil, notBuilt("this server does not build the view " + v.String())
	}
	if !b.query {
		//msgcheck:allow the name of a view is a constant of the list of the views
		return nil, dberr.New(reasons.InvalidRequest, "a transaction cannot read the view "+v.String()+", which has no history of conflicts; read it with Query")
	}
	b.systemViews = true
	_, tenanted := b.tenant.Get()
	switch {
	case b.cross && v.Access() != systemviews.AccessTenant:
		//msgcheck:allow the name of a view is a constant of the list of the views
		return nil, dberr.New(reasons.InvalidRequest, "a CROSS TENANT query cannot read the view "+v.String()+", which has no row for each tenant; read it with a query without CROSS TENANT")
	case b.cross:
		b.crossTargets++
	case !tenanted && (v == systemviews.TableTenants || v == systemviews.StreamTenants || v == systemviews.ConsumerTenants):
		//msgcheck:allow the name of a view is a constant of the list of the views
		return nil, dberr.New(reasons.InvalidRequest, "a query without a tenant cannot read the view "+v.String()+" of the tenants; read the rows of every tenant with CROSS TENANT, or the rows of one tenant with the tenant on the request")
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
