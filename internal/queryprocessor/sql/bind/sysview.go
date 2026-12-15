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
	// Mode is the mode of the Query that reads the view.
	Mode catalog.QueryMode
}

func (*SystemView) source() {}

// systemView binds the item name of FROM, which names an object of the
// namespace system, and adds its relation to the scope sc. The columns of
// the relation are the columns of the view in the list of the views. A name
// that no view has fails with OBJECT_NOT_FOUND, as a table that does not
// exist does, and a view that this server does not build fails with
// UNIMPLEMENTED.
//
// catalog.SystemViewSpecOf tells which requests read the view, and a
// statement in any other request fails with INVALID_REQUEST. A view in a
// statement of a transaction, and not of Query, fails unless the
// transaction is read-only and the view allows it: no view records the
// commits that change its rows, so a transaction that writes cannot check
// that its read stays true. CROSS TENANT EXCLUDING FENCED reads no view. A Query with a
// tenant reads the views of the mode 1, a Query without a tenant and
// without CROSS TENANT the views of the mode 2, and a CROSS TENANT query
// the views of the mode 3. Each view of the mode 3 is a target of the
// CROSS TENANT query.
func (b *binder) systemView(name *syntax.TableName, sc *scope) (Source, error) {
	object := name.Name.Name.Name
	v, ok := systemviews.Lookup(object)
	if !ok {
		return nil, notFound(catalog.ObjectTable, catalog.SystemName+"."+object)
	}
	spec := catalog.SystemViewSpecOf(v)
	if !spec.Built {
		return nil, notBuilt("this server does not build the view " + v.String())
	}
	if !b.query && (!b.readOnly || !spec.AllowReadOnlyTx) {
		//msgcheck:allow the name of a view is a constant of the list of the views
		return nil, dberr.New(reasons.InvalidRequest, "a transaction cannot read the view "+v.String()+", which has no history of conflicts; read it with Query")
	}
	if b.excludingFenced {
		return nil, dberr.New(reasons.InvalidRequest, "CROSS TENANT EXCLUDING FENCED cannot read a view of the namespace system; send the query with CROSS TENANT alone")
	}
	b.systemViews = true
	mode := catalog.ModeNoTenant
	if _, tenanted := b.tenant.Get(); tenanted {
		mode = catalog.ModeTenant
	}
	if b.cross {
		mode = catalog.ModeCrossTenant
	}
	if !spec.Allows(mode) {
		return nil, viewMode(v, spec, mode)
	}
	if mode == catalog.ModeCrossTenant {
		b.crossTargets++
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
	return &SystemView{View: v, Mode: mode}, nil
}

// viewMode returns the error of a Query of the mode m that names the view
// v of the spec spec, which the mode does not read.
func viewMode(v systemviews.View, spec catalog.SystemViewSpec, m catalog.QueryMode) error {
	if m != catalog.ModeCrossTenant && !spec.AllowMode1 && !spec.AllowMode2 {
		//msgcheck:allow the name of a view is a constant of the list of the views
		return dberr.New(reasons.InvalidRequest, "only a CROSS TENANT query reads the view "+v.String()+", which reads every tenant; send it as CROSS TENANT <query> with Query, without a tenant")
	}
	switch m {
	case catalog.ModeTenant:
		//msgcheck:allow the name of a view is a constant of the list of the views
		return dberr.New(reasons.InvalidRequest, "a query with a tenant cannot read the view "+v.String()+", which has no rows of one tenant; send the query without a tenant")
	case catalog.ModeCrossTenant:
		//msgcheck:allow the name of a view is a constant of the list of the views
		return dberr.New(reasons.InvalidRequest, "a CROSS TENANT query cannot read the view "+v.String()+", which has no row for each tenant; send the query without a tenant and without CROSS TENANT")
	case catalog.ModeNoTenant:
	}
	//msgcheck:allow the name of a view is a constant of the list of the views
	return dberr.New(reasons.InvalidRequest, "a query without a tenant cannot read the view "+v.String()+" of the tenants; read the rows of every tenant with CROSS TENANT, or the rows of one tenant with the tenant on the request")
}
