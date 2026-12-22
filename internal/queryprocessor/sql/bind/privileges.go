package bind

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// SysviewReq records a system view access requirement without a concrete
// tenant ID so bound plans remain shareable across tenants of one scope.
type SysviewReq struct {
	View     types.ValidName
	Category authz.SystemViewCategory
	Mode     catalog.QueryMode
}

func (o *stmtOutput) boundAuth() Bound {
	return Bound{
		Privileges:    o.sortedPrivileges(),
		Sysviews:      o.sortedSysviews(),
		RequiresAdmin: o.requiresAdmin,
	}
}

func (o *stmtOutput) recordPrivilege(priv authz.Privilege, target authz.PrivilegeTarget) {
	if !priv.Valid() || !target.Valid() {
		return
	}
	o.privileges = append(o.privileges, authz.RequiredPrivilege{
		Privilege: priv,
		Target:    target,
	})
}

func (o *stmtOutput) recordInstancePriv(priv authz.Privilege) {
	o.recordPrivilege(priv, authz.InstanceTarget())
}

func (o *stmtOutput) recordSchemaPriv(priv authz.Privilege, schema string) {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return
	}
	o.recordPrivilege(priv, authz.SchemaTarget(sn))
}

func (o *stmtOutput) recordTenantTypePriv(priv authz.Privilege, typeID ids.TenantTypeID) {
	if typeID == 0 {
		return
	}
	o.recordPrivilege(priv, authz.TenantTypeTarget(typeID))
}

func (o *stmtOutput) recordTablePriv(priv authz.Privilege, schema, name string) {
	sn, on, ok := parseValidPair(schema, "table", name)
	if !ok {
		return
	}
	o.recordPrivilege(priv, authz.TableTarget(sn, on))
}

func (o *stmtOutput) recordTableRead(schema, name string, def *catalog.Table, across bool) {
	o.recordTablePriv(authz.PrivSelect, schema, name)
	if across && def != nil && def.HasTenant() {
		o.recordTenantTypePriv(authz.PrivCrossTenantSelect, def.TenantType)
	}
}

func (o *stmtOutput) recordLinkTargetSelect(schema, name string, def *catalog.Table, across bool) {
	if testport.Enabled && testport.Defect(testport.AuthSkipsLinkSelect) {
		return
	}
	o.recordTableRead(schema, name, def, across)
}

func (o *stmtOutput) recordEventPriv(priv authz.Privilege, kind catalog.ObjectKind, schema, name string) {
	switch kind {
	case catalog.KindStream:
		if sn, on, ok := parseValidPair(schema, "stream", name); ok {
			o.recordPrivilege(priv, authz.StreamTarget(sn, on))
		}
	case catalog.KindQueue:
		if sn, on, ok := parseValidPair(schema, "queue", name); ok {
			o.recordPrivilege(priv, authz.QueueTarget(sn, on))
		}
	case catalog.KindConsumer:
		if sn, on, ok := parseValidPair(schema, "consumer", name); ok {
			o.recordPrivilege(priv, authz.ConsumerTarget(sn, on))
		}
	case catalog.KindSchedule:
		if sn, on, ok := parseValidPair(schema, "schedule", name); ok {
			o.recordPrivilege(priv, authz.ScheduleTarget(sn, on))
		}
	case catalog.KindNamespace, catalog.KindTable, catalog.KindType:
	}
}

func (o *stmtOutput) recordEventRead(kind catalog.ObjectKind, schema, name string, events *catalog.EventSchema, across bool) {
	o.recordEventPriv(authz.PrivSelect, kind, schema, name)
	if across && events != nil && events.HasTenant() {
		o.recordTenantTypePriv(authz.PrivCrossTenantSelect, events.TenantType)
	}
}

func (o *stmtOutput) recordSysview(v systemviews.View, cat authz.SystemViewCategory, mode catalog.QueryMode) {
	vn, err := types.ParseName("system view", v.Name())
	if err != nil {
		return
	}
	o.sysviews = append(o.sysviews, SysviewReq{View: vn, Category: cat, Mode: mode})
}

func (o *stmtOutput) sortedPrivileges() []authz.RequiredPrivilege {
	if len(o.privileges) == 0 {
		return nil
	}
	out := slices.Clone(o.privileges)
	slices.SortFunc(out, func(a, b authz.RequiredPrivilege) int {
		if c := cmp.Compare(a.Privilege, b.Privilege); c != 0 {
			return c
		}
		return cmp.Compare(privilegeTargetKey(a.Target), privilegeTargetKey(b.Target))
	})
	return slices.CompactFunc(out, func(a, b authz.RequiredPrivilege) bool {
		return a.Privilege == b.Privilege && privilegeTargetKey(a.Target) == privilegeTargetKey(b.Target)
	})
}

func (o *stmtOutput) sortedSysviews() []SysviewReq {
	if len(o.sysviews) == 0 {
		return nil
	}
	out := slices.Clone(o.sysviews)
	slices.SortFunc(out, func(a, b SysviewReq) int {
		if c := cmp.Compare(a.View.String(), b.View.String()); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Category, b.Category); c != 0 {
			return c
		}
		return cmp.Compare(a.Mode, b.Mode)
	})
	return slices.Compact(out)
}

func privilegeTargetKey(t authz.PrivilegeTarget) string {
	return t.Match(authz.PrivilegeTargetCases[string]{
		Instance:   func() string { return "0:" },
		Schema:     func(s types.ValidName) string { return "1:" + s.String() },
		TenantType: func(id ids.TenantTypeID) string { return fmt.Sprintf("2:%d", id) },
		Table:      func(s, n types.ValidName) string { return "3:" + s.String() + "\x00" + n.String() },
		Stream:     func(s, n types.ValidName) string { return "4:" + s.String() + "\x00" + n.String() },
		Queue:      func(s, n types.ValidName) string { return "5:" + s.String() + "\x00" + n.String() },
		Consumer:   func(s, n types.ValidName) string { return "6:" + s.String() + "\x00" + n.String() },
		Schedule:   func(s, n types.ValidName) string { return "7:" + s.String() + "\x00" + n.String() },
		SystemView: func(v types.ValidName) string { return "8:" + v.String() },
	})
}

func parseValidPair(schema string, kind dberr.ConstMsg, name string) (types.ValidName, types.ValidName, bool) {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return types.ValidName{}, types.ValidName{}, false
	}
	on, err := types.ParseName(kind, name)
	if err != nil {
		return types.ValidName{}, types.ValidName{}, false
	}
	return sn, on, true
}

func tableReadScope(t Table, alias *syntax.Ident, out *stmtOutput) *scope {
	r := tableRelation(t, alias)
	r.onRead = func() {
		out.recordTablePriv(authz.PrivSelect, t.Schema, t.Object)
	}
	s := newScope(nil)
	s.put(r)
	return s
}

func schemaNameOf(name *syntax.ObjectName) string {
	if name == nil || name.Schema == nil {
		return catalog.PublicName
	}
	return name.Schema.Name
}

func (b ddlBinder) recordLinkSchemas(links []*syntax.LinkDef) {
	for _, ld := range links {
		if ld != nil && ld.Target != nil {
			b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(ld.Target))
		}
	}
}

func (b ddlBinder) recordStreamConsumerDrops(st *catalog.Stream) {
	if st == nil {
		return
	}
	for _, c := range st.Consumers {
		b.s.out.recordSchemaPriv(authz.PrivDrop, c.Schema)
	}
}

func (b ddlBinder) recordSchemaCascadeConsumerDrops(ns catalog.ObjectID) {
	if b.s.cfg.catalog.Scan == nil || ns == 0 {
		return
	}
	_ = b.s.cfg.catalog.Scan.Names(ns, func(_ string, target catalog.NameTarget) error {
		if target.Kind != catalog.KindStream {
			return nil
		}
		d, found, err := b.s.cfg.catalog.Reads.Descriptor(target.ID)
		if err != nil || !found {
			return nil
		}
		if st, ok := d.(*catalog.Stream); ok {
			b.recordStreamConsumerDrops(st)
		}
		return nil
	})
}

func (b dmlBinder) recordInsertSelectJobSource(q *syntax.Query, cross bool) {
	if q == nil || len(q.Selects) == 0 || q.Selects[0].From == nil {
		return
	}
	first, ok := q.Selects[0].From.First.(*syntax.TableName)
	if !ok || first.Name == nil {
		return
	}
	src, srcSchema, err := table(first.Name, b.s.cfg.catalog.Uses)
	if err != nil {
		return
	}
	b.s.out.recordTablePriv(authz.PrivJob, srcSchema, first.Name.Name.Name)
	b.s.out.recordTablePriv(authz.PrivSelect, srcSchema, first.Name.Name.Name)
	if cross && src.HasTenant() {
		b.s.out.recordTenantTypePriv(authz.PrivAnyTenant, src.TenantType)
	}
}

func (b stmtBinder) recordStartJobCrossTenant(stmt syntax.Statement) {
	recordTarget := func(name *syntax.ObjectName, priv authz.Privilege) {
		if name == nil {
			return
		}
		t, schema, err := table(name, b.s.cfg.catalog.Uses)
		if err != nil {
			return
		}
		b.s.out.recordTablePriv(priv, schema, name.Name.Name)
		b.s.out.recordTablePriv(authz.PrivJob, schema, name.Name.Name)
		if t.HasTenant() {
			b.s.out.recordTenantTypePriv(authz.PrivAnyTenant, t.TenantType)
		}
	}
	switch s := stmt.(type) {
	case *syntax.Update:
		recordTarget(s.Table, authz.PrivUpdate)
	case *syntax.Delete:
		if s.DeadLetters == nil {
			recordTarget(s.Table, authz.PrivDelete)
		}
	case *syntax.Insert:
		if s.DeadLetters == nil {
			recordTarget(s.Table, authz.PrivInsert)
			dmlBinder(b).recordInsertSelectJobSource(s.Query, true)
		}
	case *syntax.AlterTable:
		b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(s.Name))
	}
}

func adminUnbuilt(b stmtBinder, s syntax.Statement) (Statement, error) {
	b.s.out.requiresAdmin = true
	return unbuilt(b, s)
}

// IsLifecycleStatement reports whether kind is FENCE TENANT, UNFENCE TENANT,
// or PURGE TENANT. A lifecycle-only DataTxCap may execute only these kinds.
func IsLifecycleStatement(kind statements.Kind) bool {
	return kind == statements.FenceTenant || kind == statements.UnfenceTenant || kind == statements.PurgeTenant
}
