package bind

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// eventKind identifies the four event-bearing object kinds that accept event
// privileges. Its zero value is invalid and fails closed.
type eventKind uint8

const (
	eventStream eventKind = iota + 1
	eventQueue
	eventConsumer
	eventSchedule
	eventEvent
)

func eventKindOf(k catalog.ObjectKind) (eventKind, error) {
	switch k {
	case catalog.KindStream:
		return eventStream, nil
	case catalog.KindQueue:
		return eventQueue, nil
	case catalog.KindConsumer:
		return eventConsumer, nil
	case catalog.KindSchedule:
		return eventSchedule, nil
	case catalog.KindEvent:
		return eventEvent, nil
	case catalog.KindNamespace, catalog.KindTable, catalog.KindType:
	}
	return 0, dberr.Internal(fmt.Errorf("object kind %d is not an event privilege target", k))
}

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
		Watchability:  o.watchability(),
	}
}

func (o *stmtOutput) recordPrivilege(priv authz.Privilege, target authz.PrivilegeTarget, linkPath opt.Val[authz.LinkPath]) error {
	if !priv.Valid() || !target.Valid() {
		return dberr.Internal(errors.New("privilege requirement is invalid"))
	}
	if lp, ok := linkPath.Get(); ok && !lp.Valid() {
		return dberr.Internal(errors.New("privilege requirement link path is invalid"))
	}
	o.privileges = append(o.privileges, authz.RequiredPrivilege{
		Privilege: priv,
		Target:    target,
		LinkPath:  linkPath,
	})
	return nil
}

func (o *stmtOutput) recordInstancePriv(priv authz.Privilege) error {
	return o.recordPrivilege(priv, authz.InstanceTarget(), opt.None[authz.LinkPath]())
}

func (o *stmtOutput) recordSchemaPriv(priv authz.Privilege, schema string) error {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return dberr.Internal(fmt.Errorf("invalid schema name in privilege requirement: %w", err))
	}
	return o.recordPrivilege(priv, authz.SchemaTarget(sn), opt.None[authz.LinkPath]())
}

func (o *stmtOutput) recordTenantTypePriv(priv authz.Privilege, typeID ids.TenantTypeID) error {
	if typeID == 0 {
		return dberr.Internal(errors.New("tenant type privilege requirement has zero tenant type ID"))
	}
	return o.recordPrivilege(priv, authz.TenantTypeTarget(typeID), opt.None[authz.LinkPath]())
}

func (o *stmtOutput) recordTablePriv(priv authz.Privilege, schema, name string) error {
	return o.recordTablePrivWithPath(priv, schema, name, opt.None[authz.LinkPath]())
}

func (o *stmtOutput) recordTablePrivWithPath(priv authz.Privilege, schema, name string, linkPath opt.Val[authz.LinkPath]) error {
	sn, on, err := parseValidPair(schema, "table", name)
	if err != nil {
		return err
	}
	return o.recordPrivilege(priv, authz.TableTarget(sn, on), linkPath)
}

func (c exprCtx) crossPriv() authz.Privilege {
	if c.job {
		return authz.PrivAnyTenant
	}
	return authz.PrivCrossTenantSelect
}

func (o *stmtOutput) recordTableRead(schema, name string, def *catalog.Table, across bool, crossPriv authz.Privilege) error {
	return o.recordTableReadWithPath(schema, name, def, across, crossPriv, opt.None[authz.LinkPath]())
}

func (o *stmtOutput) recordTableReadWithPath(schema, name string, def *catalog.Table, across bool, crossPriv authz.Privilege, linkPath opt.Val[authz.LinkPath]) error {
	if err := o.recordTablePrivWithPath(authz.PrivSelect, schema, name, linkPath); err != nil {
		return err
	}
	if across {
		if def == nil {
			return dberr.Internal(errors.New("cross-tenant table read has nil table definition"))
		}
		if def.HasTenant() {
			return o.recordTenantTypePriv(crossPriv, def.TenantType)
		}
	}
	return nil
}

func (o *stmtOutput) recordLinkTargetSelect(schema, name string, def *catalog.Table, across bool, crossPriv authz.Privilege, pathIdent dberr.Ident) error {
	if testport.Enabled && testport.Defect(testport.AuthSkipsLinkSelect) {
		return nil
	}
	lp, err := authz.NewLinkPath(pathIdent)
	if err != nil {
		return dberr.Internal(fmt.Errorf("invalid LINK path for privilege requirement: %w", err))
	}
	return o.recordTableReadWithPath(schema, name, def, across, crossPriv, opt.Some(lp))
}

func (o *stmtOutput) recordEventPriv(priv authz.Privilege, kind eventKind, schema, name string) error {
	var (
		target authz.PrivilegeTarget
		err    error
	)
	switch kind {
	case eventStream:
		sn, on, perr := parseValidPair(schema, "stream", name)
		err = perr
		target = authz.StreamTarget(sn, on)
	case eventQueue:
		sn, on, perr := parseValidPair(schema, "queue", name)
		err = perr
		target = authz.QueueTarget(sn, on)
	case eventConsumer:
		sn, on, perr := parseValidPair(schema, "consumer", name)
		err = perr
		target = authz.ConsumerTarget(sn, on)
	case eventSchedule:
		sn, on, perr := parseValidPair(schema, "schedule", name)
		err = perr
		target = authz.ScheduleTarget(sn, on)
	case eventEvent:
		sn, on, perr := parseValidPair(schema, "event", name)
		err = perr
		target = authz.EventTarget(sn, on)
	default:
		return dberr.Internal(fmt.Errorf("event privilege requirement has invalid event kind %d", kind))
	}
	if err != nil {
		return err
	}
	return o.recordPrivilege(priv, target, opt.None[authz.LinkPath]())
}

func (o *stmtOutput) recordEventRead(kind catalog.ObjectKind, schema, name string, events *catalog.EventSchema, across bool, crossPriv authz.Privilege) error {
	ek, err := eventKindOf(kind)
	if err != nil {
		return err
	}
	if across && events == nil {
		return dberr.Internal(errors.New("cross-tenant event read has nil event schema"))
	}
	hasTenant := events != nil && events.HasTenant()
	var tenantType ids.TenantTypeID
	if hasTenant {
		tenantType = events.TenantType
	}
	return o.recordEventScopeRead(ek, schema, name, hasTenant, tenantType, across, crossPriv)
}

func (o *stmtOutput) recordEventLogRead(schema, name string, def *catalog.Event, across bool, crossPriv authz.Privilege) error {
	if across && def == nil {
		return dberr.Internal(errors.New("cross-tenant event read has nil event descriptor"))
	}
	return o.recordEventScopeRead(eventEvent, schema, name, def != nil && def.HasTenant(), def.TenantTypeID(), across, crossPriv)
}

func (o *stmtOutput) recordEventScopeRead(ek eventKind, schema, name string, hasTenant bool, tenantType ids.TenantTypeID, across bool, crossPriv authz.Privilege) error {
	if err := o.recordEventPriv(authz.PrivSelect, ek, schema, name); err != nil {
		return err
	}
	if across && hasTenant {
		return o.recordTenantTypePriv(crossPriv, tenantType)
	}
	return nil
}

func (o *stmtOutput) recordSysview(v systemviews.View, cat authz.SystemViewCategory, mode catalog.QueryMode) error {
	vn, err := types.ParseName("system view", v.Name())
	if err != nil {
		return dberr.Internal(fmt.Errorf("invalid system view name in privilege requirement: %w", err))
	}
	o.sysviews = append(o.sysviews, SysviewReq{View: vn, Category: cat, Mode: mode})
	return nil
}

// SelectPrivilege returns a RequiredPrivilege for SELECT on the named catalog
// object (with optional linkPath), or false when kind or name is not a valid
// SELECT target.
func SelectPrivilege(kind catalog.ObjectKind, schema, name string, linkPath opt.Val[authz.LinkPath]) (authz.RequiredPrivilege, bool) {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return authz.RequiredPrivilege{}, false
	}
	var target authz.PrivilegeTarget
	switch kind {
	case catalog.KindTable:
		if on, err := types.ParseName("table", name); err == nil {
			target = authz.TableTarget(sn, on)
		}
	case catalog.KindStream:
		if on, err := types.ParseName("stream", name); err == nil {
			target = authz.StreamTarget(sn, on)
		}
	case catalog.KindQueue:
		if on, err := types.ParseName("queue", name); err == nil {
			target = authz.QueueTarget(sn, on)
		}
	case catalog.KindConsumer:
		if on, err := types.ParseName("consumer", name); err == nil {
			target = authz.ConsumerTarget(sn, on)
		}
	case catalog.KindSchedule:
		if on, err := types.ParseName("schedule", name); err == nil {
			target = authz.ScheduleTarget(sn, on)
		}
	case catalog.KindEvent:
		if on, err := types.ParseName("event", name); err == nil {
			target = authz.EventTarget(sn, on)
		}
	case catalog.KindNamespace, catalog.KindType:
		return authz.RequiredPrivilege{}, false
	}
	if !target.Valid() {
		return authz.RequiredPrivilege{}, false
	}
	if lp, ok := linkPath.Get(); ok && !lp.Valid() {
		return authz.RequiredPrivilege{}, false
	}
	return authz.RequiredPrivilege{
		Privilege: authz.PrivSelect,
		Target:    target,
		LinkPath:  linkPath,
	}, true
}

// SortPrivileges returns a canonically sorted and deduplicated copy of reqs,
// keeping the longest LinkPath when two entries share privilege and target.
func SortPrivileges(reqs []authz.RequiredPrivilege) []authz.RequiredPrivilege {
	if len(reqs) == 0 {
		return nil
	}
	out := slices.Clone(reqs)
	slices.SortFunc(out, func(a, b authz.RequiredPrivilege) int {
		if c := cmp.Compare(a.Privilege, b.Privilege); c != 0 {
			return c
		}
		if c := cmp.Compare(privilegeTargetKey(a.Target), privilegeTargetKey(b.Target)); c != 0 {
			return c
		}
		ap, _ := a.LinkPath.Get()
		bp, _ := b.LinkPath.Get()
		return cmp.Compare(bp.String(), ap.String())
	})
	return slices.CompactFunc(out, func(a, b authz.RequiredPrivilege) bool {
		return a.Privilege == b.Privilege && privilegeTargetKey(a.Target) == privilegeTargetKey(b.Target)
	})
}

func (o *stmtOutput) sortedPrivileges() []authz.RequiredPrivilege {
	return SortPrivileges(o.privileges)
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
		Event:      func(s, n types.ValidName) string { return "9:" + s.String() + "\x00" + n.String() },
		SystemView: func(v types.ValidName) string { return "8:" + v.String() },
	})
}

func parseValidPair(schema string, kind dberr.ConstMsg, name string) (types.ValidName, types.ValidName, error) {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return types.ValidName{}, types.ValidName{}, dberr.Internal(fmt.Errorf("invalid schema name in privilege requirement: %w", err))
	}
	on, err := types.ParseName(kind, name)
	if err != nil {
		return types.ValidName{}, types.ValidName{}, dberr.Internal(fmt.Errorf("invalid %s name in privilege requirement: %w", kind, err))
	}
	return sn, on, nil
}

func tableReadScope(t Table, alias *syntax.Ident, out *stmtOutput) *scope {
	r := tableRelation(t, alias)
	r.onRead = func() error {
		return out.recordTablePriv(authz.PrivSelect, t.Schema, t.Object)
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

func (b ddlBinder) recordLinkSchemas(links []*syntax.LinkDef) error {
	for _, ld := range links {
		if ld != nil && ld.Target != nil {
			if err := b.s.out.recordSchemaPriv(authz.PrivAlter, schemaNameOf(ld.Target)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b ddlBinder) recordStreamConsumerDrops(st *catalog.Stream) error {
	if st == nil {
		return nil
	}
	for _, c := range st.Consumers {
		if err := b.s.out.recordSchemaPriv(authz.PrivDrop, c.Schema); err != nil {
			return err
		}
	}
	return nil
}

func (b ddlBinder) recordSchemaCascadeConsumerDrops(ns catalog.ObjectID) error {
	if b.s.cfg.catalog.Scan == nil {
		return dberr.Internal(errors.New("DROP SCHEMA CASCADE requires a catalog scanner"))
	}
	if ns == 0 {
		return dberr.Internal(errors.New("DROP SCHEMA CASCADE has zero namespace ID"))
	}
	return b.s.cfg.catalog.Scan.Names(ns, func(_ string, target catalog.NameTarget) error {
		if target.Kind != catalog.KindStream {
			return nil
		}
		d, found, err := b.s.cfg.catalog.Reads.Descriptor(target.ID)
		if err != nil {
			return err
		}
		if !found {
			return dberr.Internal(fmt.Errorf("DROP SCHEMA CASCADE stream %d in namespace %d has no descriptor", target.ID, ns))
		}
		st, ok := d.(*catalog.Stream)
		if !ok {
			return dberr.Internal(fmt.Errorf("DROP SCHEMA CASCADE object %d in namespace %d is not a stream", target.ID, ns))
		}
		return b.recordStreamConsumerDrops(st)
	})
}

func (b binder) recordInsertSelectJobSource(q *syntax.Query, cross bool) error {
	if q == nil || len(q.Selects) == 0 || q.Selects[0].From == nil {
		return nil
	}
	first, ok := q.Selects[0].From.First.(*syntax.TableName)
	if !ok || first.Name == nil {
		return nil
	}
	if first.Name.Schema != nil && first.Name.Schema.Name == catalog.SystemName {
		return nil
	}
	if first.Name.Schema == nil && slices.ContainsFunc(q.With, func(cte *syntax.CTE) bool {
		return cte != nil && cte.Name != nil && cte.Name.Name == first.Name.Name.Name
	}) {
		return nil
	}
	if target, _, found, lerr := lookupObject(first.Name, b.s.cfg.catalog.Uses); lerr == nil && found && target.Kind != catalog.KindTable {
		return nil
	}
	src, srcSchema, err := table(first.Name, b.s.cfg.catalog.Uses)
	if err != nil {
		return err
	}
	if err := b.s.out.recordTablePriv(authz.PrivJob, srcSchema, first.Name.Name.Name); err != nil {
		return err
	}
	if err := b.s.out.recordTablePriv(authz.PrivSelect, srcSchema, first.Name.Name.Name); err != nil {
		return err
	}
	if cross && src.HasTenant() {
		return b.s.out.recordTenantTypePriv(authz.PrivAnyTenant, src.TenantType)
	}
	return nil
}

func (b binder) recordStartJobCrossTenant(stmt syntax.Statement) error {
	recordTarget := func(name *syntax.ObjectName, priv authz.Privilege) error {
		if name == nil {
			return dberr.Internal(errors.New("START JOB CROSS TENANT target table name is missing"))
		}
		t, schema, err := table(name, b.s.cfg.catalog.Uses)
		if err != nil {
			return err
		}
		if err := b.s.out.recordTablePriv(priv, schema, name.Name.Name); err != nil {
			return err
		}
		if err := b.s.out.recordTablePriv(authz.PrivJob, schema, name.Name.Name); err != nil {
			return err
		}
		if t.HasTenant() {
			return b.s.out.recordTenantTypePriv(authz.PrivAnyTenant, t.TenantType)
		}
		return nil
	}
	jb := b
	jb.s.ec.job = true
	jb.s.ec.cross = true
	switch s := stmt.(type) {
	case *syntax.Update:
		if err := recordTarget(s.Table, authz.PrivUpdate); err != nil {
			return err
		}
		_, err := jb.statement(s)
		return err
	case *syntax.Delete:
		if s.DeadLetters == nil {
			if err := recordTarget(s.Table, authz.PrivDelete); err != nil {
				return err
			}
		}
		_, err := jb.statement(s)
		return err
	case *syntax.Insert:
		if s.DeadLetters == nil {
			if err := recordTarget(s.Table, authz.PrivInsert); err != nil {
				return err
			}
			if _, err := jb.statement(s); err != nil {
				if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.Unimplemented {
					return nil
				}
				return err
			}
			return nil
		}
		_, err := jb.statement(s)
		return err
	}
	return dberr.Internal(fmt.Errorf("unexpected START JOB CROSS TENANT statement %T", stmt))
}

//sumtype:decl
type ttlLinkTarget interface {
	ttlLinkTarget()
}

type ttlTableTarget struct {
	schema string
	name   string
	def    *catalog.Table
}

type ttlSelfTarget struct {
	schema string
	name   string
}

type ttlMissingTarget struct {
	schema string
	name   string
}

func (ttlTableTarget) ttlLinkTarget()   {}
func (ttlSelfTarget) ttlLinkTarget()    {}
func (ttlMissingTarget) ttlLinkTarget() {}

func validTTLTargetNames(target *syntax.ObjectName) (schema, name string, ok bool) {
	if target == nil || target.Name == nil {
		return "", "", false
	}
	sn := schemaNameOf(target)
	tn := target.Name.Name
	if _, err := types.ParseName("schema", sn); err != nil {
		return "", "", false
	}
	if _, err := types.ParseName("table", tn); err != nil {
		return "", "", false
	}
	return sn, tn, true
}

func recordCreateTableTTLSelects(out *stmtOutput, uses catalog.Reader, s *syntax.CreateTable) error {
	var exprs []syntax.Expr
	if ttl, ok := s.RowTTL.Get(); ok {
		exprs = append(exprs, ttl.Expr)
	}
	if len(exprs) == 0 {
		return nil
	}
	defs := make(map[string]*syntax.LinkDef, len(s.Links))
	for _, ld := range s.Links {
		if ld != nil && ld.Name != nil && ld.Target != nil {
			defs[ld.Name.Name] = ld
		}
	}
	resolve := func(name string) (ttlLinkTarget, bool, error) {
		ld, ok := defs[name]
		if !ok || ld.Target.Name == nil {
			return nil, false, nil
		}
		if schemaNameOf(ld.Target) == catalog.SystemName {
			return nil, false, nil
		}
		if s.Name != nil && s.Name.Name != nil && sameName(ld.Target, s.Name) {
			sn, tn, valid := validTTLTargetNames(ld.Target)
			if !valid {
				return nil, false, nil
			}
			return ttlSelfTarget{schema: sn, name: tn}, true, nil
		}
		def, schema, err := table(ld.Target, uses)
		if err != nil {
			if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.ObjectNotFound {
				sn, tn, valid := validTTLTargetNames(ld.Target)
				if !valid {
					return nil, false, nil
				}
				return ttlMissingTarget{schema: sn, name: tn}, true, nil
			}
			return nil, false, err
		}
		if def == nil {
			return nil, false, dberr.Internal(errors.New("catalog table lookup returned nil table definition"))
		}
		return ttlTableTarget{schema: schema, name: ld.Target.Name.Name, def: def}, true, nil
	}
	schemaName := schemaNameOf(s.Name)
	tableName := ""
	if s.Name != nil && s.Name.Name != nil {
		tableName = s.Name.Name.Name
	}
	return recordTTLLinkSelects(out, uses, schemaName, tableName, resolve, exprs)
}

func recordAlterTableTTLSelects(out *stmtOutput, uses catalog.Reader, t *catalog.Table, schemaName, tableName string, exprs ...syntax.Expr) error {
	if t == nil {
		return nil
	}
	resolve := func(name string) (ttlLinkTarget, bool, error) {
		lnk, ok := t.LinkByName(name)
		if !ok || lnk.Stage != catalog.StagePublic {
			return nil, false, nil
		}
		tgt, err := resolveTTLLinkTarget(uses, &lnk)
		if err != nil {
			return nil, false, err
		}
		return tgt, true, nil
	}
	return recordTTLLinkSelects(out, uses, schemaName, tableName, resolve, exprs)
}

func resolveTTLLinkTarget(uses catalog.Reader, lnk *catalog.Link) (ttlLinkTarget, error) {
	d, found, err := uses.Descriptor(lnk.TargetTable)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok || def == nil {
		return nil, dberr.Internal(fmt.Errorf("the target table %d of link %s has no descriptor", lnk.TargetTable, lnk.Name))
	}
	return ttlTableTarget{schema: lnk.TargetSchema, name: lnk.TargetName, def: def}, nil
}

func recordTTLLinkSelects(out *stmtOutput, uses catalog.Reader, schemaName, tableName string, firstLink func(string) (ttlLinkTarget, bool, error), exprs []syntax.Expr) error {
	var firstErr error
	setErr := func(err error) {
		if firstErr == nil && err != nil {
			firstErr = err
		}
	}
	followStep := func(cur ttlLinkTarget, seg *syntax.Ident, prefix []dberr.Ident) (ttlLinkTarget, []dberr.Ident, bool) {
		var (
			tgt   ttlLinkTarget
			found bool
			err   error
		)
		switch c := cur.(type) {
		case ttlSelfTarget:
			tgt, found, err = firstLink(seg.Name)
		case ttlTableTarget:
			lnk, ok := c.def.LinkByName(seg.Name)
			if !ok || lnk.Stage != catalog.StagePublic {
				return nil, nil, false
			}
			tgt, err = resolveTTLLinkTarget(uses, &lnk)
			if err == nil {
				found = true
			}
		case ttlMissingTarget:
			return nil, nil, false
		default:
			setErr(dberr.Internal(fmt.Errorf("unexpected TTL link cursor type %T", cur)))
			return nil, nil, false
		}
		if err != nil {
			setErr(err)
			return nil, nil, false
		}
		if !found {
			return nil, nil, false
		}
		var (
			schema  string
			name    string
			next    ttlLinkTarget
			canStep bool
		)
		switch t := tgt.(type) {
		case ttlTableTarget:
			schema, name, next, canStep = t.schema, t.name, t, true
		case ttlSelfTarget:
			schema, name, next, canStep = t.schema, t.name, t, true
		case ttlMissingTarget:
			schema, name, next, canStep = t.schema, t.name, nil, false
		default:
			setErr(dberr.Internal(fmt.Errorf("unexpected TTL link target type %T", tgt)))
			return nil, nil, false
		}
		nextPath := append(slices.Clip(prefix), dberr.IdentOf(seg))
		lp, err := authz.NewLinkPath(nextPath...)
		if err != nil {
			setErr(dberr.Internal(err))
			return nil, nil, false
		}
		setErr(out.recordTablePrivWithPath(authz.PrivSelect, schema, name, opt.Some(lp)))
		if !canStep {
			return nil, nil, false
		}
		return next, nextPath, true
	}
	var walkProject func(cur ttlLinkTarget, prefix []dberr.Ident, items []*syntax.ProjectItem)
	walkProject = func(cur ttlLinkTarget, prefix []dberr.Ident, items []*syntax.ProjectItem) {
		for _, it := range items {
			if it == nil || firstErr != nil {
				return
			}
			nextCur, nextPrefix := cur, prefix
			active := true
			for _, part := range it.Parts {
				nextCur, nextPrefix, active = followStep(nextCur, part, nextPrefix)
				if !active {
					break
				}
			}
			if active && len(it.Items) > 0 {
				walkProject(nextCur, nextPrefix, it.Items)
			}
		}
	}
	resolveParts := func(parts []*syntax.Ident) (ttlLinkTarget, []dberr.Ident, bool) {
		idx := 0
		var prefix []dberr.Ident
		switch {
		case len(parts) > 2 && parts[0].Name == schemaName && parts[1].Name == tableName:
			prefix = []dberr.Ident{dberr.IdentOf(parts[0]), dberr.IdentOf(parts[1])}
			idx = 2
		case len(parts) > 1 && parts[0].Name == tableName:
			prefix = []dberr.Ident{dberr.IdentOf(parts[0])}
			idx = 1
		}
		if idx >= len(parts) {
			return nil, nil, false
		}
		var cur ttlLinkTarget = ttlSelfTarget{schema: schemaName, name: tableName}
		for ; idx < len(parts); idx++ {
			var ok bool
			cur, prefix, ok = followStep(cur, parts[idx], prefix)
			if !ok {
				return nil, nil, false
			}
		}
		return cur, prefix, true
	}
	var walkExpr func(syntax.Expr)
	walkExpr = func(expr syntax.Expr) {
		if expr == nil || firstErr != nil {
			return
		}
		syntax.Walk(expr, func(n syntax.Node) syntax.WalkAction {
			if firstErr != nil {
				return syntax.WalkStop
			}
			switch x := n.(type) {
			case *syntax.Fold:
				if ref, ok := x.First.(*syntax.ColumnRef); ok {
					cur, prefix, active := resolveParts(ref.Parts)
					for _, st := range x.Steps {
						if firstErr != nil {
							return syntax.WalkStop
						}
						switch st.Op {
						case syntax.OpField:
							if active && st.Name != nil {
								cur, prefix, active = followStep(cur, st.Name, prefix)
							}
						case syntax.OpProject:
							if active {
								walkProject(cur, prefix, st.Project)
							}
							active = false
						case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
							syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
							syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
							walkExpr(st.Y)
							active = false
						}
					}
					return syntax.WalkSkip
				}
			case *syntax.ColumnRef:
				resolveParts(x.Parts)
				return syntax.WalkSkip
			}
			return syntax.WalkContinue
		})
	}
	for _, expr := range exprs {
		walkExpr(expr)
	}
	return firstErr
}

// IsLifecycleStatement reports whether kind is FENCE TENANT, UNFENCE TENANT,
// or PURGE TENANT. A lifecycle-only DataTxCap may execute only these kinds.
func IsLifecycleStatement(kind statements.Kind) bool {
	return kind == statements.FenceTenant || kind == statements.UnfenceTenant || kind == statements.PurgeTenant
}
