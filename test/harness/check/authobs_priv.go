package check

import (
	"bytes"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type stmtPrivMode uint8

const (
	stmtPrivModelled stmtPrivMode = iota
	stmtPrivUnmodelled
)

var statementPrivModes = statements.NewTable(statements.Cases[stmtPrivMode]{
	Select:                 stmtPrivModelled,
	Explain:                stmtPrivModelled,
	Insert:                 stmtPrivModelled,
	Update:                 stmtPrivModelled,
	Delete:                 stmtPrivModelled,
	TruncateTable:          stmtPrivModelled,
	SetAutoIncrement:       stmtPrivUnmodelled,
	Emit:                   stmtPrivModelled,
	Cancel:                 stmtPrivUnmodelled,
	Ack:                    stmtPrivUnmodelled,
	Nak:                    stmtPrivUnmodelled,
	Defer:                  stmtPrivUnmodelled,
	Term:                   stmtPrivUnmodelled,
	InsertIntoDeadLetters:  stmtPrivUnmodelled,
	RedriveFromDeadLetters: stmtPrivUnmodelled,
	DeleteFromDeadLetters:  stmtPrivUnmodelled,
	SeekConsumer:           stmtPrivUnmodelled,
	TruncateStream:         stmtPrivUnmodelled,
	TruncateQueue:          stmtPrivUnmodelled,
	TriggerSchedule:        stmtPrivUnmodelled,
	PurgeTenant:            stmtPrivUnmodelled,
	FenceTenant:            stmtPrivUnmodelled,
	UnfenceTenant:          stmtPrivUnmodelled,
	CreateSchema:           stmtPrivModelled,
	DropSchema:             stmtPrivModelled,
	CreateType:             stmtPrivModelled,
	DropType:               stmtPrivModelled,
	CreateTable:            stmtPrivModelled,
	AlterTable:             stmtPrivModelled,
	DropTable:              stmtPrivModelled,
	CreateStream:           stmtPrivModelled,
	AlterStream:            stmtPrivModelled,
	DropStream:             stmtPrivModelled,
	CreateQueue:            stmtPrivModelled,
	AlterQueue:             stmtPrivModelled,
	DropQueue:              stmtPrivModelled,
	CreateConsumer:         stmtPrivModelled,
	AlterConsumer:          stmtPrivModelled,
	DropConsumer:           stmtPrivModelled,
	CreateSchedule:         stmtPrivModelled,
	AlterSchedule:          stmtPrivModelled,
	DropSchedule:           stmtPrivModelled,
	CreateRole:             stmtPrivModelled,
	DropRole:               stmtPrivModelled,
	Grant:                  stmtPrivModelled,
	Revoke:                 stmtPrivModelled,
	CreateToken:            stmtPrivModelled,
	AlterToken:             stmtPrivModelled,
	DropToken:              stmtPrivModelled,
	CreateTokenIssuer:      stmtPrivModelled,
	AlterTokenIssuer:       stmtPrivModelled,
	DropTokenIssuer:        stmtPrivModelled,
	StartJob:               stmtPrivUnmodelled,
	PauseJob:               stmtPrivUnmodelled,
	ResumeJob:              stmtPrivUnmodelled,
	KillJob:                stmtPrivUnmodelled,
	PauseConsumer:          stmtPrivUnmodelled,
	ResumeConsumer:         stmtPrivUnmodelled,
	PauseQueue:             stmtPrivUnmodelled,
	ResumeQueue:            stmtPrivUnmodelled,
	PauseSchedule:          stmtPrivUnmodelled,
	ResumeSchedule:         stmtPrivUnmodelled,
	PauseOutbox:            stmtPrivUnmodelled,
	ResumeOutbox:           stmtPrivUnmodelled,
	PauseBackground:        stmtPrivUnmodelled,
	ResumeBackground:       stmtPrivUnmodelled,
	DropOutbox:             stmtPrivUnmodelled,
	KillQuery:              stmtPrivUnmodelled,
	KillWatch:              stmtPrivUnmodelled,
	AlterCluster:           stmtPrivUnmodelled,
	Begin:                  stmtPrivUnmodelled,
	Commit:                 stmtPrivUnmodelled,
	Rollback:               stmtPrivUnmodelled,
	ExtendOn:               stmtPrivUnmodelled,
})

func combinePriv(a, b checkcore.PrivilegeOutcome) checkcore.PrivilegeOutcome {
	if a == checkcore.PrivilegeDenied || b == checkcore.PrivilegeDenied {
		return checkcore.PrivilegeDenied
	}
	if a == checkcore.PrivilegeNotModelled || b == checkcore.PrivilegeNotModelled {
		return checkcore.PrivilegeNotModelled
	}
	return checkcore.PrivilegeAllowed
}

func privilegeOutcome(sn authObsSnapshot, roles []authz.RoleName, allStmts [][]syntax.Statement, i int, op history.Op, layout sqlmodel.TenantLayout, bound opt.Val[history.TenantRef]) checkcore.PrivilegeOutcome {
	if i >= len(allStmts) || len(allStmts[i]) == 0 {
		return checkcore.PrivilegeNotModelled
	}
	hasAdmin := slices.Contains(roles, authz.RoleAdmin())
	out := checkcore.PrivilegeAllowed
	if op.Request != nil {
		if bt, isBound := bound.Get(); isBound {
			if !checkcore.BoundTenantMatches(layout, bt, op.Request.Tenant) {
				return checkcore.PrivilegeDenied
			}
		} else if !hasAdmin {
			if tnRef, hasTn := op.Request.Tenant.Get(); hasTn && tnRef != "" {
				typeID := layout.TypeOf(tnRef)
				if typeID == 0 || !sn.snap.HasPrivilege(roles, authz.RequiredPrivilege{
					Privilege: authz.PrivAnyTenant,
					Target:    authz.TenantTypeTarget(typeID),
				}) {
					out = combinePriv(out, checkcore.PrivilegeNotModelled)
				}
			}
		}
	}
	for _, st := range allStmts[i] {
		out = combinePriv(out, stmtPriv(sn, roles, hasAdmin, st))
		if out == checkcore.PrivilegeDenied {
			return checkcore.PrivilegeDenied
		}
	}
	return out
}

func stmtPriv(sn authObsSnapshot, roles []authz.RoleName, hasAdmin bool, st syntax.Statement) checkcore.PrivilegeOutcome {
	if st == nil {
		return checkcore.PrivilegeNotModelled
	}
	if statementPrivModes.Get(st.Kind()) == stmtPrivUnmodelled {
		return checkcore.PrivilegeNotModelled
	}
	snap := sn.snap
	switch s := st.(type) {
	case *syntax.Explain:
		return stmtPriv(sn, roles, hasAdmin, s.Statement)
	case *syntax.Query:
		if len(s.With) > 0 {
			return checkcore.PrivilegeNotModelled
		}
		if s.CrossTenant {
			return crossTenantQueryOutcome(roles, s)
		}
		if len(s.Selects) == 1 {
			sel := s.Selects[0]
			tblName, tblAlias, unmodelled := selectSource(sel)
			if unmodelled {
				return checkcore.PrivilegeNotModelled
			}
			if sel != nil && selectItemsHaveUnmodelledStar(sel.Items, tblName, tblAlias) {
				return checkcore.PrivilegeNotModelled
			}
			if tblName == nil {
				if stmtHasUnmodelled(s, s, nil, refScope{table: tblName, alias: tblAlias, checkRefs: true}) {
					return checkcore.PrivilegeNotModelled
				}
				return checkcore.PrivilegeAllowed
			}
			linkOut := queryLinkPrivOutcome(sn, roles, s, tblName, tblAlias)
			if linkOut == checkcore.PrivilegeDenied {
				return checkcore.PrivilegeDenied
			}
			return combinePriv(selectTargetOutcome(sn, roles, tblName), linkOut)
		}
		tail := *s
		tail.Selects = nil
		if stmtHasUnmodelled(&tail, &tail, nil, refScope{checkRefs: true}) {
			return checkcore.PrivilegeNotModelled
		}
		out := checkcore.PrivilegeAllowed
		for _, sel := range s.Selects {
			tblName, tblAlias, unmodelled := selectSource(sel)
			if unmodelled {
				return checkcore.PrivilegeNotModelled
			}
			if sel != nil {
				branch := &syntax.Query{Selects: []*syntax.Select{sel}}
				if stmtHasUnmodelled(branch, branch, nil, refScope{table: tblName, alias: tblAlias, checkRefs: true}) ||
					selectItemsHaveUnmodelledStar(sel.Items, tblName, tblAlias) {
					return checkcore.PrivilegeNotModelled
				}
			}
			if tblName != nil {
				out = combinePriv(out, selectTargetOutcome(sn, roles, tblName))
			}
		}
		return out
	case *syntax.Insert:
		if s.DeadLetters != nil {
			return checkcore.PrivilegeNotModelled
		}
		base := *s
		base.OnConflict = nil
		if stmtHasUnmodelled(&base, nil, s.Query, refScope{table: s.Table, checkRefs: true}) ||
			selectItemsHaveUnmodelledStar(s.Returning, s.Table, nil) {
			return checkcore.PrivilegeNotModelled
		}
		if s.OnConflict != nil {
			conflict := &syntax.Insert{Table: s.Table, OnConflict: s.OnConflict}
			if stmtHasUnmodelled(conflict, nil, nil, refScope{table: s.Table, allowExcluded: !s.OnConflict.DoNothing, checkRefs: true}) {
				return checkcore.PrivilegeNotModelled
			}
		}
		queryOut := checkcore.PrivilegeAllowed
		if s.Query != nil {
			queryOut = stmtPriv(sn, roles, hasAdmin, s.Query)
			if queryOut == checkcore.PrivilegeNotModelled {
				return checkcore.PrivilegeNotModelled
			}
		}
		out := combinePriv(objectReqOutcome(snap, roles, authz.PrivInsert, authz.TableTarget, s.Table), queryOut)
		if s.OnConflict != nil && !s.OnConflict.DoNothing {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivUpdate, authz.TableTarget, s.Table))
			if selectItemsHaveTableColumnRef(s.Returning, false) || exprHasTableColumnRef(s.OnConflict.Where, true) || assignmentsHaveTableColumnRef(s.OnConflict.Set, true) {
				out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSelect, authz.TableTarget, s.Table))
			}
		}
		return out
	}
	if stmtHasUnmodelled(st, nil, nil, statementRefScope(st)) {
		return checkcore.PrivilegeNotModelled
	}
	switch s := st.(type) {
	case *syntax.Update:
		if selectItemsHaveUnmodelledStar(s.Returning, s.Table, s.Alias) {
			return checkcore.PrivilegeNotModelled
		}
		out := objectReqOutcome(snap, roles, authz.PrivUpdate, authz.TableTarget, s.Table)
		if exprHasTableColumnRef(s.Where, false) || assignmentsHaveTableColumnRef(s.Set, false) || orderHasColumnRef(s.OrderBy, s.OrderSwitch) || selectItemsHaveTableColumnRef(s.Returning, false) {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSelect, authz.TableTarget, s.Table))
		}
		return out
	case *syntax.Delete:
		if s.DeadLetters != nil || selectItemsHaveUnmodelledStar(s.Returning, s.Table, s.Alias) {
			return checkcore.PrivilegeNotModelled
		}
		out := objectReqOutcome(snap, roles, authz.PrivDelete, authz.TableTarget, s.Table)
		if exprHasTableColumnRef(s.Where, false) || orderHasColumnRef(s.OrderBy, s.OrderSwitch) || selectItemsHaveTableColumnRef(s.Returning, false) {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSelect, authz.TableTarget, s.Table))
		}
		return out
	case *syntax.TruncateTable:
		return objectReqOutcome(snap, roles, authz.PrivTruncate, authz.TableTarget, s.Table)
	case *syntax.Emit:
		if s.From != nil || selectItemsHaveUnmodelledStar(s.Returning, s.Stream, nil) {
			return checkcore.PrivilegeNotModelled
		}
		priv := authz.PrivEmit
		if s.Async {
			priv = authz.PrivEmitAsync
		}
		target, ok := eventTargetIn(sn.events, s.Stream)
		if !ok {
			return checkcore.PrivilegeNotModelled
		}
		return reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: priv, Target: target})
	case *syntax.CreateSchema:
		return reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: authz.PrivCreateSchema, Target: authz.InstanceTarget()})
	case *syntax.DropSchema:
		if s.Name == nil {
			return checkcore.PrivilegeNotModelled
		}
		snName, err := types.ParseName("schema", s.Name.Name)
		if err != nil {
			return checkcore.PrivilegeNotModelled
		}
		out := reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: authz.PrivDrop, Target: authz.SchemaTarget(snName)})
		if s.Cascade {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateTable:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if len(s.Links) > 0 || createTableHasTTL(s) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateType:
		return schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.CreateStream:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if len(s.Links) > 0 {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateQueue:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if len(s.Links) > 0 {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.CreateConsumer:
		out := schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
		if s.Stream != nil {
			out = combinePriv(out, objectReqOutcome(snap, roles, authz.PrivSubscribe, authz.StreamTarget, s.Stream))
		}
		return out
	case *syntax.CreateSchedule:
		return schemaReqOutcome(snap, roles, authz.PrivCreate, s.Name)
	case *syntax.AlterTable:
		out := schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
		if s.Action == syntax.AlterAddLink || alterHasTTL(&s.SchemaAlteration) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.AlterStream:
		out := schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
		if s.Alter != nil && (s.Alter.Action == syntax.AlterAddLink || alterHasTTL(s.Alter)) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.AlterQueue:
		out := schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
		if s.Alter != nil && (s.Alter.Action == syntax.AlterAddLink || alterHasTTL(s.Alter)) {
			out = combinePriv(out, checkcore.PrivilegeNotModelled)
		}
		return out
	case *syntax.AlterConsumer:
		return schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
	case *syntax.AlterSchedule:
		return schemaReqOutcome(snap, roles, authz.PrivAlter, s.Name)
	case *syntax.DropTable:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropType:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropStream:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropQueue:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropConsumer:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.DropSchedule:
		return dropSchemaOutcome(snap, roles, s.Name, s.Cascade)
	case *syntax.CreateRole, *syntax.DropRole, *syntax.Grant, *syntax.Revoke,
		*syntax.CreateToken, *syntax.AlterToken, *syntax.DropToken,
		*syntax.CreateTokenIssuer, *syntax.AlterTokenIssuer, *syntax.DropTokenIssuer:
		if hasAdmin {
			return checkcore.PrivilegeAllowed
		}
		return checkcore.PrivilegeDenied
	default:
		return checkcore.PrivilegeNotModelled
	}
}

func reqOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, req authz.RequiredPrivilege) checkcore.PrivilegeOutcome {
	if snap.HasPrivilege(roles, req) {
		return checkcore.PrivilegeAllowed
	}
	return checkcore.PrivilegeDenied
}

func objectReq(priv authz.Privilege, target func(schema, name types.ValidName) authz.PrivilegeTarget, obj *syntax.ObjectName) (authz.RequiredPrivilege, bool) {
	if obj == nil || obj.Name == nil {
		return authz.RequiredPrivilege{}, false
	}
	schema := catalog.PublicName
	if obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err1 := types.ParseName("schema", schema)
	on, err2 := types.ParseName("object", obj.Name.Name)
	if err1 != nil || err2 != nil {
		return authz.RequiredPrivilege{}, false
	}
	return authz.RequiredPrivilege{Privilege: priv, Target: target(sn, on)}, true
}

func objectReqOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, priv authz.Privilege, target func(schema, name types.ValidName) authz.PrivilegeTarget, obj *syntax.ObjectName) checkcore.PrivilegeOutcome {
	req, ok := objectReq(priv, target, obj)
	if !ok {
		return checkcore.PrivilegeNotModelled
	}
	return reqOutcome(snap, roles, req)
}

func schemaReqOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, priv authz.Privilege, obj *syntax.ObjectName) checkcore.PrivilegeOutcome {
	schema := catalog.PublicName
	if obj != nil && obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return checkcore.PrivilegeNotModelled
	}
	return reqOutcome(snap, roles, authz.RequiredPrivilege{Privilege: priv, Target: authz.SchemaTarget(sn)})
}

func dropSchemaOutcome(snap catalog.AuthSnapshot, roles []authz.RoleName, obj *syntax.ObjectName, cascade bool) checkcore.PrivilegeOutcome {
	out := schemaReqOutcome(snap, roles, authz.PrivDrop, obj)
	if cascade {
		out = combinePriv(out, checkcore.PrivilegeNotModelled)
	}
	return out
}

func schemaNameOf(kv map[string][]byte, id catalog.ObjectID) (string, bool, error) {
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		kb := []byte(k)
		if !bytes.HasPrefix(kb, keys.Name.Tag()) {
			continue
		}
		nsID, name, err := catalog.DecodeNameKey(kb)
		if err != nil || nsID != catalog.NoNamespace {
			continue
		}
		nt, err := catalog.DecodeNameTarget(kv[k])
		if err != nil {
			continue
		}
		if nt.Kind == catalog.KindNamespace && nt.ID == id {
			return name, true, nil
		}
	}
	return "", false, nil
}

func eventTargetIn(events []eventTargetEntry, obj *syntax.ObjectName) (authz.PrivilegeTarget, bool) {
	if obj == nil || obj.Name == nil {
		return authz.PrivilegeTarget{}, false
	}
	schema := catalog.PublicName
	if obj.Schema != nil {
		schema = obj.Schema.Name
	}
	sn, err1 := types.ParseName("schema", schema)
	on, err2 := types.ParseName("object", obj.Name.Name)
	if err1 != nil || err2 != nil {
		return authz.PrivilegeTarget{}, false
	}
	for _, ev := range events {
		if ev.schema == schema && ev.name == obj.Name.Name {
			if ev.isQueue {
				return authz.QueueTarget(sn, on), true
			}
			return authz.StreamTarget(sn, on), true
		}
	}
	return authz.PrivilegeTarget{}, false
}

func createTableHasTTL(s *syntax.CreateTable) bool {
	if len(s.InTupleTTLs) > 0 {
		return true
	}
	for _, c := range s.Columns {
		if c != nil && (c.TTL != nil || c.TTLSet != nil) {
			return true
		}
	}
	return false
}

func alterHasTTL(a *syntax.SchemaAlteration) bool {
	if a == nil {
		return false
	}
	switch a.Action {
	case syntax.AlterSetTTL, syntax.AlterSetColumnTTL:
		return true
	case syntax.AlterAddColumn:
		return a.ColumnDef != nil && (a.ColumnDef.TTL != nil || a.ColumnDef.TTLSet != nil)
	case syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType,
		syntax.AlterDropExpression, syntax.AlterAddField, syntax.AlterRenameField,
		syntax.AlterDropField, syntax.AlterDropColumnTTL, syntax.AlterAddIndex,
		syntax.AlterDropIndex, syntax.AlterRebuildIndex, syntax.AlterAddConstraint,
		syntax.AlterDropConstraint, syntax.AlterRebuildConstraint, syntax.AlterDropTTL,
		syntax.AlterAddLink, syntax.AlterDropLink,
		syntax.AlterAddOnDelete, syntax.AlterDropOnDelete:
		return false
	}
	return false
}

type refScope struct {
	table         *syntax.ObjectName
	alias         *syntax.Ident
	allowExcluded bool
	checkRefs     bool
}

func statementRefScope(st syntax.Statement) refScope {
	switch s := st.(type) {
	case *syntax.Update:
		return refScope{table: s.Table, alias: s.Alias, checkRefs: true}
	case *syntax.Delete:
		return refScope{table: s.Table, alias: s.Alias, checkRefs: true}
	case *syntax.Emit:
		return refScope{table: s.Stream, checkRefs: true}
	default:
		return refScope{checkRefs: true}
	}
}

func selectSource(sel *syntax.Select) (tblName *syntax.ObjectName, tblAlias *syntax.Ident, unmodelled bool) {
	if sel == nil || sel.From == nil {
		return nil, nil, false
	}
	if sel.From.Unnest != nil {
		return nil, nil, true
	}
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name == nil || tn.Name.Name == nil {
		return nil, nil, true
	}
	if tn.Name.Schema != nil && tn.Name.Schema.Name == catalog.SystemName {
		return nil, nil, true
	}
	return tn.Name, tn.Alias, false
}

func crossTenantQueryOutcome(roles []authz.RoleName, q *syntax.Query) checkcore.PrivilegeOutcome {
	if len(q.Selects) != 1 || q.Selects[0] == nil || q.Selects[0].From == nil || q.Selects[0].From.Unnest != nil {
		return checkcore.PrivilegeNotModelled
	}
	sel := q.Selects[0]
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name == nil || tn.Name.Schema == nil || tn.Name.Schema.Name != catalog.SystemName || tn.Name.Name == nil {
		return checkcore.PrivilegeNotModelled
	}
	if stmtHasUnmodelled(q, q, nil, refScope{table: tn.Name, alias: tn.Alias, checkRefs: true}) {
		return checkcore.PrivilegeNotModelled
	}
	v, found := systemviews.Lookup(tn.Name.Name.Name)
	if !found || !catalog.SystemViewSpecOf(v).Allows(catalog.ModeCrossTenant) {
		return checkcore.PrivilegeNotModelled
	}
	if slices.Contains(roles, authz.RoleMonitor()) || slices.Contains(roles, authz.RoleAdmin()) {
		return checkcore.PrivilegeAllowed
	}
	return checkcore.PrivilegeDenied
}

func tableInfoKey(name *syntax.ObjectName) (string, bool) {
	if name == nil || name.Name == nil {
		return "", false
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	return schema + "." + name.Name.Name, true
}

func queryLinkPrivOutcome(sn authObsSnapshot, roles []authz.RoleName, q *syntax.Query, tblName *syntax.ObjectName, tblAlias *syntax.Ident) checkcore.PrivilegeOutcome {
	baseKey, hasKey := tableInfoKey(tblName)
	out := checkcore.PrivilegeAllowed
	stepParts := func(parts []*syntax.Ident, trailing []string) checkcore.PrivilegeOutcome {
		if !hasKey || len(sn.tables) == 0 {
			return checkcore.PrivilegeNotModelled
		}
		cur, found := lookupTableAuth(sn.tables, baseKey)
		if !found {
			return checkcore.PrivilegeNotModelled
		}
		idx := 0
		switch {
		case len(parts) >= 2 && tblAlias != nil && parts[0].Name == tblAlias.Name:
			idx = 1
		case len(parts) >= 3 && tblAlias == nil && tblName.Name != nil && parts[1].Name == tblName.Name.Name:
			wantSchema := catalog.PublicName
			if tblName.Schema != nil {
				wantSchema = tblName.Schema.Name
			}
			if parts[0].Name != wantSchema {
				return checkcore.PrivilegeNotModelled
			}
			idx = 2
		case len(parts) >= 2 && tblAlias == nil && tblName.Name != nil && parts[0].Name == tblName.Name.Name:
			idx = 1
		}
		segs := make([]string, 0, len(parts)-idx+len(trailing))
		for _, p := range parts[idx:] {
			segs = append(segs, p.Name)
		}
		segs = append(segs, trailing...)
		if len(segs) == 0 {
			return checkcore.PrivilegeNotModelled
		}
		res := checkcore.PrivilegeAllowed
		for i, seg := range segs {
			if lnk, isLink := cur.linkByName(seg); isLink {
				tSchema := lnk.TargetSchema
				if tSchema == "" {
					tSchema = catalog.PublicName
				}
				sv, err1 := types.ParseName("schema", tSchema)
				tv, err2 := types.ParseName("table", lnk.TargetName)
				if err1 != nil || err2 != nil {
					return checkcore.PrivilegeNotModelled
				}
				res = combinePriv(res, reqOutcome(sn.snap, roles, authz.RequiredPrivilege{
					Privilege: authz.PrivSelect,
					Target:    authz.TableTarget(sv, tv),
				}))
				if res == checkcore.PrivilegeDenied {
					return checkcore.PrivilegeDenied
				}
				next, ok := lookupTableAuth(sn.tables, tSchema+"."+lnk.TargetName)
				if !ok {
					if i < len(segs)-1 {
						return checkcore.PrivilegeNotModelled
					}
					return res
				}
				cur = next
				continue
			}
			if cur.hasColumn(seg) && i == len(segs)-1 {
				return res
			}
			return checkcore.PrivilegeNotModelled
		}
		return res
	}
	syntax.Walk(q, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			if x != q {
				out = combinePriv(out, checkcore.PrivilegeNotModelled)
				return syntax.WalkSkip
			}
		case *syntax.Fold:
			ref, ok := x.First.(*syntax.ColumnRef)
			if !ok {
				if isUnmodelledFold(x) {
					out = combinePriv(out, checkcore.PrivilegeNotModelled)
				}
				return syntax.WalkContinue
			}
			var fields []string
			hasOther := false
			for _, st := range x.Steps {
				switch st.Op {
				case syntax.OpField:
					if st.Name == nil || hasOther {
						out = combinePriv(out, checkcore.PrivilegeNotModelled)
						return syntax.WalkSkip
					}
					fields = append(fields, st.Name.Name)
				case syntax.OpProject:
					out = combinePriv(out, checkcore.PrivilegeNotModelled)
					return syntax.WalkSkip
				case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
					syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
					syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
					hasOther = true
				default:
					out = combinePriv(out, checkcore.PrivilegeNotModelled)
					return syntax.WalkSkip
				}
			}
			if len(fields) > 0 {
				out = combinePriv(out, stepParts(ref.Parts, fields))
				if hasOther {
					return syntax.WalkContinue
				}
				return syntax.WalkSkip
			}
		case *syntax.ColumnRef:
			if len(x.Parts) >= 3 {
				out = combinePriv(out, stepParts(x.Parts, nil))
				return syntax.WalkSkip
			}
			if !refQualifierAllowed(x.Parts, tblName, tblAlias, false) {
				out = combinePriv(out, checkcore.PrivilegeNotModelled)
				return syntax.WalkSkip
			}
		}
		return syntax.WalkContinue
	})
	return out
}

func selectTargetOutcome(sn authObsSnapshot, roles []authz.RoleName, tblName *syntax.ObjectName) checkcore.PrivilegeOutcome {
	if evTarget, isEv := eventTargetIn(sn.events, tblName); isEv {
		return reqOutcome(sn.snap, roles, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: evTarget})
	}
	return objectReqOutcome(sn.snap, roles, authz.PrivSelect, authz.TableTarget, tblName)
}

func isUnmodelledFold(f *syntax.Fold) bool {
	for _, step := range f.Steps {
		if step.Op == syntax.OpField || step.Op == syntax.OpProject {
			return true
		}
	}
	return false
}

// stmtHasUnmodelled walks the entire statement once before object checks.
// Any nested Query (other than selfQuery or allowedSubquery), any field or
// projection operator, or (when scope.checkRefs is true) any ColumnRef
// outside scope makes the statement unmodelled without maintaining per-field
// lists.
func stmtHasUnmodelled(st syntax.Statement, selfQuery, allowedSubquery *syntax.Query, scope refScope) bool {
	found := false
	syntax.Walk(st, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			if x == selfQuery {
				return syntax.WalkContinue
			}
			if x == allowedSubquery {
				return syntax.WalkSkip
			}
			found = true
			return syntax.WalkStop
		case *syntax.Fold:
			if isUnmodelledFold(x) {
				found = true
				return syntax.WalkStop
			}
		case *syntax.ColumnRef:
			if scope.checkRefs && !refQualifierAllowed(x.Parts, scope.table, scope.alias, scope.allowExcluded) {
				found = true
				return syntax.WalkStop
			}
		}
		return syntax.WalkContinue
	})
	return found
}

func exprHasTableColumnRef(e syntax.Expr, allowExcluded bool) bool {
	if e == nil {
		return false
	}
	found := false
	syntax.Walk(e, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			return syntax.WalkSkip
		case *syntax.ColumnRef:
			if allowExcluded && len(x.Parts) == 2 && x.Parts[0].Name == "excluded" {
				return syntax.WalkContinue
			}
			found = true
			return syntax.WalkStop
		}
		return syntax.WalkContinue
	})
	return found
}

func selectItemsHaveTableColumnRef(items []*syntax.SelectItem, allowExcluded bool) bool {
	for _, it := range items {
		if it == nil {
			continue
		}
		if it.Star || exprHasTableColumnRef(it.Expr, allowExcluded) {
			return true
		}
	}
	return false
}

func selectItemsHaveUnmodelledStar(items []*syntax.SelectItem, table *syntax.ObjectName, alias *syntax.Ident) bool {
	for _, it := range items {
		if it != nil && it.Star && it.Table != nil && !starTableAllowed(it.Table, table, alias) {
			return true
		}
	}
	return false
}

func refQualifierAllowed(parts []*syntax.Ident, table *syntax.ObjectName, alias *syntax.Ident, allowExcluded bool) bool {
	switch len(parts) {
	case 1:
		return true
	case 2:
		first := parts[0].Name
		if allowExcluded && first == "excluded" {
			return true
		}
		if alias != nil {
			return first == alias.Name
		}
		return table != nil && table.Name != nil && first == table.Name.Name
	default:
		return false
	}
}

func starTableAllowed(starTbl, table *syntax.ObjectName, alias *syntax.Ident) bool {
	if starTbl == nil || starTbl.Name == nil {
		return false
	}
	if alias != nil {
		return starTbl.Schema == nil && starTbl.Name.Name == alias.Name
	}
	if table == nil || table.Name == nil || starTbl.Name.Name != table.Name.Name {
		return false
	}
	if starTbl.Schema == nil {
		return true
	}
	tblSchema := catalog.PublicName
	if table.Schema != nil {
		tblSchema = table.Schema.Name
	}
	return starTbl.Schema.Name == tblSchema
}

func assignmentsHaveTableColumnRef(as []*syntax.Assignment, allowExcluded bool) bool {
	for _, a := range as {
		if a != nil && exprHasTableColumnRef(a.Value, allowExcluded) {
			return true
		}
	}
	return false
}

func orderHasColumnRef(items []*syntax.OrderItem, sw *syntax.OrderSwitch) bool {
	for _, it := range items {
		if it != nil && exprHasTableColumnRef(it.Expr, false) {
			return true
		}
	}
	if sw == nil {
		return false
	}
	if exprHasTableColumnRef(sw.Param, false) || exprHasTableColumnRef(sw.Default, false) {
		return true
	}
	for _, br := range sw.Branches {
		if br != nil && (exprHasTableColumnRef(br.Label, false) || orderHasColumnRef(br.OrderBy, nil)) {
			return true
		}
	}
	return false
}
