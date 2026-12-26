package ddl

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

var errFoundName = errors.New("found object name")

func resolveObjectName(tx Txn, wantKind catalog.ObjectKind, wantID catalog.ObjectID) (string, bool, error) {
	type nsEntry struct {
		id   catalog.ObjectID
		name string
	}
	var namespaces []nsEntry
	nsSpan := catalog.NameSpan(catalog.NoNamespace)
	if err := tx.Scan(nil, nsSpan.Start, nsSpan.End, func(key, value []byte) error {
		_, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return err
		}
		target, err := catalog.DecodeNameTarget(value)
		if err != nil {
			return err
		}
		if target.Kind == catalog.KindNamespace {
			namespaces = append(namespaces, nsEntry{id: target.ID, name: name})
		}
		return nil
	}); err != nil {
		return "", false, err
	}
	var full string
	for _, ns := range namespaces {
		span := catalog.NameSpan(ns.id)
		err := tx.Scan(nil, span.Start, span.End, func(key, value []byte) error {
			_, name, err := catalog.DecodeNameKey(key)
			if err != nil {
				return err
			}
			target, err := catalog.DecodeNameTarget(value)
			if err != nil {
				return err
			}
			if target.Kind == wantKind && target.ID == wantID {
				full = ns.name + "." + name
				return errFoundName
			}
			return nil
		})
		if errors.Is(err, errFoundName) {
			return full, true, nil
		}
		if err != nil {
			return "", false, err
		}
	}
	return "", false, nil
}

func putEventHookTarget(tx Txn, d catalog.Descriptor) error {
	descriptor, err := catalog.EncodeDescriptor(d)
	if err != nil {
		return err
	}
	if err := catalog.CheckDefinition(d, dberr.Ident{}, descriptor); err != nil {
		full, found, rerr := resolveObjectName(tx, d.Object().Kind, d.Object().ID)
		if rerr != nil {
			return rerr
		}
		if found {
			return catalog.CheckDefinition(d, qualifiedIdent(full), descriptor)
		}
		return err
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	key := catalog.DescriptorKey(d.Object().ID)
	old, found, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	after := before + int64(len(descriptor))
	if found {
		after -= int64(len(old))
	}
	if err := catalog.CheckGrowth(before, after); err != nil {
		return err
	}
	return tx.Put(key, descriptor)
}

type hookTargetKey struct {
	kind catalog.ObjectKind
	id   catalog.ObjectID
}

func hookTargetKeyOf(h catalog.OnDeleteEmit) (hookTargetKey, error) {
	kind, id, ok := catalog.OnDeleteEmitTargetID(h.Target)
	if !ok {
		return hookTargetKey{}, fmt.Errorf("delete hook %q has unsupported target %T", h.Name, h.Target)
	}
	return hookTargetKey{kind: kind, id: id}, nil
}

func loadHookTarget(tx Txn, key hookTargetKey) (catalog.Descriptor, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(key.id)
	if err != nil {
		return nil, err
	}
	if !found || d.Object().Kind != key.kind {
		return nil, fmt.Errorf("delete hook target %s %d has no descriptor", key.kind, key.id)
	}
	return d, nil
}

func linkDeleteHookTargets(tx Txn, tableID catalog.ObjectID, hooks []catalog.OnDeleteEmit) error {
	if len(hooks) == 0 {
		return nil
	}
	byTarget := map[hookTargetKey][]catalog.IncomingDeleteHook{}
	for _, h := range hooks {
		tk, err := hookTargetKeyOf(h)
		if err != nil {
			return err
		}
		byTarget[tk] = append(byTarget[tk], catalog.IncomingDeleteHook{Table: tableID, Hook: h.ID, Stage: h.Stage})
	}
	for _, tk := range sortedHookTargets(byTarget) {
		cur, err := loadHookTarget(tx, tk)
		if err != nil {
			return err
		}
		changed := false
		for _, in := range byTarget[tk] {
			next, added, err := catalog.AddIncomingDeleteHook(cur, in)
			if err != nil {
				return err
			}
			if added {
				cur, changed = next, true
			}
		}
		if changed {
			if err := putEventHookTarget(tx, cur); err != nil {
				return err
			}
		}
	}
	return nil
}

func unlinkDeleteHookTargets(tx Txn, tableID catalog.ObjectID, hooks []catalog.OnDeleteEmit, droppedTargets func(catalog.ObjectID) bool) error {
	if len(hooks) == 0 {
		return nil
	}
	seen := map[hookTargetKey]struct{}{}
	for _, h := range hooks {
		tk, err := hookTargetKeyOf(h)
		if err != nil {
			return err
		}
		if droppedTargets != nil && droppedTargets(tk.id) {
			continue
		}
		seen[tk] = struct{}{}
	}
	for _, tk := range sortedHookTargetKeys(seen) {
		cur, err := loadHookTarget(tx, tk)
		if err != nil {
			return err
		}
		next, changed := catalog.RemoveIncomingDeleteHooksByTable(cur, tableID)
		if changed {
			if err := putEventHookTarget(tx, next); err != nil {
				return err
			}
		}
	}
	return nil
}

func syncDeleteHookTargets(tx Txn, old, def *catalog.Table) error {
	if len(old.OnDeleteEmits) == 0 && len(def.OnDeleteEmits) == 0 {
		return nil
	}
	type hookEntry struct {
		target hookTargetKey
		hookID ids.DeleteHookID
		stage  catalog.SchemaStage
	}
	oldSet := make(map[hookEntry]bool, len(old.OnDeleteEmits))
	for _, h := range old.OnDeleteEmits {
		tk, err := hookTargetKeyOf(h)
		if err != nil {
			return err
		}
		oldSet[hookEntry{target: tk, hookID: h.ID, stage: h.Stage}] = true
	}
	newSet := make(map[hookEntry]bool, len(def.OnDeleteEmits))
	for _, h := range def.OnDeleteEmits {
		tk, err := hookTargetKeyOf(h)
		if err != nil {
			return err
		}
		newSet[hookEntry{target: tk, hookID: h.ID, stage: h.Stage}] = true
	}
	removes := map[hookTargetKey][]ids.DeleteHookID{}
	for e := range oldSet {
		if !newSet[e] {
			removes[e.target] = append(removes[e.target], e.hookID)
		}
	}
	adds := map[hookTargetKey][]catalog.IncomingDeleteHook{}
	for e := range newSet {
		if !oldSet[e] {
			adds[e.target] = append(adds[e.target], catalog.IncomingDeleteHook{Table: def.ID, Hook: e.hookID, Stage: e.stage})
		}
	}
	if len(removes) == 0 && len(adds) == 0 {
		return nil
	}
	all := map[hookTargetKey]struct{}{}
	for tk := range removes {
		all[tk] = struct{}{}
	}
	for tk := range adds {
		all[tk] = struct{}{}
	}
	for _, tk := range sortedHookTargetKeys(all) {
		cur, err := loadHookTarget(tx, tk)
		if err != nil {
			return err
		}
		changed := false
		for _, hid := range removes[tk] {
			if next, removed := catalog.RemoveIncomingDeleteHook(cur, def.ID, hid); removed {
				cur, changed = next, true
			}
		}
		for _, in := range adds[tk] {
			next, added, err := catalog.AddIncomingDeleteHook(cur, in)
			if err != nil {
				return err
			}
			if added {
				cur, changed = next, true
			}
		}
		if changed {
			if err := putEventHookTarget(tx, cur); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkDropEventDeleteHooks(tx Txn, d catalog.Descriptor, targetFull string, droppedTables func(catalog.ObjectID) bool, what dberr.ConstMsg) error {
	hooks, ok := catalog.IncomingDeleteHooksOf(d)
	if !ok || len(hooks) == 0 {
		return nil
	}
	for _, in := range hooks {
		if droppedTables != nil && droppedTables(in.Table) {
			continue
		}
		ownerFull, found, err := resolveObjectName(tx, catalog.KindTable, in.Table)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("the table %d referenced by an incoming delete hook of %s %s has no catalog name", in.Table, d.Object().Kind, targetFull)
		}
		ownerID := qualifiedIdent(ownerFull)
		return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("%s of the %s %s, which a delete hook of the table %s emits into; drop that delete hook first with ALTER TABLE ... DROP ON DELETE", dberr.Const(what), dberr.IdentOf(d.Object().Kind), qualifiedIdent(targetFull), ownerID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
			dberr.FieldIdent(reasons.MetadataObjectName, ownerID))
	}
	return nil
}

func compareHookTargetKeys(a, b hookTargetKey) int {
	return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.kind, b.kind))
}

func sortedHookTargets(m map[hookTargetKey][]catalog.IncomingDeleteHook) []hookTargetKey {
	out := slices.Collect(maps.Keys(m))
	slices.SortFunc(out, compareHookTargetKeys)
	return out
}

func sortedHookTargetKeys(m map[hookTargetKey]struct{}) []hookTargetKey {
	out := slices.Collect(maps.Keys(m))
	slices.SortFunc(out, compareHookTargetKeys)
	return out
}
