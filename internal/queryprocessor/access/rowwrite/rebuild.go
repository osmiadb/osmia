package rowwrite

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Builder builds the writes of a transaction again with the definitions of
// a newer catalog (or after a non-conflicting backfill write), for
// txn.Tx.BuildAgain. Default returns the value of the DEFAULT of the column c
// of the table def, at the transaction time of the transaction, or NULL when c
// has no DEFAULT: the value of a column that the definition of the commit
// added, in a row that the transaction inserted, as an INSERT after the change
// of the definition writes it. Check evaluates a newly staged CHECK constraint
// against a rebuilt row, AllocRowID allocates a fresh monotonic row ID for a
// SHARED table row that lacks one after HasRowIDs becomes true, and Catalog
// and Scan probe newly staged UNIQUE constraints and ENFORCED links at L1,
// recording every probe into RebuildReads via txn.RowWriter.RecordRebuildRead.
//
// A row of the commit is the last write of the transaction to its key,
// decoded with the definition of the commit: a field of a column that the
// definition does not have is skipped, a field of a Struct takes the field
// with the same ID, and a column that the definition added has the value of
// the rows that were there when it was added. For an update or move of a
// pre-existing row (ch.Origin != nil), any backfilled row ID and any
// physically present non-PUBLIC (DELETE_ONLY or WRITE_ONLY) column field from
// before(ch.Origin) at L1 is merged into the rebuilt row while preserving
// user-written PUBLIC column values. A row that the transaction inserted has
// the DEFAULT of such a column instead. When a column that the definition of
// the commit does not let a row lack is not in a row, Rows fails with
// txn.ErrNewRule: the commit finalized the column, and only a run of the
// transaction with the new definition writes the row.
type Builder struct {
	Default        func(def *catalog.Table, c catalog.Column) (types.Value, error)
	Generated      func(def *catalog.Table, name string, nameIdent dberr.Ident, c catalog.Column, row []types.Value) (types.Value, error)
	GeneratedReads func(def *catalog.Table, name string, c catalog.Column) ([]int, error)
	AllocAuto      func(def *catalog.Table, nameIdent dberr.Ident, c catalog.Column, row []types.Value) (types.Value, error)
	Check          func(def *catalog.Table, name string, nameIdent dberr.Ident, ck catalog.Check, row []types.Value) error
	CheckReads     func(def *catalog.Table, name string, ck catalog.Check) ([]int, error)
	AllocRowID     func(tableID catalog.ObjectID, kt keyspace.Tenant) (ids.RowID, error)
	Catalog        catalog.Reader
	Scan           func(lower, upper []byte, fn func(key, value []byte) error) error
}

var _ txn.Builder = Builder{}

// RowIDCounterMark builds the row_id_counter mark for (tableID, kt).
func RowIDCounterMark(tableID catalog.ObjectID, kt keyspace.Tenant) (commitrequest.Mark, error) {
	key, err := tablekey.RowIdCounterKey(tableID, kt)
	if err != nil {
		return commitrequest.Mark{}, err
	}
	return txn.RowIDCounterMark(key), nil
}

// rebuiltRow is the writer of the rows that Rows builds again: the row
// that a write was in a change, or the error of a defect of the caller.
const rebuiltRow = "a row that the transaction wrote"

func withStepIndex(err error, step opt.Val[int]) error {
	s, ok := step.Get()
	if !ok {
		return err
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() == reasons.Internal {
		return err
	}
	if _, has := e.Value(reasons.MetadataStepIndex); has {
		return err
	}
	return errors.Join(e.With(dberr.FieldInt(reasons.MetadataStepIndex, int64(s))), err)
}

func rebuildNeed(old, def *catalog.Table, name string, nameIdent dberr.Ident, b Builder, forPrev bool) (codec.Need, error) {
	nb := codec.NewNeed(len(def.Columns))
	AddWriteOldColumns(nb, codec.Table{TableRef: catalog.TableRef{Def: def}})
	for pos, c := range def.Columns {
		oldPos, inOld := old.ColumnIndex(c.ID)
		typeChanged := inOld && !old.Columns[oldPos].Type.Identical(c.Type)
		if c.Stage != catalog.StageDeleteOnly && (wasHiddenInOld(old, c.ID) || typeChanged) {
			nb.Value(pos)
			if !forPrev && c.Generated != nil && wasHiddenInOld(old, c.ID) {
				if b.GeneratedReads == nil {
					return codec.Need{}, txn.ErrNewRule
				}
				cols, err := b.GeneratedReads(def, name, c)
				if err != nil {
					return codec.Need{}, err
				}
				nb.Values(cols)
			}
		}
	}
	if !forPrev {
		for _, ck := range def.Checks {
			if !activeStage(ck.Stage) {
				continue
			}
			if slices.ContainsFunc(old.Checks, func(o catalog.Check) bool { return o.ID == ck.ID && activeStage(o.Stage) }) {
				continue
			}
			if b.CheckReads == nil {
				return codec.Need{}, txn.ErrNewRule
			}
			cols, err := b.CheckReads(def, name, ck)
			if err != nil {
				return codec.Need{}, err
			}
			nb.Values(cols)
		}
	}
	return nb.Build(), nil
}

// row returns the row of the put ch, which the definition old encoded, for
// the table t with the definition of the commit. A row that the transaction
// inserted has the DEFAULT of each column that old does not have. For an
// update or move of a pre-existing row, any backfilled row ID and any
// physically present non-PUBLIC column field from prevRaw at L1 is merged in.
func (b Builder) row(t *codec.Table, old *catalog.Table, ch txn.RowChange, prev opt.Val[codec.KVRow], prevRaw []byte, hasHidden bool, chNeed codec.Need, look codec.Lookup) (codec.Row, error) {
	var chPresent []catalog.ColumnID
	if hasHidden {
		var err error
		chPresent, err = codec.RowFieldIDs(t.Def.ID, ch.Value)
		if err != nil {
			return codec.Row{}, err
		}
		if lacksFinalizedColumn(t.Def, old, chPresent) {
			return codec.Row{}, txn.ErrNewRule
		}
	}
	chStored, err := t.DecodeStored(ch.Key, ch.Value)
	if err != nil {
		return codec.Row{}, err
	}
	chRow, err := chStored.Row(look, chNeed)
	if err != nil {
		return codec.Row{}, err
	}
	values := slices.Clone(chRow.Values())
	rowID := chRow.RowID()
	prevRow, hasPrev := prev.Get()
	if ch.Origin != nil && hasPrev && catalog.HasRowIDs(t.Def) && prevRow.RowID() != 0 && (rowID == 0 || t.Def.Shared) {
		rowID = prevRow.RowID()
	}
	written := make([]bool, len(t.Def.Columns))
	for pos, c := range t.Def.Columns {
		if c.Stage == catalog.StageDeleteOnly {
			continue
		}
		if oldPos, inOld := old.ColumnIndex(c.ID); inOld && !old.Columns[oldPos].Type.Identical(c.Type) {
			written[pos] = true
		}
	}
	var omit []catalog.ColumnID
	if hasHidden {
		var prevPresent []catalog.ColumnID
		if ch.Origin != nil && hasPrev && len(prevRaw) > 0 {
			prevPresent, err = codec.RowFieldIDs(t.Def.ID, prevRaw)
			if err != nil {
				return codec.Row{}, err
			}
		}
		// Populate regular/DEFAULT/AUTO_INCREMENT columns before GENERATED so
		// any generated expression observes finalized row values.
		for pos, c := range t.Def.Columns {
			if c.Stage == catalog.StageDeleteOnly || !wasHiddenInOld(old, c.ID) || c.Generated != nil {
				continue
			}
			if ch.Origin == nil {
				if slices.Contains(chPresent, c.ID) {
					continue
				}
				if c.AutoIncrement {
					if b.AllocAuto == nil {
						return codec.Row{}, txn.ErrNewRule
					}
					v, aerr := b.AllocAuto(t.Def, t.NameIdent, c, values)
					if aerr != nil {
						return codec.Row{}, aerr
					}
					values[pos] = v
					written[pos] = true
					continue
				}
				if b.Default == nil {
					return codec.Row{}, txn.ErrNewRule
				}
				v, derr := b.Default(t.Def, c)
				if derr != nil {
					return codec.Row{}, derr
				}
				values[pos] = v
				written[pos] = true
				continue
			}
			if hasPrev && slices.Contains(prevPresent, c.ID) {
				values[pos] = prevRow.Values()[pos]
				written[pos] = true
				continue
			}
			if slices.Contains(chPresent, c.ID) {
				continue
			}
			if c.Stage != catalog.StageWriteOnly {
				// Materialize a column added directly in the commit definition
				// (such as its OriginDefault) to preserve exact encoded bytes.
				written[pos] = true
				continue
			}
			if c.AutoIncrement {
				omit = append(omit, c.ID)
				continue
			}
			if c.Default != nil {
				if b.Default == nil {
					return codec.Row{}, txn.ErrNewRule
				}
				v, derr := b.Default(t.Def, c)
				if derr != nil {
					return codec.Row{}, derr
				}
				values[pos] = v
				written[pos] = true
			}
		}
		for pos, c := range t.Def.Columns {
			if c.Stage == catalog.StageDeleteOnly || !wasHiddenInOld(old, c.ID) || c.Generated == nil {
				continue
			}
			if ch.Origin == nil && slices.Contains(chPresent, c.ID) {
				continue
			}
			if b.Generated == nil {
				return codec.Row{}, txn.ErrNewRule
			}
			v, gerr := b.Generated(t.Def, t.Name, t.NameIdent, c, values)
			if gerr != nil {
				return codec.Row{}, gerr
			}
			values[pos] = v
			written[pos] = true
		}
	}
	next, err := codec.EncodeFrom(*t, chRow, values, written, omit, look)
	if err != nil {
		return codec.Row{}, err
	}
	if catalog.HasRowIDs(t.Def) {
		if rowID == 0 {
			if !t.Def.Shared || b.AllocRowID == nil {
				return codec.Row{}, fmt.Errorf("build a row of the table %d again: the table has row IDs, and the row has no row ID", t.Def.ID)
			}
			kt, _, err := codec.RowKeyTenantAndPK(t.Def, &next)
			if err != nil {
				return codec.Row{}, err
			}
			allocated, err := b.AllocRowID(t.Def.ID, kt)
			if err != nil {
				return codec.Row{}, err
			}
			if allocated == 0 {
				return codec.Row{}, fmt.Errorf("allocate a row ID for the SHARED table %d: got 0", t.Def.ID)
			}
			rowID = allocated
		}
		next = next.WithRowID(rowID)
	}
	return next, nil
}

// lacksFinalizedColumn reports whether a row value with the fields present,
// which the definition old encoded, has no field of a column that def reads
// from every value: a column that old does not show, and that is PUBLIC in def
// without a value for the rows that lack its field. The value does not decode
// with def.
func lacksFinalizedColumn(def, old *catalog.Table, present []catalog.ColumnID) bool {
	return slices.ContainsFunc(def.Columns, func(c catalog.Column) bool {
		return c.Stage == catalog.StagePublic && !c.HasOriginDefault &&
			wasHiddenInOld(old, c.ID) && !slices.Contains(present, c.ID)
	})
}

func activeStage(s catalog.SchemaStage) bool {
	return s == catalog.StageWriteOnly || s == catalog.StagePublic
}

func wasHiddenInOld(old *catalog.Table, id catalog.ColumnID) bool {
	pos, found := old.ColumnIndex(id)
	return !found || old.Columns[pos].Stage != catalog.StagePublic
}

func (b Builder) probeNewIncomingLinks(t codec.Table, old, def *catalog.Table, out []Change, outSteps []opt.Val[int], reader *rebuildReader, acct *account.Statement) error {
	added := newLinks(old, def)
	if len(added) == 0 {
		return nil
	}
	var skipKeys map[string]bool
	var skipIDs map[uint64]bool
	for _, c := range out {
		if oldKV, ok := c.Old.Get(); ok {
			if skipKeys == nil {
				skipKeys = make(map[string]bool)
			}
			skipKeys[string(oldKV.Key())] = true
			if oldKV.RowID() != 0 {
				if skipIDs == nil {
					skipIDs = make(map[uint64]bool)
				}
				skipIDs[uint64(oldKV.RowID())] = true
			}
		}
	}
	skip := rowSkip{keys: skipKeys, rowIDs: skipIDs}
	for _, l := range added {
		for i, c := range out {
			oldKV, hasOld := c.Old.Get()
			if !hasOld {
				continue
			}
			reader.step = outSteps[i]
			id, sameTenant, err := changeTenant(def, t.NameIdent, c)
			if err != nil {
				return err
			}
			vals, taken, err := takesKey(def, l.TargetUnique, c, sameTenant)
			if err != nil {
				return err
			}
			if !taken {
				continue
			}
			if l.Table != def.ID && reader.w.TouchesTable(l.Table) {
				return txn.ErrNewRule
			}
			if b.Catalog == nil || b.Scan == nil {
				return txn.ErrNewRule
			}
			childDesc, found, err := b.Catalog.Descriptor(l.Table)
			if err != nil {
				return err
			}
			childDef, isTable := childDesc.(*catalog.Table)
			if !found || !isTable {
				return txn.ErrNewRule
			}
			linkIdx := slices.IndexFunc(childDef.Links, func(cl catalog.Link) bool { return cl.ID == l.Link })
			if linkIdx < 0 {
				return txn.ErrNewRule
			}
			link := childDef.Links[linkIdx]
			childCols, err := columnPositions(childDef, link.Columns)
			if err != nil {
				return err
			}
			keyCols, err := columnPositions(def, mustTargetKey(def, l.TargetUnique))
			if err != nil {
				return err
			}
			in := catalog.TableIncoming{
				Def:       childDef,
				Name:      l.TableName,
				NameIdent: l.TableIdent(),
				Link:      link,
				Columns:   childCols,
				Key:       keyCols,
			}
			var tenantVal types.Value
			if def.HasTenant() {
				pos, _ := def.ColumnIndex(def.TenantColumn)
				tenantVal = oldKV.Values()[pos]
			}
			var key targetKey
			var uk opt.Val[uniqueTargetKey]
			if l.TargetUnique != 0 {
				span, err := uniqueTupleSpan(def, l.TargetUnique, id, vals)
				if err != nil {
					return err
				}
				u := uniqueTargetKey{unique: l.TargetUnique, span: span}
				key = u
				uk = opt.Some(u)
			} else {
				kt, err := codec.KeyTenant(def, id)
				if err != nil {
					return err
				}
				key = pkTargetKey{rowKey: oldKV.Key(), kt: kt}
			}
			r := removedKey{t: t, unique: l.TargetUnique, key: key, id: id, tenant: tenantVal, values: vals}
			held, err := heldInOut(def, r, out)
			if err != nil {
				return err
			}
			if held {
				continue
			}
			if u, isUnique := uk.Get(); isUnique {
				stillHeld, err := uniqueStillHeld(t, u, out, reader, acct)
				if err != nil {
					return err
				}
				if stillHeld {
					continue
				}
			}
			if childDef.ID == def.ID {
				for _, c2 := range out {
					next2, ok := c2.New.Get()
					if !ok || !pointsTo(next2.Values(), &in, r) {
						continue
					}
					if def.HasTenant() {
						c2ID, err := codec.RowTenant(def, t.NameIdent, next2.Values())
						if err != nil {
							return err
						}
						if c2ID != r.id {
							continue
						}
					}
					return txn.ErrNewRule
				}
			}
			if err := checkNoTableLinkSkip(reader, acct, r, &in, skip); err != nil {
				if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.DependentsExist {
					return txn.ErrNewRule
				}
				return err
			}
		}
	}
	return nil
}

func heldInOut(def *catalog.Table, r removedKey, out []Change) (bool, error) {
	for _, c := range out {
		next, ok := c.New.Get()
		if !ok {
			continue
		}
		if def.HasTenant() {
			cID, err := codec.RowTenant(def, r.t.NameIdent, next.Values())
			if err != nil {
				return false, err
			}
			if cID != r.id {
				continue
			}
		}
		if r.key.ownsTuple(def, next.row, r.values) {
			return true, nil
		}
	}
	return false, nil
}

func uniqueStillHeld(t codec.Table, uk uniqueTargetKey, out []Change, reader *rebuildReader, acct *account.Statement) (bool, error) {
	u, ok := t.Def.UniqueByID(uk.unique)
	if !ok {
		return false, nil
	}
	s, err := uniqueEntries(t.Def, u)
	if err != nil {
		return false, err
	}
	gone := make(map[string]bool)
	for _, c := range out {
		oldKV, ok := c.Old.Get()
		if !ok {
			continue
		}
		er, err := changedRow(t, opt.Some(oldKV.Row()))
		if err != nil {
			return false, err
		}
		es, err := s.entriesOf(er, nil, nil)
		if err != nil {
			return false, err
		}
		for _, e := range es {
			gone[string(e.key)] = true
		}
	}
	found := false
	err = reader.Scan(codec.KeyOf(t, catalog.UniqueKey(uk.unique)), uk.span.Start, uk.span.End, func(key, _ []byte) error {
		if err := acct.Pass(len(key)); err != nil {
			return err
		}
		if gone[string(key)] {
			return nil
		}
		found = true
		return errLinked
	})
	if err != nil && !errors.Is(err, errLinked) {
		return false, err
	}
	return found, nil
}

func (b Builder) probeNewUniques(t codec.Table, old, def *catalog.Table, sets []entrySet, out []Change, outSteps []opt.Val[int], reader *rebuildReader, acct *account.Statement) error {
	for i, u := range def.Uniques {
		if !activeStage(u.Stage) {
			continue
		}
		if slices.ContainsFunc(old.Uniques, func(o catalog.Unique) bool { return o.ID == u.ID && activeStage(o.Stage) }) {
			continue
		}
		s := sets[i]
		var gone map[string]bool
		seenTuples := make(map[string]struct{})
		for _, c := range out {
			oldKV, ok := c.Old.Get()
			if !ok {
				continue
			}
			er, err := changedRow(t, opt.Some(oldKV.Row()))
			if err != nil {
				return err
			}
			es, err := s.entriesOf(er, nil, nil)
			if err != nil {
				return err
			}
			for _, e := range es {
				if gone == nil {
					gone = make(map[string]bool)
				}
				gone[string(e.key)] = true
			}
		}
		for i, c := range out {
			next, ok := c.New.Get()
			if !ok {
				continue
			}
			reader.step = outSteps[i]
			er, err := changedRow(t, opt.Some(next.row))
			if err != nil {
				return err
			}
			es, err := s.entriesOf(er, nil, nil)
			if err != nil {
				return err
			}
			for _, e := range es {
				hasNull := false
				for _, v := range e.values {
					if v.IsNull() {
						hasNull = true
						break
					}
				}
				if hasNull {
					continue
				}
				if b.Scan == nil {
					return txn.ErrNewRule
				}
				span, err := tablekey.UniqueEntryValuesSpan(def.ID, u.ID, e.kt, e.values)
				if err != nil {
					return err
				}
				tupleKey := string(span.Start)
				if _, dup := seenTuples[tupleKey]; dup {
					return withStepIndex(uniqueViolation(t, u), outSteps[i])
				}
				seenTuples[tupleKey] = struct{}{}
				err = reader.Scan(rebuildUniqueSource{t: t, u: u}, span.Start, span.End, func(key, _ []byte) error {
					if err := acct.Pass(len(key)); err != nil {
						return err
					}
					if !bytes.Equal(key, e.key) && !gone[string(key)] {
						return errDuplicateEntry
					}
					return nil
				})
				if errors.Is(err, errDuplicateEntry) {
					return withStepIndex(uniqueViolation(t, u), outSteps[i])
				}
				if err != nil {
					return withStepIndex(err, outSteps[i])
				}
			}
		}
	}
	return nil
}

func (b Builder) probeNewOutgoingLinks(t codec.Table, old, def *catalog.Table, out []Change, outSteps []opt.Val[int], reader *rebuildReader, acct *account.Statement) error {
	for _, l := range def.Links {
		if !l.Enforced || !activeStage(l.Stage) {
			continue
		}
		if slices.ContainsFunc(old.Links, func(o catalog.Link) bool { return o.ID == l.ID && o.Enforced && activeStage(o.Stage) }) {
			continue
		}
		cols, err := columnPositions(def, l.Columns)
		if err != nil {
			return err
		}
		var targetDef *catalog.Table
		var target catalog.TableTarget
		probed := make(map[string]bool)
		for i, c := range out {
			next, ok := c.New.Get()
			if !ok {
				continue
			}
			reader.step = outSteps[i]
			vals := make([]types.Value, len(cols))
			hasNull := false
			for j, pos := range cols {
				v := next.Values()[pos]
				if v.IsNull() {
					hasNull = true
					break
				}
				vals[j] = v
			}
			if hasNull {
				continue
			}
			if l.TargetTable != def.ID && reader.w.TouchesTable(l.TargetTable) {
				return txn.ErrNewRule
			}
			if b.Catalog == nil || b.Scan == nil {
				return txn.ErrNewRule
			}
			if targetDef == nil {
				targetDesc, found, err := b.Catalog.Descriptor(l.TargetTable)
				if err != nil {
					return err
				}
				var isTable bool
				targetDef, isTable = targetDesc.(*catalog.Table)
				if !found || !isTable {
					return txn.ErrNewRule
				}
				target = catalog.TableTarget{
					Link:      l,
					Columns:   cols,
					Def:       targetDef,
					Name:      l.TargetSchema + "." + l.TargetName,
					NameIdent: dberr.Qualified(l.TargetSchemaIdent(), l.TargetNameIdent()),
				}
			}
			id, err := codec.RowTenant(def, t.NameIdent, next.Values())
			if err != nil {
				return err
			}
			key, err := tableTargetKey(target, id, vals)
			if err != nil {
				return err
			}
			if targetDef.ID == def.ID {
				selfHeld := false
				for _, c2 := range out {
					next2, ok := c2.New.Get()
					if !ok {
						continue
					}
					if def.HasTenant() {
						c2ID, err := codec.RowTenant(def, t.NameIdent, next2.Values())
						if err != nil {
							return err
						}
						if c2ID != id {
							continue
						}
					}
					if key.ownsTuple(def, next2.row, vals) {
						selfHeld = true
						break
					}
				}
				if selfHeld {
					continue
				}
			}
			dk := key.dedupKey()
			if probed[dk] {
				continue
			}
			probed[dk] = true
			found, err := key.findRaw(reader, acct, &target)
			if err != nil {
				return withStepIndex(err, outSteps[i])
			}
			if !found {
				return withStepIndex(tableReferenceViolation(tableTargetCheck{t: t, target: &target, key: key, row: c.N}), outSteps[i])
			}
		}
	}
	return nil
}

type rebuildUniqueSource struct {
	t codec.Table
	u catalog.Unique
}

func (s rebuildUniqueSource) ReadName() catalog.ReadName {
	n := codec.KeyOf(s.t, catalog.UniqueKey(s.u.ID)).ReadName()
	if n.KeyType != "" {
		return n
	}
	n.KeyType = catalog.KeyTypeUnique
	n.KeyName = s.u.Name
	n.KeyNameIdent = dberr.IdentOf(s.u)
	n.RangeColumns = make([]string, len(s.u.Columns))
	n.RangeColumnIdents = make([]dberr.Ident, len(s.u.Columns))
	for i, id := range s.u.Columns {
		if pos, found := s.t.Def.ColumnIndex(id); found {
			c := s.t.Def.Columns[pos]
			n.RangeColumns[i] = c.Name
			n.RangeColumnIdents[i] = dberr.IdentOf(c)
		}
	}
	return n
}

func columnPositions(def *catalog.Table, ids []catalog.ColumnID) ([]int, error) {
	out := make([]int, len(ids))
	for i, id := range ids {
		pos, found := def.ColumnIndex(id)
		if !found {
			return nil, fmt.Errorf("table %d missing column %d", def.ID, id)
		}
		out[i] = int(pos)
	}
	return out, nil
}

func mustTargetKey(def *catalog.Table, unique catalog.ConstraintID) []catalog.ColumnID {
	cols, _ := def.TargetKey(unique)
	return cols
}

// rebuildReader adapts L1 Get/Scan callbacks to TableWriter so existing unique
// and link probe helpers record every probe into RebuildReads.
type rebuildReader struct {
	before func([]byte) ([]byte, bool, error)
	scan   func(lower, upper []byte, fn func(key, value []byte) error) error
	w      txn.RowWriter
	step   opt.Val[int]
}

func (r *rebuildReader) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := r.w.RecordRebuildRead(src, commitrequest.Point(key), r.step); err != nil {
		return nil, false, err
	}
	if r.w.IsDropped(key) {
		return nil, false, nil
	}
	return r.before(key)
}

func (r *rebuildReader) Lookup(key []byte) ([]byte, bool, error) {
	if r.w.IsDropped(key) {
		return nil, false, nil
	}
	return r.before(key)
}

func (r *rebuildReader) RecordReadKey(src catalog.ReadSource, key []byte) error {
	return r.w.RecordRebuildRead(src, commitrequest.Point(key), r.step)
}

func (r *rebuildReader) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	rng := commitrequest.Range{Lower: bytes.Clone(lower), Upper: bytes.Clone(upper)}
	if err := r.w.RecordRebuildRead(src, rng, r.step); err != nil {
		return err
	}
	return r.scan(lower, upper, func(key, value []byte) error {
		if r.w.IsDropped(key) {
			return nil
		}
		return fn(key, value)
	})
}

func (r *rebuildReader) Put([]byte, []byte) error {
	return errors.New("rebuild probe cannot write")
}
func (r *rebuildReader) Delete([]byte) error { return errors.New("rebuild probe cannot delete") }
func (r *rebuildReader) PutRow([]byte, []byte, txn.Rows) error {
	return errors.New("rebuild probe cannot write rows")
}
func (r *rebuildReader) DeleteRow([]byte, txn.Rows) error {
	return errors.New("rebuild probe cannot delete rows")
}
func (r *rebuildReader) DeleteRange([]byte, opt.Val[[]byte]) error {
	return errors.New("rebuild probe cannot delete ranges")
}
func (r *rebuildReader) SetBitmapBit([]byte, uint16) error {
	return errors.New("rebuild probe cannot edit bitmaps")
}
func (r *rebuildReader) ClearBitmapBit([]byte, uint16) error {
	return errors.New("rebuild probe cannot edit bitmaps")
}
func (r *rebuildReader) TakeRowID(catalog.ObjectID, keyspace.Tenant) (uint64, error) {
	return 0, errors.New("rebuild probe cannot allocate row IDs")
}
func (r *rebuildReader) Wrote([]byte) bool                    { return false }
func (r *rebuildReader) Require(txn.Precondition)             {}
func (r *rebuildReader) Truncated(*catalog.Table, tenant.Key) {}
func (r *rebuildReader) HasTruncated(catalog.ObjectID, tenant.Key) bool {
	return false
}

// Event builds the typed columns of the event e of s again with s.Events,
// the definition of the events of the commit, as txn.Builder says: they
// decode with s.Events as a read of the event does, and each column that
// old, the definition that built them, does not have takes the DEFAULT of
// Default, as a row that the transaction inserted does. It fails with
// txn.ErrNewRule when s.Events has a CHECK constraint that old does not
// have: the commit evaluates no condition. The values then follow NOT NULL
// and the rules of their types, as the values of an EMIT do, and so a
// column that does not allow NULL and has no DEFAULT fails with
// NOT_NULL_VIOLATION. It fails with SIZE_LIMIT_EXCEEDED when the event
// grows over the limit of an event.
func (b Builder) Event(old *catalog.EventSchema, s catalog.StreamRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	return b.rebuildEvent(s.ID, old.ColumnSchema, s.Events.ColumnSchema, e,
		func(values []types.Value) error { return codec.CheckEventColumns(s, values) },
		func(size int) error { return codec.CheckEventSize(s, size) },
	)
}

// EventLog builds the typed columns of the event e of EVENT log s again with
// s.Def, following the same rebuild rules as Event while attributing errors to
// objectType EVENT.
func (b Builder) EventLog(old *catalog.Event, s catalog.EventRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	return b.rebuildEvent(s.ID, old.ColumnSchema(), s.Def.ColumnSchema(), e,
		func(values []types.Value) error { return codec.CheckEventLogColumns(s, values) },
		func(size int) error { return codec.CheckEventLogSize(s, size) },
	)
}

func (b Builder) rebuildEvent(
	id catalog.ObjectID,
	old, def catalog.ColumnSchema,
	e logentry.StreamEvent,
	checkCols func([]types.Value) error,
	checkSize func(int) error,
) (logentry.StreamEvent, error) {
	for _, c := range def.Checks {
		if !slices.ContainsFunc(old.Checks, func(o catalog.Check) bool { return o.ID == c.ID }) {
			return logentry.StreamEvent{}, txn.ErrNewRule
		}
	}
	values := make([]types.Value, len(def.Columns))
	if err := codec.DecodeEventColumnsInto(def.Columns, nil, e.Payload.Bytes(), values); err != nil {
		return logentry.StreamEvent{}, err
	}
	var t *catalog.Table
	for pos, c := range def.Columns {
		if _, had := old.ColumnIndex(c.ID); had {
			continue
		}
		if t == nil {
			t = catalog.NewTable(id)
			t.Columns = def.Columns
		}
		v, err := b.Default(t, c)
		if err != nil {
			return logentry.StreamEvent{}, err
		}
		values[pos] = v
	}
	if err := checkCols(values); err != nil {
		return logentry.StreamEvent{}, err
	}
	payload, err := codec.EncodeEventColumns(def.Columns, values)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	headerBytes, err := codec.CheckHeaders(e.Headers)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	if err := checkSize(len(payload) + headerBytes); err != nil {
		return logentry.StreamEvent{}, err
	}
	e.Payload = logentry.NewEventBytes(payload)
	return e, nil
}

// Truncation fails with txn.ErrNewRule when def has an ENFORCED link that
// points to the table that old, the definition whose links a TRUNCATE TABLE
// checked, does not have: the commit checks the link only with a read.
func (Builder) Truncation(old, def *catalog.Table) error {
	if len(newLinks(old, def)) > 0 {
		return txn.ErrNewRule
	}
	return nil
}

// newLinks returns the ENFORCED links of def that point to the table and
// that old does not have as ENFORCED links targeting the same columns. A
// re-pointed TargetUnique with identical target columns is treated as
// unchanged.
func newLinks(old, def *catalog.Table) []catalog.IncomingTableLink {
	var out []catalog.IncomingTableLink
	for _, l := range def.IncomingTableLinks {
		if !l.Enforced || !activeStage(l.Stage) {
			continue
		}
		if !slices.ContainsFunc(old.IncomingTableLinks, func(o catalog.IncomingTableLink) bool {
			return sameIncomingTarget(old, def, o, l)
		}) {
			out = append(out, l)
		}
	}
	return out
}

func sameIncomingTarget(old, def *catalog.Table, o, l catalog.IncomingTableLink) bool {
	if o.ChildKind != l.ChildKind || o.Table != l.Table || o.Link != l.Link || !o.Enforced {
		return false
	}
	if o.TargetUnique == l.TargetUnique {
		return true
	}
	oldCols, okOld := old.TargetKey(o.TargetUnique)
	newCols, okNew := def.TargetKey(l.TargetUnique)
	return okOld && okNew && slices.Equal(oldCols, newCols)
}

func keepOtherCounter(*catalog.Table, []byte) (bool, error) { return true, nil }

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var counterKeyChecks = keys.NewTable(keys.Cases[func(def *catalog.Table, key []byte) (bool, error)]{
	RowIdCounter: func(def *catalog.Table, _ []byte) (bool, error) {
		return catalog.HasRowIDs(def), nil
	},
	AutoIncrement: func(def *catalog.Table, key []byte) (bool, error) {
		_, col, _, err := tablekey.DecodeAutoIncrementKey(key, def.TenantTypeID())
		if err != nil {
			return false, err
		}
		pos, found := def.ColumnIndex(catalog.ColumnID(col))
		return found && def.Columns[pos].AutoIncrement, nil
	},
	TableRow:          keepOtherCounter,
	IndexEntry:        keepOtherCounter,
	UniqueEntry:       keepOtherCounter,
	IdempotencyKey:    keepOtherCounter,
	Job:               keepOtherCounter,
	StatementStats:    keepOtherCounter,
	Descriptor:        keepOtherCounter,
	Name:              keepOtherCounter,
	IdCounter:         keepOtherCounter,
	ConsumerState:     keepOtherCounter,
	Role:              keepOtherCounter,
	Grant:             keepOtherCounter,
	Token:             keepOtherCounter,
	Issuer:            keepOtherCounter,
	TokenHash:         keepOtherCounter,
	ClusterState:      keepOtherCounter,
	StreamEnd:         keepOtherCounter,
	ColumnarPart:      keepOtherCounter,
	ColumnarWatermark: keepOtherCounter,
	ShardMap:          keepOtherCounter,
	RowIdMap:          keepOtherCounter,
	ColumnarMark:      keepOtherCounter,
	StreamEvent:       keepOtherCounter,
	StreamMeta:        keepOtherCounter,
	ScheduleState:     keepOtherCounter,
	TenantFence:       keepOtherCounter,
	OutboxMeta:        keepOtherCounter,
	OutboxPayload:     keepOtherCounter,
	InboxDedup:        keepOtherCounter,
	RetiredDedup:      keepOtherCounter,
	ControlState:      keepOtherCounter,
	DatabaseId:        keepOtherCounter,
	TenantStats:       keepOtherCounter,
	JobProgress:       keepOtherCounter,
	TenantJob:         keepOtherCounter,
	TableJobLease:     keepOtherCounter,
	ActiveDmlJob:      keepOtherCounter,
	JobData:           keepOtherCounter,
	RowCell:           keepOtherCounter,
	StampSigningKey:   keepOtherCounter,
	EventEntry:        keepOtherCounter,
	EventMeta:         keepOtherCounter,
})

// Counter reports whether the table def keeps the counter at key: a counter
// of an AUTO_INCREMENT column that def has, or the counter of the row IDs of
// a table with row IDs. It keeps every other counter.
func (Builder) Counter(def *catalog.Table, key []byte) (bool, error) {
	kind, _, _ := keyspace.GroupID(key)
	return counterKeyChecks.Get(kind)(def, key)
}

// rebuilt checks the new row next of the change c, which keeps its row ID, as
// sized does, and writes what c gives it.
func (cw *changeWriter) rebuilt(c Change, next CheckedRow, pc preparedChange, written [][]writtenEntry) error {
	held := cw.scope()
	defer held.release()
	ec, err := cw.sized(c, pc, dberr.Sprintf(rebuiltRow), held)
	if err != nil {
		return err
	}
	return cw.add(c, next, pc, ec, written)
}
