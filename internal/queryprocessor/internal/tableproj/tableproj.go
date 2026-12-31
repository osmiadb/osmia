// Package tableproj maintains a shard-local, incremental lean projection of
// catalog tables and live names driven by View.CatalogChangesSince.
//
// # Invariants
//
//   - Access to state is serialized by a 1-slot buffered channel (sem) so
//     waiters stop on context cancellation. Callers never hold an open
//     snapshots.View while waiting on sem, preventing deadlocks with snapshot
//     drain during InstallSnapshot.
//   - Projection never retains a snapshots.Storage reference; callers supply
//     the current Storage on every call.
//   - Projection retains no *catalog.Table pointers and no entries in the
//     subset maps for tables that lack TTL, StageWriteOnly pending DDL, or a
//     tenanted DML slot reservation. Only catalog.KindTable descriptors are
//     decoded; non-table 0x08 descriptors are skipped via
//     catalog.PeekDescriptorKind.
//   - Cold/fallback rebuilds scan [keys.Name.Tag(), keys.Name.End()) and
//     [keys.Descriptor.Tag(), keys.Descriptor.End()) into a fresh projState and
//     replace state only after both scans succeed. Incremental deltas ignore
//     keys outside 0x08 and 0x09 without calling View.Get, sort and deduplicate
//     relevant keys, stage every Get and decode before mutating state, and
//     advance at only when every staged operation succeeds.
//   - Every namespace and table name binding uses the same unbind-then-rebind
//     sequence so overwrites, single-LSN swaps, DROP+CREATE, and kind changes
//     leave no stale reverse-index or dangling-name entry. Empty reverse-index
//     slices are deleted from their maps.
//   - namespaceNamesByID keeps raw schema names sorted lexicographically so
//     missing-descriptor selection and earliest-name tie-breaking do not depend
//     on map iteration order.
//   - ReadError values are produced strictly for decode failures and missing
//     descriptors. Context cancellation, snapshots.StateStopped(), and storage
//     Scan/Get/Close errors pass through unchanged. When types.ParseName fails,
//     UnreadableName sets only NamespaceID, drops the ParseName error, and uses
//     a fixed cause containing no name bytes.
package tableproj

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

var (
	errInvalidSchemaName        = errors.New("invalid schema name")
	errInvalidObjectName        = errors.New("invalid object name")
	errUnexpectedDescriptorKind = errors.New("decoded descriptor is not a table")
)

// ReadError is the sealed set of catalog decode and structural consistency
// failures returned by Projection.
type ReadError interface {
	error
	tableProjReadError()
}

// UnreadableDescriptor reports a 0x08 record that failed key decode (TableID
// is opt.None), PeekDescriptorKind, or *catalog.Table decode (TableID is
// opt.Some(id)).
type UnreadableDescriptor struct {
	TableID opt.Val[ids.ObjectID]
	Err     error
}

func (UnreadableDescriptor) tableProjReadError() {}

func (e UnreadableDescriptor) Error() string {
	if id, ok := e.TableID.Get(); ok {
		return dberr.Sprintf("unreadable %s record for table %d", dberr.IdentOf(keys.Descriptor), uint64(id)).String()
	}
	return dberr.Sprintf("unreadable %s key", dberr.IdentOf(keys.Descriptor)).String()
}

func (e UnreadableDescriptor) Unwrap() error { return e.Err }

// UnreadableName reports a 0x09 record that failed key decode,
// DecodeNameTarget, or types.ParseName. When types.ParseName fails, only
// NamespaceID is set and Err is a fixed cause containing no name bytes.
type UnreadableName struct {
	NamespaceID opt.Val[catalog.ObjectID]
	Schema      opt.Val[types.ValidName]
	Object      opt.Val[types.ValidName]
	Err         error
}

func (UnreadableName) tableProjReadError() {}

func (e UnreadableName) Error() string {
	nsID, hasNS := e.NamespaceID.Get()
	if !hasNS {
		return dberr.Sprintf("unreadable %s key", dberr.IdentOf(keys.Name)).String()
	}
	schema, hasSchema := e.Schema.Get()
	obj, hasObj := e.Object.Get()
	switch {
	case hasSchema && hasObj:
		return dberr.Sprintf("unreadable %s record for %s in namespace %d", dberr.IdentOf(keys.Name), dberr.Qualified(dberr.IdentOf(schema), dberr.IdentOf(obj)), uint64(nsID)).String()
	case hasSchema && nsID == catalog.NoNamespace:
		return dberr.Sprintf("unreadable %s record for schema %s in namespace %d", dberr.IdentOf(keys.Name), dberr.IdentOf(schema), uint64(nsID)).String()
	case hasSchema:
		return dberr.Sprintf("unreadable %s record in schema %s (namespace %d)", dberr.IdentOf(keys.Name), dberr.IdentOf(schema), uint64(nsID)).String()
	case hasObj:
		return dberr.Sprintf("unreadable %s record for object %s in namespace %d", dberr.IdentOf(keys.Name), dberr.IdentOf(obj), uint64(nsID)).String()
	default:
		return dberr.Sprintf("unreadable %s record in namespace %d", dberr.IdentOf(keys.Name), uint64(nsID)).String()
	}
}

func (e UnreadableName) Unwrap() error { return e.Err }

// MissingDescriptor reports a live 0x09 table name whose target object ID has
// no live 0x08 KindTable definition.
type MissingDescriptor struct {
	TableID ids.ObjectID
}

func (MissingDescriptor) tableProjReadError() {}

func (e MissingDescriptor) Error() string {
	return dberr.Sprintf("missing %s record for table %d", dberr.IdentOf(keys.Descriptor), uint64(e.TableID)).String()
}

// ReadErrorCases holds one handler for each ReadError variant.
//
//exhaustruct:enforce
type ReadErrorCases[R any] struct {
	UnreadableDescriptor func(UnreadableDescriptor) R
	UnreadableName       func(UnreadableName) R
	MissingDescriptor    func(MissingDescriptor) R
}

// MatchReadError dispatches exhaustively over the sealed ReadError set.
func MatchReadError[R any](err ReadError, c ReadErrorCases[R]) R {
	switch e := err.(type) {
	case UnreadableDescriptor:
		return c.UnreadableDescriptor(e)
	case UnreadableName:
		return c.UnreadableName(e)
	case MissingDescriptor:
		return c.MissingDescriptor(e)
	default:
		panic("tableproj: unexpected ReadError variant")
	}
}

// ReadWithCloseError pairs a refresh or missing-descriptor error with a
// non-nil View.Close error so callers can wrap ReadError without embedding the
// close failure inside the unreadable-state error.
type ReadWithCloseError struct {
	Err      error
	CloseErr error
}

func (e ReadWithCloseError) Error() string {
	return errors.Join(e.Err, e.CloseErr).Error()
}

func (e ReadWithCloseError) Unwrap() []error {
	return []error{e.Err, e.CloseErr}
}

func joinCloseErr(err, closeErr error) error {
	if closeErr == nil {
		return err
	}
	return ReadWithCloseError{Err: err, CloseErr: closeErr}
}

// TTLTableSummary retains the metadata needed to list a table with TTL.
type TTLTableSummary struct {
	HasTenant    bool
	TenantTypeID ids.TenantTypeID
	HasRowTTL    bool
	IsShared     bool
}

// PendingDDLTableSummary retains the StageWriteOnly pending DDL entries on a
// table, including paused entries so callers can apply pause policy at listing
// time.
type PendingDDLTableSummary struct {
	HasTenant    bool
	TenantTypeID ids.TenantTypeID
	Ops          []catalog.PendingDDL
}

// DMLResTableSummary retains the metadata for a tenanted table carrying a DML
// slot reservation.
type DMLResTableSummary struct {
	TenantTypeID ids.TenantTypeID
	Reservation  catalog.DMLSlotReservation
}

// TTLTableCandidate describes one live named table with TTL matched for a
// shard.
type TTLTableCandidate struct {
	TableID      ids.ObjectID
	SchemaName   string
	TableName    string
	SchemaIdent  dberr.Ident
	TableIdent   dberr.Ident
	HasTenant    bool
	TenantTypeID ids.TenantTypeID
	HasRowTTL    bool
	IsShared     bool
}

// PendingDDLCandidate describes one live named table with at least one
// StageWriteOnly PendingDDL entry.
type PendingDDLCandidate struct {
	TableID      ids.ObjectID
	HasTenant    bool
	TenantTypeID ids.TenantTypeID
	Ops          []catalog.PendingDDL
}

// CrossTenantDMLCandidate describes one live named tenanted table binding
// carrying a DML slot reservation, ordered by (schema name, table name).
type CrossTenantDMLCandidate struct {
	TableID      ids.ObjectID
	TenantTypeID ids.TenantTypeID
	Reservation  catalog.DMLSlotReservation
}

// TableHasTTL reports whether t declares a row TTL or at least one public
// column TTL.
func TableHasTTL(t *catalog.Table) bool {
	if t.RowTTL.IsSome() {
		return true
	}
	return slices.ContainsFunc(t.Columns, func(c catalog.Column) bool {
		return c.Stage == catalog.StagePublic && c.TTL.IsSome()
	})
}

type tableClassification struct {
	ttl        opt.Val[TTLTableSummary]
	pendingDDL opt.Val[PendingDDLTableSummary]
	dmlRes     opt.Val[DMLResTableSummary]
}

func classifyTable(t *catalog.Table) tableClassification {
	var out tableClassification
	if TableHasTTL(t) {
		out.ttl = opt.Some(TTLTableSummary{
			HasTenant:    t.HasTenant(),
			TenantTypeID: t.TenantTypeID(),
			HasRowTTL:    t.RowTTL.IsSome(),
			IsShared:     t.Shared,
		})
	}
	var ops []catalog.PendingDDL
	for _, pending := range t.PendingDDL {
		if pending != nil && pending.DDLHeader().Stage == catalog.StageWriteOnly {
			ops = append(ops, pending)
		}
	}
	if len(ops) > 0 {
		out.pendingDDL = opt.Some(PendingDDLTableSummary{
			HasTenant:    t.HasTenant(),
			TenantTypeID: t.TenantTypeID(),
			Ops:          ops,
		})
	}
	if t.HasTenant() {
		if res, ok := t.DMLReservation.Get(); ok {
			out.dmlRes = opt.Some(DMLResTableSummary{
				TenantTypeID: t.TenantTypeID(),
				Reservation:  res,
			})
		}
	}
	return out
}

type nameKey struct {
	ns   catalog.ObjectID
	name string
}

type namespaceEntry struct {
	id    ids.ObjectID
	valid types.ValidName
	ident dberr.Ident
}

type tableNameEntry struct {
	tableID ids.ObjectID
	valid   types.ValidName
	ident   dberr.Ident
}

type projState struct {
	at                 opt.Val[logentry.LSN]
	namespacesByName   map[string]namespaceEntry
	namespaceNamesByID map[ids.ObjectID][]string
	tableNamesByKey    map[nameKey]tableNameEntry
	tableKeysByID      map[ids.ObjectID][]nameKey
	liveTables         map[ids.ObjectID]bool
	danglingTableNames map[nameKey]ids.ObjectID
	ttlTables          map[ids.ObjectID]TTLTableSummary
	pendingDDLTables   map[ids.ObjectID]PendingDDLTableSummary
	dmlResTables       map[ids.ObjectID]DMLResTableSummary
}

func newProjState() projState {
	return projState{
		at:                 opt.None[logentry.LSN](),
		namespacesByName:   make(map[string]namespaceEntry),
		namespaceNamesByID: make(map[ids.ObjectID][]string),
		tableNamesByKey:    make(map[nameKey]tableNameEntry),
		tableKeysByID:      make(map[ids.ObjectID][]nameKey),
		liveTables:         make(map[ids.ObjectID]bool),
		danglingTableNames: make(map[nameKey]ids.ObjectID),
		ttlTables:          make(map[ids.ObjectID]TTLTableSummary),
		pendingDDLTables:   make(map[ids.ObjectID]PendingDDLTableSummary),
		dmlResTables:       make(map[ids.ObjectID]DMLResTableSummary),
	}
}

func (s *projState) schemaValidName(nsID catalog.ObjectID) opt.Val[types.ValidName] {
	names := s.namespaceNamesByID[nsID]
	if len(names) == 0 {
		return opt.None[types.ValidName]()
	}
	entry, ok := s.namespacesByName[names[0]]
	if !ok {
		return opt.None[types.ValidName]()
	}
	return opt.Some(entry.valid)
}

type stagedName struct {
	nsID   catalog.ObjectID
	name   string
	found  bool
	target catalog.NameTarget
	valid  types.ValidName
	ident  dberr.Ident
}

type stagedDesc struct {
	id      ids.ObjectID
	isTable bool
	class   tableClassification
}

func (s *projState) applyName(sn stagedName) {
	if sn.nsID == catalog.NoNamespace {
		if old, exists := s.namespacesByName[sn.name]; exists {
			delete(s.namespacesByName, sn.name)
			s.removeNamespaceName(old.id, sn.name)
		}
		if sn.found && sn.target.Kind == catalog.KindNamespace {
			s.namespacesByName[sn.name] = namespaceEntry{
				id:    sn.target.ID,
				valid: sn.valid,
				ident: sn.ident,
			}
			s.addNamespaceName(sn.target.ID, sn.name)
		}
		return
	}
	nk := nameKey{ns: sn.nsID, name: sn.name}
	if old, exists := s.tableNamesByKey[nk]; exists {
		delete(s.tableNamesByKey, nk)
		s.removeTableKey(old.tableID, nk)
		delete(s.danglingTableNames, nk)
	}
	if sn.found && sn.target.Kind == catalog.KindTable {
		s.tableNamesByKey[nk] = tableNameEntry{
			tableID: sn.target.ID,
			valid:   sn.valid,
			ident:   sn.ident,
		}
		s.addTableKey(sn.target.ID, nk)
		if !s.liveTables[sn.target.ID] {
			s.danglingTableNames[nk] = sn.target.ID
		}
	}
}

func (s *projState) addNamespaceName(id ids.ObjectID, name string) {
	names := s.namespaceNamesByID[id]
	i, found := slices.BinarySearch(names, name)
	if found {
		return
	}
	s.namespaceNamesByID[id] = slices.Insert(names, i, name)
}

func (s *projState) removeNamespaceName(id ids.ObjectID, name string) {
	names := s.namespaceNamesByID[id]
	i, found := slices.BinarySearch(names, name)
	if !found {
		return
	}
	names = slices.Delete(names, i, i+1)
	if len(names) == 0 {
		delete(s.namespaceNamesByID, id)
		return
	}
	s.namespaceNamesByID[id] = names
}

func (s *projState) addTableKey(id ids.ObjectID, nk nameKey) {
	ks := s.tableKeysByID[id]
	if slices.Contains(ks, nk) {
		return
	}
	s.tableKeysByID[id] = append(ks, nk)
}

func (s *projState) removeTableKey(id ids.ObjectID, nk nameKey) {
	ks := s.tableKeysByID[id]
	i := slices.Index(ks, nk)
	if i < 0 {
		return
	}
	ks = slices.Delete(ks, i, i+1)
	if len(ks) == 0 {
		delete(s.tableKeysByID, id)
		return
	}
	s.tableKeysByID[id] = ks
}

func (s *projState) applyDesc(sd stagedDesc) {
	delete(s.liveTables, sd.id)
	delete(s.ttlTables, sd.id)
	delete(s.pendingDDLTables, sd.id)
	delete(s.dmlResTables, sd.id)
	if sd.isTable {
		s.liveTables[sd.id] = true
		if sum, ok := sd.class.ttl.Get(); ok {
			s.ttlTables[sd.id] = sum
		}
		if sum, ok := sd.class.pendingDDL.Get(); ok {
			s.pendingDDLTables[sd.id] = sum
		}
		if sum, ok := sd.class.dmlRes.Get(); ok {
			s.dmlResTables[sd.id] = sum
		}
	}
	for _, nk := range s.tableKeysByID[sd.id] {
		if s.liveTables[sd.id] {
			delete(s.danglingTableNames, nk)
		} else {
			s.danglingTableNames[nk] = sd.id
		}
	}
}

func (s *projState) firstMissingDescriptor() opt.Val[ids.ObjectID] {
	if len(s.danglingTableNames) == 0 {
		return opt.None[ids.ObjectID]()
	}
	var found bool
	var bestSchema, bestName string
	var bestID ids.ObjectID
	for nk, id := range s.danglingTableNames {
		schemas := s.namespaceNamesByID[nk.ns]
		if len(schemas) == 0 {
			continue
		}
		schema := schemas[0]
		if !found || schema < bestSchema || (schema == bestSchema && nk.name < bestName) {
			found = true
			bestSchema = schema
			bestName = nk.name
			bestID = id
		}
	}
	if !found {
		return opt.None[ids.ObjectID]()
	}
	return opt.Some(bestID)
}

func (s *projState) hasLiveBinding(id ids.ObjectID) bool {
	for _, nk := range s.tableKeysByID[id] {
		if len(s.namespaceNamesByID[nk.ns]) > 0 {
			return true
		}
	}
	return false
}

func (s *projState) earliestBinding(id ids.ObjectID) (namespaceEntry, tableNameEntry, bool) {
	var found bool
	var bestSchema string
	var bestNK nameKey
	for _, nk := range s.tableKeysByID[id] {
		schemas := s.namespaceNamesByID[nk.ns]
		if len(schemas) == 0 {
			continue
		}
		schema := schemas[0]
		if !found || schema < bestSchema || (schema == bestSchema && nk.name < bestNK.name) {
			found = true
			bestSchema = schema
			bestNK = nk
		}
	}
	if !found {
		return namespaceEntry{}, tableNameEntry{}, false
	}
	nsEntry, nsOK := s.namespacesByName[bestSchema]
	tblEntry, tblOK := s.tableNamesByKey[bestNK]
	if !nsOK || !tblOK {
		return namespaceEntry{}, tableNameEntry{}, false
	}
	return nsEntry, tblEntry, true
}

func (s *projState) listTTLCandidates(owns func(hasTenant bool) bool) []TTLTableCandidate {
	if len(s.ttlTables) == 0 {
		return nil
	}
	var out []TTLTableCandidate
	for id, sum := range s.ttlTables {
		if !owns(sum.HasTenant) {
			continue
		}
		nsEntry, tblEntry, ok := s.earliestBinding(id)
		if !ok {
			continue
		}
		out = append(out, TTLTableCandidate{
			TableID:      id,
			SchemaName:   nsEntry.valid.String(),
			TableName:    tblEntry.valid.String(),
			SchemaIdent:  nsEntry.ident,
			TableIdent:   tblEntry.ident,
			HasTenant:    sum.HasTenant,
			TenantTypeID: sum.TenantTypeID,
			HasRowTTL:    sum.HasRowTTL,
			IsShared:     sum.IsShared,
		})
	}
	slices.SortFunc(out, func(a, b TTLTableCandidate) int {
		return cmp.Compare(a.TableID, b.TableID)
	})
	return out
}

func (s *projState) listPendingDDLCandidates() []PendingDDLCandidate {
	if len(s.pendingDDLTables) == 0 {
		return nil
	}
	var out []PendingDDLCandidate
	for id, sum := range s.pendingDDLTables {
		if !s.hasLiveBinding(id) {
			continue
		}
		out = append(out, PendingDDLCandidate{
			TableID:      id,
			HasTenant:    sum.HasTenant,
			TenantTypeID: sum.TenantTypeID,
			Ops:          slices.Clone(sum.Ops),
		})
	}
	slices.SortFunc(out, func(a, b PendingDDLCandidate) int {
		return cmp.Compare(a.TableID, b.TableID)
	})
	return out
}

func (s *projState) listCrossTenantDMLCandidates() []CrossTenantDMLCandidate {
	if len(s.dmlResTables) == 0 {
		return nil
	}
	type boundCand struct {
		schema string
		name   string
		cand   CrossTenantDMLCandidate
	}
	var bound []boundCand
	for id, sum := range s.dmlResTables {
		for _, nk := range s.tableKeysByID[id] {
			for _, schemaRaw := range s.namespaceNamesByID[nk.ns] {
				bound = append(bound, boundCand{
					schema: schemaRaw,
					name:   nk.name,
					cand: CrossTenantDMLCandidate{
						TableID:      id,
						TenantTypeID: sum.TenantTypeID,
						Reservation:  sum.Reservation,
					},
				})
			}
		}
	}
	slices.SortFunc(bound, func(a, b boundCand) int {
		if n := cmp.Compare(a.schema, b.schema); n != 0 {
			return n
		}
		return cmp.Compare(a.name, b.name)
	})
	out := make([]CrossTenantDMLCandidate, len(bound))
	for i, b := range bound {
		out[i] = b.cand
	}
	return out
}

func decodeNameEntry(key, raw []byte, found bool, resolveSchema func(catalog.ObjectID) opt.Val[types.ValidName]) (stagedName, error) {
	dk, err := catalog.DecodeValidatedNameKey(key)
	if err != nil {
		return stagedName{}, UnreadableName{Err: err}
	}
	sn := stagedName{
		nsID:  dk.NamespaceID,
		name:  dk.RawName,
		found: found,
	}
	if !found {
		return sn, nil
	}
	target, err := catalog.DecodeNameTarget(raw)
	if err != nil {
		if dk.NamespaceID == catalog.NoNamespace {
			return stagedName{}, UnreadableName{
				NamespaceID: opt.Some(dk.NamespaceID),
				Schema:      dk.Valid,
				Err:         err,
			}
		}
		return stagedName{}, UnreadableName{
			NamespaceID: opt.Some(dk.NamespaceID),
			Schema:      resolveSchema(dk.NamespaceID),
			Object:      dk.Valid,
			Err:         err,
		}
	}
	sn.target = target
	if dk.NamespaceID == catalog.NoNamespace && target.Kind == catalog.KindNamespace {
		vn, ok := dk.Valid.Get()
		if !ok {
			return stagedName{}, UnreadableName{
				NamespaceID: opt.Some(dk.NamespaceID),
				Err:         errInvalidSchemaName,
			}
		}
		sn.valid = vn
		sn.ident = dberr.IdentOf(vn)
	} else if dk.NamespaceID != catalog.NoNamespace && target.Kind == catalog.KindTable {
		vn, ok := dk.Valid.Get()
		if !ok {
			return stagedName{}, UnreadableName{
				NamespaceID: opt.Some(dk.NamespaceID),
				Err:         errInvalidObjectName,
			}
		}
		sn.valid = vn
		sn.ident = dberr.IdentOf(vn)
	}
	return sn, nil
}

func decodeDescriptorEntry(key, raw []byte, found bool) (stagedDesc, error) {
	id, err := catalog.DecodeDescriptorKey(key)
	if err != nil {
		return stagedDesc{}, UnreadableDescriptor{Err: err}
	}
	if !found {
		return stagedDesc{id: id}, nil
	}
	kind, err := catalog.PeekDescriptorKind(raw)
	if err != nil {
		return stagedDesc{}, UnreadableDescriptor{TableID: opt.Some(id), Err: err}
	}
	if kind != catalog.KindTable {
		return stagedDesc{id: id}, nil
	}
	d, err := catalog.DecodeDescriptor(id, raw)
	if err != nil {
		return stagedDesc{}, UnreadableDescriptor{TableID: opt.Some(id), Err: err}
	}
	tbl, isTbl := d.(*catalog.Table)
	if !isTbl {
		return stagedDesc{}, UnreadableDescriptor{TableID: opt.Some(id), Err: errUnexpectedDescriptorKind}
	}
	return stagedDesc{
		id:      id,
		isTable: true,
		class:   classifyTable(tbl),
	}, nil
}

// Projection caches a shard-local incremental view of catalog tables and live
// names. Its methods are safe for concurrent use.
type Projection struct {
	sem   chan struct{}
	state projState
}

// New constructs an empty Projection.
func New() *Projection {
	return &Projection{
		sem:   make(chan struct{}, 1),
		state: newProjState(),
	}
}

func (p *Projection) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case p.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Projection) release() { <-p.sem }

func (p *Projection) refreshLocked(ctx context.Context, v snapshots.View) error {
	if at, ok := p.state.at.Get(); ok {
		deltaKeys, provable := v.CatalogChangesSince(at)
		if provable {
			return p.applyDeltaLocked(ctx, v, deltaKeys)
		}
	}
	return p.rebuildLocked(ctx, v)
}

func (p *Projection) rebuildLocked(ctx context.Context, v snapshots.View) error {
	next := newProjState()
	if err := v.Scan(keys.Name.Tag(), keys.Name.End(), func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sn, err := decodeNameEntry(key, value, true, next.schemaValidName)
		if err != nil {
			return err
		}
		next.applyName(sn)
		return nil
	}); err != nil {
		return err
	}
	if err := v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sd, err := decodeDescriptorEntry(key, value, true)
		if err != nil {
			return err
		}
		next.applyDesc(sd)
		return nil
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	next.at = opt.Some(v.LSN())
	p.state = next
	return nil
}

// schemaResolver overlays staged namespace mutations over p.state without
// mutating p.state so object DecodeNameTarget failures see schema names from
// the same delta.
type schemaResolver struct {
	base    *projState
	removed map[string]bool
	added   map[ids.ObjectID][]namespaceEntry
}

func newSchemaResolver(base *projState) *schemaResolver {
	return &schemaResolver{
		base:    base,
		removed: make(map[string]bool),
		added:   make(map[ids.ObjectID][]namespaceEntry),
	}
}

func (r *schemaResolver) record(sn stagedName) {
	if sn.nsID != catalog.NoNamespace {
		return
	}
	if _, existed := r.base.namespacesByName[sn.name]; existed {
		r.removed[sn.name] = true
	}
	if sn.found && sn.target.Kind == catalog.KindNamespace {
		r.added[sn.target.ID] = append(r.added[sn.target.ID], namespaceEntry{
			id:    sn.target.ID,
			valid: sn.valid,
			ident: sn.ident,
		})
	}
}

func (r *schemaResolver) resolve(nsID catalog.ObjectID) opt.Val[types.ValidName] {
	var bestName string
	var bestValid types.ValidName
	var found bool
	for _, raw := range r.base.namespaceNamesByID[nsID] {
		if r.removed[raw] {
			continue
		}
		entry, ok := r.base.namespacesByName[raw]
		if !ok {
			continue
		}
		if !found || raw < bestName {
			bestName = raw
			bestValid = entry.valid
			found = true
		}
	}
	for _, entry := range r.added[nsID] {
		raw := entry.valid.String()
		if !found || raw < bestName {
			bestName = raw
			bestValid = entry.valid
			found = true
		}
	}
	if !found {
		return opt.None[types.ValidName]()
	}
	return opt.Some(bestValid)
}

func (p *Projection) applyDeltaLocked(ctx context.Context, v snapshots.View, deltaKeys [][]byte) error {
	var relevant [][]byte
	for _, key := range deltaKeys {
		if k, ok := keys.KindOf(key); ok && (k == keys.Descriptor || k == keys.Name) {
			relevant = append(relevant, key)
		}
	}
	if len(relevant) == 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.state.at = opt.Some(v.LSN())
		return nil
	}
	slices.SortFunc(relevant, bytes.Compare)
	relevant = slices.CompactFunc(relevant, bytes.Equal)

	var descs []stagedDesc
	var names []stagedName
	schemas := newSchemaResolver(&p.state)
	for _, key := range relevant {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, found, err := v.Get(key)
		if err != nil {
			return err
		}
		k, _ := keys.KindOf(key)
		if k == keys.Descriptor {
			sd, derr := decodeDescriptorEntry(key, raw, found)
			if derr != nil {
				return derr
			}
			descs = append(descs, sd)
		} else {
			sn, nerr := decodeNameEntry(key, raw, found, schemas.resolve)
			if nerr != nil {
				return nerr
			}
			schemas.record(sn)
			names = append(names, sn)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, sd := range descs {
		p.state.applyDesc(sd)
	}
	for _, sn := range names {
		p.state.applyName(sn)
	}
	p.state.at = opt.Some(v.LSN())
	return nil
}

// ListTTLTables refreshes p against storage and returns the shard's TTL table
// candidates sorted by TableID. It closes the snapshots.View before returning.
func (p *Projection) ListTTLTables(ctx context.Context, storage snapshots.Storage, owns func(hasTenant bool) bool) ([]TTLTableCandidate, error) {
	if err := p.acquire(ctx); err != nil {
		return nil, err
	}
	defer p.release()
	v, err := storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	if err := p.refreshLocked(ctx, v); err != nil {
		return nil, joinCloseErr(err, v.Close())
	}
	out := p.state.listTTLCandidates(owns)
	if cerr := v.Close(); cerr != nil {
		return nil, cerr
	}
	return out, nil
}

// PendingDDLTables refreshes p against storage, rejects any reachable live
// table name missing its 0x08 table definition with MissingDescriptor, and
// returns candidates sorted by TableID along with the open snapshots.View at
// the refreshed LSN. On error, it closes the view before returning.
func (p *Projection) PendingDDLTables(ctx context.Context, storage snapshots.Storage) ([]PendingDDLCandidate, snapshots.View, error) {
	if err := p.acquire(ctx); err != nil {
		return nil, nil, err
	}
	v, err := storage.View()
	if err != nil {
		p.release()
		return nil, nil, snapshots.StateStopped()
	}
	if err := p.refreshLocked(ctx, v); err != nil {
		p.release()
		return nil, nil, joinCloseErr(err, v.Close())
	}
	if id, missing := p.state.firstMissingDescriptor().Get(); missing {
		p.release()
		return nil, nil, joinCloseErr(MissingDescriptor{TableID: id}, v.Close())
	}
	out := p.state.listPendingDDLCandidates()
	p.release()
	return out, v, nil
}

// CrossTenantDMLTables refreshes p against storage, rejects any reachable live
// table name missing its 0x08 table definition with MissingDescriptor, and
// returns candidates expanded across live bindings ordered by (schema name,
// table name) along with the open snapshots.View at the refreshed LSN. On
// error, it closes the view before returning.
func (p *Projection) CrossTenantDMLTables(ctx context.Context, storage snapshots.Storage) ([]CrossTenantDMLCandidate, snapshots.View, error) {
	if err := p.acquire(ctx); err != nil {
		return nil, nil, err
	}
	v, err := storage.View()
	if err != nil {
		p.release()
		return nil, nil, snapshots.StateStopped()
	}
	if err := p.refreshLocked(ctx, v); err != nil {
		p.release()
		return nil, nil, joinCloseErr(err, v.Close())
	}
	if id, missing := p.state.firstMissingDescriptor().Get(); missing {
		p.release()
		return nil, nil, joinCloseErr(MissingDescriptor{TableID: id}, v.Close())
	}
	out := p.state.listCrossTenantDMLCandidates()
	p.release()
	return out, v, nil
}
