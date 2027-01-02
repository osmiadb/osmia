// Package sharedrefs determines whether SQL statements can read SHARED tables
// and coordinates RefKV ticket barriers and shared-snapshot alignment on Tenant
// Shards.
//
// # Invariants
//
//   - ShardRole is a closed set of four topology roles (SingleShard, MetaShard,
//     GlobalShard, TenantShard). MetaShard carries a non-nil Ref; TenantShard
//     carries a non-empty ShardID, non-nil Barrier, and non-nil Ref. MetaShard
//     and TenantShard return an error at construction if a required field is
//     missing.
//   - IsMultiShard is false only for SingleShard. HoldsShared is true only for
//     SingleShard and GlobalShard; MetaShard and TenantShard hold no
//     authoritative SHARED table data.
//   - RefAccess is constructed only by Coordinator.CrossRef and
//     Coordinator.TenantAccess, so its Ref is always non-nil and
//     OpenRefSnapshot and RefSnapshot perform no nil checks.
//   - On any error returned by Align or afterShared, the input snapshot handle
//     s (and any temporary shared snapshot opened during alignment) is closed.
//   - Align returns (data, shared, nil) with shared != nil only when need(data)
//     returned true and both snapshots share the exact same CatalogVersion.
//   - walkStmt conservatively returns true on nil or unlisted statement types
//     so static reachability analysis never misses a SHARED-table read.
package sharedrefs

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Barrier waits for in-flight RefKV commit checks on a Tenant Shard.
type Barrier interface {
	WaitRefTickets(ctx context.Context, tn keyspace.Tenant) error
	WaitAllRefTickets(ctx context.Context) error
}

// Ref is the projection of the SHARED tables of the Global Shard on a node.
type Ref interface {
	ReadIndex(ctx context.Context) (logentry.LSN, error)
	View() (snapshots.View, error)
	PublishedLSN() logentry.LSN
	Wait(ctx context.Context, lsn logentry.LSN) error
	Check(snapshot logentry.LSN, reads []commitrequest.Range) (commitrequest.Reason, int, bool)
}

// RefAccess pairs a non-nil SHARED-table projection with the snapshot
// registry, catalog cache, and clock needed to open tracked snapshots over it.
// Construct it via Coordinator.CrossRef or Coordinator.TenantAccess.
type RefAccess struct {
	ref      Ref
	snaps    *snapshots.Registry
	catalogs *catalog.Versions
	now      func() time.Time
	monoNow  func() clock.Mono
}

// Ref returns the underlying non-nil SHARED-table projection.
func (a RefAccess) Ref() Ref { return a.ref }

// OpenRefSnapshot catches Ref up to the Global Shard and returns a tracked
// snapshot handle over the projection.
func (a RefAccess) OpenRefSnapshot(ctx context.Context) (*snapshots.Handle, error) {
	if _, err := a.ref.ReadIndex(ctx); err != nil {
		return nil, err
	}
	return a.RefSnapshot()
}

// RefSnapshot returns a tracked snapshot handle over the latest local state of
// Ref without calling ReadIndex.
func (a RefAccess) RefSnapshot() (*snapshots.Handle, error) {
	view, err := a.ref.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	return snapshots.OpenHandle(view, a.snaps, a.now(), a.monoNow(), a.catalogs), nil
}

// TenantAccess holds the topology identity and non-nil SHARED-table
// dependencies of a Tenant Shard.
//
//exhaustruct:enforce
type TenantAccess struct {
	ShardID ids.ShardID
	Barrier Barrier
	Ref     Ref
}

// TenantRef holds the verified topology identity, non-nil ticket barrier, and
// typed SHARED-table projection access of a Tenant Shard.
type TenantRef struct {
	ShardID ids.ShardID
	Barrier Barrier
	RefAccess
}

// ShardRole is the closed union of shard topology roles. Only SingleShard,
// MetaShard, GlobalShard, and TenantShard construct valid values.
//
//sumtype:decl
type ShardRole interface {
	sealedShardRole()
	isMultiShard() bool
	holdsShared() bool
	commitCatchUpShard() opt.Val[ids.ShardID]
	tenantAccess() (TenantAccess, bool)
	crossRef() (Ref, bool)
}

type singleShardRole struct{}

var noTenantAccess TenantAccess

func (singleShardRole) sealedShardRole()                         {}
func (singleShardRole) isMultiShard() bool                       { return false }
func (singleShardRole) holdsShared() bool                        { return true }
func (singleShardRole) commitCatchUpShard() opt.Val[ids.ShardID] { return opt.None[ids.ShardID]() }
func (singleShardRole) tenantAccess() (TenantAccess, bool)       { return noTenantAccess, false }
func (singleShardRole) crossRef() (Ref, bool)                    { return nil, false }

type metaShardRole struct {
	ref Ref
}

func (metaShardRole) sealedShardRole()                         {}
func (metaShardRole) isMultiShard() bool                       { return true }
func (metaShardRole) holdsShared() bool                        { return false }
func (metaShardRole) commitCatchUpShard() opt.Val[ids.ShardID] { return opt.None[ids.ShardID]() }
func (metaShardRole) tenantAccess() (TenantAccess, bool)       { return noTenantAccess, false }
func (r metaShardRole) crossRef() (Ref, bool)                  { return r.ref, true }

type globalShardRole struct{}

func (globalShardRole) sealedShardRole()                         {}
func (globalShardRole) isMultiShard() bool                       { return true }
func (globalShardRole) holdsShared() bool                        { return true }
func (globalShardRole) commitCatchUpShard() opt.Val[ids.ShardID] { return opt.Some(shardmap.GlobalID) }
func (globalShardRole) tenantAccess() (TenantAccess, bool)       { return noTenantAccess, false }
func (globalShardRole) crossRef() (Ref, bool)                    { return nil, false }

type tenantShardRole struct {
	access TenantAccess
}

func (tenantShardRole) sealedShardRole()                           {}
func (tenantShardRole) isMultiShard() bool                         { return true }
func (tenantShardRole) holdsShared() bool                          { return false }
func (r tenantShardRole) commitCatchUpShard() opt.Val[ids.ShardID] { return opt.Some(r.access.ShardID) }
func (r tenantShardRole) tenantAccess() (TenantAccess, bool)       { return r.access, true }
func (r tenantShardRole) crossRef() (Ref, bool)                    { return r.access.Ref, true }

// SingleShard returns the role of a standalone single-shard processor.
func SingleShard() ShardRole { return singleShardRole{} }

// MetaShard returns the role of the Meta Shard processor carrying a non-nil
// SHARED-table projection for CROSS TENANT scatter reads.
func MetaShard(ref Ref) (ShardRole, error) {
	if ref == nil {
		return nil, errors.New("sharedrefs: meta shard requires non-nil ref")
	}
	return metaShardRole{ref: ref}, nil
}

// GlobalShard returns the role of the Global Shard processor in a multi-shard
// node.
func GlobalShard() ShardRole { return globalShardRole{} }

// TenantShard returns the role of a tenant Data Shard processor carrying its
// non-empty shard ID, non-nil ticket barrier, and non-nil SHARED-table
// projection.
func TenantShard(access TenantAccess) (ShardRole, error) {
	if access.ShardID == "" {
		return nil, errors.New("sharedrefs: tenant shard requires non-empty shard ID")
	}
	if access.Barrier == nil {
		return nil, errors.New("sharedrefs: tenant shard requires non-nil barrier")
	}
	if access.Ref == nil {
		return nil, errors.New("sharedrefs: tenant shard requires non-nil ref")
	}
	return tenantShardRole{access: access}, nil
}

// RefTenant converts tn to its keyspace tenant key.
func RefTenant(tn tenant.Key) keyspace.Tenant {
	if id, ok := tn.Get(); ok {
		return keyspace.ForTenant(tn.TypeID(), id)
	}
	return keyspace.NoTenant()
}

// Deps supplies the narrow per-shard dependencies of Coordinator.
//
//exhaustruct:enforce
type Deps struct {
	Role              ShardRole
	Snapshots         *snapshots.Registry
	Catalogs          *catalog.Versions
	Now               func() time.Time
	MonoNow           func() clock.Mono
	ReadLSN           func(ctx context.Context) (logentry.LSN, error)
	ConfirmedSnapshot func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error)
	SnapshotAt        func(ctx context.Context, lsn logentry.LSN, alone bool) (*snapshots.Handle, error)
	CatchUpCatalog    func(ctx context.Context, target logentry.LSN, shardIDs ...ids.ShardID) error
	MinCatalogVersion func(ctx context.Context) (logentry.LSN, bool)
}

// Coordinator manages RefKV ticket waits and shared-table snapshot alignment
// for one shard.
type Coordinator struct {
	deps Deps
}

// NewCoordinator constructs a Coordinator backed by deps. deps.Role must be
// non-nil.
func NewCoordinator(deps Deps) *Coordinator {
	return &Coordinator{deps: deps}
}

// IsMultiShard reports whether the shard belongs to a multi-shard node.
func (c *Coordinator) IsMultiShard() bool {
	return c.deps.Role.isMultiShard()
}

// IsTenantShard reports whether the shard reads SHARED tables from Ref.
func (c *Coordinator) IsTenantShard() bool {
	_, ok := c.deps.Role.tenantAccess()
	return ok
}

// HoldsShared reports whether the shard holds authoritative SHARED-table data.
func (c *Coordinator) HoldsShared() bool {
	return c.deps.Role.holdsShared()
}

// CommitCatchUpShard returns the shard ID that must catch up its catalog before
// committing writes, or None on single-shard and Meta processors.
func (c *Coordinator) CommitCatchUpShard() opt.Val[ids.ShardID] {
	return c.deps.Role.commitCatchUpShard()
}

// TenantAccess returns the TenantRef of a Tenant Shard, or false on other
// shard roles.
func (c *Coordinator) TenantAccess() (TenantRef, bool) {
	ta, ok := c.deps.Role.tenantAccess()
	if !ok {
		return TenantRef{}, false
	}
	return TenantRef{
		ShardID: ta.ShardID,
		Barrier: ta.Barrier,
		RefAccess: RefAccess{
			ref:      ta.Ref,
			snaps:    c.deps.Snapshots,
			catalogs: c.deps.Catalogs,
			now:      c.deps.Now,
			monoNow:  c.deps.MonoNow,
		},
	}, true
}

// CrossRef returns the typed SHARED-table projection access used by CROSS
// TENANT scatter reads on Meta or Tenant Shards, or false when the shard has
// no Ref projection.
func (c *Coordinator) CrossRef() (RefAccess, bool) {
	ref, ok := c.deps.Role.crossRef()
	if !ok {
		return RefAccess{}, false
	}
	return RefAccess{
		ref:      ref,
		snaps:    c.deps.Snapshots,
		catalogs: c.deps.Catalogs,
		now:      c.deps.Now,
		monoNow:  c.deps.MonoNow,
	}, true
}

// WaitAllRefTickets waits for every tenant's in-flight RefKV checks on a
// Tenant Shard and returns nil immediately on other shard roles.
func (c *Coordinator) WaitAllRefTickets(ctx context.Context) error {
	ta, ok := c.deps.Role.tenantAccess()
	if !ok {
		return nil
	}
	return ta.Barrier.WaitAllRefTickets(ctx)
}

// TenantSnapshot waits for tenant tn's pending RefKV ticket checks on a Tenant
// Shard before opening a confirmed snapshot at or after minLSN.
func (c *Coordinator) TenantSnapshot(ctx context.Context, tn tenant.Key, minLSN logentry.LSN) (*snapshots.Handle, error) {
	if ta, ok := c.deps.Role.tenantAccess(); ok {
		if err := ta.Barrier.WaitRefTickets(ctx, RefTenant(tn)); err != nil {
			return nil, err
		}
	}
	return c.deps.ConfirmedSnapshot(ctx, minLSN)
}

// Align returns the Tenant Shard snapshot and, when need(s) returns true, an
// aligned snapshot of the SHARED-table projection at the same catalog version.
// On error, s is closed.
func (c *Coordinator) Align(ctx context.Context, tn tenant.Key, s *snapshots.Handle, minLSN logentry.LSN, need func(*snapshots.Handle) (bool, error)) (*snapshots.Handle, *snapshots.Handle, error) {
	ta, isTenant := c.TenantAccess()
	if !isTenant {
		return s, nil, nil
	}
	for {
		ok, err := need(s)
		if err != nil {
			return nil, nil, errors.Join(err, s.Close())
		}
		if !ok {
			return s, nil, nil
		}
		sVer := s.CatalogVersion()
		minVer, _ := c.deps.MinCatalogVersion(ctx)
		targetVer := max(minVer, sVer)
		if err := c.deps.CatchUpCatalog(ctx, targetVer, shardmap.GlobalID); err != nil {
			return nil, nil, errors.Join(err, s.Close())
		}
		shared, err := ta.OpenRefSnapshot(ctx)
		if err != nil {
			return nil, nil, errors.Join(err, s.Close())
		}
		s, err = c.afterShared(ctx, ta.Barrier, tn, s, minLSN)
		if err != nil {
			return nil, nil, errors.Join(err, shared.Close())
		}
		gVer, dVer := shared.CatalogVersion(), s.CatalogVersion()
		if gVer == sVer && dVer == sVer {
			return s, shared, nil
		}
		target := max(targetVer, sVer, gVer, dVer)
		if cerr := errors.Join(s.Close(), shared.Close()); cerr != nil {
			return nil, nil, cerr
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := c.deps.CatchUpCatalog(ctx, target, ta.ShardID, shardmap.GlobalID); err != nil {
			return nil, nil, err
		}
		s, err = c.TenantSnapshot(ctx, tn, minLSN)
		if err != nil {
			return nil, nil, err
		}
	}
}

// afterShared waits for tenant tn's RefKV ticket checks and ensures the
// returned Tenant Shard snapshot is at or after both minLSN and ReadLSN. On
// error, s is closed.
func (c *Coordinator) afterShared(ctx context.Context, barrier Barrier, tn tenant.Key, s *snapshots.Handle, minLSN logentry.LSN) (*snapshots.Handle, error) {
	if err := barrier.WaitRefTickets(ctx, RefTenant(tn)); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	committed, err := c.deps.ReadLSN(ctx)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	lsn := max(committed, minLSN)
	if s.LSN() >= lsn {
		return s, nil
	}
	if err := s.Close(); err != nil {
		return nil, err
	}
	return c.deps.SnapshotAt(ctx, lsn, false)
}

// StmtReferences reports whether stmt can read a SHARED table in s's catalog.
func StmtReferences(stmt syntax.Statement, s *snapshots.Handle) (bool, error) {
	has, err := s.Catalog().HasSharedTables(s.Scan)
	if err != nil || !has {
		return false, err
	}
	return walkStmt(stmt, s.Catalog().Reader(s.Get))
}

// BatchReferences reports whether any statement in parsed can read a SHARED
// table in s's catalog.
func BatchReferences(parsed []*syntax.Parsed, s *snapshots.Handle) (bool, error) {
	if len(parsed) == 0 {
		return false, nil
	}
	has, err := s.Catalog().HasSharedTables(s.Scan)
	if err != nil || !has {
		return false, err
	}
	cat := s.Catalog().Reader(s.Get)
	for _, ps := range parsed {
		ok, err := walkStmt(ps.Statement, cat)
		if err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

// walkStmt reports whether stmt can read a SHARED table of cat. It may
// over-approximate when a name path shares a link name, and never misses a
// path that follows links to a SHARED table.
func walkStmt(stmt syntax.Statement, cat catalog.Reader) (bool, error) {
	if stmt == nil {
		return true, nil
	}
	r := &refs{cat: cat, objects: map[catalog.ObjectID]sharedObject{}, isOrigin: map[catalog.ObjectID]bool{}}
	// Check stmt before calling syntax.Walk so an unlisted Statement type
	// conservatively counts as referencing SHARED tables instead of panicking.
	act, err := r.visit(stmt)
	if err != nil {
		return false, err
	}
	if act != syntax.WalkContinue {
		return r.result()
	}
	first := true
	syntax.Walk(stmt, func(n syntax.Node) syntax.WalkAction {
		if first {
			first = false
			return syntax.WalkContinue
		}
		a, visitErr := r.visit(n)
		if visitErr != nil {
			err = visitErr
			return syntax.WalkStop
		}
		return a
	})
	if err != nil {
		return false, err
	}
	return r.result()
}

type refs struct {
	cat      catalog.Reader
	objects  map[catalog.ObjectID]sharedObject
	origins  []catalog.ObjectID
	isOrigin map[catalog.ObjectID]bool
	paths    []namePath
	shared   bool
}

type sharedObject struct {
	found  bool
	shared bool
	links  []catalog.Link
}

type namePath struct {
	names []string
	items []namePath
}

type linkEdge struct{ from, to catalog.ObjectID }

func (r *refs) result() (bool, error) {
	if r.shared || len(r.origins) == 0 {
		return r.shared, nil
	}
	edges, err := r.links()
	if err != nil {
		return false, err
	}
	for _, p := range r.paths {
		hit, err := r.follow(p, nil, edges)
		if err != nil {
			return false, err
		}
		if hit {
			return true, nil
		}
	}
	return r.shared, nil
}

func (r *refs) links() (map[string][]linkEdge, error) {
	edges := map[string][]linkEdge{}
	seen := map[catalog.ObjectID]bool{}
	for next := slices.Clone(r.origins); len(next) > 0; {
		id := next[len(next)-1]
		next = next[:len(next)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		obj, err := r.object(id)
		if err != nil {
			return nil, err
		}
		for _, l := range obj.links {
			edges[l.Name] = append(edges[l.Name], linkEdge{from: id, to: l.TargetTable})
			next = append(next, l.TargetTable)
		}
	}
	return edges, nil
}

func (r *refs) follow(p namePath, at []catalog.ObjectID, edges map[string][]linkEdge) (bool, error) {
	for _, name := range p.names {
		var next []catalog.ObjectID
		for _, e := range edges[name] {
			if !r.isOrigin[e.from] && !slices.Contains(at, e.from) || slices.Contains(next, e.to) {
				continue
			}
			obj, err := r.object(e.to)
			if err != nil {
				return false, err
			}
			if obj.shared {
				r.shared = true
				return true, nil
			}
			next = append(next, e.to)
		}
		at = next
	}
	for _, item := range p.items {
		hit, err := r.follow(item, at, edges)
		if err != nil || hit {
			return hit, err
		}
	}
	return false, nil
}

func (r *refs) object(id catalog.ObjectID) (sharedObject, error) {
	if o, ok := r.objects[id]; ok {
		return o, nil
	}
	desc, found, err := r.cat.Descriptor(id)
	if err != nil {
		return sharedObject{}, err
	}
	var o sharedObject
	if found {
		o.found = true
		switch d := desc.(type) {
		case *catalog.Table:
			o.shared, o.links = d.Shared, d.Links
		case *catalog.Stream:
			o.links = d.Schema.Links
		case *catalog.Queue:
			o.links = d.Schema.Links
		case *catalog.Namespace, *catalog.NominalType, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
		}
	}
	r.objects[id] = o
	return o, nil
}

func (r *refs) origin(id catalog.ObjectID) error {
	if r.isOrigin[id] {
		return nil
	}
	o, err := r.object(id)
	if err != nil || !o.found {
		return err
	}
	if o.shared {
		r.shared = true
		return nil
	}
	r.origins = append(r.origins, id)
	r.isOrigin[id] = true
	return nil
}

func (r *refs) resolve(name *syntax.ObjectName) (catalog.NameTarget, bool, error) {
	if r.shared || name == nil || name.Name == nil {
		return catalog.NameTarget{}, false, nil
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	if schema == catalog.SystemName {
		return catalog.NameTarget{}, false, nil
	}
	ns, found, err := r.cat.Name(catalog.NoNamespace, schema)
	if err != nil || !found || ns.Kind != catalog.KindNamespace {
		return catalog.NameTarget{}, false, err
	}
	target, found, err := r.cat.Name(ns.ID, name.Name.Name)
	if err != nil || !found {
		return catalog.NameTarget{}, false, err
	}
	return target, true, nil
}

func (r *refs) name(name *syntax.ObjectName) error {
	target, ok, err := r.resolve(name)
	if err != nil || !ok {
		return err
	}
	return r.target(target)
}

func (r *refs) target(target catalog.NameTarget) error {
	switch target.Kind {
	case catalog.KindTable, catalog.KindStream, catalog.KindQueue:
		return r.origin(target.ID)
	case catalog.KindConsumer:
		desc, found, err := r.cat.Descriptor(target.ID)
		if err != nil {
			return err
		}
		if c, ok := desc.(*catalog.Consumer); found && ok {
			return r.origin(c.Stream)
		}
	case catalog.KindNamespace, catalog.KindType, catalog.KindSchedule, catalog.KindEvent:
	}
	return nil
}

func (r *refs) written(name *syntax.ObjectName) error {
	target, ok, err := r.resolve(name)
	if err != nil || !ok {
		return err
	}
	if err := r.target(target); err != nil {
		return err
	}
	if target.Kind != catalog.KindTable || r.shared {
		return nil
	}
	obj, err := r.object(target.ID)
	if err != nil {
		return err
	}
	for _, l := range obj.links {
		if !l.Enforced {
			continue
		}
		dst, err := r.object(l.TargetTable)
		if err != nil {
			return err
		}
		if dst.shared {
			r.shared = true
			return nil
		}
	}
	return nil
}

func (r *refs) objectArg(a syntax.Expr) error {
	c, ok := a.(*syntax.ColumnRef)
	if !ok || len(c.Parts) > 2 {
		return nil
	}
	if len(c.Parts) == 2 {
		return r.name(syntax.QualifiedObjectName(c.Parts[0], c.Parts[1]))
	}
	return r.name(syntax.UnqualifiedObjectName(c.Parts[len(c.Parts)-1]))
}

func (r *refs) visit(n syntax.Node) (syntax.WalkAction, error) {
	if r.shared {
		return syntax.WalkStop, nil
	}
	switch n := n.(type) {
	case syntax.Statement:
		switch s := n.(type) {
		case *syntax.Query, *syntax.Cancel, *syntax.Settle, *syntax.SetAutoIncrement,
			*syntax.FenceTenant, *syntax.TriggerSchedule, *syntax.DropOutbox:
		case *syntax.Insert:
			if err := r.written(s.Table); err != nil {
				return syntax.WalkStop, err
			}
			if err := r.objectArg(s.DeadLetters); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Update:
			if err := r.written(s.Table); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Delete:
			if err := r.name(s.Table); err != nil {
				return syntax.WalkStop, err
			}
			if err := r.objectArg(s.DeadLetters); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Redrive:
			if err := r.objectArg(s.DeadLetters); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Emit:
			if err := r.name(s.Stream); err != nil {
				return syntax.WalkStop, err
			}
		case *syntax.Explain, *syntax.StartJob, *syntax.Unparsed,
			*syntax.TruncateTable, *syntax.TruncateEvent, *syntax.TruncateStream, *syntax.TruncateQueue,
			*syntax.PurgeTenant, *syntax.UnfenceTenant,
			*syntax.PauseTarget, *syntax.ResumeTarget, *syntax.PauseOutbox, *syntax.PauseBackground,
			*syntax.CreateSchema, *syntax.DropSchema, *syntax.CreateType, *syntax.DropType,
			*syntax.CreateTable, *syntax.AlterTable, *syntax.DropTable,
			*syntax.CreateEvent, *syntax.AlterEvent, *syntax.DropEvent,
			*syntax.CreateStream, *syntax.AlterStream, *syntax.DropStream,
			*syntax.CreateQueue, *syntax.AlterQueue, *syntax.DropQueue,
			*syntax.CreateConsumer, *syntax.AlterConsumer, *syntax.DropConsumer,
			*syntax.CreateSchedule, *syntax.AlterSchedule, *syntax.DropSchedule,
			*syntax.CreateRole, *syntax.DropRole, *syntax.Grant, *syntax.Revoke,
			*syntax.CreateToken, *syntax.AlterToken, *syntax.DropToken,
			*syntax.CreateTokenIssuer, *syntax.AlterTokenIssuer, *syntax.DropTokenIssuer:
			return syntax.WalkSkip, nil
		default:
			r.shared = true
			return syntax.WalkStop, nil
		}
	case *syntax.TableName:
		if err := r.name(n.Name); err != nil {
			return syntax.WalkStop, err
		}
		return syntax.WalkSkip, nil
	case *syntax.TableFunc:
		for _, a := range n.Args {
			if err := r.objectArg(a); err != nil {
				return syntax.WalkStop, err
			}
		}
	case *syntax.ColumnRef:
		r.paths = append(r.paths, namePath{names: identNames(n.Parts)})
		return syntax.WalkSkip, nil
	case *syntax.Fold:
		if err := r.fold(n); err != nil {
			return syntax.WalkStop, err
		}
		return syntax.WalkSkip, nil
	}
	if r.shared {
		return syntax.WalkStop, nil
	}
	return syntax.WalkContinue, nil
}

func (r *refs) fold(e *syntax.Fold) error {
	var err error
	walk := func(n syntax.Node) syntax.WalkAction {
		a, visitErr := r.visit(n)
		if visitErr != nil {
			err = visitErr
			return syntax.WalkStop
		}
		return a
	}
	var p namePath
	if c, ok := e.First.(*syntax.ColumnRef); ok {
		p.names = identNames(c.Parts)
	} else {
		syntax.Walk(e.First, walk)
		if err != nil {
			return err
		}
	}
	for _, st := range e.Steps {
		if st.Op == syntax.OpField {
			p.names = append(p.names, st.Name.Name)
			continue
		}
		if st.Op == syntax.OpProject {
			p.items = projectPaths(st.Project)
		}
		syntax.Walk(st.Y, walk)
		if err != nil {
			return err
		}
		r.paths = append(r.paths, p)
		p = namePath{}
	}
	r.paths = append(r.paths, p)
	return nil
}

func projectPaths(items []*syntax.ProjectItem) []namePath {
	paths := make([]namePath, len(items))
	for i, it := range items {
		paths[i] = namePath{names: identNames(it.Parts), items: projectPaths(it.Items)}
	}
	return paths
}

func identNames(ids []*syntax.Ident) []string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = id.Name
	}
	return names
}
