package sharedcheck

import (
	"bytes"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// ErrSharedOrderCycle reports that cross-shard SHARED linearization edges form
// a cycle with per-shard commit order or Meta catalog epoch boundaries.
var ErrSharedOrderCycle = errors.New("committed cross-shard SHARED dependencies form a cycle")

// ObjectScope describes the catalog objects modified by a catalog-changing
// Meta commit or touched by a non-Meta commit. When All is true, the commit
// acts as a full catalog barrier.
type ObjectScope struct {
	All         bool
	Tables      map[string]bool
	Streams     map[string]bool
	Types       map[string]bool
	HasStream   bool
	HasConsumer bool
}

// Env holds the read-only indexes, model view, and token bounds passed into
// Tracker queries and updates.
type Env struct {
	History     *checkcore.HistoryIndex
	Idempotency *checkcore.IdempotencyIndex
	Model       checkcore.ModelView
	TokenBounds map[string]checkcore.PageBoundary
}

// Tracker owns the cross-shard SHARED linearizability state. Its fields are
// unexported so only sharedcheck mutates them.
type Tracker struct {
	metaLSNs         []logentry.LSN
	shard0LSNs       []logentry.LSN
	maxSharedLSN     map[ids.ShardID]logentry.LSN
	shardCausalFloor map[logentry.LSN]logentry.LSN
	sharedLinearize  map[logentry.LSN]logentry.LSN
	sharedSeen       map[logentry.LSN]logentry.LSN
	metaChanged      map[logentry.LSN]*ObjectScope
	commitScope      map[logentry.LSN]*ObjectScope
	beforeMeta       map[logentry.LSN]logentry.LSN
}

// Seed supplies initial fixture data for NewTrackerFrom. NewTrackerFrom clones
// every slice and map so callers cannot alias Tracker state.
type Seed struct {
	MetaLSNs         []logentry.LSN
	Shard0LSNs       []logentry.LSN
	MaxSharedLSN     map[ids.ShardID]logentry.LSN
	ShardCausalFloor map[logentry.LSN]logentry.LSN
	SharedLinearize  map[logentry.LSN]logentry.LSN
	SharedSeen       map[logentry.LSN]logentry.LSN
	MetaChanged      map[logentry.LSN]*ObjectScope
	CommitScope      map[logentry.LSN]*ObjectScope
	BeforeMeta       map[logentry.LSN]logentry.LSN
}

// NewTracker returns an initialized Tracker.
func NewTracker() Tracker {
	return Tracker{
		maxSharedLSN:     map[ids.ShardID]logentry.LSN{},
		shardCausalFloor: map[logentry.LSN]logentry.LSN{},
		sharedLinearize:  map[logentry.LSN]logentry.LSN{},
		sharedSeen:       map[logentry.LSN]logentry.LSN{},
		metaChanged:      map[logentry.LSN]*ObjectScope{},
		commitScope:      map[logentry.LSN]*ObjectScope{},
		beforeMeta:       map[logentry.LSN]logentry.LSN{},
	}
}

// NewTrackerFrom returns a Tracker populated with cloned copies of seed.
func NewTrackerFrom(seed Seed) Tracker {
	t := NewTracker()
	t.metaLSNs = slices.Clone(seed.MetaLSNs)
	t.shard0LSNs = slices.Clone(seed.Shard0LSNs)
	maps.Copy(t.maxSharedLSN, seed.MaxSharedLSN)
	maps.Copy(t.shardCausalFloor, seed.ShardCausalFloor)
	maps.Copy(t.sharedLinearize, seed.SharedLinearize)
	maps.Copy(t.sharedSeen, seed.SharedSeen)
	maps.Copy(t.metaChanged, seed.MetaChanged)
	maps.Copy(t.commitScope, seed.CommitScope)
	maps.Copy(t.beforeMeta, seed.BeforeMeta)
	return t
}

func (t *Tracker) ensureMaps() {
	if t.maxSharedLSN == nil {
		t.maxSharedLSN = map[ids.ShardID]logentry.LSN{}
	}
	if t.shardCausalFloor == nil {
		t.shardCausalFloor = map[logentry.LSN]logentry.LSN{}
	}
	if t.sharedLinearize == nil {
		t.sharedLinearize = map[logentry.LSN]logentry.LSN{}
	}
	if t.sharedSeen == nil {
		t.sharedSeen = map[logentry.LSN]logentry.LSN{}
	}
	if t.metaChanged == nil {
		t.metaChanged = map[logentry.LSN]*ObjectScope{}
	}
	if t.commitScope == nil {
		t.commitScope = map[logentry.LSN]*ObjectScope{}
	}
	if t.beforeMeta == nil {
		t.beforeMeta = map[logentry.LSN]logentry.LSN{}
	}
}

// RecordMetaCommit records a catalog-changing Meta commit and its object scope.
func (t *Tracker) RecordMetaCommit(lsn logentry.LSN, scope *ObjectScope) {
	t.ensureMaps()
	t.metaLSNs = append(t.metaLSNs, lsn)
	t.metaChanged[lsn] = scope
}

// RecordShard0Commit records a Shard 0 commit and its object scope.
func (t *Tracker) RecordShard0Commit(lsn logentry.LSN, scope *ObjectScope) {
	t.ensureMaps()
	t.shard0LSNs = append(t.shard0LSNs, lsn)
	t.commitScope[lsn] = scope
}

// AdvanceShardMaxShared raises the Shard 0 causal floor known to sid.
func (t *Tracker) AdvanceShardMaxShared(sid ids.ShardID, floor logentry.LSN) {
	t.ensureMaps()
	t.maxSharedLSN[sid] = max(t.maxSharedLSN[sid], floor)
}

// RecordCommitScope records the object scope for commit lsn.
func (t *Tracker) RecordCommitScope(lsn logentry.LSN, scope *ObjectScope) {
	t.ensureMaps()
	t.commitScope[lsn] = scope
}

// HasCommitScope reports whether commit lsn has a recorded object scope.
func (t *Tracker) HasCommitScope(lsn logentry.LSN) bool {
	if t == nil {
		return false
	}
	_, ok := t.commitScope[lsn]
	return ok
}

// RecordShardCausalFloor saves sid's current Shard 0 floor for commit lsn.
func (t *Tracker) RecordShardCausalFloor(lsn logentry.LSN, sid ids.ShardID) {
	t.ensureMaps()
	t.shardCausalFloor[lsn] = t.maxSharedLSN[sid]
}

// DeleteShardCausalFloor removes the causal floor recorded for commit lsn.
func (t *Tracker) DeleteShardCausalFloor(lsn logentry.LSN) {
	delete(t.shardCausalFloor, lsn)
}

// RecordBeforeMeta records the earlier snapshot at for commit lsn.
func (t *Tracker) RecordBeforeMeta(lsn, at logentry.LSN) {
	t.ensureMaps()
	t.beforeMeta[lsn] = at
}

// HasLinearized reports whether any Data Shard commit linearized against an
// earlier Shard 0 state.
func (t *Tracker) HasLinearized() bool {
	return t != nil && len(t.sharedLinearize) > 0
}

// SharedLinearizeAt returns the earlier Shard 0 LSN commit lsn linearized
// against, if any.
func (t *Tracker) SharedLinearizeAt(lsn logentry.LSN) (logentry.LSN, bool) {
	if t == nil {
		return 0, false
	}
	s0, ok := t.sharedLinearize[lsn]
	return s0, ok
}

// BeforeMetaAt returns the snapshot LSN recorded before Meta commits for lsn,
// if any.
func (t *Tracker) BeforeMetaAt(lsn logentry.LSN) (logentry.LSN, bool) {
	if t == nil {
		return 0, false
	}
	at, ok := t.beforeMeta[lsn]
	return at, ok
}

// SharedSeenAt returns the Shard 0 state observed by commit lsn, or 0.
func (t *Tracker) SharedSeenAt(lsn logentry.LSN) logentry.LSN {
	if t == nil {
		return 0
	}
	return t.sharedSeen[lsn]
}

// ShardCausalFloorAt returns the Shard 0 causal floor recorded at commit lsn.
func (t *Tracker) ShardCausalFloorAt(lsn logentry.LSN) logentry.LSN {
	if t == nil {
		return 0
	}
	return t.shardCausalFloor[lsn]
}

// MetaLSNs returns a copy of catalog-changing Meta commit LSNs in order.
func (t *Tracker) MetaLSNs() []logentry.LSN {
	if t == nil {
		return nil
	}
	return slices.Clone(t.metaLSNs)
}

// Shard0LSNs returns a copy of Shard 0 commit LSNs in order.
func (t *Tracker) Shard0LSNs() []logentry.LSN {
	if t == nil {
		return nil
	}
	return slices.Clone(t.shard0LSNs)
}

// CopyMetaChanged returns a shallow copy of the Meta commit scope map.
func (t *Tracker) CopyMetaChanged() map[logentry.LSN]*ObjectScope {
	if t == nil {
		return nil
	}
	return maps.Clone(t.metaChanged)
}

// MetaScopeChanges carries the catalog mutation headers from one Meta commit
// before the entry is applied to the model.
type MetaScopeChanges struct {
	System         bool
	Other          [][]byte
	Ranges         []logentry.TableDeleteRange
	Names          map[string]catalog.ObjectID
	Tables         map[catalog.ObjectID]*catalog.Table
	StreamNames    map[string]catalog.ObjectID
	Streams        map[catalog.ObjectID]*catalog.Stream
	TypeNames      map[string]catalog.ObjectID
	Types          map[catalog.ObjectID]*catalog.NominalType
	Consumers      map[catalog.ObjectID]*catalog.Consumer
	ConsumerNames  map[string]catalog.ObjectID
	DroppedObjects []catalog.ObjectID
	Deletes        [][]byte
	StreamNamesOf  func(id catalog.ObjectID) iter.Seq[string]
	TypeNamesOf    func(id catalog.ObjectID) iter.Seq[string]
	HasStreamName  func(name string) bool
	HasTypeName    func(name string) bool
}

// CommitScopeChanges carries the row/event/consumer mutation headers from one
// non-Meta commit before the entry is applied to the model.
type CommitScopeChanges struct {
	Events        int
	ConsumerOps   int
	RowTables     map[string]*catalog.Table
	DeletedTables iter.Seq[catalog.ObjectID]
}

// ScopesOverlap reports whether a non-Meta commit scope and a Meta catalog
// change scope share any catalog object. Missing scopes are treated as a full
// barrier.
func ScopesOverlap(commit, meta *ObjectScope) bool {
	if commit == nil || meta == nil || commit.All || meta.All {
		return true
	}
	for name := range commit.Tables {
		if meta.Tables[name] || meta.Streams[name] {
			return true
		}
	}
	for name := range commit.Streams {
		if meta.Streams[name] {
			return true
		}
	}
	for name := range commit.Types {
		if meta.Types[name] {
			return true
		}
	}
	if commit.HasStream && (len(meta.Streams) > 0 || meta.HasConsumer) {
		return true
	}
	if commit.HasConsumer && (meta.HasConsumer || len(meta.Streams) > 0) {
		return true
	}
	return false
}

// ExtractMetaScope collects the catalog objects created, altered, renamed, or
// dropped by a catalog-changing Meta commit before ch is applied to model.
// It fails closed (All = true) on any unhandled catalog mutation.
func ExtractMetaScope(model checkcore.ModelView, ch MetaScopeChanges) *ObjectScope {
	if ch.System {
		return &ObjectScope{All: true}
	}
	if slices.ContainsFunc(ch.Other, checkcore.IsCatalogKey) {
		return &ObjectScope{All: true}
	}
	for _, r := range ch.Ranges {
		if logentry.ChangesCatalog(r) {
			return &ObjectScope{All: true}
		}
	}
	s := &ObjectScope{
		Tables:  map[string]bool{},
		Streams: map[string]bool{},
		Types:   map[string]bool{},
	}
	addTableID := func(id catalog.ObjectID) {
		for _, name := range model.NamedTables(id) {
			s.Tables[name] = true
		}
	}
	addStreamID := func(id catalog.ObjectID) {
		if ch.StreamNamesOf != nil {
			for name := range ch.StreamNamesOf(id) {
				s.Streams[name] = true
			}
		}
	}
	addTypeID := func(id catalog.ObjectID) {
		if ch.TypeNamesOf != nil {
			for name := range ch.TypeNamesOf(id) {
				s.Types[name] = true
			}
		}
	}
	for name := range ch.Names {
		s.Tables[name] = true
	}
	for id, t := range ch.Tables {
		var beforePtr *catalog.Table
		if before, ok := model.TableByID(id); ok {
			beforePtr = &before
		}
		if !RenamesLinksOnly(beforePtr, t) {
			addTableID(id)
		}
	}
	for name := range ch.StreamNames {
		s.Streams[name] = true
	}
	for id := range ch.Streams {
		addStreamID(id)
	}
	for name := range ch.TypeNames {
		s.Types[name] = true
	}
	for id := range ch.Types {
		addTypeID(id)
	}
	if len(ch.Consumers) > 0 || len(ch.ConsumerNames) > 0 {
		s.HasConsumer = true
		for _, d := range ch.Consumers {
			if d != nil {
				addStreamID(d.Stream)
			}
		}
	}
	for _, id := range ch.DroppedObjects {
		addTableID(id)
		addStreamID(id)
		addTypeID(id)
	}
	for _, key := range ch.Deletes {
		if bytes.HasPrefix(key, keys.Name.Tag()) {
			ns, name, err := catalog.DecodeNameKey(key)
			if err != nil || ns != catalog.PublicID {
				s.All = true
				return s
			}
			_, isTable := model.TableID(name)
			switch {
			case isTable:
				s.Tables[name] = true
			case ch.HasStreamName != nil && ch.HasStreamName(name):
				s.Streams[name] = true
			case ch.HasTypeName != nil && ch.HasTypeName(name):
				s.Types[name] = true
			default:
				s.HasConsumer = true
			}
			continue
		}
		if bytes.HasPrefix(key, keys.Descriptor.Tag()) {
			continue
		}
		if checkcore.IsCatalogKey(key) {
			s.All = true
			return s
		}
	}
	if len(s.Tables) == 0 && len(s.Streams) == 0 && len(s.Types) == 0 && !s.HasConsumer {
		s.All = true
	}
	return s
}

func collectSyntaxType(t *syntax.Type, add func(string)) bool {
	if t == nil {
		return true
	}
	if t.Name != nil {
		if t.Name.Schema != nil {
			return false
		}
		add(t.Name.Name.Name)
	}
	if !collectSyntaxType(t.Elem, add) || !collectSyntaxType(t.Key, add) {
		return false
	}
	for _, f := range t.Fields {
		if !collectSyntaxType(f.Type, add) {
			return false
		}
	}
	return true
}

func stmtReadTypes(st syntax.Statement, add func(string)) bool {
	ok := true
	var walkQ func(q *syntax.Query)
	walkE := func(e syntax.Expr) {
		if e == nil || !ok {
			return
		}
		if err := sqlmodel.WalkExpr(e, func(x syntax.Expr) error {
			switch x := x.(type) {
			case *syntax.Cast:
				if !collectSyntaxType(x.Type, add) {
					ok = false
				}
			case *syntax.In:
				if x.Query != nil {
					walkQ(x.Query)
				}
			case *syntax.Exists:
				walkQ(x.Query)
			case *syntax.Subquery:
				walkQ(x.Query)
			case *syntax.ArrayQuery:
				walkQ(x.Query)
			}
			return nil
		}); err != nil {
			ok = false
		}
	}
	walkTableRef := func(ref syntax.TableRef) {
		tf, isTF := ref.(*syntax.TableFunc)
		if !isTF {
			return
		}
		for _, col := range tf.Columns {
			if !collectSyntaxType(col.Type, add) {
				ok = false
			}
		}
		for _, arg := range tf.Args {
			walkE(arg)
		}
	}
	walkQ = func(q *syntax.Query) {
		if q == nil || !ok {
			return
		}
		for _, cte := range q.With {
			walkQ(cte.Query)
		}
		for _, sel := range q.Selects {
			if sel.From != nil {
				walkTableRef(sel.From.First)
				if sel.From.Unnest != nil {
					walkTableRef(sel.From.Unnest)
				}
			}
			for _, it := range sel.Items {
				walkE(it.Expr)
			}
			walkE(sel.Where)
			walkE(sel.Having)
			for _, g := range sel.GroupBy {
				walkE(g)
			}
		}
		for _, o := range q.OrderBy {
			walkE(o.Expr)
		}
		walkE(q.Limit)
	}
	switch s := st.(type) {
	case *syntax.Query:
		walkQ(s)
	case *syntax.Insert:
		walkQ(s.Query)
		for _, row := range s.Values {
			for _, e := range row {
				walkE(e)
			}
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Set {
				walkE(a.Value)
			}
			walkE(s.OnConflict.Where)
		}
		for _, it := range s.Returning {
			walkE(it.Expr)
		}
	case *syntax.Update:
		for _, a := range s.Set {
			walkE(a.Value)
		}
		walkE(s.Where)
		for _, o := range s.OrderBy {
			walkE(o.Expr)
		}
		walkE(s.Limit)
		for _, it := range s.Returning {
			walkE(it.Expr)
		}
	case *syntax.Delete:
		walkE(s.DeadLetters)
		walkE(s.Where)
		for _, o := range s.OrderBy {
			walkE(o.Expr)
		}
		walkE(s.Limit)
		for _, it := range s.Returning {
			walkE(it.Expr)
		}
	case *syntax.TruncateTable:
	default:
		ok = false
	}
	return ok
}

// ExtractOpScope collects the catalog objects referenced by the statements and
// structured request fields of operation i.
func ExtractOpScope(env Env, i int) *ObjectScope {
	return ExtractStmtsScope(env, i, env.History.Statements[i])
}

// ExtractStmtsScope is ExtractOpScope with stmts in place of operation i's statements.
func ExtractStmtsScope(env Env, i int, stmts []syntax.Statement) *ObjectScope {
	sc := &ObjectScope{
		Tables:  map[string]bool{},
		Streams: map[string]bool{},
		Types:   map[string]bool{},
	}
	addTable := func(name string) {
		if name == "" {
			return
		}
		for _, linked := range env.Model.Linked([]string{name}) {
			sc.Tables[linked] = true
		}
	}
	addTarget := func(obj *syntax.ObjectName) bool {
		if obj == nil {
			return true
		}
		if obj.Schema != nil {
			return false
		}
		addTable(obj.Name.Name)
		return true
	}
	addType := func(name string) {
		if name != "" {
			sc.Types[name] = true
		}
	}
	for _, st := range stmts {
		if !StmtReadTables(st, addTable) || !stmtReadTypes(st, addType) {
			sc.All = true
			return sc
		}
		switch st := st.(type) {
		case *syntax.Query:
		case *syntax.Insert:
			if !addTarget(st.Table) {
				sc.All = true
				return sc
			}
		case *syntax.Update:
			if !addTarget(st.Table) {
				sc.All = true
				return sc
			}
		case *syntax.Delete:
			if st.DeadLetters != nil {
				sc.HasConsumer = true
			}
			if !addTarget(st.Table) {
				sc.All = true
				return sc
			}
		case *syntax.TruncateTable:
			if !addTarget(st.Table) {
				sc.All = true
				return sc
			}
		default:
			sc.All = true
			return sc
		}
	}
	if req := env.History.Ops[i].Request; req != nil {
		if ex, ok := req.ExecuteTx(); ok {
			for _, em := range ex.Emits {
				sc.Streams[em.Stream] = true
			}
			if len(ex.Settlements) > 0 {
				sc.HasConsumer = true
			}
		}
	}
	return sc
}

// ExtractCommitScope collects the catalog objects read or written by non-Meta
// commit operation i, with stmts and ch, before ch is applied to the model.
func ExtractCommitScope(env Env, i int, stmts []syntax.Statement, ch CommitScopeChanges) *ObjectScope {
	sc := ExtractStmtsScope(env, i, stmts)
	if sc.All {
		return sc
	}
	if ch.Events > 0 {
		sc.HasStream = true
	}
	if ch.ConsumerOps > 0 {
		sc.HasConsumer = true
	}
	addTable := func(name string) {
		if name == "" {
			return
		}
		for _, linked := range env.Model.Linked([]string{name}) {
			sc.Tables[linked] = true
		}
	}
	seenID := map[catalog.ObjectID]bool{}
	addTableID := func(id catalog.ObjectID) {
		if seenID[id] {
			return
		}
		seenID[id] = true
		for _, name := range env.Model.NamedTables(id) {
			addTable(name)
		}
	}
	for _, t := range ch.RowTables {
		if t != nil {
			addTableID(t.ID)
		}
	}
	if ch.DeletedTables != nil {
		for id := range ch.DeletedTables {
			addTableID(id)
		}
	}
	return sc
}

// LowerShard0By returns the highest Shard 0 commit LSN seen so far whose
// operation succeeded at or before start.
func LowerShard0By(t *Tracker, env Env, start int) logentry.LSN {
	var lower logentry.LSN
	for _, gLSN := range t.shard0LSNs {
		if env.History.CommitEndedBy(env.Idempotency, gLSN, start) {
			lower = max(lower, gLSN)
		}
	}
	return lower
}

// EntryReadsMatch reports whether the non-paginated entry reads in outcome
// agree with the client's response for operation i.
func EntryReadsMatch(h *checkcore.HistoryIndex, outcome checkcore.ProbeOutcome, i int) bool {
	op := h.Ops[i]
	if op.Outcome != history.OK || checkcore.Replayed(op) || len(h.Committed[i]) != 1 {
		return true
	}
	got := checkcore.Results(op)
	if len(got) == 0 {
		return true
	}
	for _, rc := range outcome.Reads() {
		if rc.Step >= len(got) {
			continue
		}
		if checkcore.EntryReadDiff(op.Request.Method(), rc, got[rc.Step]) != "" {
			return false
		}
	}
	return true
}

// StmtReadTables collects the table names read by s (including subqueries and
// ON CONFLICT clauses). It returns false if any query or expression form cannot
// be walked completely.
func StmtReadTables(s syntax.Statement, add func(string)) bool {
	ok := true
	addQuery := func(q *syntax.Query) {
		if q == nil {
			return
		}
		if err := checkcore.QueryTables(q, add); err != nil {
			ok = false
		}
	}
	addExpr := func(e syntax.Expr) {
		if e == nil {
			return
		}
		if err := checkcore.ExprQueries(e, func(sub *syntax.Query) error {
			return checkcore.QueryTables(sub, add)
		}); err != nil {
			ok = false
		}
	}
	switch s := s.(type) {
	case *syntax.Query:
		addQuery(s)
	case *syntax.Insert:
		addQuery(s.Query)
		for _, row := range s.Values {
			for _, e := range row {
				addExpr(e)
			}
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Set {
				addExpr(a.Value)
			}
			addExpr(s.OnConflict.Where)
		}
		for _, it := range s.Returning {
			addExpr(it.Expr)
		}
	case *syntax.Update:
		for _, a := range s.Set {
			addExpr(a.Value)
		}
		addExpr(s.Where)
		for _, o := range s.OrderBy {
			addExpr(o.Expr)
		}
		addExpr(s.Limit)
		for _, it := range s.Returning {
			addExpr(it.Expr)
		}
	case *syntax.Delete:
		addExpr(s.DeadLetters)
		addExpr(s.Where)
		for _, o := range s.OrderBy {
			addExpr(o.Expr)
		}
		addExpr(s.Limit)
		for _, it := range s.Returning {
			addExpr(it.Expr)
		}
	}
	return ok
}

// ReadsShared reports whether any statement of stmts reads a SHARED table.
func ReadsShared(model checkcore.ModelView, stmts []syntax.Statement) bool {
	found := false
	for _, s := range stmts {
		StmtReadTables(s, func(name string) {
			if found {
				return
			}
			for _, linked := range model.Linked([]string{name}) {
				if id, ok := model.TableID(linked); ok {
					if t, has := model.TableByID(id); has && t.Shared {
						found = true
						return
					}
				}
			}
		})
	}
	return found
}

// SharedCommitCandidates returns candidate Shard 0 state LSNs strictly before
// lsn, newest first.
func SharedCommitCandidates(t *Tracker, sid ids.ShardID, lsn logentry.LSN) []logentry.LSN {
	return Shard0States(t, SharedFloorFor(t, sid, lsn, lsn), lsn)
}

// RenamedSharedCandidates returns the Shard 0 states, newest first, for a
// commit at lsn bound against snapshot at.
func RenamedSharedCandidates(t *Tracker, env Env, sid ids.ShardID, lsn, at logentry.LSN) []logentry.LSN {
	floor := SharedFloorFor(t, sid, lsn, at+1)
	for _, r := range env.Model.Renames() {
		if r.LSN <= at {
			floor = max(floor, r.LSN)
		}
	}
	return Shard0States(t, floor, at+1)
}

// LinearizesBefore reports whether commit lsn on sid of operation i, bound at
// snapshot at, comes before each overlapping Meta commit after at.
func LinearizesBefore(t *Tracker, env Env, lsn logentry.LSN, i int, sid ids.ShardID, at logentry.LSN) bool {
	cs := t.commitScope[lsn]
	if cs == nil || cs.All {
		return false
	}
	own := &ObjectScope{Tables: map[string]bool{}, Streams: cs.Streams, Types: cs.Types, HasStream: cs.HasStream, HasConsumer: cs.HasConsumer}
	for name := range cs.Tables {
		if !SharedName(env.Model, name, at) {
			own.Tables[name] = true
		}
	}
	crossed := false
	for _, m := range t.metaLSNs {
		if m <= at || m >= lsn || !ScopesOverlap(cs, t.metaChanged[m]) {
			continue
		}
		if ScopesOverlap(own, t.metaChanged[m]) || env.History.CommitEndedBefore(env.Idempotency, m, i) {
			return false
		}
		for _, x := range env.History.LSNs {
			if x > m && x < lsn && env.History.ShardOf[x] == sid && FollowsMeta(t, env, m, x) {
				return false
			}
		}
		crossed = true
	}
	return crossed
}

// FollowsMeta reports whether commit x must come after Meta commit m.
func FollowsMeta(t *Tracker, env Env, m, x logentry.LSN) bool {
	if op, ok := env.History.CommitOp[x]; ok && env.History.CommitEndedBefore(env.Idempotency, m, op) {
		return true
	}
	if t.shardCausalFloor[x] > m || t.sharedSeen[x] > m {
		return true
	}
	if at, ok := t.beforeMeta[x]; ok && m > at {
		return false
	}
	return ScopesOverlap(t.commitScope[x], t.metaChanged[m])
}

// Shard0States returns the Shard 0 states from floor to below, newest first.
func Shard0States(t *Tracker, floor, below logentry.LSN) []logentry.LSN {
	if floor >= below {
		return nil
	}
	set := map[logentry.LSN]bool{}
	if floor > 0 {
		set[floor] = true
	}
	for _, gLSN := range t.shard0LSNs {
		if gLSN >= floor && gLSN < below {
			set[gLSN] = true
		}
	}
	out := slices.Collect(maps.Keys(set))
	slices.Sort(out)
	slices.Reverse(out)
	return out
}

// SharedFloorFor returns the lowest Shard 0 state that commit lsn on sid can
// have read using Meta commits strictly below before.
func SharedFloorFor(t *Tracker, sid ids.ShardID, lsn, before logentry.LSN) logentry.LSN {
	floor := t.maxSharedLSN[sid]
	cs := t.commitScope[lsn]
	for _, mLSN := range t.metaLSNs {
		if mLSN >= before {
			break
		}
		if ScopesOverlap(cs, t.metaChanged[mLSN]) {
			floor = max(floor, mLSN)
		}
	}
	return floor
}

// RecordSharedSeen updates cross-shard Shard 0 lower bounds and linearization
// metadata after commit lsn succeeded on a Data Shard.
func RecordSharedSeen(t *Tracker, env Env, lsn logentry.LSN, stmts []syntax.Statement, sharedLSN logentry.LSN, fits func(logentry.LSN) (bool, error)) error {
	if !env.History.MultiShard {
		return nil
	}
	sid := env.History.ShardOf[lsn]
	if sid == "" || sid == shardmap.MetaID || sid == shardmap.GlobalID {
		return nil
	}
	t.ensureMaps()
	if sharedLSN != 0 {
		t.sharedLinearize[lsn] = sharedLSN
		t.maxSharedLSN[sid] = max(t.maxSharedLSN[sid], sharedLSN)
		t.sharedSeen[lsn] = sharedLSN
		return nil
	}
	var seen logentry.LSN
	var names []string
	complete := true
	for _, st := range stmts {
		complete = StmtReadTables(st, func(name string) {
			for _, linked := range env.Model.Linked([]string{name}) {
				v, ok := env.Model.Version(linked, lsn)
				if !ok {
					continue
				}
				if v.Shared() && !slices.Contains(names, linked) {
					seen = max(seen, v.LSN)
					names = append(names, linked)
				}
			}
		}) && complete
	}
	if seen == 0 {
		return nil
	}
	if !complete {
		names = nil
	}
	seen, err := EarliestSharedFit(t, env, sid, lsn, seen, names, fits)
	if err != nil {
		return err
	}
	t.maxSharedLSN[sid] = max(t.maxSharedLSN[sid], seen)
	t.sharedSeen[lsn] = seen
	return nil
}

// EarliestSharedFit returns the earliest Shard 0 state from seen back to the
// lower bound of commit lsn on sid where fits reports the same results.
func EarliestSharedFit(t *Tracker, env Env, sid ids.ShardID, lsn, seen logentry.LSN, names []string, fits func(logentry.LSN) (bool, error)) (logentry.LSN, error) {
	floor := SharedFloorFor(t, sid, lsn, lsn)
	var starts []logentry.LSN
	for _, name := range names {
		for vlsn := range env.Model.VersionLSNs(name) {
			if vlsn > floor && vlsn <= seen {
				starts = append(starts, vlsn)
			}
		}
	}
	slices.Sort(starts)
	starts = slices.Compact(starts)
	slices.Reverse(starts)
	low := seen
	for k := range starts {
		s0 := floor
		if k+1 < len(starts) {
			s0 = starts[k+1]
		}
		if s0 == 0 || slices.ContainsFunc(names, func(name string) bool {
			v, ok := env.Model.Version(name, s0)
			return !ok || !v.Shared()
		}) {
			break
		}
		ok, err := fits(s0)
		if err != nil || !ok {
			return low, err
		}
		low = s0
	}
	return low, nil
}

// ObsReadsShared reports whether any observation in obs touches a SHARED table.
func ObsReadsShared(model checkcore.ModelView, obs []checkcore.Observation) bool {
	for _, o := range obs {
		for _, name := range model.Linked(o.Spec.Tables) {
			if t, ok := model.LatestTable(name); ok && t.Shared {
				return true
			}
		}
	}
	return false
}

func isMetaEpoch(t *Tracker, lsn logentry.LSN) bool {
	_, found := slices.BinarySearch(t.metaLSNs, lsn)
	return found
}

func metaEpochAt(t *Tracker, lsn logentry.LSN) logentry.LSN {
	var epoch logentry.LSN
	for _, ml := range t.metaLSNs {
		if ml > lsn {
			break
		}
		epoch = ml
	}
	return epoch
}

func nextMetaLSN(t *Tracker, mLSN logentry.LSN) logentry.LSN {
	for _, ml := range t.metaLSNs {
		if ml > mLSN {
			return ml
		}
	}
	return logentry.LSN(math.MaxUint64)
}

func lastShardLSNBefore(h *checkcore.HistoryIndex, shardID ids.ShardID, limit logentry.LSN) logentry.LSN {
	var best logentry.LSN
	for _, lsn := range h.LSNs {
		if lsn >= limit {
			break
		}
		if h.ShardOf[lsn] == shardID {
			best = lsn
		}
	}
	return best
}

func shardCausalFloorAt(t *Tracker, h *checkcore.HistoryIndex, sid ids.ShardID, tLSN logentry.LSN) logentry.LSN {
	var floor logentry.LSN
	for _, lsn := range h.LSNs {
		if lsn > tLSN {
			break
		}
		if h.ShardOf[lsn] == sid {
			floor = max(floor, t.shardCausalFloor[lsn])
		}
	}
	return floor
}

func tenantCausalFloor(t *Tracker, env Env, sid ids.ShardID, s0LSN logentry.LSN, done []int) logentry.LSN {
	if s0LSN == 0 {
		return 0
	}
	var floor logentry.LSN
	for _, gLSN := range t.shard0LSNs {
		if gLSN > s0LSN {
			break
		}
		gOp, ok := env.History.CommitOp[gLSN]
		if !ok {
			continue
		}
		gStart := env.Idempotency.Started(env.History.Ops, gOp)
		for _, d := range done {
			if env.History.Ops[d].Ended > gStart {
				break
			}
			if at := env.History.Committed[d][0]; env.History.ShardOf[at] == sid {
				floor = max(floor, at)
			}
		}
	}
	return floor
}

type shardLSNInterval struct {
	lsns []logentry.LSN
}

func (iv shardLSNInterval) leastAtOrAbove(target logentry.LSN) (logentry.LSN, bool) {
	idx, _ := slices.BinarySearch(iv.lsns, target)
	if idx >= len(iv.lsns) {
		return 0, false
	}
	return iv.lsns[idx], true
}

// MatchTenantSharedIn checks whether a tenanted read touching a SHARED table
// matches a same-epoch, causally consistent pair of snapshots.
func MatchTenantSharedIn(t *Tracker, env Env, i int, obs []checkcore.Observation, done []int, accept checkcore.AcceptState) (checkcore.SharedSnap, bool, error) {
	const maxPairs = 4096
	sm := shardmap.Default()
	tn, _ := env.History.Ops[i].Request.Tenant.Get()
	sid := sqlmodel.ShardOfTenant(sm, tn)
	opEnd := env.History.Ops[i].Ended

	touched := map[string]bool{}
	for _, o := range obs {
		for _, name := range env.Model.Linked(o.Spec.Tables) {
			touched[name] = true
		}
	}
	touchedNames := slices.Sorted(maps.Keys(touched))

	loM, hiM := env.History.ShardWindow(env.Idempotency, i, done, shardmap.MetaID)
	metaSet := map[logentry.LSN]bool{metaEpochAt(t, loM): true}
	for _, ml := range t.metaLSNs {
		if ml <= loM || ml > hiM {
			continue
		}
		if j, ok := env.History.CommitOp[ml]; ok && opEnd >= 0 && env.Idempotency.Started(env.History.Ops, j) > opEnd {
			break
		}
		metaSet[ml] = true
	}
	metaCands := slices.Sorted(maps.Keys(metaSet))

	lo0, hi0 := env.History.ShardWindow(env.Idempotency, i, done, shardmap.GlobalID)
	loT, hiT := env.History.ShardWindow(env.Idempotency, i, done, ids.ShardID(sid))

	shardIntervals := func(shardID ids.ShardID, mLSN, sLo, sHi logentry.LSN) []shardLSNInterval {
		if sLo > sHi {
			return nil
		}
		changeSet := map[logentry.LSN]bool{}
		for _, name := range touchedNames {
			for vlsn := range env.Model.VersionLSNs(name) {
				if vlsn > sLo && vlsn <= sHi && env.History.ShardOf[vlsn] == shardID {
					changeSet[vlsn] = true
				}
			}
		}
		fingerprint := func(lsn logentry.LSN) string {
			var b strings.Builder
			for _, name := range touchedNames {
				v, vok := env.Model.Version(name, lsn)
				mv, mvok := env.Model.Version(name, mLSN)
				b.WriteString(name)
				if !vok || !v.HasTable() {
					b.WriteString("=nil;")
					continue
				}
				if mvok && mv.HasTable() && v.SameDef(mv) {
					b.WriteString("=s:")
				} else {
					b.WriteString("=p:")
				}
				if shardID == shardmap.GlobalID {
					if v.Shared() {
						for _, kr := range v.Keyed("") {
							b.WriteString(history.RowText(kr.Values))
							b.WriteByte(',')
						}
					}
				} else if v.HasTenant() {
					for _, kr := range v.Keyed(tn) {
						b.WriteString(history.RowText(kr.Values))
						b.WriteByte(',')
					}
				}
				b.WriteByte(';')
			}
			return b.String()
		}

		out := []shardLSNInterval{{lsns: []logentry.LSN{sLo}}}
		curFP := fingerprint(sLo)
		for _, lsn := range env.History.LSNs {
			if lsn <= sLo {
				continue
			}
			if lsn > sHi {
				break
			}
			if env.History.ShardOf[lsn] != shardID {
				continue
			}
			if j, ok := env.History.CommitOp[lsn]; ok && opEnd >= 0 && env.Idempotency.Started(env.History.Ops, j) > opEnd {
				break
			}
			if !changeSet[lsn] {
				out[len(out)-1].lsns = append(out[len(out)-1].lsns, lsn)
				continue
			}
			fp := fingerprint(lsn)
			if fp == curFP {
				out[len(out)-1].lsns = append(out[len(out)-1].lsns, lsn)
				continue
			}
			curFP = fp
			out = append(out, shardLSNInterval{lsns: []logentry.LSN{lsn}})
		}
		return out
	}

	causalWitness := func(tInt, s0Int shardLSNInterval) (logentry.LSN, logentry.LSN, bool) {
		tLSN := tInt.lsns[0]
		s0 := s0Int.lsns[0]
		for {
			needS0 := max(s0, shardCausalFloorAt(t, env.History, ids.ShardID(sid), tLSN))
			nextS0, ok := s0Int.leastAtOrAbove(needS0)
			if !ok {
				return 0, 0, false
			}
			needT := max(tLSN, tenantCausalFloor(t, env, ids.ShardID(sid), nextS0, done))
			nextT, ok := tInt.leastAtOrAbove(needT)
			if !ok {
				return 0, 0, false
			}
			if nextS0 == s0 && nextT == tLSN {
				return tLSN, s0, true
			}
			tLSN, s0 = nextT, nextS0
		}
	}

	evals := 0
	for _, mLSN := range metaCands {
		nextM := nextMetaLSN(t, mLSN)
		floorT := lastShardLSNBefore(env.History, ids.ShardID(sid), mLSN)
		floor0 := lastShardLSNBefore(env.History, shardmap.GlobalID, mLSN)
		tInts := shardIntervals(ids.ShardID(sid), mLSN, max(loT, floorT), min(hiT, nextM-1))
		if len(tInts) == 0 {
			continue
		}
		s0Ints := shardIntervals(shardmap.GlobalID, mLSN, max(lo0, floor0), min(hi0, nextM-1))
		if len(s0Ints) == 0 {
			continue
		}
		for _, tInt := range tInts {
			for _, s0Int := range s0Ints {
				tLSN, s0LSN, ok := causalWitness(tInt, s0Int)
				if !ok {
					continue
				}
				if evals >= maxPairs {
					return checkcore.SharedSnap{}, false, nil
				}
				evals++
				srcOf := func(reqTn string) checkcore.Source {
					return checkcore.TenantSharedSource(env.Model, mLSN, tLSN, s0LSN, reqTn)
				}
				matched, err := env.Model.MatchesWithSource(obs, srcOf, 0, env.TokenBounds)
				if err == nil && matched && accept != nil {
					matched, err = accept(srcOf)
				}
				if err != nil {
					return checkcore.SharedSnap{}, false, err
				}
				if matched {
					return checkcore.SharedSnap{Meta: mLSN, Tenant: tLSN, Shard0: s0LSN}, true, nil
				}
			}
		}
	}
	return checkcore.SharedSnap{}, false, nil
}

// SharedRows are the rows of a SHARED table at a Shard 0 state projected onto
// definition def.
type SharedRows struct {
	v    checkcore.TableVersionView
	hasV bool
	def  catalog.Table
	seen map[string][]sqlmodel.Row
}

// Keyed returns the rows that a read with tenant ID tn sees in the columns of def.
func (r *SharedRows) Keyed(tn string) ([]sqlmodel.Row, error) {
	if out, ok := r.seen[tn]; ok {
		return out, nil
	}
	var out []sqlmodel.Row
	if r.hasV {
		if vt, ok := r.v.Table(); ok {
			out = r.v.Keyed(tn)
			var err error
			if out, err = checkcore.ProjectKeyed(&vt, &r.def, out); err != nil {
				return nil, err
			}
		}
	}
	if r.seen == nil {
		r.seen = map[string][]sqlmodel.Row{}
	}
	r.seen[tn] = out
	return out, nil
}

// SharedAt returns the rows at Shard 0 state s0 of each active named SHARED
// table in model, including empty tables with no stored rows.
func SharedAt(model checkcore.ModelView, s0 logentry.LSN) map[catalog.ObjectID]*SharedRows {
	out := map[catalog.ObjectID]*SharedRows{}
	for id := range model.NamedTableIDs() {
		if _, seen := out[id]; seen {
			continue
		}
		t, ok := model.TableByID(id)
		if !ok || !t.Shared {
			continue
		}
		v, hasV := model.VersionOf(id, s0)
		if hasV && v.HasTable() && !v.Shared() {
			continue
		}
		out[id] = &SharedRows{v: v, hasV: hasV, def: t}
	}
	return out
}

// RenamesLinksOnly reports whether after differs from before only in link
// target names.
func RenamesLinksOnly(before, after *catalog.Table) bool {
	if before == nil || after == nil {
		return false
	}
	named := after.Clone()
	for k, l := range named.Links {
		if old, ok := before.LinkByID(l.ID); ok {
			named.Links[k].TargetSchema, named.Links[k].TargetName = old.TargetSchema, old.TargetName
		}
	}
	for k, in := range named.IncomingTableLinks {
		if j := slices.IndexFunc(before.IncomingTableLinks, func(o catalog.IncomingTableLink) bool { return o.Table == in.Table && o.Link == in.Link }); j >= 0 {
			named.IncomingTableLinks[k].TableName = before.IncomingTableLinks[j].TableName
		}
	}
	return reflect.DeepEqual(before, named)
}

// SharedName reports whether name refers to a SHARED table at LSN at.
func SharedName(model checkcore.ModelView, name string, at logentry.LSN) bool {
	if v, ok := model.Version(name, at); ok && v.HasTable() {
		return v.Shared()
	}
	ids := model.IDsNamed(name)
	if len(ids) == 0 {
		return false
	}
	for _, id := range ids {
		v, ok := model.VersionOf(id, at)
		if !ok || !v.Shared() {
			return false
		}
	}
	return true
}

// CheckSharedIsolation verifies SH-1 at the client request level.
func CheckSharedIsolation(h *checkcore.HistoryIndex, model checkcore.ModelView, f *checkcore.Findings) {
	for i, op := range h.Ops {
		if op.Request == nil || !op.Request.Tenant.IsSome() {
			continue
		}
		if op.Outcome != history.OK && len(h.Committed[i]) == 0 {
			continue
		}
		for j, st := range h.Statements[i] {
			var writeTable string
			switch st := st.(type) {
			case *syntax.Insert:
				if st.Table != nil {
					writeTable = st.Table.Name.Name
				}
			case *syntax.Update:
				writeTable = st.Table.Name.Name
			case *syntax.Delete:
				if st.Table != nil {
					writeTable = st.Table.Name.Name
				}
			case *syntax.TruncateTable:
				writeTable = st.Table.Name.Name
			}
			if writeTable != "" {
				if t, ok := model.LatestTable(writeTable); ok && !t.HasTenant() {
					opTn, _ := op.Request.Tenant.Get()
					f.AddViolation("SH-1", "statement %d of tenanted operation %d (tenant %q) wrote non-tenant table %s", j, op.ID, opTn, writeTable)
				}
			}
			var readNames []string
			StmtReadTables(st, func(name string) {
				if !slices.Contains(readNames, name) {
					readNames = append(readNames, name)
				}
			})
			for _, name := range readNames {
				if t, ok := model.LatestTable(name); ok && !t.HasTenant() && !t.Shared {
					opTn, _ := op.Request.Tenant.Get()
					f.AddViolation("SH-1", "statement %d of tenanted operation %d (tenant %q) read non-SHARED non-tenant table %s", j, op.ID, opTn, name)
				}
			}
		}
	}
}

// ReorderSharedCommits topologically reorders commits satisfying per-shard
// order, Meta epoch boundaries, causal floors, and SHARED linearization bounds.
func ReorderSharedCommits(t *Tracker, env Env, commits []logentry.LSN) ([]logentry.LSN, bool) {
	if !t.HasLinearized() || len(commits) <= 1 {
		return commits, true
	}
	n := len(commits)
	idxOf := make(map[logentry.LSN]int, n)
	for i, lsn := range commits {
		idxOf[lsn] = i
	}
	adj := make([][]int, n)
	indeg := make([]int, n)
	seenEdge := make(map[[2]int]bool, n*2)
	addEdge := func(u, v int) {
		if u == v || u < 0 || v < 0 || seenEdge[[2]int{u, v}] {
			return
		}
		seenEdge[[2]int{u, v}] = true
		adj[u] = append(adj[u], v)
		indeg[v]++
	}

	lastOnShard := map[ids.ShardID]int{}
	var metaIdx []int
	var shard0Idx []int
	for i, lsn := range commits {
		sid := env.History.ShardOf[lsn]
		if prev, ok := lastOnShard[sid]; ok {
			addEdge(prev, i)
		}
		lastOnShard[sid] = i
		if isMetaEpoch(t, lsn) {
			metaIdx = append(metaIdx, i)
		}
		if sid == shardmap.GlobalID {
			shard0Idx = append(shard0Idx, i)
		}
	}

	for _, mPos := range metaIdx {
		mLSN := commits[mPos]
		mOp, hasMOp := env.History.CommitOp[mLSN]
		ms := t.metaChanged[mLSN]
		for j, jLSN := range commits {
			if env.History.ShardOf[jLSN] == shardmap.MetaID {
				continue
			}
			js := t.commitScope[jLSN]
			if j < mPos {
				if (hasMOp && env.History.CommitEndedBefore(env.Idempotency, jLSN, mOp)) || ScopesOverlap(js, ms) {
					addEdge(j, mPos)
				}
			} else {
				jOp, hasJOp := env.History.CommitOp[jLSN]
				ended, overlap := hasJOp && env.History.CommitEndedBefore(env.Idempotency, mLSN, jOp), ScopesOverlap(js, ms)
				if at, ok := t.beforeMeta[jLSN]; ok && mLSN > at && overlap && !ended {
					addEdge(j, mPos)
				} else if ended || overlap {
					addEdge(mPos, j)
				}
			}
		}
	}

	addShard0Floor := func(s0 logentry.LSN, dst int) {
		if u, exists := idxOf[s0]; exists {
			addEdge(u, dst)
		}
		lastG := -1
		for _, gIdx := range shard0Idx {
			if commits[gIdx] <= s0 {
				lastG = gIdx
			} else {
				break
			}
		}
		if lastG >= 0 {
			addEdge(lastG, dst)
		}
	}
	for i, lsn := range commits {
		if floor, ok := t.shardCausalFloor[lsn]; ok && floor > 0 {
			addShard0Floor(floor, i)
		}
		if seen, ok := t.sharedSeen[lsn]; ok {
			addShard0Floor(seen, i)
		}
		if s0, ok := t.sharedLinearize[lsn]; ok {
			addShard0Floor(s0, i)
			for _, gIdx := range shard0Idx {
				if commits[gIdx] > s0 {
					addEdge(i, gIdx)
					break
				}
			}
		}
	}

	done := make([]bool, n)
	out := make([]logentry.LSN, 0, n)
	for range n {
		pick := -1
		for i := range n {
			if !done[i] && indeg[i] == 0 {
				pick = i
				break
			}
		}
		if pick < 0 {
			return nil, false
		}
		done[pick] = true
		out = append(out, commits[pick])
		for _, v := range adj[pick] {
			indeg[v]--
		}
	}
	return out, true
}

// ReorderedReadSlots computes candidate replay slot indices on the reordered
// commits timeline for read-only operation opIdx.
func ReorderedReadSlots(t *Tracker, env Env, opIdx int, obs []checkcore.Observation, commits []logentry.LSN, done []int) []int {
	op := env.History.Ops[opIdx]
	changedLSNs := map[logentry.LSN]bool{}
	for _, o := range obs {
		for _, name := range env.Model.Linked(o.Spec.Tables) {
			for vlsn := range env.Model.VersionLSNs(name) {
				changedLSNs[vlsn] = true
			}
		}
	}
	readScope := ExtractOpScope(env, opIdx)
	affectsRead := func(clsn logentry.LSN) bool {
		if changedLSNs[clsn] {
			return true
		}
		if isMetaEpoch(t, clsn) {
			return ScopesOverlap(readScope, t.metaChanged[clsn])
		}
		return false
	}
	doneEnd := env.History.CommitDoneEnd(done)
	minPos := 0
	maxPos := len(commits)
	for k, clsn := range commits {
		if ended, ok := doneEnd[clsn]; ok && ended <= op.Invoked {
			if affectsRead(clsn) {
				minPos = max(minPos, k+1)
			}
		}
		if j, ok := env.History.CommitOp[clsn]; ok && op.Ended >= 0 && env.Idempotency.Started(env.History.Ops, j) > op.Ended && isMetaEpoch(t, clsn) && affectsRead(clsn) {
			maxPos = min(maxPos, k)
			break
		}
	}
	if maxPos < minPos {
		return nil
	}
	slots := []int{minPos}
	for k := minPos; k < maxPos; k++ {
		clsn := commits[k]
		if j, ok := env.History.CommitOp[clsn]; ok && op.Ended >= 0 && env.Idempotency.Started(env.History.Ops, j) > op.Ended {
			continue
		}
		if affectsRead(clsn) {
			slots = append(slots, k+1)
		}
	}
	return slots
}

// TableScope is the scope of a table of the load from its CREATE TABLE.
type TableScope struct {
	TenantKey, TenantType string
	Shared                bool
	PK                    string
}

func (s TableScope) global() bool { return s.TenantType == "" && !s.Shared }

// TableScopes returns the scope of each table created by CREATE TABLE in stmts.
func TableScopes(stmts [][]syntax.Statement) map[string]TableScope {
	out := map[string]TableScope{}
	mixed := map[string]bool{}
	for _, ss := range stmts {
		for _, s := range ss {
			ct, ok := s.(*syntax.CreateTable)
			if !ok || ct.Name.Schema != nil {
				continue
			}
			sc := TableScope{Shared: ct.Scope == syntax.ScopeShared}
			for _, con := range ct.Constraints {
				if con.Kind == syntax.ConstraintPrimaryKey {
					for _, col := range con.Columns {
						sc.PK += col.Name + ","
					}
				}
			}
			if ct.Scope == syntax.ScopeTenant && ct.TenantKey != nil {
				for _, col := range ct.Columns {
					if col.Name.Name == ct.TenantKey.Name && col.Type != nil && col.Type.Name != nil {
						sc.TenantKey, sc.TenantType = col.Name.Name, col.Type.Name.Name.Name
					}
				}
				if sc.TenantType == "" {
					continue
				}
			}
			name := ct.Name.Name.Name
			if prev, seen := out[name]; seen && prev != sc {
				mixed[name] = true
			}
			out[name] = sc
		}
	}
	for name := range mixed {
		delete(out, name)
	}
	return out
}

// StaticRefusal returns why the server refuses req with INVALID_REQUEST before
// its statements run, or "" when no rule refuses it, and the violated invariant.
func StaticRefusal(req *history.Request, stmts []syntax.Statement, scopes map[string]TableScope) (why, inv string) {
	for j, s := range stmts {
		if ex, ok := s.(*syntax.Explain); ok {
			s = ex.Statement
		}
		q, _ := s.(*syntax.Query)
		tn, hasTn := req.Tenant.Get()
		cross := q != nil && q.CrossTenant
		if cross && hasTn {
			return fmt.Sprintf("statement %d of a request with the tenant %s is CROSS TENANT, which only a Query without a tenant sends", j, tn), "TN-1"
		}
		if cross && req.Method() != history.MethodQuery {
			return fmt.Sprintf("statement %d is CROSS TENANT, which only a Query without a tenant sends", j), "TX-3"
		}
		write, rows := WrittenTable(s)
		if !rows {
			continue
		}
		var names []string
		if write != "" {
			names = append(names, write)
		}
		StmtReadTables(s, func(name string) {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		})
		for _, name := range names {
			sc, known := scopes[name]
			if !known {
				continue
			}
			switch {
			case cross && sc.global():
				return fmt.Sprintf("statement %d is CROSS TENANT, and reads the GLOBAL table %s", j, name), "TX-3"
			case cross:
			case hasTn && sc.global():
				return fmt.Sprintf("statement %d of a request with the tenant %s reads or writes the GLOBAL table %s", j, tn, name), "TN-1"
			case hasTn && sc.TenantType != "" && sc.TenantType != workload.RefTypeName(tn):
				return fmt.Sprintf("statement %d of a request with the tenant %s reads or writes the table %s of the tenant type %s", j, tn, name, sc.TenantType), "TN-1"
			case hasTn && sc.Shared && name == write:
				return fmt.Sprintf("statement %d of a request with the tenant %s writes the SHARED table %s", j, tn, name), "TX-3"
			case !hasTn && sc.TenantType != "":
				return fmt.Sprintf("statement %d of a request without a tenant and without CROSS TENANT reads or writes the table %s with TENANT KEY", j, name), "TX-3"
			}
		}
		if col := assignedKeyColumn(s, scopes); col != "" {
			return fmt.Sprintf("statement %d assigns the column %s of the primary key of the table %s", j, col, write), "TX-3"
		}
		if cross {
			if why := uncorrelatedTenantSubquery(q, scopes); why != "" {
				return fmt.Sprintf("statement %d is CROSS TENANT, and %s", j, why), "TX-3"
			}
		}
	}
	return "", ""
}

func assignedKeyColumn(s syntax.Statement, scopes map[string]TableScope) string {
	var table string
	var set []*syntax.Assignment
	switch st := s.(type) {
	case *syntax.Update:
		table, set = st.Table.Name.Name, st.Set
	case *syntax.Insert:
		if st.Table == nil || st.OnConflict == nil {
			return ""
		}
		table, set = st.Table.Name.Name, st.OnConflict.Set
	default:
		return ""
	}
	sc, known := scopes[table]
	if !known {
		return ""
	}
	for _, a := range set {
		if strings.Contains(","+sc.PK, ","+a.Column.Name+",") {
			return a.Column.Name
		}
	}
	return ""
}

// WrittenTable returns the table whose rows s writes, or "" for a query or a
// write of no table. rows reports whether s reads or writes table rows.
func WrittenTable(s syntax.Statement) (name string, rows bool) {
	switch st := s.(type) {
	case *syntax.Query:
		return "", true
	case *syntax.Insert:
		if st.Table != nil {
			return st.Table.Name.Name, true
		}
		return "", true
	case *syntax.Update:
		return st.Table.Name.Name, true
	case *syntax.Delete:
		if st.Table != nil {
			return st.Table.Name.Name, true
		}
		return "", true
	case *syntax.TruncateTable:
		return st.Table.Name.Name, true
	}
	return "", false
}

func uncorrelatedTenantSubquery(q *syntax.Query, scopes map[string]TableScope) string {
	var why string
	for _, sel := range q.Selects {
		if sel.From == nil {
			continue
		}
		_, outer, err := checkcore.FromName(sel.From.First)
		if err != nil {
			continue
		}
		exprs := []syntax.Expr{sel.Where}
		for _, it := range sel.Items {
			exprs = append(exprs, it.Expr)
		}
		for _, e := range exprs {
			_ = checkcore.ExprQueries(e, func(sub *syntax.Query) error {
				if why == "" {
					why = subqueryBreaksCross(sub, outer, scopes)
				}
				return nil
			})
		}
	}
	return why
}

func subqueryBreaksCross(sub *syntax.Query, outer string, scopes map[string]TableScope) string {
	for _, sel := range sub.Selects {
		if sel.From == nil {
			continue
		}
		name, inner, err := checkcore.FromName(sel.From.First)
		if err != nil || inner == outer {
			continue
		}
		sc, known := scopes[name]
		if !known || sc.TenantType == "" {
			continue
		}
		correlated := false
		visit := func(x syntax.Expr) error {
			if ref, ok := x.(*syntax.ColumnRef); ok && len(ref.Parts) >= 2 && ref.Parts[0].Name == outer {
				correlated = true
			}
			return nil
		}
		_ = sqlmodel.WalkExpr(sel.Where, visit)
		for _, it := range sel.Items {
			_ = sqlmodel.WalkExpr(it.Expr, visit)
		}
		if !correlated {
			continue
		}
		var terms []syntax.Expr
		if ch, ok := sel.Where.(*syntax.Chain); ok && ch.Op == syntax.OpAnd {
			terms = ch.Terms
		} else if sel.Where != nil {
			terms = []syntax.Expr{sel.Where}
		}
		if !slices.ContainsFunc(terms, func(t syntax.Expr) bool { return equatesTenantKey(t, inner, sc.TenantKey, outer) }) {
			return fmt.Sprintf("its correlated subquery on the table %s with TENANT KEY does not equate its TENANT KEY column with a column of %s", name, outer)
		}
	}
	return ""
}

func equatesTenantKey(t syntax.Expr, inner, key, outer string) bool {
	b, ok := t.(*syntax.Binary)
	if !ok || b.Op != syntax.OpEq {
		return false
	}
	isKey := func(e syntax.Expr) bool {
		ref, ok := e.(*syntax.ColumnRef)
		return ok && len(ref.Parts) == 2 && ref.Parts[0].Name == inner && ref.Parts[1].Name == key
	}
	isOuter := func(e syntax.Expr) bool {
		ref, ok := e.(*syntax.ColumnRef)
		return ok && len(ref.Parts) == 2 && ref.Parts[0].Name == outer
	}
	return isKey(b.L) && isOuter(b.R) || isOuter(b.L) && isKey(b.R)
}
