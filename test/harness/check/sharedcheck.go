package check

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// ErrSharedOrderCycle reports that cross-shard SHARED linearization edges form
// a cycle with per-shard commit order or Meta catalog epoch boundaries.
var ErrSharedOrderCycle = errors.New("committed cross-shard SHARED dependencies form a cycle")

// sharedSnap identifies a matched cross-shard snapshot for a tenanted read
// that touched a SHARED table.
type sharedSnap struct {
	meta   logentry.LSN
	tenant logentry.LSN
	shard0 logentry.LSN
}

// objectScope describes the catalog objects modified by a catalog-changing
// Meta commit or touched by a non-Meta commit. When all is true, the commit
// acts as a full catalog barrier.
type objectScope struct {
	all         bool
	tables      map[string]bool
	streams     map[string]bool
	types       map[string]bool
	hasStream   bool
	hasConsumer bool
}

// scopesOverlap reports whether a non-Meta commit scope and a Meta catalog
// change scope share any catalog object. Missing scopes are treated as a full
// barrier.
func scopesOverlap(commit, meta *objectScope) bool {
	if commit == nil || meta == nil || commit.all || meta.all {
		return true
	}
	for name := range commit.tables {
		if meta.tables[name] || meta.streams[name] {
			return true
		}
	}
	for name := range commit.streams {
		if meta.streams[name] {
			return true
		}
	}
	for name := range commit.types {
		if meta.types[name] {
			return true
		}
	}
	if commit.hasStream && (len(meta.streams) > 0 || meta.hasConsumer) {
		return true
	}
	if commit.hasConsumer && (meta.hasConsumer || len(meta.streams) > 0) {
		return true
	}
	return false
}

// extractMetaScope collects the catalog objects created, altered, renamed, or
// dropped by a catalog-changing Meta commit before ch is applied to c.model.
// It fails closed (all = true) on any unhandled catalog mutation.
func (c *TxChecker) extractMetaScope(ch *entryChanges) *objectScope {
	if ch.system {
		return &objectScope{all: true}
	}
	if slices.ContainsFunc(ch.other, IsCatalogKey) {
		return &objectScope{all: true}
	}
	for _, r := range ch.ranges {
		if logentry.ChangesCatalog(r) {
			return &objectScope{all: true}
		}
	}
	s := &objectScope{
		tables:  map[string]bool{},
		streams: map[string]bool{},
		types:   map[string]bool{},
	}
	addTableID := func(id catalog.ObjectID) {
		for name, tid := range c.model.names {
			if tid == id {
				s.tables[name] = true
			}
		}
	}
	addStreamID := func(id catalog.ObjectID) {
		for name, sid := range c.model.streams {
			if sid == id {
				s.streams[name] = true
			}
		}
	}
	addTypeID := func(id catalog.ObjectID) {
		for name, tid := range c.model.typeNames {
			if tid == id {
				s.types[name] = true
			}
		}
	}
	for name := range ch.names {
		s.tables[name] = true
	}
	for id, t := range ch.tables {
		if !renamesLinksOnly(c.model.tables[id], t) {
			addTableID(id)
		}
	}
	for name := range ch.streamNames {
		s.streams[name] = true
	}
	for id := range ch.streams {
		addStreamID(id)
	}
	for name := range ch.typeNames {
		s.types[name] = true
	}
	for id := range ch.types {
		addTypeID(id)
	}
	if len(ch.consumers) > 0 || len(ch.consumerNames) > 0 {
		s.hasConsumer = true
		for _, d := range ch.consumers {
			if d != nil {
				addStreamID(d.Stream)
			}
		}
	}
	for _, id := range ch.droppedObjects {
		addTableID(id)
		addStreamID(id)
		addTypeID(id)
	}
	for _, key := range ch.deletes {
		if bytes.HasPrefix(key, keys.Name.Tag()) {
			ns, name, err := catalog.DecodeNameKey(key)
			if err != nil || ns != catalog.PublicID {
				s.all = true
				return s
			}
			switch {
			case c.model.names[name] != 0:
				s.tables[name] = true
			case c.model.streams[name] != 0:
				s.streams[name] = true
			case c.model.typeNames[name] != 0:
				s.types[name] = true
			default:
				s.hasConsumer = true
			}
			continue
		}
		if bytes.HasPrefix(key, keys.Descriptor.Tag()) {
			continue
		}
		if IsCatalogKey(key) {
			s.all = true
			return s
		}
	}
	if len(s.tables) == 0 && len(s.streams) == 0 && len(s.types) == 0 && !s.hasConsumer {
		s.all = true
	}
	return s
}

// collectSyntaxType records all named nominal types referenced inside t. It
// returns false if a schema-qualified type name is encountered.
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

// stmtReadTypes collects all named nominal types referenced in CAST and
// FROM unnest(...) column annotations within st. It returns false if any
// expression or type form cannot be walked completely.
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

// extractOpScope collects the catalog objects referenced by the statements and
// structured request fields of operation i. It fails closed (all = true) on
// any statement, expression, or qualified object form it cannot analyze.
func (c *TxChecker) extractOpScope(i int) *objectScope {
	return c.extractStmtsScope(i, c.statements[i])
}

// extractStmtsScope is extractOpScope with the statements stmts in place of
// the statements of operation i.
func (c *TxChecker) extractStmtsScope(i int, stmts []syntax.Statement) *objectScope {
	s := &objectScope{
		tables:  map[string]bool{},
		streams: map[string]bool{},
		types:   map[string]bool{},
	}
	addTable := func(name string) {
		if name == "" {
			return
		}
		for _, linked := range c.model.linked([]string{name}) {
			s.tables[linked] = true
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
			s.types[name] = true
		}
	}
	for _, st := range stmts {
		if !stmtReadTables(st, addTable) || !stmtReadTypes(st, addType) {
			s.all = true
			return s
		}
		switch st := st.(type) {
		case *syntax.Query:
		case *syntax.Insert:
			if !addTarget(st.Table) {
				s.all = true
				return s
			}
		case *syntax.Update:
			if !addTarget(st.Table) {
				s.all = true
				return s
			}
		case *syntax.Delete:
			if st.DeadLetters != nil {
				s.hasConsumer = true
			}
			if !addTarget(st.Table) {
				s.all = true
				return s
			}
		case *syntax.TruncateTable:
			if !addTarget(st.Table) {
				s.all = true
				return s
			}
		default:
			// PURGE TENANT and any unexpected statements act as a full barrier.
			s.all = true
			return s
		}
	}
	if req := c.ops[i].Request; req != nil {
		for _, em := range req.Emits {
			s.streams[em.Stream] = true
		}
		if len(req.Settlements) > 0 {
			s.hasConsumer = true
		}
	}
	return s
}

// extractCommitScope collects the catalog objects read or written by non-Meta
// commit operation i, with the statements stmts and the changes ch, before ch
// is applied to c.model.
func (c *TxChecker) extractCommitScope(i int, stmts []syntax.Statement, ch *entryChanges) *objectScope {
	s := c.extractStmtsScope(i, stmts)
	if s.all {
		return s
	}
	if len(ch.events) > 0 {
		s.hasStream = true
	}
	if len(ch.cstate) > 0 {
		s.hasConsumer = true
	}
	addTable := func(name string) {
		if name == "" {
			return
		}
		for _, linked := range c.model.linked([]string{name}) {
			s.tables[linked] = true
		}
	}
	seenID := map[catalog.ObjectID]bool{}
	addTableID := func(id catalog.ObjectID) {
		if seenID[id] {
			return
		}
		seenID[id] = true
		for name, tid := range c.model.names {
			if tid == id {
				addTable(name)
			}
		}
	}
	for _, t := range ch.rowTables {
		if t != nil {
			addTableID(t.ID)
		}
	}
	for _, ref := range ch.deletedRows {
		addTableID(ref.table)
	}
	return s
}

// commitEndedBefore reports whether commitLSN's operation (or any retried send
// of its key group that maps uniquely to commitLSN) succeeded before operation
// opIdx started.
func (c *TxChecker) commitEndedBefore(commitLSN logentry.LSN, opIdx int) bool {
	return c.commitEndedBy(commitLSN, c.started(opIdx))
}

// commitEndedBy reports whether commitLSN's operation (or any retried send of
// its key group that maps uniquely to commitLSN) succeeded at or before the
// index start of the history.
func (c *TxChecker) commitEndedBy(commitLSN logentry.LSN, start int) bool {
	gOp, ok := c.commitOp[commitLSN]
	if !ok {
		return false
	}
	for _, d := range c.sends(gOp) {
		if c.ops[d].Outcome == history.OK && len(c.committed[d]) == 1 && c.ops[d].Ended >= 0 && c.ops[d].Ended <= start {
			return true
		}
	}
	return false
}

// lowerShard0By returns the highest Shard 0 commit LSN seen so far whose
// operation (or any retried send of its key group) succeeded at or before the
// index start of the history.
func (c *TxChecker) lowerShard0By(start int) logentry.LSN {
	var lower logentry.LSN
	for _, gLSN := range c.shard0LSNs {
		if c.commitEndedBy(gLSN, start) {
			lower = max(lower, gLSN)
		}
	}
	return lower
}

// entryReadsMatch reports whether the non-paginated entry reads recorded since
// before agree with the client's response for operation i.
func (c *TxChecker) entryReadsMatch(before checkMark, i int) bool {
	op := c.ops[i]
	if op.Outcome != history.OK || Replayed(op) || len(c.committed[i]) != 1 {
		return true
	}
	got := results(op)
	if len(got) == 0 {
		return true
	}
	for _, rc := range c.entryReads[before.reads:] {
		if rc.step >= len(got) {
			continue
		}
		if entryReadDiff(op.Request.Method, rc, got[rc.step]) != "" {
			return false
		}
	}
	return true
}

// stmtReadTables collects the table names read by s (including subqueries and
// ON CONFLICT clauses). It returns false if any query or expression form cannot
// be walked completely.
func stmtReadTables(s syntax.Statement, add func(string)) bool {
	ok := true
	addQuery := func(q *syntax.Query) {
		if q == nil {
			return
		}
		if err := queryTables(q, add); err != nil {
			ok = false
		}
	}
	addExpr := func(e syntax.Expr) {
		if e == nil {
			return
		}
		if err := exprQueries(e, func(sub *syntax.Query) error {
			return queryTables(sub, add)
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

// readsShared reports whether any statement of stmts reads a SHARED table.
func (c *TxChecker) readsShared(stmts []syntax.Statement) bool {
	found := false
	for _, s := range stmts {
		stmtReadTables(s, func(name string) {
			if found {
				return
			}
			for _, linked := range c.model.linked([]string{name}) {
				if id, ok := c.model.names[linked]; ok {
					if t := c.model.tables[id]; t != nil && t.Shared {
						found = true
						return
					}
				}
			}
		})
	}
	return found
}

// sharedCommitCandidates returns candidate Shard 0 state LSNs strictly before
// lsn that respect per-shard causality (c.maxSharedLSN[sid], which includes
// the last Shard 0 commit that ended before the send that made the commit
// started) and every catalog-changing Meta commit before lsn that modified a
// catalog object touched by commit lsn. Real-time ordering
// against unrelated Meta commits is enforced in reorderSharedCommits so a
// transaction that began before an unrelated Meta DDL synced can still
// linearize cleanly before a concurrent Shard 0 commit. Candidates are ordered
// newest first.
func (c *TxChecker) sharedCommitCandidates(sid ids.ShardID, lsn logentry.LSN) []logentry.LSN {
	return c.shard0States(c.sharedFloor(sid, lsn, lsn), lsn)
}

// renamedSharedCandidates returns the Shard 0 states, newest first, at which
// the commit at lsn on the Data Shard sid of a transaction whose statements
// bound against the catalog of the state at at (renameSnapshots) can have
// read its SHARED tables: those whose catalog has the names of that
// catalog, from the last rename at or before at up to at. A later state has
// the names of a rename that the statements did not see, and an earlier
// state is a candidate of an earlier snapshot, so each Shard 0 state is a
// candidate of one snapshot alone. Their lowest state is that of sharedFloor
// with the catalog-changing Meta commits at or before at.
func (c *TxChecker) renamedSharedCandidates(sid ids.ShardID, lsn, at logentry.LSN) []logentry.LSN {
	floor := c.sharedFloor(sid, lsn, at+1)
	for _, r := range c.model.renames {
		if r.lsn <= at {
			floor = max(floor, r.lsn)
		}
	}
	return c.shard0States(floor, at+1)
}

// linearizesBefore reports whether the commit at lsn on the Data Shard sid
// of operation i, which ran in the names of the snapshot at at on a Shard 0
// state before at (renamedSharedCandidates), comes before each Meta commit
// after at that changes an object that it touches, with the statements of
// its operation. Its reads of the SHARED tables are of the state before
// those Meta commits, and a Shard 0 commit after that state can have to come
// before them, so after them it has no place. It does when each such Meta
// commit, of which there is one at least, changes no object of the commit
// but the SHARED tables that it reads, did not end before the operation
// started, and has after it no commit on sid before lsn that must come
// after it (followsMeta), which the order of the shard puts before the
// commit.
func (c *TxChecker) linearizesBefore(lsn logentry.LSN, i int, sid ids.ShardID, at logentry.LSN) bool {
	cs := c.commitScope[lsn]
	if cs == nil || cs.all {
		return false
	}
	own := &objectScope{tables: map[string]bool{}, streams: cs.streams, types: cs.types, hasStream: cs.hasStream, hasConsumer: cs.hasConsumer}
	for name := range cs.tables {
		if !c.model.sharedName(name, at) {
			own.tables[name] = true
		}
	}
	crossed := false
	for _, m := range c.metaLSNs {
		if m <= at || m >= lsn || !scopesOverlap(cs, c.metaChanged[m]) {
			continue
		}
		if scopesOverlap(own, c.metaChanged[m]) || c.commitEndedBefore(m, i) {
			return false
		}
		for _, x := range c.lsns {
			if x > m && x < lsn && c.shardOf[x] == sid && c.followsMeta(m, x) {
				return false
			}
		}
		crossed = true
	}
	return crossed
}

// followsMeta reports whether the commit at x must come after the Meta
// commit at m, as the serial order puts them (reorderSharedCommits): m
// ended before the operation of x started, x read a Shard 0 state after m,
// or x touches an object that m changes and does not come before m with the
// names of a snapshot before m (linearizesBefore).
func (c *TxChecker) followsMeta(m, x logentry.LSN) bool {
	if op, ok := c.commitOp[x]; ok && c.commitEndedBefore(m, op) {
		return true
	}
	if c.shardCausalFloor[x] > m || c.sharedSeen[x] > m {
		return true
	}
	if at, ok := c.beforeMeta[x]; ok && m > at {
		return false
	}
	return scopesOverlap(c.commitScope[x], c.metaChanged[m])
}

// shard0States returns the Shard 0 states from floor to before below,
// newest first: floor, and each Shard 0 commit after it.
func (c *TxChecker) shard0States(floor, below logentry.LSN) []logentry.LSN {
	if floor >= below {
		return nil
	}
	set := map[logentry.LSN]bool{}
	if floor > 0 {
		set[floor] = true
	}
	for _, gLSN := range c.shard0LSNs {
		if gLSN >= floor && gLSN < below {
			set[gLSN] = true
		}
	}
	out := slices.Collect(maps.Keys(set))
	slices.Sort(out)
	slices.Reverse(out)
	return out
}

// sharedFloor returns the lowest Shard 0 state that the commit at lsn on the
// Data Shard sid can have read: c.maxSharedLSN[sid], or a later
// catalog-changing Meta commit at an LSN below before that modified a
// catalog object that the commit touches. sharedCommitCandidates takes the
// Meta commits before the commit.
func (c *TxChecker) sharedFloor(sid ids.ShardID, lsn, before logentry.LSN) logentry.LSN {
	floor := c.maxSharedLSN[sid]
	cs := c.commitScope[lsn]
	for _, mLSN := range c.metaLSNs {
		if mLSN >= before {
			break
		}
		if scopesOverlap(cs, c.metaChanged[mLSN]) {
			floor = max(floor, mLSN)
		}
	}
	return floor
}

// recordSharedSeen updates cross-shard Shard 0 lower bounds and linearization
// metadata after commit lsn succeeded on Data Shard sid with the statements
// stmts: those of its operation, or those with the names after the renames
// that the transaction ran across (boundSteps). A commit that
// ran on the latest Shard 0 state (sharedLSN zero) has as its lower bound
// the earliest Shard 0 state on which fits reports the same results
// (earliestSharedFit), so that a change of a row of a SHARED table that its
// reads do not see does not raise the bound. A statement whose tables
// stmtReadTables cannot list keeps the bound at the latest version of the
// SHARED tables that the commit reads.
func (c *TxChecker) recordSharedSeen(lsn logentry.LSN, stmts []syntax.Statement, sharedLSN logentry.LSN, fits func(logentry.LSN) (bool, error)) error {
	if !c.multiShard {
		return nil
	}
	sid := c.shardOf[lsn]
	if sid == "" || sid == shardmap.MetaID || sid == shardmap.GlobalID {
		return nil
	}
	if sharedLSN != 0 {
		c.sharedLinearize[lsn] = sharedLSN
		c.maxSharedLSN[sid] = max(c.maxSharedLSN[sid], sharedLSN)
		c.sharedSeen[lsn] = sharedLSN
		return nil
	}
	var seen logentry.LSN
	var names []string
	complete := true
	for _, s := range stmts {
		complete = stmtReadTables(s, func(name string) {
			for _, linked := range c.model.linked([]string{name}) {
				v := c.model.version(linked, lsn)
				if v.table != nil && v.table.Shared && !slices.Contains(names, linked) {
					seen = max(seen, v.lsn)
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
	seen, err := c.earliestSharedFit(sid, lsn, seen, names, fits)
	if err != nil {
		return err
	}
	c.maxSharedLSN[sid] = max(c.maxSharedLSN[sid], seen)
	c.sharedSeen[lsn] = seen
	return nil
}

// obsReadsShared reports whether any observation in obs touches a SHARED table.
func (c *TxChecker) obsReadsShared(obs []observation) bool {
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			if t := c.latestTable(name); t != nil && t.Shared {
				return true
			}
		}
	}
	return false
}

// isMetaEpoch reports whether lsn is a catalog-changing Meta commit recorded
// in c.metaLSNs.
func (c *TxChecker) isMetaEpoch(lsn logentry.LSN) bool {
	_, found := slices.BinarySearch(c.metaLSNs, lsn)
	return found
}

// metaEpochAt returns the latest catalog-changing Meta commit LSN at or before
// lsn, or 0 if none exists.
func (c *TxChecker) metaEpochAt(lsn logentry.LSN) logentry.LSN {
	var epoch logentry.LSN
	for _, ml := range c.metaLSNs {
		if ml > lsn {
			break
		}
		epoch = ml
	}
	return epoch
}

// nextMetaLSN returns the first catalog-changing Meta commit LSN strictly
// greater than mLSN, or math.MaxUint64 if mLSN is at or after the last one.
func (c *TxChecker) nextMetaLSN(mLSN logentry.LSN) logentry.LSN {
	for _, ml := range c.metaLSNs {
		if ml > mLSN {
			return ml
		}
	}
	return logentry.LSN(math.MaxUint64)
}

// lastShardLSNBefore returns the highest commit LSN on shardID strictly less
// than limit, or 0 if none exists.
func (c *TxChecker) lastShardLSNBefore(shardID ids.ShardID, limit logentry.LSN) logentry.LSN {
	var best logentry.LSN
	for _, lsn := range c.lsns {
		if lsn >= limit {
			break
		}
		if c.shardOf[lsn] == shardID {
			best = lsn
		}
	}
	return best
}

// shardCausalFloorAt returns the highest Shard 0 commit LSN causally preceding
// or observed by any commit on sid at or before tLSN.
func (c *TxChecker) shardCausalFloorAt(sid ids.ShardID, tLSN logentry.LSN) logentry.LSN {
	var floor logentry.LSN
	for _, lsn := range c.lsns {
		if lsn > tLSN {
			break
		}
		if c.shardOf[lsn] == sid {
			floor = max(floor, c.shardCausalFloor[lsn])
		}
	}
	return floor
}

// tenantCausalFloor returns the highest commit LSN on sid that causally
// preceded Shard 0 commit s0LSN (i.e. succeeded in done before s0LSN or any
// earlier Shard 0 commit started).
func (c *TxChecker) tenantCausalFloor(sid ids.ShardID, s0LSN logentry.LSN, done []int) logentry.LSN {
	if s0LSN == 0 {
		return 0
	}
	var floor logentry.LSN
	for _, gLSN := range c.shard0LSNs {
		if gLSN > s0LSN {
			break
		}
		gOp, ok := c.commitOp[gLSN]
		if !ok {
			continue
		}
		gStart := c.started(gOp)
		for _, d := range done {
			if c.ops[d].Ended > gStart {
				break
			}
			if at := c.committed[d][0]; c.shardOf[at] == sid {
				floor = max(floor, at)
			}
		}
	}
	return floor
}

// commitDoneEnd maps each committed LSN to the earliest Ended index of an
// operation in done that returned OK for that commit.
func (c *TxChecker) commitDoneEnd(done []int) map[logentry.LSN]int {
	out := make(map[logentry.LSN]int, len(done))
	for _, d := range done {
		lsn := c.committed[d][0]
		if prev, ok := out[lsn]; !ok || c.ops[d].Ended < prev {
			out[lsn] = c.ops[d].Ended
		}
	}
	return out
}

// shardLSNInterval is a contiguous sequence of valid commit LSNs on one shard
// that produce an identical state on the tables touched by a read.
type shardLSNInterval struct {
	lsns []logentry.LSN
}

// leastAtOrAbove returns the smallest LSN in iv.lsns that is >= target, or
// (0, false) if target exceeds the interval.
func (iv shardLSNInterval) leastAtOrAbove(target logentry.LSN) (logentry.LSN, bool) {
	idx, _ := slices.BinarySearch(iv.lsns, target)
	if idx >= len(iv.lsns) {
		return 0, false
	}
	return iv.lsns[idx], true
}

// matchTenantSharedIn checks whether a tenanted read that touches a SHARED
// table matches a same-epoch, causally consistent pair of snapshots
// (tenantShardLSN, shard0LSN) within each shard's real-time window, preserving
// TX-3 causality and TX-4 read-after-write visibility on both shards. A pair
// must also pass accept, when it is not nil.
func (c *TxChecker) matchTenantSharedIn(i int, obs []observation, done []int, accept acceptState) (sharedSnap, bool, error) {
	const maxPairs = 4096
	sm := shardmap.Default()
	tn := c.ops[i].Request.Tenant
	sid := sqlmodel.ShardOfTenant(sm, tn)
	opEnd := c.ops[i].Ended

	touched := map[string]bool{}
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			touched[name] = true
		}
	}
	touchedNames := slices.Collect(maps.Keys(touched))
	slices.Sort(touchedNames)

	loM, hiM := c.shardWindow(i, done, shardmap.MetaID)
	metaSet := map[logentry.LSN]bool{c.metaEpochAt(loM): true}
	for _, ml := range c.metaLSNs {
		if ml <= loM || ml > hiM {
			continue
		}
		if j, ok := c.commitOp[ml]; ok && opEnd >= 0 && c.started(j) > opEnd {
			break
		}
		metaSet[ml] = true
	}
	metaCands := slices.Collect(maps.Keys(metaSet))
	slices.Sort(metaCands)

	lo0, hi0 := c.shardWindow(i, done, shardmap.GlobalID)
	loT, hiT := c.shardWindow(i, done, ids.ShardID(sid))

	// shardIntervals partitions all valid LSNs of shardID in [sLo, sHi] into
	// intervals with identical state on touchedNames (for tenant tn on sid,
	// and for SHARED tables on GlobalID), keeping every intermediate shard LSN
	// so causal floors on unrelated tables or idempotent writes are satisfied.
	shardIntervals := func(shardID ids.ShardID, mLSN, sLo, sHi logentry.LSN) []shardLSNInterval {
		if sLo > sHi {
			return nil
		}
		changeSet := map[logentry.LSN]bool{}
		for _, name := range touchedNames {
			for _, v := range c.model.versions[name] {
				if v.lsn > sLo && v.lsn <= sHi && c.shardOf[v.lsn] == shardID {
					changeSet[v.lsn] = true
				}
			}
		}
		fingerprint := func(lsn logentry.LSN) string {
			var b strings.Builder
			for _, name := range touchedNames {
				v := c.model.version(name, lsn)
				mv := c.model.version(name, mLSN)
				b.WriteString(name)
				if v.table == nil {
					b.WriteString("=nil;")
					continue
				}
				if mv.table != nil && v.table == mv.table {
					b.WriteString("=s:")
				} else {
					b.WriteString("=p:")
				}
				if shardID == shardmap.GlobalID {
					if v.table.Shared {
						for _, kr := range v.keyed("") {
							b.WriteString(history.RowText(kr.Values))
							b.WriteByte(',')
						}
					}
				} else if v.table.HasTenant() {
					for _, kr := range v.keyed(tn) {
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
		for _, lsn := range c.lsns {
			if lsn <= sLo {
				continue
			}
			if lsn > sHi {
				break
			}
			if c.shardOf[lsn] != shardID {
				continue
			}
			if j, ok := c.commitOp[lsn]; ok && opEnd >= 0 && c.started(j) > opEnd {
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

	// causalWitness finds the least fixed point (tLSN, s0LSN) in tInt × s0Int
	// satisfying s0LSN >= shardCausalFloorAt(sid, tLSN) and
	// tLSN >= tenantCausalFloor(sid, s0LSN, done). Because both floors are
	// monotonically non-decreasing, a least fixed point exists iff any valid
	// pair exists in tInt × s0Int.
	causalWitness := func(tInt, s0Int shardLSNInterval) (logentry.LSN, logentry.LSN, bool) {
		t := tInt.lsns[0]
		s0 := s0Int.lsns[0]
		for {
			needS0 := max(s0, c.shardCausalFloorAt(ids.ShardID(sid), t))
			nextS0, ok := s0Int.leastAtOrAbove(needS0)
			if !ok {
				return 0, 0, false
			}
			needT := max(t, c.tenantCausalFloor(ids.ShardID(sid), nextS0, done))
			nextT, ok := tInt.leastAtOrAbove(needT)
			if !ok {
				return 0, 0, false
			}
			if nextS0 == s0 && nextT == t {
				return t, s0, true
			}
			t, s0 = nextT, nextS0
		}
	}

	evals := 0
	for _, mLSN := range metaCands {
		nextM := c.nextMetaLSN(mLSN)
		floorT := c.lastShardLSNBefore(ids.ShardID(sid), mLSN)
		floor0 := c.lastShardLSNBefore(shardmap.GlobalID, mLSN)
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
					return sharedSnap{}, false, nil
				}
				evals++
				srcOf := func(reqTn string) source {
					return c.model.tenantSharedSource(mLSN, tLSN, s0LSN, reqTn)
				}
				matched, err := c.model.matchesWithSource(obs, srcOf, 0, c.tokenBounds)
				if err == nil && matched && accept != nil {
					matched, err = accept(srcOf)
				}
				if err != nil {
					return sharedSnap{}, false, err
				}
				if matched {
					return sharedSnap{meta: mLSN, tenant: tLSN, shard0: s0LSN}, true, nil
				}
			}
		}
	}
	return sharedSnap{}, false, nil
}

// sharedRows are the rows of a SHARED table at a Shard 0 state, of its
// version v there, as the definition def of the state of a batch gives
// them (projectKeyed): the statements of the batch bind against def.
type sharedRows struct {
	v    *tableVersion
	def  *catalog.Table
	seen map[string][]sqlmodel.Row
}

// keyed returns the rows that a read with the tenant ID tn sees, as
// tableVersion.keyed does, in the columns of def.
func (r *sharedRows) keyed(tn string) ([]sqlmodel.Row, error) {
	if out, ok := r.seen[tn]; ok {
		return out, nil
	}
	var out []sqlmodel.Row
	if r.v.table != nil {
		out = r.v.keyed(tn)
		if r.v.table != r.def {
			var err error
			if out, err = projectKeyed(r.v.table, r.def, out); err != nil {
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

// sharedAt returns the rows at the Shard 0 state at s0 of each SHARED table
// of the state of m, by its ID, in the columns of its definition in m. A
// table keeps its ID through RENAME TO and RENAME COLUMN, so sharedAt finds
// its version at s0 by its ID, under the name that it had there. A table
// that the state at s0 does not have has no rows there.
func (m *txModel) sharedAt(s0 logentry.LSN) map[catalog.ObjectID]*sharedRows {
	out := map[catalog.ObjectID]*sharedRows{}
	for _, id := range m.names {
		t := m.tables[id]
		if t == nil || !t.Shared {
			continue
		}
		v := m.versionOf(id, s0)
		if v.table != nil && !v.table.Shared {
			continue
		}
		out[id] = &sharedRows{v: v, def: t}
	}
	return out
}

// renamesLinksOnly reports whether the definition after of a table differs
// from its definition before only in the names of the tables of its links,
// which RENAME TO of one of those tables gives them (batchRun.renamedPeer).
// Such a write changes nothing that a statement on the table binds or
// reads: the links name their tables by their IDs.
func renamesLinksOnly(before, after *catalog.Table) bool {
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

// versionOf returns the state of the table id at lsn, under the name that
// it had there.
func (m *txModel) versionOf(id catalog.ObjectID, lsn logentry.LSN) *tableVersion {
	for name := range m.named[id] {
		if v := m.version(name, lsn); v.table != nil && v.table.ID == id {
			return v
		}
	}
	return &tableVersion{}
}

// sharedName reports whether the name of a statement or of a table that it
// reads through a link (txModel.linked) is of a SHARED table at at: the
// table of the name at at, or, when the name names no table at at, each
// table that the name named so far, under the name that it had at at. Such
// a name is a later name of a SHARED table that a rename after at gave it.
// A table that the state at at does not have is not SHARED there.
func (m *txModel) sharedName(name string, at logentry.LSN) bool {
	if v := m.version(name, at); v.table != nil {
		return v.table.Shared
	}
	if len(m.ids[name]) == 0 {
		return false
	}
	for id := range m.ids[name] {
		if v := m.versionOf(id, at); v.table == nil || !v.table.Shared {
			return false
		}
	}
	return true
}

// tenantSharedSource returns a table source serving SHARED tables from s0LSN
// and tenant-partitioned tables from tLSN, using catalog definitions from mLSN.
// A table keeps its ID through RENAME TO, so a table is found at s0LSN or at
// tLSN by its ID at mLSN, under the name that it had there, as sharedAt
// finds a SHARED table. A table that CREATE TABLE made after that LSN has
// no rows there, even when a dropped table had its name.
func (m *txModel) tenantSharedSource(mLSN, tLSN, s0LSN logentry.LSN, tn string) source {
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		mv := m.version(name, mLSN)
		if mv.table == nil {
			return nil, nil, fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
		}
		if mv.table.Shared {
			gv := m.versionOf(mv.table.ID, s0LSN)
			rows := gv.keyed("")
			if gv.table != nil && gv.table != mv.table {
				var err error
				if rows, err = projectKeyed(gv.table, mv.table, rows); err != nil {
					return nil, nil, err
				}
			}
			return mv.table, rows, nil
		}
		tv := m.versionOf(mv.table.ID, tLSN)
		rows := tv.keyed(tn)
		if tv.table != nil && tv.table != mv.table {
			var err error
			if rows, err = projectKeyed(tv.table, mv.table, rows); err != nil {
				return nil, nil, err
			}
		}
		return mv.table, rows, nil
	}
}

// checkSharedIsolation verifies SH-1 at the client request level: a tenanted
// operation must never succeed or commit when writing any non-tenant table
// (including SHARED tables) or when reading any non-SHARED non-tenant table.
func (c *TxChecker) checkSharedIsolation() {
	for i, op := range c.ops {
		if op.Request == nil || op.Request.Tenant == "" {
			continue
		}
		if op.Outcome != history.OK && len(c.committed[i]) == 0 {
			continue
		}
		for j, s := range c.statements[i] {
			var writeTable string
			switch st := s.(type) {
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
				if t := c.latestTable(writeTable); t != nil && !t.HasTenant() {
					c.add("SH-1", "statement %d of tenanted operation %d (tenant %q) wrote non-tenant table %s", j, op.ID, op.Request.Tenant, writeTable)
				}
			}
			var readNames []string
			stmtReadTables(s, func(name string) {
				if !slices.Contains(readNames, name) {
					readNames = append(readNames, name)
				}
			})
			for _, name := range readNames {
				if t := c.latestTable(name); t != nil && !t.HasTenant() && !t.Shared {
					c.add("SH-1", "statement %d of tenanted operation %d (tenant %q) read non-SHARED non-tenant table %s", j, op.ID, op.Request.Tenant, name)
				}
			}
		}
	}
}

// reorderSharedCommits topologically reorders commits so that any Data Shard
// commit lsn with c.sharedLinearize[lsn] = s0 runs after s0 and before the
// first Shard 0 commit after s0, while preserving per-shard commit order,
// Meta catalog epoch boundaries, and c.sharedSeen dependencies. It returns
// ok = false if the constraints contain a cycle.
func (c *TxChecker) reorderSharedCommits(commits []logentry.LSN) ([]logentry.LSN, bool) {
	if len(c.sharedLinearize) == 0 || len(commits) <= 1 {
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

	// 1. Preserve per-shard order (including Meta-to-Meta order) and collect
	// Meta epoch and Shard 0 positions.
	lastOnShard := map[ids.ShardID]int{}
	var metaIdx []int
	var shard0Idx []int
	for i, lsn := range commits {
		sid := c.shardOf[lsn]
		if prev, ok := lastOnShard[sid]; ok {
			addEdge(prev, i)
		}
		lastOnShard[sid] = i
		if c.isMetaEpoch(lsn) {
			metaIdx = append(metaIdx, i)
		}
		if sid == shardmap.GlobalID {
			shard0Idx = append(shard0Idx, i)
		}
	}

	// 2. Preserve Meta catalog epoch edges where required by real-time order or
	// overlapping catalog objects. Concurrent commits on unrelated objects may
	// reorder across an unrelated Meta DDL when required by sharedLinearize.
	for _, mPos := range metaIdx {
		mLSN := commits[mPos]
		mOp, hasMOp := c.commitOp[mLSN]
		ms := c.metaChanged[mLSN]
		for j, jLSN := range commits {
			if c.shardOf[jLSN] == shardmap.MetaID {
				continue
			}
			js := c.commitScope[jLSN]
			if j < mPos {
				if (hasMOp && c.commitEndedBefore(jLSN, mOp)) || scopesOverlap(js, ms) {
					addEdge(j, mPos)
				}
			} else {
				jOp, hasJOp := c.commitOp[jLSN]
				ended, overlap := hasJOp && c.commitEndedBefore(mLSN, jOp), scopesOverlap(js, ms)
				if at, ok := c.beforeMeta[jLSN]; ok && mLSN > at && overlap && !ended {
					// The commit ran in the names before mLSN
					// (linearizesBefore).
					addEdge(j, mPos)
				} else if ended || overlap {
					addEdge(mPos, j)
				}
			}
		}
	}

	// 3. Enforce per-shard causal floors, sharedSeen lower bounds, and
	// sharedLinearize upper bounds.
	addShard0Floor := func(s0 logentry.LSN, dst int) {
		if u, exists := idxOf[s0]; exists {
			addEdge(u, dst)
		}
		// When s0 is a Meta LSN rather than a Shard 0 commit, also pin the
		// latest Shard 0 commit at or before s0 ahead of dst so relaxing
		// unrelated Meta barriers cannot float that Shard 0 commit past dst.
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
		if floor, ok := c.shardCausalFloor[lsn]; ok && floor > 0 {
			addShard0Floor(floor, i)
		}
		if seen, ok := c.sharedSeen[lsn]; ok {
			addShard0Floor(seen, i)
		}
		if s0, ok := c.sharedLinearize[lsn]; ok {
			addShard0Floor(s0, i)
			for _, gIdx := range shard0Idx {
				if commits[gIdx] > s0 {
					addEdge(i, gIdx)
					break
				}
			}
		}
	}

	// Kahn's algorithm breaking ties by original CommitLog order.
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

// reorderedReadSlots computes candidate replay slot indices p in [0, len(commits)]
// directly on the reordered commits timeline for read-only operation opIdx,
// preserving pre-commit replay slots even when a concurrent Data Shard commit
// was reordered before an earlier Shard 0 commit that opIdx does not depend on.
func (c *TxChecker) reorderedReadSlots(opIdx int, obs []observation, commits []logentry.LSN, done []int) []int {
	op := c.ops[opIdx]
	changedLSNs := map[logentry.LSN]bool{}
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			for _, v := range c.model.versions[name] {
				changedLSNs[v.lsn] = true
			}
		}
	}
	readScope := c.extractOpScope(opIdx)
	affectsRead := func(clsn logentry.LSN) bool {
		if changedLSNs[clsn] {
			return true
		}
		if c.isMetaEpoch(clsn) {
			return scopesOverlap(readScope, c.metaChanged[clsn])
		}
		return false
	}
	doneEnd := c.commitDoneEnd(done)
	minPos := 0
	maxPos := len(commits)
	for k, clsn := range commits {
		if ended, ok := doneEnd[clsn]; ok && ended <= op.Invoked {
			if affectsRead(clsn) {
				minPos = max(minPos, k+1)
			}
		}
		if j, ok := c.commitOp[clsn]; ok && op.Ended >= 0 && c.started(j) > op.Ended && c.isMetaEpoch(clsn) && affectsRead(clsn) {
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
		if j, ok := c.commitOp[clsn]; ok && op.Ended >= 0 && c.started(j) > op.Ended {
			continue
		}
		if affectsRead(clsn) {
			slots = append(slots, k+1)
		}
	}
	return slots
}

// tableScope is the scope of a table of the load, from its CREATE TABLE:
// tenantKey is its TENANT KEY column and tenantType the name of the tenant
// type of that column, or "" for a table without TENANT KEY, which is
// SHARED, or GLOBAL without it.
type tableScope struct {
	tenantKey, tenantType string
	shared                bool
	// pk holds the names of the columns of the primary key, each followed
	// by a comma.
	pk string
}

// global reports whether the table is GLOBAL: neither TENANT KEY nor
// SHARED.
func (s tableScope) global() bool { return s.tenantType == "" && !s.shared }

// tableScopes returns the scope of each table that a CREATE TABLE of the
// statements stmts of the operations creates. A name whose statements give
// two scopes has none, as the checks of the modes then do not know it.
func tableScopes(stmts [][]syntax.Statement) map[string]tableScope {
	out := map[string]tableScope{}
	mixed := map[string]bool{}
	for _, ss := range stmts {
		for _, s := range ss {
			ct, ok := s.(*syntax.CreateTable)
			if !ok || ct.Name.Schema != nil {
				continue
			}
			sc := tableScope{shared: ct.Scope == syntax.ScopeShared}
			for _, con := range ct.Constraints {
				if con.Kind == syntax.ConstraintPrimaryKey {
					for _, col := range con.Columns {
						sc.pk += col.Name + ","
					}
				}
			}
			if ct.Scope == syntax.ScopeTenant && ct.TenantKey != nil {
				for _, col := range ct.Columns {
					if col.Name.Name == ct.TenantKey.Name && col.Type != nil && col.Type.Name != nil {
						sc.tenantKey, sc.tenantType = col.Name.Name, col.Type.Name.Name.Name
					}
				}
				if sc.tenantType == "" {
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

// RefTypeName returns the name of the tenant type of the tenant ref.
func RefTypeName(ref string) string {
	if name, _, found := strings.Cut(ref, sqlmodel.TenantRefSep); found {
		return name
	}
	return sqlmodel.TenantTypeName
}

// staticRefusal returns why the server refuses the request req with the
// statements stmts with INVALID_REQUEST before they run, or "" when no rule
// refuses it, and the invariant that a success of the request breaks. The
// rules are those of the three modes of a request, and of the primary key.
// A request with a tenant (T, id) reads and writes the tables of T, and
// reads the SHARED tables: a success of another read or write reads or
// writes rows outside its tenant (TN-1). A request without a tenant reads
// and writes the SHARED and GLOBAL tables, and CROSS TENANT, only in a
// Query without a tenant, reads the tables with TENANT KEY and the SHARED
// tables. A correlated subquery of CROSS TENANT that reads a table with
// TENANT KEY equates its TENANT KEY column with a column of the query
// around it in a term of its WHERE. No UPDATE, and no ON CONFLICT DO
// UPDATE, assigns a column of a primary key. No run gives a result for a
// statement that these rules refuse (TX-3). The rules take the tables of
// scopes, which tableScopes gives.
func staticRefusal(req *history.Request, stmts []syntax.Statement, scopes map[string]tableScope) (why, inv string) {
	for j, s := range stmts {
		if ex, ok := s.(*syntax.Explain); ok {
			s = ex.Statement
		}
		q, _ := s.(*syntax.Query)
		cross := q != nil && q.CrossTenant
		if cross && req.Tenant != "" {
			return fmt.Sprintf("statement %d of a request with the tenant %s is CROSS TENANT, which only a Query without a tenant sends", j, req.Tenant), "TN-1"
		}
		if cross && req.Method != history.MethodQuery {
			return fmt.Sprintf("statement %d is CROSS TENANT, which only a Query without a tenant sends", j), "TX-3"
		}
		write, rows := writtenTable(s)
		if !rows {
			continue
		}
		var names []string
		if write != "" {
			names = append(names, write)
		}
		stmtReadTables(s, func(name string) {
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
			case req.Tenant != "" && sc.global():
				return fmt.Sprintf("statement %d of a request with the tenant %s reads or writes the GLOBAL table %s", j, req.Tenant, name), "TN-1"
			case req.Tenant != "" && sc.tenantType != "" && sc.tenantType != RefTypeName(req.Tenant):
				return fmt.Sprintf("statement %d of a request with the tenant %s reads or writes the table %s of the tenant type %s", j, req.Tenant, name, sc.tenantType), "TN-1"
			case req.Tenant != "" && sc.shared && name == write:
				return fmt.Sprintf("statement %d of a request with the tenant %s writes the SHARED table %s", j, req.Tenant, name), "TX-3"
			case req.Tenant == "" && sc.tenantType != "":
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

// assignedKeyColumn returns a column of the primary key of the table of
// scopes that the UPDATE, or the ON CONFLICT DO UPDATE, s assigns, or "".
func assignedKeyColumn(s syntax.Statement, scopes map[string]tableScope) string {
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
		if strings.Contains(","+sc.pk, ","+a.Column.Name+",") {
			return a.Column.Name
		}
	}
	return ""
}

// writtenTable returns the table whose rows the statement s writes, or ""
// for a query or a write of no table, such as of a DLQ. rows says that s
// reads or writes the rows of tables: a query, INSERT, UPDATE, DELETE, or
// TRUNCATE TABLE.
func writtenTable(s syntax.Statement) (name string, rows bool) {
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

// uncorrelatedTenantSubquery returns why a correlated subquery of the
// SELECT parts of q, which reads a table with TENANT KEY, breaks the rule
// of CROSS TENANT: no term of the AND at the top of its WHERE equates the
// TENANT KEY column of the table with a column of the query around it. It
// returns "" when every such subquery keeps the rule. A subquery is
// correlated when it names a column with the name of a table of the FROM
// of the query around it, which it does not read itself.
func uncorrelatedTenantSubquery(q *syntax.Query, scopes map[string]tableScope) string {
	var why string
	for _, sel := range q.Selects {
		if sel.From == nil {
			continue
		}
		_, outer, err := fromName(sel.From.First)
		if err != nil {
			continue
		}
		exprs := []syntax.Expr{sel.Where}
		for _, it := range sel.Items {
			exprs = append(exprs, it.Expr)
		}
		for _, e := range exprs {
			_ = exprQueries(e, func(sub *syntax.Query) error {
				if why == "" {
					why = subqueryBreaksCross(sub, outer, scopes)
				}
				return nil
			})
		}
	}
	return why
}

// subqueryBreaksCross returns why the subquery sub of a CROSS TENANT query,
// whose FROM names the table outer, breaks the rule of the correlated
// subqueries, as uncorrelatedTenantSubquery says, or "".
func subqueryBreaksCross(sub *syntax.Query, outer string, scopes map[string]tableScope) string {
	for _, sel := range sub.Selects {
		if sel.From == nil {
			continue
		}
		name, inner, err := fromName(sel.From.First)
		if err != nil || inner == outer {
			continue
		}
		sc, known := scopes[name]
		if !known || sc.tenantType == "" {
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
		if !slices.ContainsFunc(terms, func(t syntax.Expr) bool { return equatesTenantKey(t, inner, sc.tenantKey, outer) }) {
			return fmt.Sprintf("its correlated subquery on the table %s with TENANT KEY does not equate its TENANT KEY column with a column of %s", name, outer)
		}
	}
	return ""
}

// equatesTenantKey reports whether the term t is <inner>.<key> =
// <outer>.<column>, or the other way around.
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
