package check

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The checks of the idempotency keys run on the history and the committed
// entries of a run on a server, as a part of CheckTransactions. Requests of
// one (tenant, key) that share a marker are sends of one logical transaction;
// after a TTL expiry or PURGE TENANT, the same (tenant, key) may be reused
// with a fresh marker in a later commit epoch. Intentional reuse probes
// (Request.isKeyReuseProbe) reuse an active (tenant, key) with different SQL,
// TTL, or method expecting IDEMPOTENCY_KEY_REUSED and zero marker commit.
//
// TX-6 says that the requests of a key take effect at most once while the
// record of the key is valid, and that a resend gets the first response.
// The record of a key that a commit at leader time T on shard S wrote is
// valid while shard S's leader time is before T plus the TTL, and until a
// PURGE TENANT of its tenant removes it or a later epoch overwrites it.
// Leader time on each shard is monotonic (TX-7), so shard-local causal
// windows bound the leader time at which a send read the record without
// mixing clocks across shards.

// keyGroup is the sends of one idempotency key of one tenant that belong to
// one logical request (marker), in the order of their starts.
type keyGroup struct {
	tenant, key string
	ttl         time.Duration
	method      string
	// fingerprint is the idempotency_fingerprint of the BeginTx of the
	// sends of a Transaction, or "".
	fingerprint string
	ops         []int
	marker      int64
	// recordCommits is the number of the commits of the run that write the
	// record of the key (countRecordCommits).
	recordCommits int
}

// keyEpoch is one committed record epoch of a (tenant, key) on its target
// shard.
type keyEpoch struct {
	commitLSN  logentry.LSN
	commitTime time.Time
	ttl        time.Duration
	expiry     time.Time
	purgeLSN   logentry.LSN
	nextLSN    logentry.LSN
	commitOp   int
	assigned   bool
	method     string
	first      *history.Response
	groupIdx   int
}

// keyRequest is the tenant, the key, the method, and the TTL of a send with
// an idempotency key.
type keyRequest struct {
	tenant, key, method, fingerprint string
	ttl                              time.Duration
}

// groupKeys puts each non-probe operation with an idempotency key in the group
// of its (tenant, key, marker), and registers unique fresh markers of
// KeyReuseProbe operations in byMarker without adding them to any keyGroup.
//
// A send has no marker when it is a Transaction that ended before it sent
// the insert of its marker, or that got the first response replayed. Such
// a send can be the first send of its logical request, so its group does not
// depend on the order of the starts: it joins the one group of its (tenant,
// key) whose sends have its method and its TTL and sent a marker, or else
// the group of the sends of that (tenant, key, method, TTL) that sent none.
// The logical requests of one (tenant, key) in the load differ in method or
// TTL (addKeys), so that this group is the group of its logical request.
func (c *TxChecker) groupKeys() error {
	c.group = make([]int, len(c.ops))
	for i := range c.ops {
		c.group[i] = -1
	}
	fpOf := func(req *history.Request) string {
		if tx, ok := req.Transaction(); ok {
			fp, _ := tx.Fingerprint.Get()
			return fp
		}
		return ""
	}
	keyed := func(req *history.Request) bool { return req.Key().IsSome() && !req.IsKeyReuseProbe() }
	requestOf := func(req *history.Request) keyRequest {
		tn, _ := req.Tenant.Get()
		k, _ := req.Key().Get()
		return keyRequest{tenant: tn, key: k, method: req.Method(), fingerprint: fpOf(req), ttl: req.TTL()}
	}
	// markers holds the markers that the sends of each keyRequest sent.
	markers := map[keyRequest][]int64{}
	for i, op := range c.ops {
		if m := c.marker[i]; m != 0 && keyed(op.Request) {
			if r := requestOf(op.Request); !slices.Contains(markers[r], m) {
				markers[r] = append(markers[r], m)
			}
		}
	}
	// A group is a marker of a (tenant, key), or a keyRequest whose sends
	// sent no marker.
	type groupID struct {
		keyRequest
		marker int64
	}
	index := map[groupID]int{}
	for i, op := range c.ops {
		req := op.Request
		if !keyed(req) {
			continue
		}
		r := requestOf(req)
		tn, _ := req.Tenant.Get()
		k, _ := req.Key().Get()
		id := groupID{keyRequest: keyRequest{tenant: tn, key: k}, marker: c.marker[i]}
		if id.marker == 0 {
			switch ms := markers[r]; len(ms) {
			case 0:
				id.keyRequest = r
			case 1:
				id.marker = ms[0]
			default:
				reqKey, _ := req.Key().Get()
				reqTn, _ := req.Tenant.Get()
				return fmt.Errorf("operation %d sends the key %q of the tenant %q without a marker, and the sends of the key with its TTL and method sent the markers %d and %d", op.ID, reqKey, reqTn, ms[0], ms[1])
			}
		}
		g, ok := index[id]
		if !ok {
			g = len(c.groups)
			index[id] = g
			c.groups = append(c.groups, keyGroup{tenant: tn, key: k, ttl: req.TTL(), method: req.Method(), fingerprint: fpOf(req), marker: id.marker})
		}
		kg := &c.groups[g]
		if req.TTL() != kg.ttl || req.Method() != kg.method || fpOf(req) != kg.fingerprint {
			return fmt.Errorf("operation %d sends the key %q of the tenant %q with another TTL, method, or idempotency_fingerprint than operation %d", op.ID, k, tn, c.ops[kg.ops[0]].ID)
		}
		kg.ops = append(kg.ops, i)
		c.group[i] = g
	}
	for g, kg := range c.groups {
		for _, i := range kg.ops {
			c.marker[i] = kg.marker
		}
		if kg.marker == 0 {
			continue
		}
		if prev, ok := c.byMarker[kg.marker]; ok && c.group[prev] != g {
			return fmt.Errorf("operations %d and %d have the same marker %d, and they are not of one key", c.ops[prev].ID, c.ops[kg.ops[0]].ID, kg.marker)
		}
		c.byMarker[kg.marker] = c.representative(g)
	}
	// Register the fresh markers belonging exclusively to KeyReuseProbe
	// operations so any commit of a reuse probe is attributed to all of its
	// resends (preferring an OK send that sent the marker as the
	// representative in byMarker). A send of a probe without a marker, such
	// as a Transaction that got the first response of its own earlier send
	// replayed, takes the one marker that the sends of its request sent.
	probe := func(req *history.Request) bool { return req.Key().IsSome() && req.IsKeyReuseProbe() }
	probeMarkers := map[keyRequest][]int64{}
	for i, op := range c.ops {
		if m := c.marker[i]; m != 0 && probe(op.Request) {
			if r := requestOf(op.Request); !slices.Contains(probeMarkers[r], m) {
				probeMarkers[r] = append(probeMarkers[r], m)
			}
		}
	}
	for i, op := range c.ops {
		if !probe(op.Request) || c.marker[i] != 0 {
			continue
		}
		if ms := probeMarkers[requestOf(op.Request)]; len(ms) == 1 {
			c.marker[i] = ms[0]
		}
	}
	for i, op := range c.ops {
		m := c.marker[i]
		if m == 0 || !probe(op.Request) || !c.sentMarker(i) {
			continue
		}
		if prev, ok := c.byMarker[m]; !ok {
			c.byMarker[m] = i
		} else if c.ops[prev].Request.IsKeyReuseProbe() && c.ops[prev].Outcome != history.OK && op.Outcome == history.OK {
			c.byMarker[m] = i
		}
	}
	return nil
}

// countRecordCommits sets the recordCommits of each group to the number of
// the commits of commits that write the record of its key. Each commit of
// the marker of a group writes that record (checkRecords), so a group whose
// record one commit writes commits once in the run. The groups of one
// (tenant, key) share the record, so each of them counts the commits of all
// of them. The count comes from the whole run before apply runs, while the
// commits of each operation (committed) grow as apply runs.
func (c *TxChecker) countRecordCommits(commits []history.Commit) error {
	groupsOf := map[string][]int{}
	for g, kg := range c.groups {
		record, err := c.recordKey(kg.ops[0])
		if err != nil {
			return fmt.Errorf("operation %d: %w", c.ops[kg.ops[0]].ID, err)
		}
		groupsOf[string(record)] = append(groupsOf[string(record)], g)
	}
	if len(groupsOf) == 0 {
		return nil
	}
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return fmt.Errorf("decode the committed entry at LSN %d: %w", cm.LSN, err)
		}
		for _, m := range e.Mutations {
			if put, ok := m.(logentry.TablePut); ok {
				for _, g := range groupsOf[string(put.Key)] {
					c.groups[g].recordCommits++
				}
			}
		}
	}
	return nil
}

// sends returns the operations whose marker is the marker of operation i:
// the sends of its key group, all resends of a fresh-marker KeyReuseProbe,
// or i alone.
func (c *TxChecker) sends(i int) []int {
	if g := c.group[i]; g >= 0 {
		return c.groups[g].ops
	}
	if op := c.ops[i]; op.Request != nil && op.Request.IsKeyReuseProbe() && c.marker[i] != 0 {
		var out []int
		for j, o := range c.ops {
			if o.Request != nil && o.Request.IsKeyReuseProbe() && o.Request.Tenant == op.Request.Tenant && o.Request.Key() == op.Request.Key() && c.marker[j] == c.marker[i] {
				out = append(out, j)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return []int{i}
}

// sentMarker reports whether operation i sent the statement that inserts its
// marker or carried its DDL marker key. A Transaction that got the first
// response replayed sent none.
func (c *TxChecker) sentMarker(i int) bool {
	if op := c.ops[i]; !op.Request.Tenant.IsSome() {
		if key, ok := op.Request.Key().Get(); ok {
			if m, ok := workload.ParseDDLMarker(key); ok && m == c.marker[i] {
				return true
			}
		}
	}
	if i >= len(c.statements) {
		return false
	}
	for j, s := range c.ops[i].Request.Steps() {
		if m, ok, err := markerOf(c.statements[i][j], s.Params); err == nil && ok && m == c.marker[i] {
			return true
		}
	}
	return false
}

// representative returns the send of the group g whose statements the
// checks of its commit run: the send that ran and committed, when it is
// known, and otherwise the first send that sent the marker. The sends of a
// key group send the same statements.
func (c *TxChecker) representative(g int) int {
	if e := c.executor(g); e >= 0 {
		return e
	}
	for _, i := range c.groups[g].ops {
		if c.sentMarker(i) {
			return i
		}
	}
	return c.groups[g].ops[0]
}

// executor returns the send of the group g that ran and committed, or -1
// when the history does not show which one: the one send that succeeded
// without a replay, or else the one send that sent the marker, has no
// replay, and has an unknown outcome.
func (c *TxChecker) executor(g int) int {
	var ok, unknown []int
	for _, i := range c.groups[g].ops {
		op := c.ops[i]
		switch {
		case Replayed(op) || !c.sentMarker(i):
		case op.Outcome == history.OK:
			ok = append(ok, i)
		case op.Outcome == history.Unknown:
			unknown = append(unknown, i)
		}
	}
	switch {
	case len(ok) == 1:
		return ok[0]
	case len(ok) == 0 && len(unknown) == 1:
		return unknown[0]
	}
	return -1
}

// canCommit reports whether a send of the group g can have committed: a send
// that succeeded without a replay, or whose outcome is unknown.
func (c *TxChecker) canCommit(g int) bool {
	return slices.ContainsFunc(c.groups[g].ops, func(i int) bool {
		op := c.ops[i]
		return !Replayed(op) && (op.Outcome == history.OK || op.Outcome == history.Unknown)
	})
}

// entryResults returns the results of the reads of the transaction of the
// commit that the operation i checks: those of i, or for a key, those of the
// send that ran and committed, or else the first response that a batch of
// the key got replayed.
func (c *TxChecker) entryResults(i int) []history.StepResult {
	g := c.group[i]
	if g < 0 {
		return results(c.ops[i])
	}
	if e := c.executor(g); e >= 0 {
		return results(c.ops[e])
	}
	for _, j := range c.groups[g].ops {
		if op := c.ops[j]; Replayed(op) && op.Request.Method() == history.MethodExecuteTx {
			return op.Response.Results
		}
	}
	return nil
}

// started returns the index in the history of the earliest start of a send
// of the marker of operation i.
func (c *TxChecker) started(i int) int {
	first := c.ops[i].Invoked
	for _, j := range c.sends(i) {
		first = min(first, c.ops[j].Invoked)
	}
	return first
}

// Replayed reports whether op got the first response of its key replayed.
func Replayed(op history.Op) bool { return op.Response != nil && op.Response.Replayed }

// recordKey returns the key of the record of the idempotency key of
// operation i, or nil for an operation without a key.
func (c *TxChecker) recordKey(i int) ([]byte, error) {
	req := c.ops[i].Request
	key, hasKey := req.Key().Get()
	if !hasKey {
		return nil, nil
	}
	kt := keyspace.NoTenant()
	if tn, ok := req.Tenant.Get(); ok {
		kt = sqlmodel.TenantKeyspace(tn)
	}
	prefix, err := keyspace.IdempotencyKeyPrefix(kt)
	if err != nil {
		return nil, err
	}
	return append(prefix, key...), nil
}

// checkRecords checks the records of the idempotency keys that the
// committed entry at lsn with the changes ch writes and deletes, for the
// transaction of operation i, or for no transaction when i is -1.
func (c *TxChecker) checkRecords(lsn logentry.LSN, i int, ch *entryChanges) error {
	if i < 0 {
		if len(ch.records) > 0 {
			c.add("TX-2", "the committed entry at LSN %d has no marker, and writes %d records of idempotency keys, which only a transaction with a key writes", lsn, len(ch.records))
		}
		return nil
	}
	op := c.ops[i]
	want, err := c.recordKey(i)
	if err != nil {
		return fmt.Errorf("operation %d: %w", op.ID, err)
	}
	if want != nil {
		if _, ok := ch.records[string(want)]; !ok {
			opKey, _ := op.Request.Key().Get()
			c.add("TX-2", "the committed entry at LSN %d of the transaction of operation %d does not write the record of its idempotency key %q", lsn, op.ID, opKey)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(ch.records)) {
		if key != string(want) {
			c.add("TX-2", "the committed entry at LSN %d of the transaction of operation %d writes the record %x, which is not the record of its idempotency key", lsn, op.ID, key)
		}
	}
	for _, key := range ch.recordDeletes {
		c.add("TX-2", "the committed entry at LSN %d of the transaction of operation %d deletes the record %x of an idempotency key, which no statement of the transaction deletes", lsn, op.ID, key)
	}
	return nil
}

// ranAgain reports whether the server ran the send op of a key, and did not
// replay the first response: it succeeded with no replay, it failed with an
// error of the run of its request, or it is a Transaction that the server
// answered with begun, so that it sent statements.
func ranAgain(op history.Op) bool {
	switch {
	case Replayed(op):
		return false
	case op.Outcome == history.OK:
		return true
	case op.Reason != "" && op.Reason != reasons.LeaderUnavailable.Reason():
		return true
	}
	return op.Request.Method() == history.MethodTransaction && len(op.Request.Steps()) > 0
}

// onShard reports whether lsn belongs to shard (or all commits in single-shard
// runs).
func (c *TxChecker) onShard(lsn logentry.LSN, shard ids.ShardID) bool {
	return !c.multiShard || c.shardOf[lsn] == shard
}

// commitStart returns the earliest history index at which the transaction that
// committed lsn can have started, and false when lsn has no history operation.
func (c *TxChecker) commitStart(lsn logentry.LSN) (int, bool) {
	j, ok := c.commitOp[lsn]
	if !ok {
		return 0, false
	}
	if c.multiAssigned[lsn] {
		return c.ops[j].Invoked, true
	}
	return c.started(j), true
}

// isDDLStatement reports whether s is a catalog DDL statement routed to Meta.
func isDDLStatement(s syntax.Statement) bool {
	switch s.(type) {
	case *syntax.CreateTable, *syntax.DropTable, *syntax.AlterTable,
		*syntax.CreateSchema, *syntax.DropSchema,
		*syntax.CreateStream, *syntax.DropStream, *syntax.AlterStream,
		*syntax.CreateConsumer, *syntax.DropConsumer, *syntax.AlterConsumer:
		return true
	}
	return false
}

// targetShardOfKey returns the shard that owns the idempotency record for
// (tenant, key) in multi-shard mode, or "" in single-shard mode.
func (c *TxChecker) targetShardOfKey(tenant, key string, ops []int, epochs []keyEpoch) ids.ShardID {
	if !c.multiShard {
		return ""
	}
	for _, e := range epochs {
		if s := c.shardOf[e.commitLSN]; s != "" {
			return s
		}
	}
	if tenant != "" {
		return ids.ShardID(sqlmodel.ShardOfTenant(shardmap.Default(), tenant))
	}
	if _, ok := workload.ParseDDLMarker(key); ok {
		return shardmap.MetaID
	}
	for _, i := range ops {
		if i < len(c.statements) && len(c.statements[i]) > 0 && isDDLStatement(c.statements[i][0]) {
			return shardmap.MetaID
		}
	}
	return shardmap.GlobalID
}

// keyShardWindow returns the shard-local causal window [lower, upper] on shard
// for operation i: lower is the latest commit on shard of an operation that
// succeeded before operation i started, and upper is the latest LSN on shard
// before the first commit on shard whose operation started after operation i
// ended (or before i's own confirmed commit).
func (c *TxChecker) keyShardWindow(i int, shard ids.ShardID, done []int) (lower, upper logentry.LSN) {
	invoked := c.ops[i].Invoked
	for _, d := range done {
		if c.ops[d].Ended > invoked {
			break
		}
		if at := c.committed[d][0]; c.onShard(at, shard) && at > lower {
			lower = at
		}
	}
	for lsn, ok := range c.multiAssigned {
		if !ok || !c.onShard(lsn, shard) || lsn <= lower {
			continue
		}
		d := c.commitOp[lsn]
		if op := c.ops[d]; op.Outcome == history.OK && op.Ended >= 0 && op.Ended <= invoked {
			lower = lsn
		}
	}
	// If operation i is the confirmed executor of a commit on shard, it read
	// strictly before its own commit.
	var ownLSN logentry.LSN
	if at := c.committed[i]; len(at) == 1 && (c.group[i] < 0 || c.executor(c.group[i]) == i) && c.onShard(at[0], shard) {
		ownLSN = at[0]
	} else if len(at) > 1 {
		for _, lsn := range at {
			if c.multiAssigned[lsn] && c.commitOp[lsn] == i && c.onShard(lsn, shard) {
				ownLSN = lsn
				break
			}
		}
	}
	if ownLSN > 0 {
		for _, lsn := range c.lsns {
			if !c.onShard(lsn, shard) {
				continue
			}
			if lsn >= ownLSN {
				break
			}
			upper = lsn
		}
		return lower, max(upper, lower)
	}
	end := c.ops[i].Ended
	for _, lsn := range c.lsns {
		if !c.onShard(lsn, shard) {
			continue
		}
		if start, ok := c.commitStart(lsn); ok && end >= 0 && start > end {
			break
		}
		upper = lsn
	}
	return lower, max(upper, lower)
}

// buildKeyEpochs builds the sorted list of committed record epochs for
// (tenant, key) across groupIdxs and any committed reuse probes.
func (c *TxChecker) buildKeyEpochs(tenant, key string, groupIdxs, probeOps []int) []keyEpoch {
	type rawCommit struct {
		lsn      logentry.LSN
		groupIdx int
		probeOp  int
	}
	seen := map[logentry.LSN]bool{}
	var raw []rawCommit
	for _, g := range groupIdxs {
		kg := c.groups[g]
		if len(kg.ops) == 0 {
			continue
		}
		for _, lsn := range c.committed[kg.ops[0]] {
			if !seen[lsn] {
				seen[lsn] = true
				raw = append(raw, rawCommit{lsn: lsn, groupIdx: g, probeOp: -1})
			}
		}
	}
	for _, p := range probeOps {
		for _, lsn := range c.committed[p] {
			if !seen[lsn] {
				seen[lsn] = true
				raw = append(raw, rawCommit{lsn: lsn, groupIdx: -1, probeOp: p})
			}
		}
	}
	slices.SortFunc(raw, func(a, b rawCommit) int { return cmp.Compare(a.lsn, b.lsn) })
	epochs := make([]keyEpoch, len(raw))
	for k, item := range raw {
		lsn := item.lsn
		commitTime := c.leaderTime[lsn]
		var (
			ttl      time.Duration
			method   string
			commitOp = -1
			assigned bool
			first    *history.Response
		)
		if item.groupIdx >= 0 {
			kg := c.groups[item.groupIdx]
			ttl, method = kg.ttl, kg.method
			if len(c.committed[kg.ops[0]]) == 1 {
				if e := c.executor(item.groupIdx); e >= 0 {
					commitOp, assigned = e, true
					if c.ops[e].Outcome == history.OK {
						first = replayOf(c.ops[e])
					}
				}
			} else if c.multiAssigned[lsn] {
				e := c.commitOp[lsn]
				commitOp, assigned = e, true
				if c.ops[e].Outcome == history.OK && !Replayed(c.ops[e]) {
					first = replayOf(c.ops[e])
				}
			}
		} else {
			execOp := item.probeOp
			if co, ok := c.commitOp[lsn]; ok {
				execOp = co
			}
			op := c.ops[execOp]
			ttl, method = op.Request.TTL(), op.Request.Method()
			commitOp, assigned = execOp, true
			if op.Outcome == history.OK && !Replayed(op) {
				first = replayOf(op)
			}
		}
		var nextLSN logentry.LSN
		if k+1 < len(raw) {
			nextLSN = raw[k+1].lsn
		}
		purgeLSN := c.purgeAfter(tenant, lsn)
		if nextLSN > 0 && purgeLSN >= nextLSN {
			purgeLSN = 0
		}
		epochs[k] = keyEpoch{
			commitLSN:  lsn,
			commitTime: commitTime,
			ttl:        ttl,
			expiry:     commitTime.Add(ttl),
			purgeLSN:   purgeLSN,
			nextLSN:    nextLSN,
			commitOp:   commitOp,
			assigned:   assigned,
			method:     method,
			first:      first,
			groupIdx:   item.groupIdx,
		}
	}
	return epochs
}

// canReadRecord reports whether operation i with shard-local window
// [lower, upper] can have read the valid idempotency record of epoch e.
func (c *TxChecker) canReadRecord(i int, e keyEpoch, lower, upper logentry.LSN) bool {
	if e.commitLSN > upper {
		return false
	}
	if e.assigned && e.commitOp == i {
		return false
	}
	if e.nextLSN > 0 && lower >= e.nextLSN {
		return false
	}
	if e.purgeLSN > 0 && lower >= e.purgeLSN {
		return false
	}
	if lower > 0 && !c.leaderTime[lower].Before(e.expiry) {
		return false
	}
	return true
}

// mustReadRecord reports whether operation i with shard-local window
// [lower, upper] on shard must have read the valid idempotency record of
// epoch e.
func (c *TxChecker) mustReadRecord(i int, e keyEpoch, shard ids.ShardID, lower, upper logentry.LSN) bool {
	if e.assigned && e.commitOp == i {
		return false
	}
	if e.commitLSN > lower {
		return false
	}
	if e.nextLSN > 0 && upper >= e.nextLSN {
		return false
	}
	if e.purgeLSN > 0 && upper >= e.purgeLSN {
		return false
	}
	return c.beforeExpiryOnShard(i, shard, e.expiry, e.ttl)
}

// diffReplay compares a replayed response got against want, the response
// that a replay of the key gives (replayOf), as the end of a sentence about
// the replayed send: the results, with the RowErrors and the input rows of
// the rows of each statement, verbatim.
func diffReplay(want, got *history.Response) string {
	if d := DiffResponses(want, got, nil); d != "" {
		return d
	}
	for j, w := range want.Results {
		g := got.Results[j]
		if !slices.EqualFunc(w.RowErrors, g.RowErrors, func(a, b history.RowError) bool {
			return a.RowIndex == b.RowIndex && a.Reason == b.Reason && a.Message == b.Message && maps.Equal(a.Metadata, b.Metadata)
		}) {
			return fmt.Sprintf("gives the RowErrors %v for statement %d, and the replay %v", w.RowErrors, j, g.RowErrors)
		}
		if !slices.Equal(w.ReturnedRowIndices, g.ReturnedRowIndices) {
			return fmt.Sprintf("gives returned_row_indices %v for statement %d, and the replay %v", w.ReturnedRowIndices, j, g.ReturnedRowIndices)
		}
	}
	return ""
}

// replayOf returns the response that a replay of the key of op, a send that
// committed and got its answer, gives: of a batch, the response of op, and
// of a Transaction, the results of the statements of its CommitTx.steps,
// which the server keeps with the key, or no result when it sent none.
func replayOf(op history.Op) *history.Response {
	if op.Request.Method() != history.MethodTransaction {
		return op.Response
	}
	res := *op.Response
	txBody, _ := op.Request.Transaction()
	n := min(txBody.CommitSteps, len(res.Results))
	res.Results = res.Results[len(res.Results)-n:]
	return &res
}

// checkKeys checks TX-6 on all idempotency keys (across all epochs and reuse
// probes) using shard-local causal windows, and counts the scenes of the keys.
func (c *TxChecker) checkKeys(done []int) {
	if c.scenes == nil {
		c.scenes = Scenes{}
	}
	c.scenes.Add(Scenes{
		SceneResendUnknown: 0, SceneSameKeyAtOnce: 0, SceneResendAfterTTL: 0,
		SceneBeginWaitsForKey: 0, SceneSameKeyOtherTenant: 0, SceneIdempotencyKeyReused: 0,
	})
	type keyBundle struct {
		tenant, key string
		groups      []int
		probes      []int
	}
	bundles := map[[2]string]*keyBundle{}
	var order [][2]string
	getBundle := func(tenant, key string) *keyBundle {
		id := [2]string{tenant, key}
		b, ok := bundles[id]
		if !ok {
			b = &keyBundle{tenant: tenant, key: key}
			bundles[id] = b
			order = append(order, id)
		}
		return b
	}
	for g, kg := range c.groups {
		b := getBundle(kg.tenant, kg.key)
		b.groups = append(b.groups, g)
	}
	for i, op := range c.ops {
		if op.Request == nil || !op.Request.IsKeyReuseProbe() {
			continue
		}
		key, hasKey := op.Request.Key().Get()
		if !hasKey {
			continue
		}
		tn, _ := op.Request.Tenant.Get()
		b := getBundle(tn, key)
		b.probes = append(b.probes, i)
	}

	tenants := map[string]int{}
	for _, id := range order {
		b := bundles[id]
		var normalOps []int
		for _, g := range b.groups {
			normalOps = append(normalOps, c.groups[g].ops...)
			c.countKeyScenes(c.groups[g])
		}
		slices.Sort(normalOps)
		if slices.ContainsFunc(normalOps, func(i int) bool { return c.ops[i].Outcome != history.Unknown }) {
			tenants[b.key]++
		}
		epochs := c.buildKeyEpochs(b.tenant, b.key, b.groups, b.probes)
		shard := c.targetShardOfKey(b.tenant, b.key, slices.Concat(normalOps, b.probes), epochs)

		// Verify that consecutive epochs belonging to different groups (such as
		// fresh-marker reuse) are separated by TTL expiry or PURGE TENANT.
		for k := range len(epochs) - 1 {
			if epochs[k].groupIdx == epochs[k+1].groupIdx && epochs[k].groupIdx >= 0 {
				continue
			}
			purged := epochs[k].purgeLSN > 0 && epochs[k].purgeLSN < epochs[k+1].commitLSN
			expired := epochs[k].ttl > 0 && !epochs[k+1].commitTime.Before(epochs[k].expiry)
			if !purged && !expired {
				c.add("TX-6", "the key %q of the tenant %q committed at LSN %d and again at LSN %d before its record expired or was purged", b.key, b.tenant, epochs[k].commitLSN, epochs[k+1].commitLSN)
			}
		}

		// Check every normal send of (tenant, key).
		for _, i := range normalOps {
			op := c.ops[i]
			g := c.group[i]
			lower, upper := c.keyShardWindow(i, shard, done)
			if op.Reason == reasons.IdempotencyKeyReused.Reason() {
				otherValid := false
				for _, e := range epochs {
					if e.groupIdx != g && c.canReadRecord(i, e, lower, upper) {
						otherValid = true
						break
					}
				}
				if !otherValid {
					c.add("TX-6", "operation %d got IDEMPOTENCY_KEY_REUSED for the key %q of the tenant %q, and each request of the key in the tenant is the same", op.ID, b.key, b.tenant)
				}
			}
			if len(epochs) == 0 {
				if Replayed(op) && (c.marker[i] == 0 || op.Outcome != history.OK) {
					c.add("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed, and no commit of the key exists", op.ID, b.key, b.tenant)
				}
				continue
			}
			// Count SceneResendAfterTTL accurately across all epochs.
			for _, e := range epochs {
				if lower > 0 && e.commitLSN <= lower && (e.nextLSN == 0 || lower < e.nextLSN) && (e.purgeLSN == 0 || lower < e.purgeLSN) && !c.leaderTime[lower].Before(e.expiry) {
					c.scenes[SceneResendAfterTTL]++
					break
				}
			}
			var cands []int
			for k, e := range epochs {
				if c.canReadRecord(i, e, lower, upper) {
					cands = append(cands, k)
				}
			}
			switch {
			case Replayed(op):
				if len(cands) == 0 {
					c.reportDeadZoneReplay(op, b.tenant, b.key, epochs, lower, upper)
					continue
				}
				if op.Request.Method() == history.MethodTransaction && len(op.Request.Steps()) > 0 {
					c.add("TX-6", "operation %d got a replayed Transaction response of the key %q of the tenant %q after sending %d statements", op.ID, b.key, b.tenant, len(op.Request.Steps()))
					continue
				}
				// An ExecuteTx send can only replay an ExecuteTx epoch of its own group.
				if op.Request.Method() == history.MethodExecuteTx {
					cands = slices.DeleteFunc(cands, func(k int) bool {
						return epochs[k].method != history.MethodExecuteTx || epochs[k].groupIdx != g
					})
					if len(cands) == 0 {
						c.add("TX-6", "operation %d got a replayed ExecuteTx response of the key %q of the tenant %q with no compatible ExecuteTx epoch in window LSN [%d, %d]", op.ID, b.key, b.tenant, lower, upper)
						continue
					}
				}
				if len(cands) == 1 {
					e := &epochs[cands[0]]
					if e.first == nil {
						e.first = op.Response
					} else if d := diffReplay(e.first, op.Response); d != "" {
						c.add("TX-6", "operation %d got a replayed response of the key %q of the tenant %q that is not the first response: it %s", op.ID, b.key, b.tenant, d)
					}
				} else {
					matched := false
					var firstDiff string
					for _, k := range cands {
						e := &epochs[k]
						if e.first == nil {
							matched = true
							break
						}
						d := diffReplay(e.first, op.Response)
						if d == "" {
							matched = true
							break
						}
						if firstDiff == "" {
							firstDiff = d
						}
					}
					if !matched {
						c.add("TX-6", "operation %d got a replayed response of the key %q of the tenant %q that is not the first response of any candidate epoch: it %s", op.ID, b.key, b.tenant, firstDiff)
					}
				}
			case ranAgain(op):
				for _, e := range epochs {
					if !c.mustReadRecord(i, e, shard, lower, upper) {
						continue
					}
					if e.groupIdx == g {
						c.add("TX-6", "operation %d of the key %q of the tenant %q started after the commit of the key at LSN %d was visible, within the TTL, and the server ran it again: it ended with %s", op.ID, b.key, b.tenant, e.commitLSN, describeRun(op))
					} else if op.Reason != reasons.IdempotencyKeyReused.Reason() {
						c.add("TX-6", "operation %d of the key %q of the tenant %q ran with different content while the record from LSN %d was valid: it ended with %s", op.ID, b.key, b.tenant, e.commitLSN, describeRun(op))
					}
					break
				}
			}
		}

		// Check every intentional KeyReuseProbe of (tenant, key).
		for _, p := range b.probes {
			c.checkReuseProbe(p, b.tenant, b.key, shard, epochs, done)
		}
	}
	for _, n := range tenants {
		if n > 1 {
			c.scenes[SceneSameKeyOtherTenant]++
		}
	}
}

// reportDeadZoneReplay reports a TX-6 violation when a replayed operation op
// has zero candidate epochs in its shard-local causal window [lower, upper].
func (c *TxChecker) reportDeadZoneReplay(op history.Op, tenant, key string, epochs []keyEpoch, lower, upper logentry.LSN) {
	for k := len(epochs) - 1; k >= 0; k-- {
		e := epochs[k]
		if e.commitLSN > lower {
			continue
		}
		if e.purgeLSN > 0 && e.purgeLSN <= lower {
			c.add("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed, and it started after PURGE TENANT of the tenant at LSN %d removed the record of the key", op.ID, key, tenant, e.purgeLSN)
			return
		}
		if lower > 0 && !c.leaderTime[lower].Before(e.expiry) {
			c.add("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed, and it started after the commit at LSN %d with the leader time %s, after the expiry %s of the record of the key", op.ID, key, tenant, lower, c.leaderTime[lower].UTC().Format(time.RFC3339Nano), e.expiry.UTC().Format(time.RFC3339Nano))
			return
		}
	}
	c.add("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed in a dead zone with no valid record (window LSN [%d, %d])", op.ID, key, tenant, lower, upper)
}

// probeOwnCommitted reports whether reuse probe p's own fresh marker was
// committed.
func (c *TxChecker) probeOwnCommitted(p int) bool {
	if len(c.committed[p]) > 0 {
		return true
	}
	if m := c.marker[p]; m != 0 {
		if owner, ok := c.byMarker[m]; ok && owner != p && c.ops[owner].Request.IsKeyReuseProbe() && len(c.committed[owner]) > 0 {
			return true
		}
	}
	return false
}

// checkReuseProbe verifies TX-6 on an intentional KeyReuseProbe operation p:
// while an earlier epoch of (tenant, key) is active, the probe must reject
// with IDEMPOTENCY_KEY_REUSED and commit zero markers.
func (c *TxChecker) checkReuseProbe(p int, tenant, key string, shard ids.ShardID, epochs []keyEpoch, done []int) {
	op := c.ops[p]
	lower, upper := c.keyShardWindow(p, shard, done)
	ownCommitted := c.probeOwnCommitted(p)

	var canReadOther bool
	var mustOther *keyEpoch
	for k := range epochs {
		e := &epochs[k]
		if e.groupIdx < 0 && e.commitOp == p {
			continue
		}
		if c.canReadRecord(p, *e, lower, upper) {
			canReadOther = true
		}
		if mustOther == nil && c.mustReadRecord(p, *e, shard, lower, upper) {
			mustOther = e
		}
	}

	if op.Reason == reasons.IdempotencyKeyReused.Reason() {
		switch {
		case ownCommitted:
			c.add("TX-6", "reuse probe operation %d got IDEMPOTENCY_KEY_REUSED for the key %q of the tenant %q, and its marker %d was committed", op.ID, key, tenant, c.marker[p])
		case !canReadOther:
			c.add("TX-6", "reuse probe operation %d got IDEMPOTENCY_KEY_REUSED for the key %q of the tenant %q with no valid record in window LSN [%d, %d]", op.ID, key, tenant, lower, upper)
		default:
			c.scenes[SceneIdempotencyKeyReused]++
		}
		return
	}
	if Replayed(op) && !ownCommitted {
		c.add("TX-6", "reuse probe operation %d got a replayed response for the key %q of the tenant %q instead of IDEMPOTENCY_KEY_REUSED", op.ID, key, tenant)
		return
	}
	if mustOther != nil {
		switch {
		case ownCommitted:
			c.add("TX-6", "reuse probe operation %d committed its marker %d for the key %q of the tenant %q while the record from LSN %d was valid", op.ID, c.marker[p], key, tenant, mustOther.commitLSN)
		case op.Outcome == history.OK:
			c.add("TX-6", "reuse probe operation %d succeeded for the key %q of the tenant %q while the record from LSN %d was valid, want IDEMPOTENCY_KEY_REUSED", op.ID, key, tenant, mustOther.commitLSN)
		case op.Outcome == history.Fail && op.Reason != "" && op.Reason != reasons.LeaderUnavailable.Reason():
			c.add("TX-6", "reuse probe operation %d failed with %s for the key %q of the tenant %q while the record from LSN %d was valid, want IDEMPOTENCY_KEY_REUSED", op.ID, op.Reason, key, tenant, mustOther.commitLSN)
		}
	}
}

// emitCommitCandidates returns the candidate commit LSNs that operation i can
// correspond to when checking stream emit results and returned receipts,
// covering single-commit operations as well as multi-epoch (M >= 2) keyed
// operations and replays.
func (c *TxChecker) emitCommitCandidates(i int, done []int) []logentry.LSN {
	op := c.ops[i]
	at := c.committed[i]
	if len(at) == 1 {
		return at
	}
	if op.Request == nil || !op.Request.Key().IsSome() {
		return nil
	}
	if !Replayed(op) && len(at) > 1 {
		for _, lsn := range at {
			if c.multiAssigned[lsn] && c.commitOp[lsn] == i {
				return []logentry.LSN{lsn}
			}
		}
		var out []logentry.LSN
		for _, lsn := range at {
			if sends := c.sendsOf[lsn]; len(sends) == 0 || slices.Contains(sends, i) {
				out = append(out, lsn)
			}
		}
		return out
	}
	if Replayed(op) {
		var groupIdxs, probeOps []int
		opTn, _ := op.Request.Tenant.Get()
		opKey, _ := op.Request.Key().Get()
		for g, kg := range c.groups {
			if kg.tenant == opTn && kg.key == opKey {
				groupIdxs = append(groupIdxs, g)
			}
		}
		for j, o := range c.ops {
			if o.Request != nil && o.Request.Tenant == op.Request.Tenant && o.Request.Key() == op.Request.Key() && o.Request.IsKeyReuseProbe() {
				probeOps = append(probeOps, j)
			}
		}
		epochs := c.buildKeyEpochs(opTn, opKey, groupIdxs, probeOps)
		shard := c.targetShardOfKey(opTn, opKey, []int{i}, epochs)
		lower, upper := c.keyShardWindow(i, shard, done)
		var out []logentry.LSN
		for _, e := range epochs {
			if !c.canReadRecord(i, e, lower, upper) {
				continue
			}
			if op.Request.Method() == history.MethodExecuteTx && (e.method != history.MethodExecuteTx || e.groupIdx != c.group[i]) {
				continue
			}
			out = append(out, e.commitLSN)
		}
		return out
	}
	return nil
}

// purgeAfter returns the LSN of the first committed PURGE TENANT of the
// tenant tn after the LSN lsn, or 0 when tn is "" or no such purge
// committed. A purge removes the records of the keys of its tenant.
func (c *TxChecker) purgeAfter(tn string, lsn logentry.LSN) logentry.LSN {
	if tn == "" {
		return 0
	}
	var first logentry.LSN
	for _, p := range c.purges() {
		if p.tenant == tn && p.lsn > lsn && (first == 0 || p.lsn < first) {
			first = p.lsn
		}
	}
	return first
}

// beforeExpiryOnShard reports whether operation i surely read the record of
// its key on shard before expiry: when ttl outlasts the run, or when a
// transaction on shard that started after operation i ended committed before
// expiry.
func (c *TxChecker) beforeExpiryOnShard(i int, shard ids.ShardID, expiry time.Time, ttl time.Duration) bool {
	if ttl >= workload.LongTTL {
		return true
	}
	end := c.ops[i].Ended
	if end < 0 {
		return false
	}
	for _, lsn := range c.lsns {
		if !c.onShard(lsn, shard) {
			continue
		}
		if start, ok := c.commitStart(lsn); ok && start > end && c.leaderTime[lsn].Before(expiry) {
			return true
		}
	}
	return false
}

// describeRun says how op ended, for a message.
func describeRun(op history.Op) string {
	switch {
	case op.Outcome == history.OK:
		return "a response that is not replayed"
	case op.Reason != "":
		return op.Reason
	}
	return fmt.Sprintf("begun, and %d statements", len(op.Request.Steps()))
}

// countKeyScenes counts the scenes of the sends of the key group kg.
func (c *TxChecker) countKeyScenes(kg keyGroup) {
	end := func(i int) int {
		if e := c.ops[i].Ended; e >= 0 {
			return e
		}
		return math.MaxInt
	}
	for k, i := range kg.ops {
		var unknown, atOnce, waits bool
		for _, j := range kg.ops[:k] {
			a, b := c.ops[j], c.ops[i]
			unknown = unknown || a.Outcome == history.Unknown && a.Ended >= 0 && a.Ended < b.Invoked
			overlap := b.Invoked < end(j)
			atOnce = atOnce || overlap && a.Worker != b.Worker
			waits = waits || overlap && kg.method == history.MethodTransaction
		}
		if unknown {
			c.scenes[SceneResendUnknown]++
		}
		if atOnce {
			c.scenes[SceneSameKeyAtOnce]++
		}
		if waits {
			c.scenes[SceneBeginWaitsForKey]++
		}
	}
}

// formatCandidateLSNs formats candidate LSNs for violation messages.
func formatCandidateLSNs(lsns []logentry.LSN) string {
	parts := make([]string, len(lsns))
	for i, l := range lsns {
		parts[i] = fmt.Sprintf("%d", l)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}
