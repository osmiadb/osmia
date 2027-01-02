package idempotency

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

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

// GroupKeys puts each non-probe operation with an idempotency key in the group
// of its (tenant, key, marker), and registers unique fresh markers of
// KeyReuseProbe operations in idx.ByMarker without adding them to any KeyGroup.
func GroupKeys(ops []history.Op, stmts [][]syntax.Statement, idx *checkcore.IdempotencyIndex) error {
	idx.Group = make([]int, len(ops))
	for i := range ops {
		idx.Group[i] = -1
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
	markers := map[keyRequest][]int64{}
	for i, op := range ops {
		if m := idx.Marker[i]; m != 0 && keyed(op.Request) {
			if r := requestOf(op.Request); !slices.Contains(markers[r], m) {
				markers[r] = append(markers[r], m)
			}
		}
	}
	type groupID struct {
		keyRequest
		marker int64
	}
	index := map[groupID]int{}
	for i, op := range ops {
		req := op.Request
		if !keyed(req) {
			continue
		}
		r := requestOf(req)
		tn, _ := req.Tenant.Get()
		k, _ := req.Key().Get()
		id := groupID{keyRequest: keyRequest{tenant: tn, key: k}, marker: idx.Marker[i]}
		if id.marker == 0 {
			switch ms := markers[r]; len(ms) {
			case 0:
				id.keyRequest = r
			case 1:
				id.marker = ms[0]
			default:
				return fmt.Errorf("operation %d sends the key %q of the tenant %q without a marker, and the sends of the key with its TTL and method sent the markers %d and %d", op.ID, k, tn, ms[0], ms[1])
			}
		}
		g, ok := index[id]
		if !ok {
			g = len(idx.Groups)
			index[id] = g
			idx.Groups = append(idx.Groups, checkcore.KeyGroup{
				Tenant:      tn,
				Key:         k,
				TTL:         req.TTL(),
				Method:      req.Method(),
				Fingerprint: fpOf(req),
				Marker:      id.marker,
			})
		}
		kg := &idx.Groups[g]
		if req.TTL() != kg.TTL || req.Method() != kg.Method || fpOf(req) != kg.Fingerprint {
			return fmt.Errorf("operation %d sends the key %q of the tenant %q with another TTL, method, or idempotency_fingerprint than operation %d", op.ID, k, tn, ops[kg.Ops[0]].ID)
		}
		kg.Ops = append(kg.Ops, i)
		idx.Group[i] = g
	}
	for g, kg := range idx.Groups {
		for _, i := range kg.Ops {
			idx.Marker[i] = kg.Marker
		}
		if kg.Marker == 0 {
			continue
		}
		if prev, ok := idx.ByMarker[kg.Marker]; ok && idx.Group[prev] != g {
			return fmt.Errorf("operations %d and %d have the same marker %d, and they are not of one key", ops[prev].ID, ops[kg.Ops[0]].ID, kg.Marker)
		}
		idx.ByMarker[kg.Marker] = idx.Representative(ops, stmts, g)
	}
	probe := func(req *history.Request) bool { return req.Key().IsSome() && req.IsKeyReuseProbe() }
	probeMarkers := map[keyRequest][]int64{}
	for i, op := range ops {
		if m := idx.Marker[i]; m != 0 && probe(op.Request) {
			if r := requestOf(op.Request); !slices.Contains(probeMarkers[r], m) {
				probeMarkers[r] = append(probeMarkers[r], m)
			}
		}
	}
	for i, op := range ops {
		if !probe(op.Request) || idx.Marker[i] != 0 {
			continue
		}
		if ms := probeMarkers[requestOf(op.Request)]; len(ms) == 1 {
			idx.Marker[i] = ms[0]
		}
	}
	for i, op := range ops {
		m := idx.Marker[i]
		if m == 0 || !probe(op.Request) || !idx.SentMarker(ops, stmts, i) {
			continue
		}
		if prev, ok := idx.ByMarker[m]; !ok {
			idx.ByMarker[m] = i
		} else if ops[prev].Request.IsKeyReuseProbe() && ops[prev].Outcome != history.OK && op.Outcome == history.OK {
			idx.ByMarker[m] = i
		}
	}
	return nil
}

// CountRecordCommits sets RecordCommits on each group to the number of commits
// in commits that write the record of its key.
func CountRecordCommits(ops []history.Op, idx *checkcore.IdempotencyIndex, commits []history.Commit) error {
	groupsOf := map[string][]int{}
	for g, kg := range idx.Groups {
		record, err := idx.RecordKey(ops, kg.Ops[0])
		if err != nil {
			return fmt.Errorf("operation %d: %w", ops[kg.Ops[0]].ID, err)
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
					idx.Groups[g].RecordCommits++
				}
			}
		}
	}
	return nil
}

// CheckRecords checks the records of the idempotency keys that the committed
// entry at lsn writes and deletes, for the transaction of operation i, or for
// no transaction when i is -1.
func CheckRecords(ops []history.Op, idx *checkcore.IdempotencyIndex, f *checkcore.Findings, lsn logentry.LSN, i int, records map[string][]byte, recordDeletes [][]byte) error {
	if i < 0 {
		if len(records) > 0 {
			f.AddViolation("TX-2", "the committed entry at LSN %d has no marker, and writes %d records of idempotency keys, which only a transaction with a key writes", lsn, len(records))
		}
		return nil
	}
	op := ops[i]
	want, err := idx.RecordKey(ops, i)
	if err != nil {
		return fmt.Errorf("operation %d: %w", op.ID, err)
	}
	if want != nil {
		if _, ok := records[string(want)]; !ok {
			opKey, _ := op.Request.Key().Get()
			f.AddViolation("TX-2", "the committed entry at LSN %d of the transaction of operation %d does not write the record of its idempotency key %q", lsn, op.ID, opKey)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if key != string(want) {
			f.AddViolation("TX-2", "the committed entry at LSN %d of the transaction of operation %d writes the record %x, which is not the record of its idempotency key", lsn, op.ID, key)
		}
	}
	for _, key := range recordDeletes {
		f.AddViolation("TX-2", "the committed entry at LSN %d of the transaction of operation %d deletes the record %x of an idempotency key, which no statement of the transaction deletes", lsn, op.ID, key)
	}
	return nil
}

// ranAgain reports whether the server ran the send op of a key, and did not
// replay the first response.
func ranAgain(op history.Op) bool {
	switch {
	case checkcore.Replayed(op):
		return false
	case op.Outcome == history.OK:
		return true
	case op.Reason != "" && op.Reason != reasons.LeaderUnavailable.Reason():
		return true
	}
	return op.Request.Method() == history.MethodTransaction && len(op.Request.Steps()) > 0
}

// isDDLStatement reports whether s is a catalog DDL statement routed to Meta.
func isDDLStatement(s syntax.Statement) bool {
	switch s.(type) {
	case *syntax.CreateTable, *syntax.DropTable, *syntax.AlterTable,
		*syntax.CreateSchema, *syntax.DropSchema,
		*syntax.CreateStream, *syntax.DropStream, *syntax.AlterStream,
		*syntax.CreateEvent, *syntax.DropEvent, *syntax.AlterEvent,
		*syntax.CreateConsumer, *syntax.DropConsumer, *syntax.AlterConsumer:
		return true
	}
	return false
}

// targetShardOfKey returns the shard that owns the idempotency record for
// (tenant, key) in multi-shard mode, or "" in single-shard mode.
func targetShardOfKey(h *checkcore.HistoryIndex, tenant, key string, ops []int, epochs []keyEpoch) ids.ShardID {
	if !h.MultiShard {
		return ""
	}
	for _, e := range epochs {
		if s := h.ShardOf[e.commitLSN]; s != "" {
			return s
		}
	}
	if tenant != "" {
		return ids.ShardID(h.TenantLayout.ShardOfTenant(shardmap.Default(), tenant))
	}
	if _, ok := workload.ParseDDLMarker(key); ok {
		return shardmap.MetaID
	}
	for _, i := range ops {
		if i < len(h.Statements) && len(h.Statements[i]) > 0 && isDDLStatement(h.Statements[i][0]) {
			return shardmap.MetaID
		}
	}
	return shardmap.GlobalID
}

// keyShardWindow returns the shard-local causal window [lower, upper] on shard
// for operation i.
func keyShardWindow(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, i int, shard ids.ShardID, done []int) (lower, upper logentry.LSN) {
	invoked := h.Ops[i].Invoked
	for _, d := range done {
		if h.Ops[d].Ended > invoked {
			break
		}
		if at := h.Committed[d][0]; h.OnShard(at, shard) && at > lower {
			lower = at
		}
	}
	for _, lsn := range slices.Sorted(maps.Keys(h.MultiAssigned)) {
		if !h.MultiAssigned[lsn] || !h.OnShard(lsn, shard) || lsn <= lower {
			continue
		}
		d := h.CommitOp[lsn]
		if op := h.Ops[d]; op.Outcome == history.OK && op.Ended >= 0 && op.Ended <= invoked {
			lower = lsn
		}
	}
	var ownLSN logentry.LSN
	if at := h.Committed[i]; len(at) == 1 {
		g, hasGroup := idx.GroupOf(i)
		if (!hasGroup || idx.Executor(h.Ops, h.Statements, g) == i) && h.OnShard(at[0], shard) {
			ownLSN = at[0]
		}
	} else if len(at) > 1 {
		for _, lsn := range at {
			if h.MultiAssigned[lsn] && h.CommitOp[lsn] == i && h.OnShard(lsn, shard) {
				ownLSN = lsn
				break
			}
		}
	}
	if ownLSN > 0 {
		for _, lsn := range h.LSNs {
			if !h.OnShard(lsn, shard) {
				continue
			}
			if lsn >= ownLSN {
				break
			}
			upper = lsn
		}
		return lower, max(upper, lower)
	}
	end := h.Ops[i].Ended
	for _, lsn := range h.LSNs {
		if !h.OnShard(lsn, shard) {
			continue
		}
		if start, ok := h.CommitStart(idx, lsn); ok && end >= 0 && start > end {
			break
		}
		upper = lsn
	}
	return lower, max(upper, lower)
}

// buildKeyEpochs builds the sorted list of committed record epochs for
// (tenant, key) across groupIdxs and any committed reuse probes.
func buildKeyEpochs(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, purges *checkcore.PurgeIndex, tenant string, groupIdxs, probeOps []int) []keyEpoch {
	type rawCommit struct {
		lsn      logentry.LSN
		groupIdx int
		probeOp  int
	}
	seen := map[logentry.LSN]bool{}
	var raw []rawCommit
	for _, g := range groupIdxs {
		kg := idx.Groups[g]
		if len(kg.Ops) == 0 {
			continue
		}
		for _, lsn := range h.Committed[kg.Ops[0]] {
			if !seen[lsn] {
				seen[lsn] = true
				raw = append(raw, rawCommit{lsn: lsn, groupIdx: g, probeOp: -1})
			}
		}
	}
	for _, p := range probeOps {
		for _, lsn := range h.Committed[p] {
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
		commitTime := h.LeaderTime[lsn]
		var (
			ttl      time.Duration
			method   string
			commitOp = -1
			assigned bool
			first    *history.Response
		)
		if item.groupIdx >= 0 {
			kg := idx.Groups[item.groupIdx]
			ttl, method = kg.TTL, kg.Method
			if len(h.Committed[kg.Ops[0]]) == 1 {
				if e := idx.Executor(h.Ops, h.Statements, item.groupIdx); e >= 0 {
					commitOp, assigned = e, true
					if h.Ops[e].Outcome == history.OK {
						first = replayOf(h.Ops[e])
					}
				}
			} else if h.MultiAssigned[lsn] {
				e := h.CommitOp[lsn]
				commitOp, assigned = e, true
				if h.Ops[e].Outcome == history.OK && !checkcore.Replayed(h.Ops[e]) {
					first = replayOf(h.Ops[e])
				}
			}
		} else {
			execOp := item.probeOp
			if co, ok := h.CommitOp[lsn]; ok {
				execOp = co
			}
			op := h.Ops[execOp]
			ttl, method = op.Request.TTL(), op.Request.Method()
			commitOp, assigned = execOp, true
			if op.Outcome == history.OK && !checkcore.Replayed(op) {
				first = replayOf(op)
			}
		}
		var nextLSN logentry.LSN
		if k+1 < len(raw) {
			nextLSN = raw[k+1].lsn
		}
		purgeLSN, _ := purges.PurgeAfter(tenant, lsn)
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

func wallClockMovedAt(h *checkcore.HistoryIndex, i int) bool {
	from, ok := h.WallClockMovedFromLife.Get()
	return ok && i >= 0 && i < len(h.Ops) && h.Ops[i].Request != nil && h.Ops[i].Request.Life >= from
}

func isPreKeyReason(reason string) bool {
	switch reason {
	case reasons.TxConflict.Reason(),
		reasons.LeaderUnavailable.Reason(),
		reasons.IdempotencyKeyReused.Reason(),
		reasons.InvalidRequest.Reason(),
		reasons.ServerBusy.Reason(),
		reasons.DiskFull.Reason(),
		reasons.IssuerKeysUnavailable.Reason(),
		reasons.CommitResultUnknown.Reason(),
		reasons.SnapshotExpired.Reason(),
		"CANCELLED",
		"DEADLINE_EXCEEDED":
		return true
	}
	return false
}

func deadlinePassed(h *checkcore.HistoryIndex, lsn logentry.LSN, expiry time.Time) bool {
	if !h.LeaderTime[lsn].Before(expiry) {
		return true
	}
	if stamp, ok := h.LeaderStamp[lsn]; ok && !stamp.Time().Before(expiry) {
		return true
	}
	return false
}

func canReadRecord(h *checkcore.HistoryIndex, i int, e keyEpoch, lower, upper logentry.LSN) bool {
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
	if !wallClockMovedAt(h, i) && lower > 0 && deadlinePassed(h, lower, e.expiry) {
		return false
	}
	return true
}

func ranAnewEndsByLife(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, e keyEpoch, ops []int, shard ids.ShardID, done []int, verifiedDenials map[int]checkcore.AuthDenial) map[int]int {
	var out map[int]int
	for _, j := range ops {
		opJ := h.Ops[j]
		if opJ.Request == nil || opJ.Ended < 0 {
			continue
		}
		if e.assigned && e.commitOp == j {
			continue
		}
		if !ranAgain(opJ) || isPreKeyReason(opJ.Reason) {
			continue
		}
		if d, ok := verifiedDenials[j]; ok && (d.IsVerified() || d.Basis == checkcore.DenialBasisNotModelled) {
			continue
		}
		lowerJ, _ := keyShardWindow(h, idx, j, shard, done)
		if e.commitLSN > lowerJ {
			continue
		}
		if e.nextLSN > 0 && lowerJ >= e.nextLSN {
			continue
		}
		if e.purgeLSN > 0 && lowerJ >= e.purgeLSN {
			continue
		}
		life := opJ.Request.Life
		if out == nil {
			out = map[int]int{}
		}
		if prev, ok := out[life]; !ok || opJ.Ended < prev {
			out[life] = opJ.Ended
		}
	}
	return out
}

func seenExpiredAfterRanAnew(h *checkcore.HistoryIndex, ends map[int]int, op history.Op) bool {
	if len(ends) == 0 || op.Request == nil {
		return false
	}
	if h.WallClockBackLives[op.Request.Life] {
		return false
	}
	end, ok := ends[op.Request.Life]
	return ok && op.Invoked > end
}

func mustReadRecord(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, i int, e keyEpoch, shard ids.ShardID, lower, upper logentry.LSN) bool {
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
	return beforeExpiryOnShard(h, idx, i, shard, e.expiry, e.ttl)
}

func diffReplay(want, got *history.Response) string {
	if d := checkcore.DiffResponses(want, got, nil); d != "" {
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

func replayOf(op history.Op) *history.Response {
	if op.Request.Method() != history.MethodTransaction {
		return op.Response
	}
	res := *op.Response
	res.Results = nil
	return &res
}

// CheckKeys checks TX-6 on all idempotency keys (across all epochs and reuse
// probes) using shard-local causal windows, and counts the scenes of the keys.
func CheckKeys(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, purges *checkcore.PurgeIndex, f *checkcore.Findings, done []int) {
	CheckKeysWithAuth(h, idx, purges, f, done, nil)
}

// CheckKeysWithAuth checks TX-6 on all idempotency keys while respecting
// verified pre-execution PERMISSION_DENIED/UNAUTHENTICATED denials from
// authcheck so post-commit revokes or token expiries do not raise false TX-6
// alarms.
func CheckKeysWithAuth(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, purges *checkcore.PurgeIndex, f *checkcore.Findings, done []int, verifiedDenials map[int]checkcore.AuthDenial) {
	f.EnsureScenes(
		checkcore.SceneResendUnknown, checkcore.SceneSameKeyAtOnce, checkcore.SceneResendAfterTTL,
		checkcore.SceneBeginWaitsForKey, checkcore.SceneSameKeyOtherTenant, checkcore.SceneIdempotencyKeyReused,
	)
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
	for g, kg := range idx.Groups {
		b := getBundle(kg.Tenant, kg.Key)
		b.groups = append(b.groups, g)
	}
	for i, op := range h.Ops {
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
			normalOps = append(normalOps, idx.Groups[g].Ops...)
			countKeyScenes(h.Ops, f, idx.Groups[g])
		}
		slices.Sort(normalOps)
		if slices.ContainsFunc(normalOps, func(i int) bool { return h.Ops[i].Outcome != history.Unknown }) {
			tenants[b.key]++
		}
		epochs := buildKeyEpochs(h, idx, purges, b.tenant, b.groups, b.probes)
		allKeyOps := slices.Concat(normalOps, b.probes)
		shard := targetShardOfKey(h, b.tenant, b.key, allKeyOps, epochs)
		ranAnew := make([]map[int]int, len(epochs))
		for k, e := range epochs {
			ranAnew[k] = ranAnewEndsByLife(h, idx, e, allKeyOps, shard, done, verifiedDenials)
		}

		for k := range len(epochs) - 1 {
			if epochs[k].groupIdx == epochs[k+1].groupIdx && epochs[k].groupIdx >= 0 {
				continue
			}
			purged := epochs[k].purgeLSN > 0 && epochs[k].purgeLSN < epochs[k+1].commitLSN
			expired := epochs[k].ttl > 0 && deadlinePassed(h, epochs[k+1].commitLSN, epochs[k].expiry)
			if !purged && !expired {
				f.AddViolation("TX-6", "the key %q of the tenant %q committed at LSN %d and again at LSN %d before its record expired or was purged", b.key, b.tenant, epochs[k].commitLSN, epochs[k+1].commitLSN)
			}
		}

		for _, i := range normalOps {
			op := h.Ops[i]
			g := idx.Group[i]
			lower, upper := keyShardWindow(h, idx, i, shard, done)
			if op.Reason == reasons.IdempotencyKeyReused.Reason() {
				otherValid := false
				for k, e := range epochs {
					if e.groupIdx != g && canReadRecord(h, i, e, lower, upper) && !seenExpiredAfterRanAnew(h, ranAnew[k], op) {
						otherValid = true
						break
					}
				}
				if !otherValid {
					f.AddViolation("TX-6", "operation %d got IDEMPOTENCY_KEY_REUSED for the key %q of the tenant %q, and each request of the key in the tenant is the same", op.ID, b.key, b.tenant)
				}
			}
			if len(epochs) == 0 {
				if checkcore.Replayed(op) && (idx.Marker[i] == 0 || op.Outcome != history.OK) {
					f.AddViolation("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed, and no commit of the key exists", op.ID, b.key, b.tenant)
				}
				continue
			}
			for _, e := range epochs {
				if lower > 0 && e.commitLSN <= lower && (e.nextLSN == 0 || lower < e.nextLSN) && (e.purgeLSN == 0 || lower < e.purgeLSN) && deadlinePassed(h, lower, e.expiry) {
					f.RecordScene(checkcore.SceneResendAfterTTL, 1)
					break
				}
			}
			var cands []int
			for k, e := range epochs {
				if canReadRecord(h, i, e, lower, upper) && !seenExpiredAfterRanAnew(h, ranAnew[k], op) {
					cands = append(cands, k)
				}
			}
			switch {
			case checkcore.Replayed(op):
				if len(cands) == 0 {
					reportDeadZoneReplay(h, f, op, b.tenant, b.key, epochs, ranAnew, lower, upper)
					continue
				}
				if op.Request.Method() == history.MethodTransaction && len(op.Request.Steps()) > 0 {
					f.AddViolation("TX-6", "operation %d got a replayed Transaction response of the key %q of the tenant %q after sending %d statements", op.ID, b.key, b.tenant, len(op.Request.Steps()))
					continue
				}
				if op.Request.Method() == history.MethodExecuteTx {
					cands = slices.DeleteFunc(cands, func(k int) bool {
						return epochs[k].method != history.MethodExecuteTx || epochs[k].groupIdx != g
					})
					if len(cands) == 0 {
						f.AddViolation("TX-6", "operation %d got a replayed ExecuteTx response of the key %q of the tenant %q with no compatible ExecuteTx epoch in window LSN [%d, %d]", op.ID, b.key, b.tenant, lower, upper)
						continue
					}
				}
				if len(cands) == 1 {
					e := &epochs[cands[0]]
					if e.first == nil {
						e.first = op.Response
					} else if d := diffReplay(e.first, op.Response); d != "" {
						f.AddViolation("TX-6", "operation %d got a replayed response of the key %q of the tenant %q that is not the first response: it %s", op.ID, b.key, b.tenant, d)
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
						f.AddViolation("TX-6", "operation %d got a replayed response of the key %q of the tenant %q that is not the first response of any candidate epoch: it %s", op.ID, b.key, b.tenant, firstDiff)
					}
				}
			case ranAgain(op):
				if d, ok := verifiedDenials[i]; ok && (d.IsVerified() || d.Basis == checkcore.DenialBasisNotModelled) {
					break
				}
				for _, e := range epochs {
					if !mustReadRecord(h, idx, i, e, shard, lower, upper) {
						continue
					}
					if e.groupIdx == g {
						f.AddViolation("TX-6", "operation %d of the key %q of the tenant %q started after the commit of the key at LSN %d was visible, within the TTL, and the server ran it again: it ended with %s", op.ID, b.key, b.tenant, e.commitLSN, describeRun(op))
					} else if op.Reason != reasons.IdempotencyKeyReused.Reason() {
						f.AddViolation("TX-6", "operation %d of the key %q of the tenant %q ran with different content while the record from LSN %d was valid: it ended with %s", op.ID, b.key, b.tenant, e.commitLSN, describeRun(op))
					}
					break
				}
			}
		}

		for _, p := range b.probes {
			checkReuseProbe(h, idx, f, p, b.tenant, b.key, shard, epochs, ranAnew, done, verifiedDenials)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(tenants)) {
		if tenants[k] > 1 {
			f.RecordScene(checkcore.SceneSameKeyOtherTenant, 1)
		}
	}
}

func reportDeadZoneReplay(h *checkcore.HistoryIndex, f *checkcore.Findings, op history.Op, tenant, key string, epochs []keyEpoch, ranAnew []map[int]int, lower, upper logentry.LSN) {
	for k := len(epochs) - 1; k >= 0; k-- {
		e := epochs[k]
		if e.commitLSN > lower {
			continue
		}
		if e.purgeLSN > 0 && e.purgeLSN <= lower {
			f.AddViolation("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed, and it started after PURGE TENANT of the tenant at LSN %d removed the record of the key", op.ID, key, tenant, e.purgeLSN)
			return
		}
		if seenExpiredAfterRanAnew(h, ranAnew[k], op) {
			f.AddViolation("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed from LSN %d after an earlier request with the key ran anew", op.ID, key, tenant, e.commitLSN)
			return
		}
		if lower > 0 && deadlinePassed(h, lower, e.expiry) {
			f.AddViolation("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed, and it started after the commit at LSN %d with the leader time %s, after the expiry %s of the record of the key", op.ID, key, tenant, lower, h.LeaderTime[lower].UTC().Format(time.RFC3339Nano), e.expiry.UTC().Format(time.RFC3339Nano))
			return
		}
	}
	f.AddViolation("TX-6", "operation %d got the first response of the key %q of the tenant %q replayed in a dead zone with no valid record (window LSN [%d, %d])", op.ID, key, tenant, lower, upper)
}

func probeOwnCommitted(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, p int) bool {
	if len(h.Committed[p]) > 0 {
		return true
	}
	if m := idx.Marker[p]; m != 0 {
		if owner, ok := idx.ByMarker[m]; ok && owner != p && h.Ops[owner].Request.IsKeyReuseProbe() && len(h.Committed[owner]) > 0 {
			return true
		}
	}
	return false
}

func checkReuseProbe(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, f *checkcore.Findings, p int, tenant, key string, shard ids.ShardID, epochs []keyEpoch, ranAnew []map[int]int, done []int, verifiedDenials map[int]checkcore.AuthDenial) {
	op := h.Ops[p]
	lower, upper := keyShardWindow(h, idx, p, shard, done)
	ownCommitted := probeOwnCommitted(h, idx, p)

	var canReadOther bool
	var mustOther *keyEpoch
	for k := range epochs {
		e := &epochs[k]
		if e.groupIdx < 0 && e.commitOp == p {
			continue
		}
		if canReadRecord(h, p, *e, lower, upper) && !seenExpiredAfterRanAnew(h, ranAnew[k], op) {
			canReadOther = true
		}
		if mustOther == nil && mustReadRecord(h, idx, p, *e, shard, lower, upper) {
			mustOther = e
		}
	}

	if op.Reason == reasons.IdempotencyKeyReused.Reason() {
		switch {
		case ownCommitted:
			f.AddViolation("TX-6", "reuse probe operation %d got IDEMPOTENCY_KEY_REUSED for the key %q of the tenant %q, and its marker %d was committed", op.ID, key, tenant, idx.Marker[p])
		case !canReadOther:
			f.AddViolation("TX-6", "reuse probe operation %d got IDEMPOTENCY_KEY_REUSED for the key %q of the tenant %q with no valid record in window LSN [%d, %d]", op.ID, key, tenant, lower, upper)
		default:
			f.RecordScene(checkcore.SceneIdempotencyKeyReused, 1)
		}
		return
	}
	if checkcore.Replayed(op) && !ownCommitted {
		f.AddViolation("TX-6", "reuse probe operation %d got a replayed response for the key %q of the tenant %q instead of IDEMPOTENCY_KEY_REUSED", op.ID, key, tenant)
		return
	}
	if mustOther != nil {
		switch {
		case ownCommitted:
			f.AddViolation("TX-6", "reuse probe operation %d committed its marker %d for the key %q of the tenant %q while the record from LSN %d was valid", op.ID, idx.Marker[p], key, tenant, mustOther.commitLSN)
		case op.Outcome == history.OK:
			f.AddViolation("TX-6", "reuse probe operation %d succeeded for the key %q of the tenant %q while the record from LSN %d was valid, want IDEMPOTENCY_KEY_REUSED", op.ID, key, tenant, mustOther.commitLSN)
		case op.Outcome == history.Fail && op.Reason != "" && op.Reason != reasons.LeaderUnavailable.Reason():
			if d, ok := verifiedDenials[p]; ok && (d.IsVerified() || d.Basis == checkcore.DenialBasisNotModelled) {
				break
			}
			f.AddViolation("TX-6", "reuse probe operation %d failed with %s for the key %q of the tenant %q while the record from LSN %d was valid, want IDEMPOTENCY_KEY_REUSED", op.ID, op.Reason, key, tenant, mustOther.commitLSN)
		}
	}
}

// EmitCommitCandidates returns the candidate commit LSNs that operation i can
// correspond to when checking stream emit results and returned receipts.
func EmitCommitCandidates(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, purges *checkcore.PurgeIndex, i int, done []int) []logentry.LSN {
	op := h.Ops[i]
	at := h.Committed[i]
	if len(at) == 1 {
		return at
	}
	if op.Request == nil || !op.Request.Key().IsSome() {
		return nil
	}
	if !checkcore.Replayed(op) && len(at) > 1 {
		for _, lsn := range at {
			if h.MultiAssigned[lsn] && h.CommitOp[lsn] == i {
				return []logentry.LSN{lsn}
			}
		}
		var out []logentry.LSN
		for _, lsn := range at {
			if sends := h.SendsOf[lsn]; len(sends) == 0 || slices.Contains(sends, i) {
				out = append(out, lsn)
			}
		}
		return out
	}
	if checkcore.Replayed(op) {
		var groupIdxs, probeOps []int
		opTn, _ := op.Request.Tenant.Get()
		opKey, _ := op.Request.Key().Get()
		for g, kg := range idx.Groups {
			if kg.Tenant == opTn && kg.Key == opKey {
				groupIdxs = append(groupIdxs, g)
			}
		}
		for j, o := range h.Ops {
			if o.Request != nil && o.Request.Tenant == op.Request.Tenant && o.Request.Key() == op.Request.Key() && o.Request.IsKeyReuseProbe() {
				probeOps = append(probeOps, j)
			}
		}
		epochs := buildKeyEpochs(h, idx, purges, opTn, groupIdxs, probeOps)
		shard := targetShardOfKey(h, opTn, opKey, []int{i}, epochs)
		lower, upper := keyShardWindow(h, idx, i, shard, done)
		var out []logentry.LSN
		for _, e := range epochs {
			if !canReadRecord(h, i, e, lower, upper) {
				continue
			}
			if op.Request.Method() == history.MethodExecuteTx && (e.method != history.MethodExecuteTx || e.groupIdx != idx.Group[i]) {
				continue
			}
			out = append(out, e.commitLSN)
		}
		return out
	}
	return nil
}

func beforeExpiryOnShard(h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex, i int, shard ids.ShardID, expiry time.Time, ttl time.Duration) bool {
	if i >= 0 && i < len(h.Ops) && h.Ops[i].Request != nil && h.ClockPatternLives[h.Ops[i].Request.Life] {
		return false
	}
	if ttl >= workload.LongTTL {
		return true
	}
	end := h.Ops[i].Ended
	if end < 0 {
		return false
	}
	for _, lsn := range h.LSNs {
		if !h.OnShard(lsn, shard) {
			continue
		}
		if start, ok := h.CommitStart(idx, lsn); ok && start > end && !deadlinePassed(h, lsn, expiry) {
			return true
		}
	}
	return false
}

func describeRun(op history.Op) string {
	switch {
	case op.Outcome == history.OK:
		return "a response that is not replayed"
	case op.Reason != "":
		return op.Reason
	}
	return fmt.Sprintf("begun, and %d statements", len(op.Request.Steps()))
}

func countKeyScenes(ops []history.Op, f *checkcore.Findings, kg checkcore.KeyGroup) {
	end := func(i int) int {
		if e := ops[i].Ended; e >= 0 {
			return e
		}
		return math.MaxInt
	}
	for k, i := range kg.Ops {
		var unknown, atOnce, waits bool
		for _, j := range kg.Ops[:k] {
			a, b := ops[j], ops[i]
			unknown = unknown || a.Outcome == history.Unknown && a.Ended >= 0 && a.Ended < b.Invoked
			overlap := b.Invoked < end(j)
			atOnce = atOnce || overlap && a.Worker != b.Worker
			waits = waits || overlap && kg.Method == history.MethodTransaction
		}
		if unknown {
			f.RecordScene(checkcore.SceneResendUnknown, 1)
		}
		if atOnce {
			f.RecordScene(checkcore.SceneSameKeyAtOnce, 1)
		}
		if waits {
			f.RecordScene(checkcore.SceneBeginWaitsForKey, 1)
		}
	}
}

// FormatCandidateLSNs formats candidate LSNs for violation messages.
func FormatCandidateLSNs(lsns []logentry.LSN) string {
	parts := make([]string, len(lsns))
	for i, l := range lsns {
		parts[i] = fmt.Sprintf("%d", l)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}
