// Package statscheck independently validates KILL QUERY vs commit
// linearizability (including crash-truncated pre-EndRequestEvent histories),
// post-drain zero leaked system.queries rows, zero CatalogVersion advancement
// on stats (0x07/0x25) and completed_event (0x26) commits (C-H7), 0x07/0x25
// structural and cutoff invariants (SH-1 2-shard isolation, Global no-is_other,
// valid decoding, minVisiblePeriod cutoff), TN-2/SE-8 tenant_stats post-purge
// non-revival and compaction erasure, and stats/queries view outputs and
// authorization transitions.
//
// Invariants:
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
//   - KILL QUERY linearizability rejects OK + Changed=true, QUERY_KILLED on a
//     committed entry, and Unknown (including crash-truncated) + Changed=true.
//   - Unmodelled system.queries, system.statement_stats, system.tenant_stats,
//     and KILL QUERY denials never credit false privilege scenes.
package statscheck

import (
	"bytes"
	"errors"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names owned by statscheck so root test/harness/check adds zero mutable
// package variables.
const (
	SceneQueryKilled                 = testport.QueryKilled
	SceneQuerySlotBypassed           = testport.QuerySlotBypassed
	SceneStatementStatsFlushed       = testport.StatementStatsFlushed
	SceneStatementStatsOverflowOther = testport.StatementStatsOverflowOther
	SceneTenantStatsFlushed          = testport.TenantStatsFlushed
	SceneTenantStatsOverflowOther    = testport.TenantStatsOverflowOther
	SceneStatsReadOK                 = "stats_read_ok"
)

// SceneNames lists the query/stats scenes tracked by statscheck.
var SceneNames = []string{
	SceneQueryKilled,
	SceneQuerySlotBypassed,
	SceneStatementStatsFlushed,
	SceneStatementStatsOverflowOther,
	SceneTenantStatsFlushed,
	SceneTenantStatsOverflowOther,
	SceneStatsReadOK,
}

// KillAttempt links one KILL QUERY invocation to the target operation whose
// outcome and commit status are checked for linearizability.
type KillAttempt struct {
	TargetOp      int
	TargetUUID    string
	TargetTag     opt.Val[string]
	KillOp        int
	Changed       opt.Val[bool]
	TargetOutcome opt.Val[history.Outcome]
	TargetReason  opt.Val[string]
	TargetCommit  opt.Val[logentry.LSN]
}

// DrainedQueriesCheck validates a post-drain SELECT from system.queries.
type DrainedQueriesCheck struct {
	Op           history.Op
	SelfQueryTag opt.Val[string]
}

// PurgedTenant identifies a purged tenant and the shard/LSN of its purge.
type PurgedTenant struct {
	Tenant   keyspace.Tenant
	TenantID string
	ShardID  ids.ShardID
	PurgeLSN logentry.LSN
}

// StatsViewKind identifies the diagnostic view or control statement validated
// by StatsReadCheck.
type StatsViewKind uint8

const (
	StatsViewQueries StatsViewKind = iota + 1
	StatsViewStatementStats
	StatsViewTenantStats
	StatsViewKillQuery
)

// StatsReadCheck pairs one stats/queries read or KILL QUERY call with its
// credential observation and expected authorization outcome.
type StatsReadCheck struct {
	Op          history.Op
	View        StatsViewKind
	HasTenant   bool
	Tenant      keyspace.Tenant
	CrossTenant bool
	Auth        checkcore.AuthObservation
	Allows      bool
	// Modelled is true only when the caller explicitly modeled the privilege
	// outcome; unmodelled views/statements never credit verified denials.
	Modelled bool
}

// Input configures one independent statscheck verification pass.
type Input struct {
	ShardMap            shardmap.Map
	LayersByShard       map[ids.ShardID]history.Model
	CommitsByShard      map[ids.ShardID][]history.Commit
	Ops                 []history.Op
	CommitOps           map[logentry.LSN]int
	KillAttempts        []KillAttempt
	DrainedQueries      []DrainedQueriesCheck
	PurgedTenants       []PurgedTenant
	RewrittenAfterPurge map[keyspace.Tenant]logentry.LSN
	CompactedRawBytes   map[ids.ShardID][]byte
	Reads               []StatsReadCheck
	Findings            *checkcore.Findings
}

// Check runs all statscheck invariants and appends violations and scene counts
// to in.Findings.
func Check(in Input) error {
	if in.Findings == nil {
		return errors.New("statscheck: Findings is nil")
	}
	in.Findings.EnsureScenes(SceneNames...)
	sm := in.ShardMap
	if len(sm.Ranges) == 0 && len(sm.Pins) == 0 {
		sm = shardmap.Default()
	}

	checkKillLinearizability(in)
	checkDrainedQueries(in.DrainedQueries, in.Findings)
	checkCatalogVersionStability(in.CommitsByShard, in.Findings)
	checkStatsLayers(sm, in.LayersByShard, in.Findings)
	checkTenantStatsPurgeAndErasure(in.LayersByShard, in.CommitsByShard, in.PurgedTenants, in.RewrittenAfterPurge, in.CompactedRawBytes, in.Findings)
	checkStatsReads(in.Reads, in.PurgedTenants, in.Findings)
	return nil
}

func checkKillLinearizability(in Input) {
	commitByOp := map[int]logentry.LSN{}
	for _, lsn := range slices.Sorted(maps.Keys(in.CommitOps)) {
		commitByOp[in.CommitOps[lsn]] = lsn
	}
	opByID := map[int]history.Op{}
	for _, op := range in.Ops {
		opByID[op.ID] = op
	}
	for _, ka := range in.KillAttempts {
		targetOutcome := history.Unknown
		targetReason := ""
		if op, ok := opByID[ka.TargetOp]; ok {
			targetOutcome = op.Outcome
			targetReason = op.Reason
		}
		if o, ok := ka.TargetOutcome.Get(); ok {
			targetOutcome = o
		}
		if r, ok := ka.TargetReason.Get(); ok {
			targetReason = r
		}
		commitLSN, committed := ka.TargetCommit.Get()
		if !committed {
			commitLSN, committed = commitByOp[ka.TargetOp]
		}
		changed, hasChanged := ka.Changed.Get()
		if !hasChanged {
			if kop, ok := opByID[ka.KillOp]; ok {
				changed, hasChanged = kop.ControlChanged.Get()
			}
		}

		if targetReason == reasons.QueryKilled.Reason() && committed {
			in.Findings.AddViolation("TX-2", "operation %d (query %s) returned QUERY_KILLED but committed at LSN %d", ka.TargetOp, ka.TargetUUID, commitLSN)
		}
		if hasChanged && changed {
			switch targetOutcome {
			case history.OK:
				in.Findings.AddViolation("TX-2", "KILL QUERY reported Changed=true for committed operation %d (query %s)", ka.TargetOp, ka.TargetUUID)
			case history.Unknown:
				in.Findings.AddViolation("TX-2", "KILL QUERY reported Changed=true for operation %d (query %s) with Unknown outcome", ka.TargetOp, ka.TargetUUID)
			case history.Fail:
			}
		}
	}
}

func checkDrainedQueries(checks []DrainedQueriesCheck, findings *checkcore.Findings) {
	for _, dq := range checks {
		if dq.Op.Outcome != history.OK || dq.Op.Response == nil || len(dq.Op.Response.Results) == 0 {
			continue
		}
		sr := dq.Op.Response.Results[0]
		cols := indexColumns(sr.Columns)
		idIdx, hasID := cols["id"]
		tagIdx, hasTag := cols["tag"]
		stmtIdx, hasStmt := cols["statement"]
		selfTag, hasSelf := dq.SelfQueryTag.Get()
		sawSelf := false

		for rowNum, row := range sr.Rows {
			idVal, tagVal, stmtVal := "", "", ""
			if hasID && idIdx < len(row) {
				idVal, _ = valueText(row[idIdx])
			}
			if hasTag && tagIdx < len(row) {
				tagVal, _ = valueText(row[tagIdx])
			}
			if hasStmt && stmtIdx < len(row) {
				stmtVal, _ = valueText(row[stmtIdx])
			}
			if hasSelf && !sawSelf && tagVal == selfTag {
				sawSelf = true
				continue
			}
			findings.AddViolation("OP-3", "post-drain system.queries leaked row %d (id=%q tag=%q statement=%q)", rowNum, idVal, tagVal, stmtVal)
		}
	}
}

func checkCatalogVersionStability(commitsByShard map[ids.ShardID][]history.Commit, findings *checkcore.Findings) {
	for _, sid := range slices.Sorted(maps.Keys(commitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		var (
			hasPrev bool
			prevVer logentry.LSN
		)
		for _, cm := range commitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}
			if cm.CatalogSync || slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
				prevVer = e.CatalogVersion
				hasPrev = true
				continue
			}
			var hasStats, hasCompleted bool
			for _, m := range e.Mutations {
				var key []byte
				switch mut := m.(type) {
				case logentry.TablePut:
					key = mut.Key
				case logentry.TableDelete:
					key = mut.Key
				case logentry.TableDeleteRange:
					if checkcore.IsStatsRange(mut) {
						hasStats = true
					}
					if checkcore.IsCompletedRange(mut) {
						hasCompleted = true
					}
					continue
				default:
					continue
				}
				if checkcore.IsStatsKey(key) {
					hasStats = true
				}
				if checkcore.IsCompletedKey(key) {
					hasCompleted = true
				}
			}
			if (hasStats || hasCompleted) && hasPrev && e.CatalogVersion != prevVer {
				findings.AddViolation("C-H7", "shard %q commit LSN %d advanced CatalogVersion from %d to %d on stats/settlement commit", sid, cm.LSN, prevVer, e.CatalogVersion)
			}
			prevVer = e.CatalogVersion
			hasPrev = true
		}
	}
}

type tenantPeriodKey struct {
	tenant keyspace.Tenant
	period ids.StatsPeriodStart
}

func checkStatsLayers(sm shardmap.Map, layers map[ids.ShardID]history.Model, findings *checkcore.Findings) {
	tenantOwners := map[tenantPeriodKey]ids.ShardID{}
	tenantlessOwners := map[ids.StatsPeriodStart]ids.ShardID{}

	for _, sid := range slices.Sorted(maps.Keys(layers)) {
		m := layers[sid]
		var (
			stmtCutoff   opt.Val[ids.StatsPeriodStart]
			tenantCutoff opt.Val[ids.StatsPeriodStart]
		)
		stmtRows := map[string]ids.StatsPeriodStart{}
		tenantRows := map[string]ids.StatsPeriodStart{}

		for _, ks := range slices.Sorted(maps.Keys(m.Tables)) {
			k := []byte(ks)
			v := []byte(m.Tables[ks])
			switch {
			case bytes.HasPrefix(k, keys.StatementStats.Tag()):
				if keyspace.DecodeStatementStatsMinVisiblePeriodKey(k) == nil {
					p, err := keyspace.DecodeStatsPeriodValue(v)
					if err != nil {
						findings.AddViolation("OP-3", "shard %q has invalid statement_stats minVisiblePeriod value: %v", sid, err)
						continue
					}
					stmtCutoff = opt.Some(p)
					continue
				}
				sk, err := keyspace.DecodeStatementStatsKey(k)
				if err != nil {
					findings.AddViolation("SH-1", "shard %q has malformed statement_stats key %x: %v", sid, k, err)
					continue
				}
				if _, err := keyspace.DecodeStatementStatsValue(v); err != nil {
					findings.AddViolation("OP-3", "shard %q statement_stats key %x has invalid value: %v", sid, k, err)
					continue
				}
				stmtRows[ks] = sk.PeriodStart

			case bytes.HasPrefix(k, keys.TenantStats.Tag()):
				if sid == shardmap.MetaID {
					findings.AddViolation("SH-1", "tenant_stats key %x is present on Meta shard %q", k, sid)
					continue
				}
				if keyspace.DecodeTenantStatsMinVisiblePeriodKey(k) == nil {
					p, err := keyspace.DecodeStatsPeriodValue(v)
					if err != nil {
						findings.AddViolation("OP-3", "shard %q has invalid tenant_stats minVisiblePeriod value: %v", sid, err)
						continue
					}
					tenantCutoff = opt.Some(p)
					continue
				}
				row, err := keyspace.DecodeTenantStatsRowKey(k)
				if err != nil {
					findings.AddViolation("SH-1", "shard %q has malformed tenant_stats key %x: %v", sid, k, err)
					continue
				}
				if _, err := keyspace.DecodeTenantStatsValue(v); err != nil {
					findings.AddViolation("OP-3", "shard %q tenant_stats key %x has invalid value: %v", sid, k, err)
					continue
				}
				switch r := row.(type) {
				case keyspace.TenantStatsTenantlessRow:
					if sid != shardmap.GlobalID {
						findings.AddViolation("SH-1", "tenantless tenant_stats key %x is on shard %q, want %q", k, sid, shardmap.GlobalID)
					}
					if prev, dup := tenantlessOwners[r.PeriodStart]; dup && prev != sid {
						findings.AddViolation("SH-1", "tenantless tenant_stats period %d appears on both %q and %q", r.PeriodStart, prev, sid)
					} else {
						tenantlessOwners[r.PeriodStart] = sid
					}
					tenantRows[ks] = r.PeriodStart
				case keyspace.TenantStatsOtherRow:
					if sid == shardmap.GlobalID || sid == shardmap.MetaID {
						findings.AddViolation("SH-1", "Global/Meta shard %q must not hold tenant_stats is_other row key %x", sid, k)
					}
					tenantRows[ks] = r.PeriodStart
				case keyspace.TenantStatsTenantRow:
					tid, has := r.Tenant.ID()
					if !has {
						findings.AddViolation("SH-1", "tenant_stats tenant row key %x on shard %q has no tenant", k, sid)
						continue
					}
					if want := sm.ShardForTenant(r.Tenant.TypeID(), tid); sid != want {
						findings.AddViolation("SH-1", "tenant_stats key %x for tenant %q is on shard %q, want %q", k, tid, sid, want)
					}
					tpk := tenantPeriodKey{tenant: r.Tenant, period: r.PeriodStart}
					if prev, dup := tenantOwners[tpk]; dup && prev != sid {
						findings.AddViolation("SH-1", "tenant_stats row for tenant %q period %d appears on both %q and %q", tid, r.PeriodStart, prev, sid)
					} else {
						tenantOwners[tpk] = sid
					}
					tenantRows[ks] = r.PeriodStart
				}
			}
		}

		if mv, has := stmtCutoff.Get(); has {
			for _, ks := range slices.Sorted(maps.Keys(stmtRows)) {
				if stmtRows[ks] < mv {
					findings.AddViolation("OP-3", "shard %q statement_stats row at period %d survives below minVisiblePeriod cutoff %d", sid, stmtRows[ks], mv)
				}
			}
		}
		if mv, has := tenantCutoff.Get(); has {
			for _, ks := range slices.Sorted(maps.Keys(tenantRows)) {
				if tenantRows[ks] < mv {
					findings.AddViolation("OP-3", "shard %q tenant_stats row at period %d survives below minVisiblePeriod cutoff %d", sid, tenantRows[ks], mv)
				}
			}
		}
	}
}

func checkTenantStatsPurgeAndErasure(
	layers map[ids.ShardID]history.Model,
	commitsByShard map[ids.ShardID][]history.Commit,
	purged []PurgedTenant,
	rewritten map[keyspace.Tenant]logentry.LSN,
	compacted map[ids.ShardID][]byte,
	findings *checkcore.Findings,
) {
	purgedLSN := map[ids.ShardID]map[keyspace.Tenant]logentry.LSN{}
	recordPurge := func(sid ids.ShardID, tn keyspace.Tenant, lsn logentry.LSN) {
		if purgedLSN[sid] == nil {
			purgedLSN[sid] = map[keyspace.Tenant]logentry.LSN{}
		}
		if lsn >= purgedLSN[sid][tn] {
			purgedLSN[sid][tn] = lsn
		}
	}
	for _, p := range purged {
		recordPurge(p.ShardID, p.Tenant, p.PurgeLSN)
	}

	for _, sid := range slices.Sorted(maps.Keys(commitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		for _, cm := range commitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.TableDeleteRange:
					if tn, ok := purgedTenantStatsOfRange(mut); ok {
						recordPurge(sid, tn, cm.LSN)
					}
				case logentry.TablePut:
					if !bytes.HasPrefix(mut.Key, keys.TenantStats.Tag()) {
						continue
					}
					row, derr := keyspace.DecodeTenantStatsRowKey(mut.Key)
					if derr != nil {
						continue
					}
					tr, isTenant := row.(keyspace.TenantStatsTenantRow)
					if !isTenant {
						continue
					}
					pLSN, wasPurged := purgedLSN[sid][tr.Tenant]
					if !wasPurged || cm.LSN <= pLSN {
						continue
					}
					if rwLSN, rw := rewritten[tr.Tenant]; rw && cm.LSN >= rwLSN {
						continue
					}
					tid, _ := tr.Tenant.ID()
					findings.AddViolation("TN-2", "tenant_stats key for purged tenant %q revived at LSN %d on shard %q after purge LSN %d", tid, cm.LSN, sid, pLSN)
				}
			}
		}
	}

	for _, sid := range slices.Sorted(maps.Keys(purgedLSN)) {
		m, ok := layers[sid]
		if !ok {
			continue
		}
		for _, ks := range slices.Sorted(maps.Keys(m.Tables)) {
			k := []byte(ks)
			if !bytes.HasPrefix(k, keys.TenantStats.Tag()) {
				continue
			}
			row, derr := keyspace.DecodeTenantStatsRowKey(k)
			if derr != nil {
				continue
			}
			tr, isTenant := row.(keyspace.TenantStatsTenantRow)
			if !isTenant {
				continue
			}
			pLSN, wasPurged := purgedLSN[sid][tr.Tenant]
			if !wasPurged {
				continue
			}
			if _, rw := rewritten[tr.Tenant]; rw {
				continue
			}
			tid, _ := tr.Tenant.ID()
			findings.AddViolation("TN-2", "purged tenant %q still has live tenant_stats key %x on shard %q after purge LSN %d", tid, k, sid, pLSN)
		}
	}

	for _, p := range purged {
		if p.TenantID == "" {
			continue
		}
		if blob, ok := compacted[p.ShardID]; ok && bytes.Contains(blob, []byte(p.TenantID)) {
			findings.AddViolation("SE-8", "compacted storage on shard %q still contains raw bytes of purged tenant %q after purge LSN %d", p.ShardID, p.TenantID, p.PurgeLSN)
		}
	}
}

func purgedTenantStatsOfRange(m logentry.TableDeleteRange) (keyspace.Tenant, bool) {
	tag := keys.TenantStats.Tag()
	if len(m.Lower) < len(tag) || !bytes.Equal(m.Lower[:len(tag)], tag) {
		return keyspace.Tenant{}, false
	}
	tn, rest, err := keyspace.DecodeTenantStatsPrefix(m.Lower)
	if err != nil || len(rest) != 0 || !tn.HasTenant() {
		return keyspace.Tenant{}, false
	}
	want, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		return keyspace.Tenant{}, false
	}
	if !bytes.Equal(m.Lower, want.Start) || !bytes.Equal(m.Upper, want.End) {
		return keyspace.Tenant{}, false
	}
	return tn, true
}

var (
	queriesColumns = []string{
		"id", "kind", "tenant_type", "tenant", "tag", "role_names",
		"token_name", "token_issuer_name", "subject", "started_at", "state",
		"statement", "statement_truncated",
	}
	statementStatsColumns = []string{
		"period_start", "tag", "fingerprint", "statement", "statement_truncated",
		"grpc_code", "reason", "execution_count", "total_time_us", "max_time_us",
		"max_time_trace_id", "total_matched_count", "total_changed_count",
		"max_value_bytes", "max_memory_bytes", "row_error_count",
		"max_scan_bytes", "max_page_order_key_bytes", "max_write_bytes",
		"max_read_record_bytes",
	}
	tenantStatsColumns = []string{
		"period_start", "tenant_type", "tenant", "is_other", "query_count",
		"tx_commit_count", "tx_abort_count", "tx_conflict_count",
		"execution_time_us", "scan_bytes", "write_bytes",
		"emitted_event_count", "delivered_event_count", "settled_event_count",
	}
)

func checkStatsReads(reads []StatsReadCheck, purged []PurgedTenant, findings *checkcore.Findings) {
	purgedIDs := map[string]bool{}
	for _, p := range purged {
		if p.TenantID != "" {
			purgedIDs[p.TenantID] = true
		}
	}
	for _, r := range reads {
		if r.Op.Outcome == history.Fail && r.Op.Reason == reasons.PermissionDenied.Reason() {
			// Unmodelled stats/queries/KILL QUERY denials never credit verified denials.
			if r.Modelled && r.Allows {
				findings.AddViolation("AU-1", "authorized stats/control operation %d was denied with PERMISSION_DENIED", r.Op.ID)
			}
			continue
		}
		if r.Op.Outcome != history.OK {
			continue
		}
		if r.Modelled && !r.Allows {
			findings.AddViolation("TN-3", "unauthorized stats/control operation %d succeeded", r.Op.ID)
		}
		if r.Op.Request != nil && r.Op.Request.HasJWT() {
			if bt, bound := r.Auth.Credential.BoundTenant.Get(); bound && r.CrossTenant {
				findings.AddViolation("TN-3", "tenant-bound JWT %q ran CROSS TENANT stats read in operation %d", bt.ID, r.Op.ID)
			}
		}
		if r.View == StatsViewKillQuery || r.Op.Response == nil || len(r.Op.Response.Results) == 0 {
			continue
		}
		sr := r.Op.Response.Results[0]
		var wantCols []string
		switch r.View {
		case StatsViewQueries:
			wantCols = queriesColumns
		case StatsViewStatementStats:
			wantCols = statementStatsColumns
		case StatsViewTenantStats:
			wantCols = tenantStatsColumns
		case StatsViewKillQuery:
		}
		if len(wantCols) > 0 && len(sr.Columns) == len(wantCols) {
			for i, w := range wantCols {
				if sr.Columns[i].Name != w {
					findings.AddViolation("OP-3", "stats read operation %d column %d is %q, want %q", r.Op.ID, i, sr.Columns[i].Name, w)
				}
			}
		}
		if r.View == StatsViewTenantStats {
			cols := indexColumns(sr.Columns)
			tIdx, hasT := cols["tenant"]
			oIdx, hasO := cols["is_other"]
			wantTID, _ := r.Tenant.ID()
			for rowNum, row := range sr.Rows {
				isOther := hasO && oIdx < len(row) && row[oIdx].Bool != nil && *row[oIdx].Bool
				if hasT && tIdx < len(row) {
					if tid, ok := valueText(row[tIdx]); ok {
						if purgedIDs[tid] {
							findings.AddViolation("TN-2", "system.tenant_stats operation %d row %d returned purged tenant %q", r.Op.ID, rowNum, tid)
						}
						if r.HasTenant && !r.CrossTenant && tid != wantTID {
							findings.AddViolation("TN-1", "system.tenant_stats operation %d row %d leaked foreign tenant %q to %q", r.Op.ID, rowNum, tid, wantTID)
						}
					} else if isOther && r.HasTenant && !r.CrossTenant {
						findings.AddViolation("TN-1", "system.tenant_stats operation %d row %d exposed is_other row to tenant %q", r.Op.ID, rowNum, wantTID)
					}
				}
			}
		}
		findings.RecordScene(SceneStatsReadOK, 1)
	}
}

func indexColumns(cols []history.Column) map[string]int {
	out := make(map[string]int, len(cols))
	for i, c := range cols {
		out[c.Name] = i
	}
	return out
}

func valueText(v history.Value) (string, bool) {
	switch {
	case v.String != nil:
		return *v.String, true
	case v.UUID != nil:
		return *v.UUID, true
	default:
		return "", false
	}
}
