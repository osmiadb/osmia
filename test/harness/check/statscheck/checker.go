// Package statscheck independently validates KILL QUERY vs commit
// linearizability (including crash-truncated pre-EndRequestEvent histories and
// direct correlation of ControlRequest.KillTargetUUID), post-drain zero leaked
// system.queries rows (and failing probe failures), zero CatalogVersion
// advancement or catalog/stats mixing (C-H7), 0x07/0x25 structural and cutoff
// invariants (SH-1 2-shard isolation, Global no-is_other, valid decoding,
// minVisiblePeriod cutoff), TN-2/SE-8 tenant_stats post-purge non-revival
// across multiple purges and post-reuse old periods plus compaction erasure,
// and stats/queries view outputs and authorization transitions.
//
// Invariants:
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
//   - KILL QUERY linearizability rejects TargetCommitted && Changed=true
//     regardless of client outcome, OK && Changed=true, and QUERY_KILLED on a
//     committed entry. Uncommitted Unknown && Changed=true is valid.
//   - Unmodelled system.queries, system.statement_stats, system.tenant_stats,
//     and KILL QUERY denials never credit false privilege scenes.
package statscheck

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"time"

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

// Scene names owned by statscheck.
const (
	SceneQueryKilled                 = testport.QueryKilled
	SceneQuerySlotBypassed           = testport.QuerySlotBypassed
	SceneKillTargetUnmatched         = "kill_target_unmatched"
	SceneStatementStatsFlushed       = testport.StatementStatsFlushed
	SceneStatementStatsOverflowOther = testport.StatementStatsOverflowOther
	SceneTenantStatsFlushed          = testport.TenantStatsFlushed
	SceneTenantStatsOverflowOther    = testport.TenantStatsOverflowOther
	SceneStatsReadOK                 = "stats_read_ok"
)

// SceneNames returns a fresh copy of the query/stats scene names tracked by
// statscheck.
func SceneNames() []string {
	return []string{
		SceneQueryKilled,
		SceneQuerySlotBypassed,
		SceneKillTargetUnmatched,
		SceneStatementStatsFlushed,
		SceneStatementStatsOverflowOther,
		SceneTenantStatsFlushed,
		SceneTenantStatsOverflowOther,
		SceneStatsReadOK,
	}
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
	TargetCommit  opt.Val[checkcore.CommitRef]
}

// DrainedQueriesCheck validates a post-drain SELECT from system.queries.
type DrainedQueriesCheck struct {
	Op           history.Op
	SelfQueryTag opt.Val[string]
}

// PurgedTenant identifies a purged tenant and its shard. When PurgeLSN is
// absent, purge LSNs are derived strictly from WAL TableDeleteRange entries on
// tenant_stats (0x25). PrePurgeMarkers holds sentinel byte sequences that must
// never remain in CompactedRawBytes even after legitimate post-purge tenant
// reuse.
type PurgedTenant struct {
	Tenant          keyspace.Tenant
	TenantID        string
	ShardID         ids.ShardID
	PurgeLSN        opt.Val[logentry.LSN]
	PurgeOp         opt.Val[int]
	PrePurgeMarkers [][]byte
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
	CommitOps           map[checkcore.CommitRef]int
	KillAttempts        []KillAttempt
	DrainedQueries      []DrainedQueriesCheck
	PurgedTenants       []PurgedTenant
	RewrittenAfterPurge map[keyspace.Tenant][]logentry.LSN
	// PostPurgeActivity maps a tenant to shard purge LSNs after which a
	// client operation (including read-only queries) targeting that tenant
	// started strictly after the purge completed. Unlike RewrittenAfterPurge,
	// it never exempts SE-8 compaction erasure checks.
	PostPurgeActivity   map[keyspace.Tenant][]logentry.LSN
	TenantTypes         map[string]ids.TenantTypeID
	CompactedRawBytes   map[ids.ShardID][]byte
	Reads               []StatsReadCheck
	PostPurgeMinPeriods map[checkcore.CommitRef]ids.StatsPeriodStart
	Findings            *checkcore.Findings
}

// Check runs all statscheck invariants and appends violations and scene counts
// to in.Findings.
func Check(in Input) error {
	if in.Findings == nil {
		return errors.New("statscheck: Findings is nil")
	}
	in.Findings.EnsureScenes(SceneNames()...)
	sm := in.ShardMap
	if len(sm.Ranges) == 0 && len(sm.Pins) == 0 {
		sm = shardmap.Default()
	}

	checkKillLinearizability(in)
	checkDrainedQueries(in.DrainedQueries, in.Findings)
	checkCatalogVersionStability(in.CommitsByShard, in.Findings)
	checkStatsLayers(sm, in.LayersByShard, in.Findings)
	purges := checkTenantStatsPurgeAndErasure(in.LayersByShard, in.CommitsByShard, in.PurgedTenants, in.RewrittenAfterPurge, in.PostPurgeActivity, in.PostPurgeMinPeriods, in.CompactedRawBytes, in.Findings)
	checkStatsReads(in.Reads, in.Ops, in.CommitOps, in.PurgedTenants, purges, in.RewrittenAfterPurge, in.PostPurgeActivity, in.TenantTypes, in.Findings)
	return nil
}

func checkKillLinearizability(in Input) {
	commitByOp := map[int]checkcore.CommitRef{}
	refs := slices.SortedFunc(maps.Keys(in.CommitOps), func(a, b checkcore.CommitRef) int {
		if a.Shard != b.Shard {
			if a.Shard < b.Shard {
				return -1
			}
			return 1
		}
		if a.LSN < b.LSN {
			return -1
		}
		if a.LSN > b.LSN {
			return 1
		}
		return 0
	})
	for _, ref := range refs {
		opID := in.CommitOps[ref]
		if _, exists := commitByOp[opID]; !exists {
			commitByOp[opID] = ref
		}
	}
	opByID := map[int]history.Op{}
	uuidToTag := map[string]string{}
	tagToOps := map[string][]int{}
	for _, op := range in.Ops {
		opByID[op.ID] = op
		if op.Request != nil {
			if tag, ok := op.Request.Tag.Get(); ok && tag != "" {
				tagToOps[tag] = append(tagToOps[tag], op.ID)
			}
		}
		if op.Response != nil && len(op.Response.Results) > 0 {
			sr := op.Response.Results[0]
			cols := indexColumns(sr.Columns)
			idIdx, hasID := cols["id"]
			tagIdx, hasTag := cols["tag"]
			if hasID && hasTag {
				for _, row := range sr.Rows {
					if idIdx < len(row) && tagIdx < len(row) {
						id, okID := valueText(row[idIdx])
						tag, okTag := valueText(row[tagIdx])
						if okID && okTag && id != "" && tag != "" {
							uuidToTag[id] = tag
						}
					}
				}
			}
		}
	}

	attempts := slices.Clone(in.KillAttempts)
	coveredKillOps := map[int]bool{}
	uuidToTarget := map[string]int{}
	for _, ka := range attempts {
		coveredKillOps[ka.KillOp] = true
		if ka.TargetUUID != "" {
			uuidToTarget[ka.TargetUUID] = ka.TargetOp
		}
	}

	// Correlate pre-send ControlRequest.KillTargetUUID directly from Ops only
	// when a unique candidate op exists; ambiguous or untagged kills are
	// counted as unmatched instead of falsely failing TX-2.
	var unmatchedKills uint64
	for _, op := range in.Ops {
		if coveredKillOps[op.ID] || op.Request == nil {
			continue
		}
		ctrl, ok := op.Request.Control()
		if !ok {
			continue
		}
		targetUUID, hasUUID := ctrl.KillTargetUUID.Get()
		if !hasUUID || targetUUID == "" {
			continue
		}
		targetOp, matched := uuidToTarget[targetUUID]
		if !matched {
			if tag, ok := uuidToTag[targetUUID]; ok {
				if candidates := tagToOps[tag]; len(candidates) == 1 {
					targetOp, matched = candidates[0], true
				}
			}
		}
		if matched {
			var tagOpt opt.Val[string]
			if tag, ok := uuidToTag[targetUUID]; ok {
				tagOpt = opt.Some(tag)
			}
			attempts = append(attempts, KillAttempt{
				TargetOp:   targetOp,
				TargetUUID: targetUUID,
				TargetTag:  tagOpt,
				KillOp:     op.ID,
			})
			continue
		}
		unmatchedKills++
	}
	in.Findings.RecordScene(SceneKillTargetUnmatched, unmatchedKills)

	for _, ka := range attempts {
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
		commitRef, committed := ka.TargetCommit.Get()
		if !committed {
			commitRef, committed = commitByOp[ka.TargetOp]
		}
		changed, hasChanged := ka.Changed.Get()
		if !hasChanged {
			if kop, ok := opByID[ka.KillOp]; ok {
				if cr, hasCtrl := kop.Control.Get(); hasCtrl {
					changed, hasChanged = cr.Changed.Get()
				}
			}
		}
		tagDesc := ""
		if tag, ok := ka.TargetTag.Get(); ok && tag != "" {
			tagDesc = " tag=" + tag
		}

		if targetReason == reasons.QueryKilled.Reason() && committed {
			in.Findings.AddViolation("TX-2", "operation %d (query %s%s) returned QUERY_KILLED but committed on shard %q at LSN %d", ka.TargetOp, ka.TargetUUID, tagDesc, commitRef.Shard, commitRef.LSN)
		}
		if hasChanged && changed {
			// Any committed target with Changed=true violates TX-2 regardless
			// of client-observed outcome (OK, Fail, or Unknown). An uncommitted
			// Unknown target with Changed=true is valid (server crashed or
			// disconnected before QUERY_KILLED reached the target client).
			switch {
			case committed:
				in.Findings.AddViolation("TX-2", "KILL QUERY reported Changed=true for committed operation %d (query %s%s, outcome=%s, shard=%q LSN=%d)", ka.TargetOp, ka.TargetUUID, tagDesc, targetOutcome, commitRef.Shard, commitRef.LSN)
			case targetOutcome == history.OK:
				in.Findings.AddViolation("TX-2", "KILL QUERY reported Changed=true for committed operation %d (query %s%s)", ka.TargetOp, ka.TargetUUID, tagDesc)
			}
		}
	}
}

func checkDrainedQueries(checks []DrainedQueriesCheck, findings *checkcore.Findings) {
	for _, dq := range checks {
		if dq.Op.Outcome != history.OK || dq.Op.Response == nil || len(dq.Op.Response.Results) == 0 {
			findings.AddViolation("OP-3", "post-drain system.queries probe operation %d failed or returned no result (outcome=%s reason=%q)", dq.Op.ID, dq.Op.Outcome, dq.Op.Reason)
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
		if hasSelf && !sawSelf {
			findings.AddViolation("OP-3", "post-drain system.queries probe operation %d omitted its own row (tag=%q)", dq.Op.ID, selfTag)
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
			hasCatalogChange := cm.CatalogSync || slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog)
			var hasStats, hasCompleted, hasStatsOrCompletedPut bool
			for _, m := range e.Mutations {
				var key []byte
				switch mut := m.(type) {
				case logentry.TablePut:
					key = mut.Key
					if checkcore.IsStatsKey(key) || checkcore.IsCompletedKey(key) {
						hasStatsOrCompletedPut = true
					}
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
			if hasCatalogChange && hasStatsOrCompletedPut {
				findings.AddViolation("C-H7", "shard %q commit LSN %d mixed catalog change with stats/completed_event put", sid, cm.LSN)
			}
			if !hasCatalogChange && (hasStats || hasCompleted) && hasPrev && e.CatalogVersion != prevVer {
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

type purgeEntry struct {
	lsn       logentry.LSN
	period    opt.Val[ids.StatsPeriodStart]
	minPeriod opt.Val[ids.StatsPeriodStart]
}

func recordPurgeEntry(dst map[ids.ShardID]map[keyspace.Tenant][]purgeEntry, sid ids.ShardID, tn keyspace.Tenant, lsn logentry.LSN, period opt.Val[ids.StatsPeriodStart]) {
	if dst[sid] == nil {
		dst[sid] = map[keyspace.Tenant][]purgeEntry{}
	}
	list := dst[sid][tn]
	for i := range list {
		if list[i].lsn == lsn {
			if !list[i].period.IsSome() && period.IsSome() {
				list[i].period = period
				list[i].minPeriod = period
			}
			return
		}
	}
	list = append(list, purgeEntry{lsn: lsn, period: period, minPeriod: period})
	slices.SortFunc(list, func(a, b purgeEntry) int {
		if a.lsn < b.lsn {
			return -1
		}
		if a.lsn > b.lsn {
			return 1
		}
		return 0
	})
	dst[sid][tn] = list
}

func shrinkPurgeMinPeriods(purges map[ids.ShardID]map[keyspace.Tenant][]purgeEntry, commitsByShard map[ids.ShardID][]history.Commit, postPurgeMin map[checkcore.CommitRef]ids.StatsPeriodStart) {
	for sid, byTenant := range purges {
		if len(byTenant) == 0 {
			continue
		}
		for tn, list := range byTenant {
			changed := false
			for i := range list {
				if p, ok := postPurgeMin[checkcore.CommitRef{Shard: sid, LSN: list[i].lsn}]; ok && list[i].period.IsSome() {
					if cur, has := list[i].minPeriod.Get(); !has || p < cur {
						list[i].minPeriod = opt.Some(p)
						changed = true
					}
				}
			}
			if changed {
				byTenant[tn] = list
			}
		}
		for _, cm := range commitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}
			ep := ids.StatsPeriodStartOf(e.EntryDate())
			for tn, list := range byTenant {
				changed := false
				for i := range list {
					if cm.LSN > list[i].lsn && list[i].period.IsSome() {
						if cur, has := list[i].minPeriod.Get(); !has || ep < cur {
							list[i].minPeriod = opt.Some(ep)
							changed = true
						}
					}
				}
				if changed {
					byTenant[tn] = list
				}
			}
		}
	}
}

func checkTenantStatsPurgeAndErasure(
	layers map[ids.ShardID]history.Model,
	commitsByShard map[ids.ShardID][]history.Commit,
	purged []PurgedTenant,
	rewritten map[keyspace.Tenant][]logentry.LSN,
	postPurge map[keyspace.Tenant][]logentry.LSN,
	postPurgeMin map[checkcore.CommitRef]ids.StatsPeriodStart,
	compacted map[ids.ShardID][]byte,
	findings *checkcore.Findings,
) map[ids.ShardID]map[keyspace.Tenant][]purgeEntry {
	purges := map[ids.ShardID]map[keyspace.Tenant][]purgeEntry{}
	for _, p := range purged {
		if lsn, ok := p.PurgeLSN.Get(); ok {
			recordPurgeEntry(purges, p.ShardID, p.Tenant, lsn, opt.None[ids.StatsPeriodStart]())
		}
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
			entryPeriod := opt.Some(ids.StatsPeriodStartOf(e.EntryDate()))
			for _, m := range e.Mutations {
				if mut, ok := m.(logentry.TableDeleteRange); ok {
					if tn, ok := purgedTenantStatsOfRange(mut); ok {
						recordPurgeEntry(purges, sid, tn, cm.LSN, entryPeriod)
					}
				}
			}
		}
	}
	// A backward clock jump after a purge lets legitimate post-purge entries
	// write and read stats in the earlier period that the clock stepped back to.
	shrinkPurgeMinPeriods(purges, commitsByShard, postPurgeMin)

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
				mut, ok := m.(logentry.TablePut)
				if !ok || !bytes.HasPrefix(mut.Key, keys.TenantStats.Tag()) {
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
				pe, hasPurge := latestPurgeBefore(purges[sid][tr.Tenant], cm.LSN)
				if !hasPurge {
					continue
				}
				tid, _ := tr.Tenant.ID()
				if rwLSN, rw := checkcore.FirstLSNInInterval(rewritten[tr.Tenant], pe.lsn, cm.LSN); rw {
					if pPeriod, hasP := pe.minPeriod.Get(); hasP && tr.PeriodStart < pPeriod {
						findings.AddViolation("TN-2", "tenant_stats key for purged tenant %q wrote pre-purge period %d at LSN %d on shard %q after rewrite LSN %d (purge period %d)", tid, tr.PeriodStart, cm.LSN, sid, rwLSN, pPeriod)
					}
					continue
				}
				if slices.Contains(postPurge[tr.Tenant], pe.lsn) {
					if pPeriod, hasP := pe.minPeriod.Get(); hasP && tr.PeriodStart < pPeriod {
						findings.AddViolation("TN-2", "tenant_stats key for purged tenant %q wrote pre-purge period %d at LSN %d on shard %q after post-purge activity (purge period %d)", tid, tr.PeriodStart, cm.LSN, sid, pPeriod)
					}
					continue
				}
				findings.AddViolation("TN-2", "tenant_stats key for purged tenant %q revived at LSN %d on shard %q after purge LSN %d", tid, cm.LSN, sid, pe.lsn)
			}
		}
	}

	for _, sid := range slices.Sorted(maps.Keys(purges)) {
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
			list := purges[sid][tr.Tenant]
			if len(list) == 0 {
				continue
			}
			last := list[len(list)-1]
			tid, _ := tr.Tenant.ID()
			if rwLSN, rw := checkcore.FirstLSNAfter(rewritten[tr.Tenant], last.lsn); rw {
				if pPeriod, hasP := last.minPeriod.Get(); hasP && tr.PeriodStart < pPeriod {
					findings.AddViolation("TN-2", "purged tenant %q still has pre-purge period %d tenant_stats key %x on shard %q after rewrite LSN %d (purge period %d)", tid, tr.PeriodStart, k, sid, rwLSN, pPeriod)
				}
				continue
			}
			if slices.Contains(postPurge[tr.Tenant], last.lsn) {
				if pPeriod, hasP := last.minPeriod.Get(); hasP && tr.PeriodStart < pPeriod {
					findings.AddViolation("TN-2", "purged tenant %q still has pre-purge period %d tenant_stats key %x on shard %q after post-purge activity (purge period %d)", tid, tr.PeriodStart, k, sid, pPeriod)
				}
				continue
			}
			findings.AddViolation("TN-2", "purged tenant %q still has live tenant_stats key %x on shard %q after purge LSN %d", tid, k, sid, last.lsn)
		}
	}

	for _, p := range purged {
		blob, hasBlob := compacted[p.ShardID]
		if !hasBlob {
			continue
		}
		var lastLSN logentry.LSN
		list := purges[p.ShardID][p.Tenant]
		hasLast := len(list) > 0
		if hasLast {
			lastLSN = list[len(list)-1].lsn
		}
		for _, marker := range p.PrePurgeMarkers {
			if len(marker) > 0 && bytes.Contains(blob, marker) {
				findings.AddViolation("SE-8", "compacted storage on shard %q still contains pre-purge marker %x of purged tenant %q after purge LSN %d", p.ShardID, marker, p.TenantID, lastLSN)
			}
		}
		if !p.Tenant.HasTenant() {
			continue
		}
		// Skip raw tenant-key byte checks for a tenant legitimately recreated
		// strictly after its latest purge LSN.
		if hasLast && checkcore.HasLSNAfter(rewritten[p.Tenant], lastLSN) {
			continue
		}
		part, err := checkcore.EncodedTenantKeyPart(p.Tenant)
		if err != nil || len(part) == 0 {
			continue
		}
		if bytes.Contains(blob, part) {
			findings.AddViolation("SE-8", "compacted storage on shard %q still contains encoded tenant key bytes of purged tenant %q after purge LSN %d", p.ShardID, p.TenantID, lastLSN)
		}
	}
	return purges
}

func latestPurgeBefore(list []purgeEntry, lsn logentry.LSN) (purgeEntry, bool) {
	var (
		found bool
		best  purgeEntry
	)
	for _, pe := range list {
		if pe.lsn < lsn {
			best, found = pe, true
		}
	}
	return best, found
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

func checkStatsReads(
	reads []StatsReadCheck,
	ops []history.Op,
	commitOps map[checkcore.CommitRef]int,
	purged []PurgedTenant,
	walPurges map[ids.ShardID]map[keyspace.Tenant][]purgeEntry,
	rewritten map[keyspace.Tenant][]logentry.LSN,
	postPurge map[keyspace.Tenant][]logentry.LSN,
	tenantTypes map[string]ids.TenantTypeID,
	findings *checkcore.Findings,
) {
	refs := make([]checkcore.PurgeRef, 0, len(purged))
	for _, p := range purged {
		refs = append(refs, checkcore.PurgeRef{
			Tenant:   p.Tenant,
			ShardID:  p.ShardID,
			PurgeLSN: p.PurgeLSN,
			PurgeOp:  p.PurgeOp,
		})
	}
	flatWAL := map[checkcore.ShardTenant][]logentry.LSN{}
	for _, sid := range slices.Sorted(maps.Keys(walPurges)) {
		for _, tn := range slices.SortedFunc(maps.Keys(walPurges[sid]), checkcore.CompareTenant) {
			for _, pe := range walPurges[sid][tn] {
				checkcore.RecordPurgeLSN(flatWAL, sid, tn, pe.lsn)
			}
		}
	}
	purgeWindows := checkcore.ResolvePurgeWindows(ops, commitOps, refs, flatWAL)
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
		bad := false
		if r.Modelled && !r.Allows {
			findings.AddViolation("TN-3", "unauthorized stats/control operation %d succeeded", r.Op.ID)
			bad = true
		}
		if r.Op.Request != nil && r.Op.Request.HasJWT() {
			if bt, bound := r.Auth.Credential.BoundTenant.Get(); bound {
				if r.View == StatsViewKillQuery {
					findings.AddViolation("TN-3", "tenant-bound JWT %q ran KILL QUERY in operation %d", bt.ID, r.Op.ID)
					bad = true
				} else if r.CrossTenant {
					findings.AddViolation("TN-3", "tenant-bound JWT %q ran CROSS TENANT stats read in operation %d", bt.ID, r.Op.ID)
					bad = true
				}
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
					bad = true
				}
			}
		}
		if r.View == StatsViewTenantStats {
			cols := indexColumns(sr.Columns)
			tIdx, hasT := cols["tenant"]
			ttIdx, hasTT := cols["tenant_type"]
			oIdx, hasO := cols["is_other"]
			pIdx, hasP := cols["period_start"]
			wantTID, _ := r.Tenant.ID()
			for rowNum, row := range sr.Rows {
				isOther := hasO && oIdx < len(row) && row[oIdx].Bool != nil && *row[oIdx].Bool
				if hasT && tIdx < len(row) {
					if tid, ok := valueText(row[tIdx]); ok {
						if tenantRowAfterPurge(r, row, tid, ttIdx, hasTT, pIdx, hasP, tenantTypes, purgeWindows, walPurges, rewritten, postPurge) {
							findings.AddViolation("TN-2", "system.tenant_stats operation %d row %d returned purged tenant %q", r.Op.ID, rowNum, tid)
							bad = true
						}
						if r.HasTenant && !r.CrossTenant && tid != wantTID {
							findings.AddViolation("TN-1", "system.tenant_stats operation %d row %d leaked foreign tenant %q to %q", r.Op.ID, rowNum, tid, wantTID)
							bad = true
						}
					} else if isOther && r.HasTenant && !r.CrossTenant {
						findings.AddViolation("TN-1", "system.tenant_stats operation %d row %d exposed is_other row to tenant %q", r.Op.ID, rowNum, wantTID)
						bad = true
					}
				}
			}
		}
		if !bad {
			findings.RecordScene(SceneStatsReadOK, 1)
		}
	}
}

func tenantRowAfterPurge(
	r StatsReadCheck,
	row []history.Value,
	tid string,
	ttIdx int,
	hasTT bool,
	pIdx int,
	hasP bool,
	tenantTypes map[string]ids.TenantTypeID,
	purgeWindows map[keyspace.Tenant][]checkcore.PurgeWindow,
	walPurges map[ids.ShardID]map[keyspace.Tenant][]purgeEntry,
	rewritten map[keyspace.Tenant][]logentry.LSN,
	postPurge map[keyspace.Tenant][]logentry.LSN,
) bool {
	var cands []keyspace.Tenant
	switch {
	case r.HasTenant && !r.CrossTenant:
		cands = []keyspace.Tenant{keyspace.ForTenant(r.Tenant.TypeID(), tid)}
	case hasTT && ttIdx < len(row):
		if ttName, ok := valueText(row[ttIdx]); ok {
			if typeID, mapped := tenantTypes[ttName]; mapped {
				cands = []keyspace.Tenant{keyspace.ForTenant(typeID, tid)}
			}
		}
	case r.Tenant.HasTenant():
		cands = []keyspace.Tenant{keyspace.ForTenant(r.Tenant.TypeID(), tid)}
	}
	if len(cands) == 0 {
		for _, tn := range slices.SortedFunc(maps.Keys(purgeWindows), checkcore.CompareTenant) {
			if id, has := tn.ID(); has && id == tid {
				cands = append(cands, tn)
			}
		}
	}
	if len(cands) == 0 {
		return false
	}
	var (
		rowPeriod    ids.StatsPeriodStart
		hasRowPeriod bool
	)
	if hasP && pIdx < len(row) && row[pIdx].Timestamp != nil {
		if ts, err := time.Parse(time.RFC3339Nano, *row[pIdx].Timestamp); err == nil {
			rowPeriod = ids.StatsPeriodStartOf(ids.EpochMicros(ts.UnixMicro()))
			hasRowPeriod = true
		}
	}
	for _, tn := range cands {
		after := checkcore.ReadAfterPurge(r.Op, purgeWindows[tn], func(latest opt.Val[logentry.LSN]) bool {
			lsn, ok := latest.Get()
			if !ok {
				return false
			}
			if checkcore.HasLSNAfter(rewritten[tn], lsn) {
				return true
			}
			if !slices.Contains(postPurge[tn], lsn) {
				return false
			}
			if hasRowPeriod {
				for _, sid := range slices.Sorted(maps.Keys(walPurges)) {
					for _, pe := range walPurges[sid][tn] {
						if pe.lsn == lsn {
							if pPeriod, hasP := pe.minPeriod.Get(); hasP && rowPeriod < pPeriod {
								return false
							}
						}
					}
				}
			}
			return true
		})
		if !after {
			return false
		}
	}
	return true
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
