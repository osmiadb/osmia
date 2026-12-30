package harness

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// checkM33ServerRun runs completedcheck and statscheck over a server run.
// completedcheck indexes CommitOps by slice position into ops, whereas
// statscheck indexes CommitOps by op.ID; callers supply each map separately.
func checkM33ServerRun(
	ops []history.Op,
	layers map[ids.ShardID]history.Model,
	commitsByShard map[ids.ShardID][]history.Commit,
	commitOpIdx map[checkcore.CommitRef]int,
	commitOpID map[checkcore.CommitRef]int,
	spaceWindows []history.DiskSpaceWindow,
	drainProbes []drainedProbeRef,
	layout sqlmodel.TenantLayout,
	lives []workload.LifeClock,
) ([]history.Violation, check.Scenes, error) {
	f := checkcore.NewFindings(nil, nil)
	sm := shardmap.Default()
	purges := findTenantPurges(commitsByShard)
	statsPurged, compPurged := buildM33PurgedTenants(purges, commitOpID)
	nameToObjID := buildM33ObjectNames(layers, commitsByShard)
	statsReads, compReads := buildM33Reads(ops, layout, nameToObjID)
	tenantTypes := make(map[string]ids.TenantTypeID, len(sqlmodel.TenantTypes))
	for i, td := range sqlmodel.TenantTypes {
		tenantTypes["public."+td.Name] = layout.Base() + ids.TenantTypeID(i)
	}
	if err := completedcheck.Check(completedcheck.Input{
		ShardMap:       sm,
		LayersByShard:  layers,
		CommitsByShard: commitsByShard,
		Ops:            ops,
		CommitOps:      commitOpIdx,
		PurgedTenants:  compPurged,
		SpaceWindows:   spaceWindows,
		Reads:          compReads,
		Findings:       f,
	}); err != nil {
		return nil, nil, fmt.Errorf("completedcheck: %w", err)
	}
	opByID := make(map[int]history.Op, len(ops))
	for _, op := range ops {
		opByID[op.ID] = op
	}
	drained := make([]statscheck.DrainedQueriesCheck, 0, len(drainProbes))
	for _, ref := range drainProbes {
		op, ok := opByID[ref.opID]
		if !ok {
			f.AddViolation("OP-3", "post-drain system.queries probe operation %d missing from history", ref.opID)
			continue
		}
		drained = append(drained, statscheck.DrainedQueriesCheck{
			Op:           op,
			SelfQueryTag: opt.Some(ref.selfTag),
		})
	}
	if err := statscheck.Check(statscheck.Input{
		ShardMap:            sm,
		LayersByShard:       layers,
		CommitsByShard:      commitsByShard,
		Ops:                 ops,
		CommitOps:           commitOpID,
		DrainedQueries:      drained,
		PurgedTenants:       statsPurged,
		PostPurgeActivity:   buildPostPurgeActivity(ops, purges, commitOpID, layout),
		TenantTypes:         tenantTypes,
		Reads:               statsReads,
		PostPurgeMinPeriods: postPurgeMinPeriods(purges, commitOpIdx, ops, lives),
		Findings:            f,
	}); err != nil {
		return nil, nil, fmt.Errorf("statscheck: %w", err)
	}
	// Strip the 9 child-exported M33 testport scenes so lifeSceneSnapshots
	// stays the sole authoritative observer on server runs.
	scenes := f.Scenes()
	for _, name := range check.M33SceneNames() {
		delete(scenes, name)
	}
	return f.Violations(), scenes, nil
}

// postPurgeMinPeriods computes the earliest stats period reachable by wall
// clock readings in lives or clock moves occurring after each purge commit.
// Read-only queries buffered during a backward-stepped life may flush under a
// later entry date, so commit entry dates alone cannot capture those periods.
func postPurgeMinPeriods(purges []tenantPurgeCommit, commitOpIdx map[checkcore.CommitRef]int, ops []history.Op, lives []workload.LifeClock) map[checkcore.CommitRef]ids.StatsPeriodStart {
	if len(purges) == 0 || len(lives) == 0 {
		return nil
	}
	out := make(map[checkcore.CommitRef]ids.StatsPeriodStart, len(purges))
	for _, p := range purges {
		ref := checkcore.CommitRef{Shard: p.shard, LSN: p.lsn}
		purgeLife := 0
		purgeInvoked := 0
		if opIdx, ok := commitOpIdx[ref]; ok && opIdx >= 0 && opIdx < len(ops) && ops[opIdx].Request != nil {
			purgeLife = ops[opIdx].Request.Life
			purgeInvoked = ops[opIdx].Invoked
		}
		var (
			has  bool
			minP ids.StatsPeriodStart
		)
		consider := func(t time.Time) {
			if t.IsZero() {
				return
			}
			sp := ids.StatsPeriodStartOf(ids.EpochMicrosOf(t))
			if !has || sp < minP {
				minP = sp
				has = true
			}
		}
		for l := purgeLife; l < len(lives); l++ {
			lc := lives[l]
			if l > purgeLife {
				if _, pinned := lc.BootPinned(); !pinned {
					consider(lc.WallStart)
				}
			}
			shift := time.Duration(0)
			for _, mv := range lc.Moves {
				if k, isShift := mv.Kind.(workload.ClockShift); isShift {
					shift += k.By
				}
				if l == purgeLife {
					if afterEv, ok := mv.AfterEvents.Get(); ok && afterEv <= purgeInvoked {
						continue
					}
				}
				switch k := mv.Kind.(type) {
				case workload.ClockSet:
					consider(k.Target)
					if wa, ok := mv.WallAfter.Get(); ok {
						consider(wa)
					}
				case workload.ClockAdvance:
					if wa, ok := mv.WallAfter.Get(); ok {
						consider(wa)
					}
				case workload.ClockShift:
					if !lc.WallStart.IsZero() {
						consider(lc.WallStart.Add(shift))
					}
				}
			}
		}
		if has {
			out[ref] = minP
		}
	}
	return out
}

type tenantPurgeCommit struct {
	shard  ids.ShardID
	tenant keyspace.Tenant
	lsn    logentry.LSN
}

// findTenantPurges collects exact TenantStatsSpan purge commits across non-Meta
// shards in deterministic shard and LSN order.
func findTenantPurges(commitsByShard map[ids.ShardID][]history.Commit) []tenantPurgeCommit {
	var out []tenantPurgeCommit
	tag := keys.TenantStats.Tag()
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
				dr, ok := m.(logentry.TableDeleteRange)
				if !ok || !bytes.HasPrefix(dr.Lower, tag) {
					continue
				}
				tn, rest, err := keyspace.DecodeTenantStatsPrefix(dr.Lower)
				if err != nil || len(rest) != 0 || !tn.HasTenant() {
					continue
				}
				want, err := keyspace.TenantStatsSpan(tn.Scope())
				if err != nil || !bytes.Equal(dr.Lower, want.Start) || !bytes.Equal(dr.Upper, want.End) {
					continue
				}
				out = append(out, tenantPurgeCommit{shard: sid, tenant: tn, lsn: cm.LSN})
			}
		}
	}
	return out
}

func buildM33PurgedTenants(purges []tenantPurgeCommit, commitOpID map[checkcore.CommitRef]int) ([]statscheck.PurgedTenant, []completedcheck.PurgedTenantSpec) {
	if len(purges) == 0 {
		return nil, nil
	}
	statsOut := make([]statscheck.PurgedTenant, 0, len(purges))
	compOut := make([]completedcheck.PurgedTenantSpec, 0, len(purges))
	for _, p := range purges {
		tid, _ := p.tenant.ID()
		var opOpt opt.Val[int]
		if opID, matched := commitOpID[checkcore.CommitRef{Shard: p.shard, LSN: p.lsn}]; matched {
			opOpt = opt.Some(opID)
		}
		statsOut = append(statsOut, statscheck.PurgedTenant{
			Tenant:   p.tenant,
			TenantID: tid,
			ShardID:  p.shard,
			PurgeLSN: opt.Some(p.lsn),
			PurgeOp:  opOpt,
		})
		compOut = append(compOut, completedcheck.PurgedTenantSpec{
			Tenant:   p.tenant,
			TenantID: tid,
			ShardID:  p.shard,
			PurgeLSN: opt.Some(p.lsn),
			PurgeOp:  opOpt,
		})
	}
	return statsOut, compOut
}

// buildPostPurgeActivity finds exact TenantStatsSpan purge commits and records
// each purge LSN for which a client operation targeting the same tenant could
// have run after the purge commit (later life, or same life with an outcome
// that ended after the purge began or was truncated before ending).
func buildPostPurgeActivity(
	ops []history.Op,
	purges []tenantPurgeCommit,
	commitOpID map[checkcore.CommitRef]int,
	layout sqlmodel.TenantLayout,
) map[keyspace.Tenant][]logentry.LSN {
	if len(ops) == 0 || len(purges) == 0 {
		return nil
	}
	opByID := make(map[int]history.Op, len(ops))
	for _, op := range ops {
		opByID[op.ID] = op
	}
	type purgeInfo struct {
		lsn     logentry.LSN
		hasOp   bool
		opID    int
		life    int
		invoked int
	}
	byTenant := map[keyspace.Tenant][]purgeInfo{}
	for _, p := range purges {
		pi := purgeInfo{lsn: p.lsn}
		if opID, matched := commitOpID[checkcore.CommitRef{Shard: p.shard, LSN: p.lsn}]; matched {
			if op, ok := opByID[opID]; ok && op.Request != nil {
				pi.hasOp = true
				pi.opID = op.ID
				pi.life = op.Request.Life
				pi.invoked = op.Invoked
			}
		}
		byTenant[p.tenant] = append(byTenant[p.tenant], pi)
	}
	out := map[keyspace.Tenant][]logentry.LSN{}
	for _, op := range ops {
		if op.Request == nil {
			continue
		}
		if _, isCtrl := op.Request.Control(); isCtrl {
			continue
		}
		ref, hasTenant := op.Request.Tenant.Get()
		if !hasTenant || ref == "" {
			continue
		}
		tn := layout.Keyspace(ref)
		ps := byTenant[tn]
		if len(ps) == 0 {
			continue
		}
		for _, pi := range ps {
			if !pi.hasOp || op.ID == pi.opID {
				continue
			}
			// Include Fail ops (server counts tx_abort_count), concurrent ops
			// that could overlap the purge commit, and Unknown purges whose
			// WAL TableDeleteRange committed.
			if op.Request.Life > pi.life || (op.Request.Life == pi.life && (op.Ended < 0 || op.Ended > pi.invoked)) {
				if !slices.Contains(out[tn], pi.lsn) {
					out[tn] = append(out[tn], pi.lsn)
				}
			}
		}
	}
	return out
}

func buildM33ObjectNames(layers map[ids.ShardID]history.Model, commitsByShard map[ids.ShardID][]history.Commit) map[string]ids.ObjectID {
	out := map[string]ids.ObjectID{}
	record := func(k, v []byte) {
		if !bytes.HasPrefix(k, keys.Name.Tag()) {
			return
		}
		if _, name, err := catalog.DecodeNameKey(k); err == nil {
			if target, terr := catalog.DecodeNameTarget(v); terr == nil {
				switch target.Kind {
				case catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule:
					out[name] = ids.ObjectID(target.ID)
				case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindType:
				}
			}
		}
	}
	for _, cm := range commitsByShard[shardmap.MetaID] {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			continue
		}
		for _, m := range e.Mutations {
			if put, ok := m.(logentry.TablePut); ok {
				record(put.Key, put.Value)
			}
		}
	}
	if m, ok := layers[shardmap.MetaID]; ok {
		for _, ks := range slices.Sorted(maps.Keys(m.Tables)) {
			record([]byte(ks), []byte(m.Tables[ks]))
		}
	}
	return out
}

func buildM33Reads(ops []history.Op, layout sqlmodel.TenantLayout, nameToObjID map[string]ids.ObjectID) ([]statscheck.StatsReadCheck, []completedcheck.CompletedReadCheck) {
	var (
		statsReads []statscheck.StatsReadCheck
		compReads  []completedcheck.CompletedReadCheck
	)
	for _, op := range ops {
		if op.Request == nil {
			continue
		}
		ref, hasTn := op.Request.Tenant.Get()
		tn := keyspace.NoTenant()
		if hasTn && ref != "" {
			tn = layout.Keyspace(ref)
		}
		if ctrl, isCtrl := op.Request.Control(); isCtrl {
			if ctrl.KillTargetUUID.IsSome() {
				statsReads = append(statsReads, statscheck.StatsReadCheck{
					Op:        op,
					View:      statscheck.StatsViewKillQuery,
					HasTenant: hasTn && ref != "",
					Tenant:    tn,
				})
			}
			continue
		}
		qReq, isQuery := op.Request.Body.(history.QueryRequest)
		if !isQuery || qReq.Step.SQL == "" {
			continue
		}
		parsed, err := syntax.Parse(qReq.Step.SQL)
		if err != nil {
			continue
		}
		pq, ok := parsed.Statement.(*syntax.Query)
		if !ok || len(pq.Selects) != 1 || pq.Selects[0].From == nil {
			continue
		}
		switch src := pq.Selects[0].From.First.(type) {
		case *syntax.TableName:
			if src.Name.Schema == nil || src.Name.Schema.Name != "system" {
				continue
			}
			var view statscheck.StatsViewKind
			switch src.Name.Name.Name {
			case "queries":
				view = statscheck.StatsViewQueries
			case "statement_stats":
				view = statscheck.StatsViewStatementStats
			case "tenant_stats":
				view = statscheck.StatsViewTenantStats
			default:
				continue
			}
			statsReads = append(statsReads, statscheck.StatsReadCheck{
				Op:          op,
				View:        view,
				HasTenant:   hasTn && ref != "",
				Tenant:      tn,
				CrossTenant: pq.CrossTenant,
			})
		case *syntax.TableFunc:
			if src.Name.Name != "completed_events" || len(src.Args) != 1 {
				continue
			}
			col, isCol := src.Args[0].(*syntax.ColumnRef)
			if !isCol || len(col.Parts) == 0 {
				continue
			}
			objName := col.Parts[len(col.Parts)-1].Name
			compReads = append(compReads, completedcheck.CompletedReadCheck{
				Op:          op,
				ObjectID:    nameToObjID[objName],
				Tenant:      tn,
				CrossTenant: pq.CrossTenant,
			})
		}
	}
	return statsReads, compReads
}
