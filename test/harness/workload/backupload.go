package workload

import (
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Object names, control target kind, and marker base owned by the backup and
// quiesce workloads.
const (
	KindBackground       = "BACKGROUND"
	BackupSharedTable    = "bk_cfg"
	BackupTenantOutTable = "bk_out"
	BackupColumnarTable  = "bk_col"
	BackupStream         = "bk_ev"
	BackupEvent          = "bk_ev_log"
	BackupConsumer       = "bk_c"
	BackupOutboxStream   = "bk_ob_dst"
	BackupSchedule       = "bk_sched"

	BackupMarkerBase int64 = 1 << 42
	// BackupColumnarSealRows matches the small-threshold sealing count so a
	// single bulk insert seals at least one .cpart file.
	BackupColumnarSealRows = 64
	BackupStreamMaxAge     = 10 * time.Second
	BackupConsumerAckWait  = 5 * time.Second

	backupCausalPairCount = 4
	backupCausalPairKey0  = 11
)

func formatSecondsDuration(d time.Duration) string {
	return strconv.FormatInt(int64(d/time.Second), 10) + "s"
}

// BackupPreSendPlan describes one pre-send expectation paired with a TxOp in
// BackupWorkloadPlan.
type BackupPreSendPlan struct {
	Action history.BackupPreSendAction
	Marker opt.Val[int64]
}

// BackupStep pairs a runnable TxOp with its pre-send verification metadata.
type BackupStep struct {
	Op      TxOp
	PreSend BackupPreSendPlan
}

// BackupCausalPair pairs a sequential tenant table write with the following
// Global SHARED table write and their shared verification record.
type BackupCausalPair struct {
	TenantStep BackupStep
	GlobalStep BackupStep
	Record     history.BackupCausalPairRecord
}

// BackupWorkloadPlan holds a deterministic multi-store backup workload for one
// seed and tenant pair, organized into named phases.
type BackupWorkloadPlan struct {
	SrcTenant    string
	DstTenant    string
	SrcShard     ids.ShardID
	DstShard     ids.ShardID
	EarlyGlobal  [2]BackupStep
	SkewGlobal   BackupStep
	RefLSNWrite  BackupStep
	ColumnarSeal BackupStep
	TenantEmits  [2]BackupStep
	EventEmit    BackupStep
	CausalPairs  []BackupCausalPair
	OutboxStep   opt.Val[BackupStep]
	ScheduleStep opt.Val[BackupStep]
}

// PreHealGlobalStep returns the Global SHARED write executed before healing an
// unreachable backup destination.
func (p BackupWorkloadPlan) PreHealGlobalStep() BackupStep {
	return p.EarlyGlobal[0]
}

// UnreachableEarlySteps returns the steps run in the early burst before the
// PITR cut boundary in unreachable-destination runs.
func (p BackupWorkloadPlan) UnreachableEarlySteps() []BackupStep {
	return []BackupStep{p.EarlyGlobal[0], p.EarlyGlobal[1], p.SkewGlobal, p.RefLSNWrite}
}

// UnreachableLateSteps returns the steps run in the late burst after the PITR
// cut boundary in unreachable-destination runs.
func (p BackupWorkloadPlan) UnreachableLateSteps() []BackupStep {
	out := make([]BackupStep, 0, 6+2*len(p.CausalPairs))
	out = append(out, p.ColumnarSeal, p.TenantEmits[0], p.TenantEmits[1], p.EventEmit)
	for _, pair := range p.CausalPairs {
		out = append(out, pair.TenantStep, pair.GlobalStep)
	}
	if s, ok := p.OutboxStep.Get(); ok {
		out = append(out, s)
	}
	if s, ok := p.ScheduleStep.Get(); ok {
		out = append(out, s)
	}
	return out
}

// AllSteps returns every step of the plan in phase order.
func (p BackupWorkloadPlan) AllSteps() []BackupStep {
	return slices.Concat(p.UnreachableEarlySteps(), p.UnreachableLateSteps())
}

// MidBurstSteps returns the mid-burst steps executed before the sequential
// causal-pair rounds in clock-skew runs.
func (p BackupWorkloadPlan) MidBurstSteps() []BackupStep {
	out := make([]BackupStep, 0, 6)
	out = append(out, p.RefLSNWrite, p.ColumnarSeal, p.TenantEmits[0], p.TenantEmits[1], p.EventEmit)
	if s, ok := p.OutboxStep.Get(); ok {
		out = append(out, s)
	}
	return out
}

// LastPreCutTenantStep returns TenantEmits[1], a tenant step of the mid-burst
// that MidBurstSteps runs before CausalPairs begins, so its commit stamp is at
// or before a cut taken at any causal-pair write.
func (p BackupWorkloadPlan) LastPreCutTenantStep() BackupStep {
	return p.TenantEmits[1]
}

// BackupTenantPair selects two h_tenant IDs guaranteed to reside on different
// Data Shards under shardmap.Default().
func BackupTenantPair(layout sqlmodel.TenantLayout) (src, dst string, srcShard, dstShard ids.ShardID) {
	sm := shardmap.Default()
	src = "bk-src"
	srcShard = sm.ShardForTenant(layout.Base(), src)
	for i := 0; ; i++ {
		cand := "bk-dst-" + strconv.Itoa(i)
		if sh := sm.ShardForTenant(layout.Base(), cand); sh != srcShard {
			return src, cand, srcShard, sh
		}
	}
}

// BackupObjectSetupOps creates the multi-store tables, delayed/expiring Stream,
// Consumer, cross-shard Outbox target Stream, and Schedule used by backup and
// quiesce runs. It assumes h_tenant and the marker tables already exist.
func BackupObjectSetupOps() []TxOp {
	maxAge := formatSecondsDuration(BackupStreamMaxAge)
	ackWait := formatSecondsDuration(BackupConsumerAckWait)
	return []TxOp{
		ExecuteTxOp("", history.Step{SQL: "CREATE TABLE IF NOT EXISTS " + BackupSharedTable + " (k INT64, v INT64, label STRING, PRIMARY KEY (k)) SHARED"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE TABLE IF NOT EXISTS " + BackupTenantOutTable + " (g h_tenant, k INT64, cfg_k INT64, seen_v INT64, label STRING, PRIMARY KEY (k)) TENANT KEY (g)"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE TABLE IF NOT EXISTS " + BackupColumnarTable + " (g h_tenant, id INT64, val INT64, label STRING, PRIMARY KEY (id)) TENANT KEY (g)"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE STREAM IF NOT EXISTS " + BackupStream + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) SET max_age = " + maxAge + ", max_bytes = 4MiB"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE EVENT IF NOT EXISTS " + BackupEvent + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) SET max_bytes = 4MiB"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE CONSUMER IF NOT EXISTS " + BackupConsumer + " ON " + BackupStream + " SET max_delivering_per_tenant = 8, ack_wait = " + ackWait + ", max_deliver = 3, retry_delay_min = 1s, retry_delay_max = 2s"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE STREAM IF NOT EXISTS " + BackupOutboxStream + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) SET max_bytes = 4MiB"}),
		ExecuteTxOp("", history.Step{SQL: "CREATE SCHEDULE IF NOT EXISTS " + BackupSchedule + " SET cron = '* * * * *', ack_wait = " + ackWait + ", max_deliver = 2, retry_delay_min = 1s, retry_delay_max = 2s"}),
	}
}

// BackupSetupOps creates h_tenant, the marker tables, and all backup/quiesce
// schema objects for standalone backup runs.
func BackupSetupOps() []TxOp {
	ops := []TxOp{
		ExecuteTxOp("", history.Step{SQL: CreateTenantType}),
		ExecuteTxOp("", history.Step{SQL: CreateMarkerTable}),
		ExecuteTxOp("", history.Step{SQL: CreateTenantMarkerTable}),
	}
	return append(ops, BackupObjectSetupOps()...)
}

// BackupSharedWriteOp inserts or replaces one row in the Global SHARED table
// bk_cfg and inserts marker into markerTable.
func BackupSharedWriteOp(k, v int64, label string, marker int64) TxOp {
	return ExecuteTxOp("",
		history.Step{
			SQL:    "INSERT INTO " + BackupSharedTable + " (k, v, label) VALUES ($p1, $p2, $p3) ON CONFLICT (k) DO UPDATE SET v = $p2, label = $p3",
			Params: []history.Value{history.Int64Value(k), history.Int64Value(v), history.StringValue(label)},
		},
		MarkerStep(marker),
	)
}

// BackupDependentTenantWriteOp reads a Global SHARED row from bk_cfg and writes
// a dependent row in tenant's bk_out table so the committed tenant WAL entry
// records RefLSN pointing to the Global Shard write.
func BackupDependentTenantWriteOp(tenant string, outKey, cfgKey int64, label string, marker int64) TxOp {
	return ExecuteTxOp(tenant,
		history.Step{
			SQL:    "SELECT k, v, label FROM " + BackupSharedTable + " WHERE k = $p1",
			Params: []history.Value{history.Int64Value(cfgKey)},
		},
		history.Step{
			SQL:    "INSERT INTO " + BackupTenantOutTable + " (k, cfg_k, seen_v, label) SELECT $p1, k, v, $p2 FROM " + BackupSharedTable + " WHERE k = $p3",
			Params: []history.Value{history.Int64Value(outKey), history.StringValue(label), history.Int64Value(cfgKey)},
		},
		MarkerStepIn(tenant, marker),
	)
}

// BackupColumnarBulkInsertOp bulk-inserts count rows into bk_col for tenant so
// the shard seals a columnar .cpart file under small thresholds.
func BackupColumnarBulkInsertOp(tenant string, startID, count int64, label string, marker int64) TxOp {
	rows := make([]history.Value, 0, count)
	for i := range count {
		id := startID + i
		rows = append(rows, history.StructValue(
			history.Int64Value(id),
			history.Int64Value(id*3),
			history.StringValue(label),
		))
	}
	return ExecuteTxOp(tenant,
		history.Step{
			SQL:    "INSERT INTO " + BackupColumnarTable + " (id, val, label) SELECT u.id, u.val, u.label FROM unnest($p1) AS u(id INT64, val INT64, label STRING)",
			Params: []history.Value{history.ArrayValue(rows...)},
		},
		MarkerStepIn(tenant, marker),
	)
}

// BackupEmitOp emits one event into bk_ev for tenant, optionally delayed by
// visibleAfter.
func BackupEmitOp(tenant, eventType string, payload []byte, visibleAfter time.Duration, marker int64) TxOp {
	sql := "EMIT INTO " + BackupStream + " (type, payload) VALUES ($p1, $p2)"
	params := []history.Value{history.StringValue(eventType), history.BytesValue(payload)}
	if visibleAfter > 0 {
		sql += " VISIBLE AFTER $p3"
		params = append(params, PeriodValue(visibleAfter))
	}
	return ExecuteTxOp(tenant,
		history.Step{
			SQL:    sql,
			Params: params,
		},
		MarkerStepIn(tenant, marker),
	)
}

// BackupOutboxEmitOp emits an asynchronous cross-shard event from srcTenant
// into dstTenant's bk_ob_dst stream.
func BackupOutboxEmitOp(srcTenant, dstTenant, eventType string, payload []byte, marker int64) TxOp {
	return ExecuteTxOp(srcTenant,
		history.Step{
			SQL:    "EMIT ASYNC INTO " + BackupOutboxStream + " (g, type, payload) VALUES ($p1, $p2, $p3)",
			Params: []history.Value{history.StringValue(dstTenant), history.StringValue(eventType), history.BytesValue(payload)},
		},
		MarkerStepIn(srcTenant, marker),
	)
}

// BackupEventEmitOp emits one event into bk_ev_log for tenant.
func BackupEventEmitOp(tenant, eventType string, payload []byte, marker int64) TxOp {
	return ExecuteTxOp(tenant,
		history.Step{
			SQL:    "EMIT INTO " + BackupEvent + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(eventType), history.BytesValue(payload)},
		},
		MarkerStepIn(tenant, marker),
	)
}

// BackupTriggerScheduleOp manually fires bk_sched and records marker.
func BackupTriggerScheduleOp(marker int64) TxOp {
	return ExecuteTxOp("",
		history.Step{SQL: "TRIGGER SCHEDULE " + BackupSchedule},
		MarkerStep(marker),
	)
}

// BackupBuildWorkload builds a deterministic multi-store workload featuring
// multiple Global SHARED updates (ensuring >= 3 frames in one WAL pass on
// Global when executed in a burst), a mandatory tenant read of bk_cfg writing
// bk_out (setting RefLSN), a columnar bulk insert, immediate and delayed stream
// emits, an EVENT emit, four sequential tenant-to-global causal pairs, a
// cross-shard EMIT ASYNC INTO, and a manual TRIGGER SCHEDULE.
func BackupBuildWorkload(seed uint64, layout sqlmodel.TenantLayout, startMarker int64) BackupWorkloadPlan {
	rng := seedRand(seed, StreamBackup)
	src, dst, srcShard, dstShard := BackupTenantPair(layout)
	cfgKey := int64(1)
	baseVal := int64(100 + rng.IntN(900))
	m := startMarker
	nextM := func() int64 {
		v := m
		m++
		return v
	}

	sharedStep := func(prefix string, val int64) BackupStep {
		mk := nextM()
		lbl := fmt.Sprintf("%s-%d", prefix, mk)
		return BackupStep{
			Op: BackupSharedWriteOp(cfgKey, val, lbl, mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
					Table: BackupSharedTable,
					Key:   cfgKey,
					Value: lbl,
				}},
				Marker: opt.Some(mk),
			},
		}
	}

	earlyGlobal := [2]BackupStep{
		sharedStep("cfg-v1", baseVal),
		sharedStep("cfg-v2", baseVal+1),
	}
	skewGlobal := sharedStep("cfg-v3", baseVal+2)

	refLSNWrite := func() BackupStep {
		mk := nextM()
		outKey := int64(10)
		lbl := fmt.Sprintf("dep-%d", mk)
		return BackupStep{
			Op: BackupDependentTenantWriteOp(src, outKey, cfgKey, lbl, mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupSharedReadWrite{
					Tenant:   src,
					Table:    BackupTenantOutTable,
					Key:      outKey,
					Value:    lbl,
					RefTable: BackupSharedTable,
					RefKey:   cfgKey,
				}},
				Marker: opt.Some(mk),
			},
		}
	}()

	columnarSeal := func() BackupStep {
		mk := nextM()
		lbl := fmt.Sprintf("col-%d", mk)
		return BackupStep{
			Op: BackupColumnarBulkInsertOp(src, 1, BackupColumnarSealRows, lbl, mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
					Tenant: opt.Some(src),
					Table:  BackupColumnarTable,
					Key:    1,
					Value:  lbl,
				}},
				Marker: opt.Some(mk),
			},
		}
	}()

	emitStep := func(prefix, eventType string, delay time.Duration) BackupStep {
		mk := nextM()
		payload := fmt.Appendf(nil, "%s-%d", prefix, mk)
		return BackupStep{
			Op: BackupEmitOp(src, eventType, payload, delay, mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupStreamEmit{
					Tenant:  src,
					Stream:  BackupStream,
					Payload: string(payload),
				}},
				Marker: opt.Some(mk),
			},
		}
	}
	tenantEmits := [2]BackupStep{
		emitStep("bk-live", "bk.job", 0),
		emitStep("bk-delay", "bk.delay", 5*time.Second),
	}

	eventEmit := func() BackupStep {
		mk := nextM()
		payload := fmt.Appendf(nil, "bk-evlog-%d", mk)
		return BackupStep{
			Op: BackupEventEmitOp(src, "bk.event", payload, mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupEventEmit{
					Tenant:  src,
					Event:   BackupEvent,
					Payload: string(payload),
				}},
				Marker: opt.Some(mk),
			},
		}
	}()

	causalPairs := make([]BackupCausalPair, backupCausalPairCount)
	for r := range backupCausalPairCount {
		pairKey := int64(backupCausalPairKey0 + r)
		tMk := nextM()
		tLabel := fmt.Sprintf("cp-t%d-%d", r, tMk)
		first := history.BackupTableWrite{
			Tenant: opt.Some(src),
			Table:  BackupTenantOutTable,
			Key:    pairKey,
			Value:  tLabel,
		}
		gMk := nextM()
		gLabel := fmt.Sprintf("cp-g%d-%d", r, gMk)
		second := history.BackupTableWrite{
			Table: BackupSharedTable,
			Key:   pairKey,
			Value: gLabel,
		}
		causalPairs[r] = BackupCausalPair{
			TenantStep: BackupStep{
				Op: ExecuteTxOp(src,
					history.Step{
						SQL:    "INSERT INTO " + BackupTenantOutTable + " (k, cfg_k, seen_v, label) VALUES ($p1, $p2, $p3, $p4) ON CONFLICT (k) DO UPDATE SET cfg_k = $p2, seen_v = $p3, label = $p4",
						Params: []history.Value{history.Int64Value(pairKey), history.Int64Value(0), history.Int64Value(0), history.StringValue(tLabel)},
					},
					MarkerStepIn(src, tMk),
				),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: first},
					Marker: opt.Some(tMk),
				},
			},
			GlobalStep: BackupStep{
				Op: BackupSharedWriteOp(pairKey, baseVal+10+int64(r), gLabel, gMk),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: second},
					Marker: opt.Some(gMk),
				},
			},
			Record: history.BackupCausalPairRecord{
				First:        first,
				FirstMarker:  tMk,
				Second:       second,
				SecondMarker: gMk,
			},
		}
	}

	outboxStep := func() BackupStep {
		mk := nextM()
		payload := fmt.Appendf(nil, "bk-ob-%d", mk)
		return BackupStep{
			Op: BackupOutboxEmitOp(src, dst, "bk.ob", payload, mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupOutboxEmit{
					Tenant:    src,
					DstTenant: dst,
					Stream:    BackupOutboxStream,
					Payload:   string(payload),
				}},
				Marker: opt.Some(mk),
			},
		}
	}()

	scheduleStep := func() BackupStep {
		mk := nextM()
		return BackupStep{
			Op: BackupTriggerScheduleOp(mk),
			PreSend: BackupPreSendPlan{
				Action: history.BackupPreSendAction{Kind: history.BackupScheduleTrigger{
					Schedule: BackupSchedule,
				}},
				Marker: opt.Some(mk),
			},
		}
	}()

	return BackupWorkloadPlan{
		SrcTenant:    src,
		DstTenant:    dst,
		SrcShard:     srcShard,
		DstShard:     dstShard,
		EarlyGlobal:  earlyGlobal,
		SkewGlobal:   skewGlobal,
		RefLSNWrite:  refLSNWrite,
		ColumnarSeal: columnarSeal,
		TenantEmits:  tenantEmits,
		EventEmit:    eventEmit,
		CausalPairs:  causalPairs,
		OutboxStep:   opt.Some(outboxStep),
		ScheduleStep: opt.Some(scheduleStep),
	}
}
