package workload

import (
	"fmt"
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

// BackupWorkloadPlan holds a deterministic multi-store backup workload for one
// seed and tenant pair.
type BackupWorkloadPlan struct {
	SrcTenant string
	DstTenant string
	SrcShard  ids.ShardID
	DstShard  ids.ShardID
	Steps     []BackupStep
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
// emits, a cross-shard EMIT ASYNC INTO, and a manual TRIGGER SCHEDULE.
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

	steps := []BackupStep{
		func() BackupStep {
			mk := nextM()
			lbl := fmt.Sprintf("cfg-v1-%d", mk)
			return BackupStep{
				Op: BackupSharedWriteOp(cfgKey, baseVal, lbl, mk),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
						Table: BackupSharedTable,
						Key:   cfgKey,
						Value: lbl,
					}},
					Marker: opt.Some(mk),
				},
			}
		}(),
		func() BackupStep {
			mk := nextM()
			lbl := fmt.Sprintf("cfg-v2-%d", mk)
			return BackupStep{
				Op: BackupSharedWriteOp(cfgKey, baseVal+1, lbl, mk),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
						Table: BackupSharedTable,
						Key:   cfgKey,
						Value: lbl,
					}},
					Marker: opt.Some(mk),
				},
			}
		}(),
		func() BackupStep {
			mk := nextM()
			lbl := fmt.Sprintf("cfg-v3-%d", mk)
			return BackupStep{
				Op: BackupSharedWriteOp(cfgKey, baseVal+2, lbl, mk),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: history.BackupTableWrite{
						Table: BackupSharedTable,
						Key:   cfgKey,
						Value: lbl,
					}},
					Marker: opt.Some(mk),
				},
			}
		}(),
		func() BackupStep {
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
		}(),
		func() BackupStep {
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
		}(),
		func() BackupStep {
			mk := nextM()
			payload := fmt.Appendf(nil, "bk-live-%d", mk)
			return BackupStep{
				Op: BackupEmitOp(src, "bk.job", payload, 0, mk),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: history.BackupStreamEmit{
						Tenant:  src,
						Stream:  BackupStream,
						Payload: string(payload),
					}},
					Marker: opt.Some(mk),
				},
			}
		}(),
		func() BackupStep {
			mk := nextM()
			payload := fmt.Appendf(nil, "bk-delay-%d", mk)
			return BackupStep{
				Op: BackupEmitOp(src, "bk.delay", payload, 5*time.Second, mk),
				PreSend: BackupPreSendPlan{
					Action: history.BackupPreSendAction{Kind: history.BackupStreamEmit{
						Tenant:  src,
						Stream:  BackupStream,
						Payload: string(payload),
					}},
					Marker: opt.Some(mk),
				},
			}
		}(),
		func() BackupStep {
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
		}(),
		func() BackupStep {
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
		}(),
		func() BackupStep {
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
		}(),
	}

	return BackupWorkloadPlan{
		SrcTenant: src,
		DstTenant: dst,
		SrcShard:  srcShard,
		DstShard:  dstShard,
		Steps:     steps,
	}
}
