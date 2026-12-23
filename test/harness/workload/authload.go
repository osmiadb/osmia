package workload

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Symbolic names for the multi-role auth load. No secret material lives in
// this package; callers derive token secrets in memory from the run seed.
const (
	AuthClockStart   = "2100-01-01T00:00:00Z"
	AuthTokenExpiry  = "2100-01-01T00:10:00Z"
	AuthTenantType   = "h_tenant"
	AuthSenderTenant = "auth-sender"
	AuthDstTenant    = "auth-dst"
	AuthFencedTenant = "auth-fenced-0"
	AuthConsTenant   = "auth-cons-0"
	AuthChgTenant    = "auth-chg-0"
	AuthExpTenant    = "auth-exp-0"

	AuthCustomersTable = "auth_customers"
	AuthOrdersTable    = "auth_orders"
	AuthTenOrdersTable = "auth_t_orders"
	AuthStream         = CwWorkStream
	AuthConsumer       = CwWorkName
	AuthTenStream      = CwWorkStream
	AuthTenConsumer    = CwWorkName
	AuthOutboxStream   = OutboxDropStream

	AuthRoleLinkOK        = "auth_r_link_ok"
	AuthRoleLinkNoTgt     = "auth_r_link_no_tgt"
	AuthRoleConsume       = "auth_r_cons"
	AuthRoleConsumeDirect = "auth_r_cons_dir"
	AuthRoleTxRevoke      = "auth_r_tx_rev"
	AuthRoleTokChange     = "auth_r_tok_chg"
	AuthRoleExpiry        = "auth_r_exp"
	AuthRoleReadAll       = "read_all"
	AuthRoleMonitor       = "monitor"
	AuthRoleRotateBase    = "auth_r_rot"

	AuthTokLinkOK        = "t_link_ok"
	AuthTokLinkNoTgt     = "t_link_no_tgt"
	AuthTokConsume       = "t_cons"
	AuthTokConsumeDirect = "t_cons_dir"
	AuthTokTxRevoke      = "t_tx_rev"
	AuthTokChange        = "t_tok_chg"
	AuthTokExpiry        = "t_exp"
	AuthTokReadAll       = "t_read_all"
	AuthTokMonitor       = "t_monitor"
	AuthTokRotate        = "t_tok_rot"

	AuthReplayKey       = "auth-replay-1"
	AuthRotateReplayKey = "auth-rot-replay-1"
)

const (
	authSetupMarkerBase  int64 = 100
	authWorker0Base      int64 = 10000
	authWorker1Base      int64 = 20000
	authWorker2Base      int64 = 30000
	authPhase2MarkerBase int64 = 40000
)

// AuthTokenSpec describes one non-secret token metadata entry created during
// auth load setup.
type AuthTokenSpec struct {
	Name      string
	Role      string
	ExpiresAt string
}

// AuthLoadPlan holds the deterministic multi-role auth workload generated for
// a single server run without touching workload.Planner.
type AuthLoadPlan struct {
	Seed            uint64
	RunIndex        int
	KillLife0       bool
	DropTokenChange bool
	CheckDiskFull   bool
	CheckFenceHeld  bool
	TokenSpecs      []AuthTokenSpec
	ExpiryTime      time.Time
}

// NewAuthLoad constructs the deterministic AuthLoadPlan for seed and global
// auth run index. Odd runs kill life 0 with SIGKILL after a pre-kill scene
// snapshot so both clean-stop and pre-SIGKILL snapshot transport are exercised
// inside ShortSize.AuthRuns = 2.
func NewAuthLoad(seed uint64, runIndex int) AuthLoadPlan {
	rng := rand.New(rand.NewPCG(seed, StreamAuth^uint64(runIndex+17)))
	expAt, err := time.Parse(time.RFC3339, AuthTokenExpiry)
	if err != nil {
		panic(fmt.Sprintf("parse AuthTokenExpiry: %v", err))
	}
	return AuthLoadPlan{
		Seed:            seed,
		RunIndex:        runIndex,
		KillLife0:       runIndex%2 == 1,
		DropTokenChange: rng.IntN(2) == 0,
		CheckDiskFull:   rng.IntN(4) == 0,
		CheckFenceHeld:  true,
		ExpiryTime:      expAt,
		TokenSpecs: []AuthTokenSpec{
			{Name: AuthTokLinkOK, Role: AuthRoleLinkOK},
			{Name: AuthTokLinkNoTgt, Role: AuthRoleLinkNoTgt},
			{Name: AuthTokConsume, Role: AuthRoleConsume},
			{Name: AuthTokConsumeDirect, Role: AuthRoleConsumeDirect},
			{Name: AuthTokTxRevoke, Role: AuthRoleTxRevoke},
			{Name: AuthTokChange, Role: AuthRoleTokChange},
			{Name: AuthTokExpiry, Role: AuthRoleExpiry, ExpiresAt: AuthTokenExpiry},
			{Name: AuthTokReadAll, Role: AuthRoleReadAll},
			{Name: AuthTokMonitor, Role: AuthRoleMonitor},
			{Name: AuthTokRotate, Role: AuthRoleRotateBase},
		},
	}
}

// AuthDDLOp creates a non-planned ExecuteCatalogTx op identified by a unique
// DDLMarkerKey so txcheck attributes the committed Meta entry cleanly.
func AuthDDLOp(marker int64, stmts ...string) TxOp {
	steps := make([]history.Step, len(stmts))
	for i, s := range stmts {
		steps[i] = history.Step{SQL: s}
	}
	return TxOp{
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(BatchIdempotency{Key: DDLMarkerKey(marker), TTLSeconds: LongTTLSeconds}),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// AuthSchemaSetupOps returns the admin DDL batches that create marker tables,
// ENFORCED LINK tables, streams, consumers, outbox stream, and least-privilege
// roles. Tokens are created separately once the caller derives their SHA-256
// hashes in memory.
func AuthSchemaSetupOps() []TxOp {
	return []TxOp{
		AuthDDLOp(authSetupMarkerBase+1,
			"CREATE TENANT TYPE "+AuthTenantType+" AS STRING",
			"CREATE TABLE "+MarkerTable+" (id INT64, PRIMARY KEY (id))",
			CreateTenantMarkerTable,
			"CREATE TABLE "+AuthCustomersTable+" (id INT64, label STRING, PRIMARY KEY (id))",
			"CREATE TABLE "+AuthOrdersTable+" (id INT64, cid INT64, note STRING, INDEX (cid), LINK customer (cid) TO "+AuthCustomersTable+" ENFORCED, PRIMARY KEY (id))",
			"CREATE TABLE "+AuthTenOrdersTable+" (tn "+AuthTenantType+", id INT64, note STRING, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
			ConsumerStreams[0].Create(),
			ConsumerSpecs[0].Create(),
			OutboxStreams[0].Create(),
		),
		AuthDDLOp(authSetupMarkerBase+2,
			"CREATE ROLE "+AuthRoleLinkOK,
			"CREATE ROLE "+AuthRoleLinkNoTgt,
			"CREATE ROLE "+AuthRoleConsume,
			"CREATE ROLE "+AuthRoleConsumeDirect,
			"CREATE ROLE "+AuthRoleTxRevoke,
			"CREATE ROLE "+AuthRoleTokChange,
			"CREATE ROLE "+AuthRoleExpiry,
			"CREATE ROLE "+AuthRoleRotateBase,
			"GRANT SELECT ON TABLE public."+AuthOrdersTable+" TO "+AuthRoleLinkOK,
			"GRANT SELECT ON TABLE public."+AuthCustomersTable+" TO "+AuthRoleLinkOK,
			"GRANT SELECT ON TABLE public."+AuthOrdersTable+" TO "+AuthRoleLinkNoTgt,
			"GRANT CONSUME ON CONSUMER public."+AuthTenConsumer+" TO "+AuthRoleConsume,
			"GRANT ANY TENANT ON TENANT TYPE "+AuthTenantType+" TO "+AuthRoleConsume,
			"GRANT CONSUME ON CONSUMER public."+AuthConsumer+" TO "+AuthRoleConsumeDirect,
			"GRANT ANY TENANT ON TENANT TYPE "+AuthTenantType+" TO "+AuthRoleConsumeDirect,
			"GRANT SELECT, INSERT ON TABLE public."+AuthOrdersTable+" TO "+AuthRoleTxRevoke,
			"GRANT INSERT ON TABLE public."+MarkerTable+" TO "+AuthRoleTxRevoke,
			"GRANT CONSUME ON CONSUMER public."+AuthConsumer+" TO "+AuthRoleTokChange,
			"GRANT ANY TENANT ON TENANT TYPE "+AuthTenantType+" TO "+AuthRoleTokChange,
			"GRANT CONSUME ON CONSUMER public."+AuthConsumer+" TO "+AuthRoleExpiry,
			"GRANT ANY TENANT ON TENANT TYPE "+AuthTenantType+" TO "+AuthRoleExpiry,
			"GRANT SELECT, INSERT ON TABLE public."+AuthCustomersTable+" TO "+AuthRoleRotateBase,
			"GRANT INSERT ON TABLE public."+MarkerTable+" TO "+AuthRoleRotateBase,
		),
	}
}

// AuthCreateTokensOp returns the admin DDL batch that registers all tokens in
// p using their caller-supplied SHA-256 hex digests keyed by token name.
func AuthCreateTokensOp(p AuthLoadPlan, shaByName map[string]string) TxOp {
	stmts := make([]string, 0, len(p.TokenSpecs))
	for _, spec := range p.TokenSpecs {
		hexSum := shaByName[spec.Name]
		if spec.ExpiresAt != "" {
			stmts = append(stmts, fmt.Sprintf("CREATE TOKEN %s WITH (role = '%s', sha256 = '%s', expires_at = '%s')", spec.Name, spec.Role, hexSum, spec.ExpiresAt))
			continue
		}
		stmts = append(stmts, fmt.Sprintf("CREATE TOKEN %s WITH (role = '%s', sha256 = '%s')", spec.Name, spec.Role, hexSum))
	}
	return AuthDDLOp(authSetupMarkerBase+3, stmts...)
}

// AuthSeedDataOps seeds parent and order rows so ENFORCED LINK PK-shortcut
// queries return deterministic non-empty results.
func AuthSeedDataOps() []TxOp {
	return []TxOp{
		ExecuteTxOp("",
			history.Step{SQL: "INSERT INTO " + AuthCustomersTable + " (id, label) VALUES (1, 'cust-1'), (2, 'cust-2')"},
			history.Step{SQL: "INSERT INTO " + AuthOrdersTable + " (id, cid, note) VALUES (1, 1, 'ord-1')"},
			MarkerStep(authSetupMarkerBase+4),
		),
	}
}

// AuthLinkPKShortcutQuery returns the ENFORCED LINK PK-shortcut query.
func AuthLinkPKShortcutQuery() TxOp {
	return QueryStepOp("", history.Step{
		SQL: "SELECT o.customer.id FROM " + AuthOrdersTable + " AS o ORDER BY o.id",
	})
}

// AuthMode3FenceQuery returns the Mode 3 system.tenant_fences query.
func AuthMode3FenceQuery() TxOp {
	return QueryStepOp("", history.Step{
		SQL: "CROSS TENANT SELECT fence_id FROM system.tenant_fences",
	})
}

// AuthMode3OutboxQuery returns the Mode 3 system.outbox query.
func AuthMode3OutboxQuery() TxOp {
	return QueryStepOp("", history.Step{
		SQL: "CROSS TENANT SELECT target_name FROM system.outbox",
	})
}

// AuthRevokeConsumeOp revokes CONSUME on public.c_work from auth_r_cons_dir.
func AuthRevokeConsumeOp() TxOp {
	return AuthDDLOp(authWorker0Base+1, "REVOKE CONSUME ON CONSUMER public."+AuthConsumer+" FROM "+AuthRoleConsumeDirect)
}

// AuthRevokeAnyTenantOp revokes ANY TENANT from auth_r_cons.
func AuthRevokeAnyTenantOp() TxOp {
	return AuthDDLOp(authWorker0Base+2, "REVOKE ANY TENANT ON TENANT TYPE "+AuthTenantType+" FROM "+AuthRoleConsume)
}

// AuthTokenChangeOp rotates or drops t_tok_chg depending on p.DropTokenChange.
func AuthTokenChangeOp(p AuthLoadPlan, newSHA string) TxOp {
	if p.DropTokenChange {
		return AuthDDLOp(authWorker1Base+1, "DROP TOKEN "+AuthTokChange)
	}
	return AuthDDLOp(authWorker1Base+1, "ALTER TOKEN "+AuthTokChange+" SET (sha256 = '"+newSHA+"')")
}

// AuthReplaySeedOp returns the keyed ExecuteTx committed by t_tx_rev before
// REVOKE INSERT.
func AuthReplaySeedOp() TxOp {
	op := ExecuteTxOp("",
		history.Step{SQL: "INSERT INTO " + AuthOrdersTable + " (id, cid, note) VALUES (10, 1, 'replay-seed')"},
		MarkerStep(authWorker2Base+1),
	)
	ex, _ := op.ExecuteTx()
	ex.Idempotency = opt.Some(BatchIdempotency{Key: AuthReplayKey, TTLSeconds: LongTTLSeconds})
	op.Body = ex
	return op
}

// AuthRevokeInsertOp revokes INSERT on public.auth_orders from auth_r_tx_rev.
func AuthRevokeInsertOp() TxOp {
	return AuthDDLOp(authWorker2Base+2, "REVOKE INSERT ON TABLE public."+AuthOrdersTable+" FROM "+AuthRoleTxRevoke)
}

// AuthDiskFullRevokeOp attempts a non-exempt GRANT while DISK_FULL is active.
func AuthDiskFullRevokeOp() TxOp {
	return AuthDDLOp(authWorker2Base+3, "GRANT SELECT ON TABLE public."+AuthCustomersTable+" TO "+AuthRoleLinkNoTgt)
}

// AuthRotateSeedOp returns the keyed ExecuteTx committed by t_tok_rot before
// token rotation.
func AuthRotateSeedOp() TxOp {
	op := ExecuteTxOp("",
		history.Step{SQL: "INSERT INTO " + AuthCustomersTable + " (id, label) VALUES (20, 'rot-seed')"},
		MarkerStep(authWorker2Base+4),
	)
	ex, _ := op.ExecuteTx()
	ex.Idempotency = opt.Some(BatchIdempotency{Key: AuthRotateReplayKey, TTLSeconds: LongTTLSeconds})
	op.Body = ex
	return op
}

// AuthRotateTokenOp rotates t_tok_rot to newSHA.
func AuthRotateTokenOp(newSHA string) TxOp {
	return AuthDDLOp(authWorker2Base+5, "ALTER TOKEN "+AuthTokRotate+" SET (sha256 = '"+newSHA+"')")
}

// AuthMidTxInsertSteps returns the interactive Transaction steps run across a
// concurrent REVOKE INSERT on public.auth_orders.
func AuthMidTxInsertSteps() []history.Step {
	return []history.Step{
		{SQL: "INSERT INTO " + AuthOrdersTable + " (id, cid, note) VALUES (11, 1, 'mid-tx')"},
		MarkerStep(authWorker2Base + 6),
	}
}

// AuthAsyncEmitOp emits one async event from auth-sender to auth-dst while
// outbox delivery is paused so DROP OUTBOX discards count == 1.
func AuthAsyncEmitOp() TxOp {
	return ExecuteTxOp(AuthSenderTenant,
		history.Step{
			SQL:    "EMIT ASYNC INTO " + AuthOutboxStream + " (g, type, payload) VALUES ($p1, $p2, $p3)",
			Params: []history.Value{history.StringValue(AuthDstTenant), history.StringValue("ev"), history.BytesValue([]byte{0x01})},
		},
		MarkerStepIn(AuthSenderTenant, authPhase2MarkerBase+1),
	)
}

// AuthFinalReadOp reads auth_orders cleanly on life 1 after SIGKILL replay.
func AuthFinalReadOp() TxOp {
	return QueryStepOp("", history.Step{SQL: "SELECT id, cid, note FROM " + AuthOrdersTable + " ORDER BY id"})
}

// AuthDropOutboxSQL returns the Control SQL that drops auth-dst's paused
// outbox event and emits events.Audit.
func AuthDropOutboxSQL() string {
	return "DROP OUTBOX TO TENANT " + AuthTenantType + " '" + AuthDstTenant + "'"
}

// AuthMidTxMarker returns the marker ID used by AuthMidTxInsertSteps.
func AuthMidTxMarker() int64 { return authWorker2Base + 6 }
