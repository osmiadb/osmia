package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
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
	AuthDiskTenant   = "auth-df-0"

	AuthCustomersTable = "auth_customers"
	AuthOrdersTable    = "auth_orders"
	AuthTenOrdersTable = "auth_t_orders"
	AuthDynTable       = "auth_dyn_tbl"
	AuthStream         = CwWorkStream
	AuthConsumer       = CwWorkName
	AuthTenStream      = CwWorkStream
	AuthTenConsumer    = CwWorkName
	AuthOutboxStream   = OutboxDropStream

	AuthRoleLinkOK        = "auth_r_link_ok"
	AuthRoleLinkNoTgt     = "auth_r_link_no_tgt"
	AuthRoleConsume       = "auth_r_cons"
	AuthRoleConsumeDirect = "auth_r_cons_dir"
	AuthRoleDiskFull      = "auth_r_diskfull"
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
	AuthTokDiskFull      = "t_diskfull"
	AuthTokTxRevoke      = "t_tx_rev"
	AuthTokChange        = "t_tok_chg"
	AuthTokExpiry        = "t_exp"
	AuthTokReadAll       = "t_read_all"
	AuthTokMonitor       = "t_monitor"
	AuthTokRotate        = "t_tok_rot"

	AuthReplayKey       = "auth-replay-1"
	AuthRotateReplayKey = "auth-rot-replay-1"

	// AuthUnplannedWorkers is the number of concurrent workers running
	// seed-driven unplanned multi-role operations after the scene phase.
	AuthUnplannedWorkers = 3
	// AuthUnplannedOpsPerWorker is the number of generated operations per
	// unplanned worker in each auth load run.
	AuthUnplannedOpsPerWorker = 6
)

const (
	authSetupMarkerBase     int64 = 100
	authWorker0Base         int64 = 10000
	authWorker1Base         int64 = 20000
	authWorker2Base         int64 = 30000
	authPhase2MarkerBase    int64 = 40000
	authUnplannedMarkerBase int64 = 100000
)

// AuthDynRoles lists the dynamic roles shared and contested across unplanned
// concurrent workers.
func AuthDynRoles() []string {
	return []string{"auth_dyn_0", "auth_dyn_1", "auth_dyn_2"}
}

// AuthDynTokenName returns the initial token name for dynamic slot.
func AuthDynTokenName(slot int) string {
	return fmt.Sprintf("t_dyn_%d", slot)
}

// AuthTokenSpec describes one non-secret token metadata entry created during
// auth load setup.
type AuthTokenSpec struct {
	Name      string
	Role      string
	ExpiresAt opt.Val[time.Time]
}

// AuthUnplannedKind identifies the kind of one seed-driven operation in the
// concurrent unplanned auth phase.
type AuthUnplannedKind uint8

const (
	AuthOpGrant AuthUnplannedKind = iota + 1
	AuthOpRevoke
	AuthOpAlterToken
	AuthOpDropCreateToken
	AuthOpRead
	AuthOpWrite
	AuthOpReplay
	AuthOpStreamOpenClose
)

// AuthReadShape identifies which SELECT shape an AuthOpRead executes.
type AuthReadShape uint8

const (
	AuthReadCustomers AuthReadShape = iota + 1
	AuthReadOrders
	AuthReadDynTable
	AuthReadLinkPKShortcut
	AuthReadMode3Fences
	AuthReadMode3Outbox
)

// AuthUnplannedOp describes one seed-driven operation generated for a
// concurrent worker in the unplanned phase of an auth load run.
type AuthUnplannedOp struct {
	Worker     int
	Seq        int
	Marker     int64
	Kind       AuthUnplannedKind
	RoleSlot   int
	TokenSlot  int
	Target     string
	Priv       string
	ReadShape  AuthReadShape
	RowID      int64
	Key        string
	ReplayOf   int
	StaleToken bool
	UseReadAll bool
	UseMonitor bool
}

// AuthInitGrant records one seed-chosen initial grant applied to a dynamic
// role during auth load setup.
type AuthInitGrant struct {
	Role   string
	Priv   string
	Target string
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
	InitGrants      []AuthInitGrant
	Unplanned       []AuthUnplannedOp
	KillAfterOps    int
}

// Fingerprint returns a deterministic textual summary of the seed-driven
// configuration, initial grants, and unplanned operation sequence.
func (p AuthLoadPlan) Fingerprint() string {
	var b strings.Builder
	fmt.Fprintf(&b, "drop=%t;", p.DropTokenChange)
	for _, g := range p.InitGrants {
		fmt.Fprintf(&b, "g:%s:%s:%s;", g.Role, g.Priv, g.Target)
	}
	for _, op := range p.Unplanned {
		fmt.Fprintf(&b, "o:%d:%d:%d:%d:%d:%s:%s:%d:%d:%t:%t:%t;",
			op.Worker, op.Seq, op.Kind, op.RoleSlot, op.TokenSlot,
			op.Target, op.Priv, op.ReadShape, op.ReplayOf,
			op.StaleToken, op.UseReadAll, op.UseMonitor)
	}
	return b.String()
}

var (
	authDynTables = []string{AuthCustomersTable, AuthOrdersTable, AuthDynTable}
	authDynPrivs  = []string{"SELECT", "INSERT", "UPDATE", "DELETE"}
)

func pickAuthOpKind(rng *rand.Rand, hasPriorWrite bool) AuthUnplannedKind {
	n := rng.IntN(100)
	switch {
	case n < 15:
		return AuthOpGrant
	case n < 30:
		return AuthOpRevoke
	case n < 42:
		return AuthOpAlterToken
	case n < 50:
		return AuthOpDropCreateToken
	case n < 70:
		return AuthOpRead
	case n < 85:
		return AuthOpWrite
	case n < 93 && hasPriorWrite:
		return AuthOpReplay
	default:
		return AuthOpStreamOpenClose
	}
}

func authGrantSQL(role, priv, target string) string {
	if priv == "CONSUME" {
		return fmt.Sprintf("GRANT CONSUME ON CONSUMER public.%s TO %s", AuthConsumer, role)
	}
	if priv == "ANY TENANT" {
		return fmt.Sprintf("GRANT ANY TENANT ON TENANT TYPE %s TO %s", AuthTenantType, role)
	}
	return fmt.Sprintf("GRANT %s ON TABLE public.%s TO %s", priv, target, role)
}

func authRevokeSQL(role, priv, target string) string {
	if priv == "CONSUME" {
		return fmt.Sprintf("REVOKE CONSUME ON CONSUMER public.%s FROM %s", AuthConsumer, role)
	}
	if priv == "ANY TENANT" {
		return fmt.Sprintf("REVOKE ANY TENANT ON TENANT TYPE %s FROM %s", AuthTenantType, role)
	}
	return fmt.Sprintf("REVOKE %s ON TABLE public.%s FROM %s", priv, target, role)
}

// NewAuthLoad constructs the deterministic AuthLoadPlan for seed and global
// auth run index. Odd runs kill life 0 with SIGKILL during the unplanned
// concurrent phase after capturing the pre-kill scene snapshot so both
// clean-stop and pre-SIGKILL snapshot transport are exercised inside
// ShortSize.AuthRuns = 2.
func NewAuthLoad(seed uint64, runIndex int) AuthLoadPlan {
	rng := rand.New(rand.NewPCG(seed, StreamAuth^uint64(runIndex+17)))
	expAt, err := time.Parse(time.RFC3339, AuthTokenExpiry)
	if err != nil {
		panic(fmt.Sprintf("parse AuthTokenExpiry: %v", err))
	}
	dynRoles := AuthDynRoles()
	var initGrants []AuthInitGrant
	for _, r := range dynRoles {
		for _, tbl := range authDynTables {
			if rng.IntN(2) == 0 {
				initGrants = append(initGrants, AuthInitGrant{Role: r, Priv: "SELECT", Target: tbl})
			}
		}
		if rng.IntN(2) == 0 {
			initGrants = append(initGrants, AuthInitGrant{Role: r, Priv: "INSERT", Target: AuthDynTable})
		}
		if rng.IntN(2) == 0 {
			initGrants = append(initGrants, AuthInitGrant{Role: r, Priv: "CONSUME", Target: AuthConsumer})
			initGrants = append(initGrants, AuthInitGrant{Role: r, Priv: "ANY TENANT", Target: AuthTenantType})
		}
	}

	tokenSpecs := []AuthTokenSpec{
		{Name: AuthTokLinkOK, Role: AuthRoleLinkOK},
		{Name: AuthTokLinkNoTgt, Role: AuthRoleLinkNoTgt},
		{Name: AuthTokConsume, Role: AuthRoleConsume},
		{Name: AuthTokConsumeDirect, Role: AuthRoleConsumeDirect},
		{Name: AuthTokDiskFull, Role: AuthRoleDiskFull},
		{Name: AuthTokTxRevoke, Role: AuthRoleTxRevoke},
		{Name: AuthTokChange, Role: AuthRoleTokChange},
		{Name: AuthTokExpiry, Role: AuthRoleExpiry, ExpiresAt: opt.Some(expAt)},
		{Name: AuthTokReadAll, Role: AuthRoleReadAll},
		{Name: AuthTokMonitor, Role: AuthRoleMonitor},
		{Name: AuthTokRotate, Role: AuthRoleRotateBase},
	}
	for slot, role := range dynRoles {
		tokenSpecs = append(tokenSpecs, AuthTokenSpec{Name: AuthDynTokenName(slot), Role: role})
	}

	totalOps := AuthUnplannedWorkers * AuthUnplannedOpsPerWorker
	unplanned := make([]AuthUnplannedOp, 0, totalOps)
	priorWrites := make([][]int, AuthUnplannedWorkers)
	nextMarker := authUnplannedMarkerBase
	for w := range AuthUnplannedWorkers {
		for seq := range AuthUnplannedOpsPerWorker {
			opIdx := len(unplanned)
			kind := pickAuthOpKind(rng, len(priorWrites[w]) > 0)
			op := AuthUnplannedOp{
				Worker:    w,
				Seq:       seq,
				Marker:    nextMarker,
				Kind:      kind,
				RoleSlot:  rng.IntN(len(dynRoles)),
				TokenSlot: w,
				ReplayOf:  -1,
			}
			nextMarker++
			switch kind {
			case AuthOpGrant, AuthOpRevoke:
				pick := rng.IntN(10)
				switch {
				case pick < 2:
					op.Priv = "CONSUME"
					op.Target = AuthConsumer
				case pick < 4:
					op.Priv = "ANY TENANT"
					op.Target = AuthTenantType
				default:
					op.Priv = authDynPrivs[rng.IntN(len(authDynPrivs))]
					op.Target = authDynTables[rng.IntN(len(authDynTables))]
				}
			case AuthOpAlterToken, AuthOpDropCreateToken:
				// Each worker owns its own token slot to prevent duplicate
				// generation races against authobs while sharing roles/tables.
				op.TokenSlot = w
				op.RoleSlot = w
			case AuthOpRead:
				op.TokenSlot = rng.IntN(len(dynRoles))
				op.RoleSlot = op.TokenSlot
				op.ReadShape = AuthReadShape(1 + rng.IntN(6))
				op.StaleToken = rng.IntN(5) == 0
				if op.ReadShape == AuthReadMode3Fences || op.ReadShape == AuthReadMode3Outbox {
					mode := rng.IntN(3)
					op.UseReadAll = mode == 1
					op.UseMonitor = mode == 2
					if op.UseReadAll || op.UseMonitor {
						op.StaleToken = false
					}
				}
			case AuthOpWrite:
				op.TokenSlot = rng.IntN(len(dynRoles))
				op.RoleSlot = op.TokenSlot
				op.RowID = int64(opIdx + 1)
				op.Key = fmt.Sprintf("auth-dyn-k-%d-%d", runIndex, opIdx)
				op.StaleToken = rng.IntN(5) == 0
				priorWrites[w] = append(priorWrites[w], opIdx)
			case AuthOpReplay:
				srcIdx := priorWrites[w][rng.IntN(len(priorWrites[w]))]
				op.ReplayOf = srcIdx
				op.TokenSlot = rng.IntN(len(dynRoles))
				op.RoleSlot = op.TokenSlot
				op.StaleToken = rng.IntN(4) == 0
			case AuthOpStreamOpenClose:
				op.TokenSlot = rng.IntN(len(dynRoles))
				op.RoleSlot = op.TokenSlot
			}
			unplanned = append(unplanned, op)
		}
	}

	return AuthLoadPlan{
		Seed:            seed,
		RunIndex:        runIndex,
		KillLife0:       runIndex%2 == 1,
		DropTokenChange: rng.IntN(2) == 0,
		CheckDiskFull:   true,
		CheckFenceHeld:  true,
		ExpiryTime:      expAt,
		TokenSpecs:      tokenSpecs,
		InitGrants:      initGrants,
		Unplanned:       unplanned,
		KillAfterOps:    max(1, totalOps/2),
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
// ENFORCED LINK tables, dynamic table, streams, consumers, outbox stream, and
// least-privilege roles. Tokens are created separately once the caller derives
// their SHA-256 hashes in memory.
func AuthSchemaSetupOps(p AuthLoadPlan) []TxOp {
	roleStmts := []string{
		"CREATE ROLE " + AuthRoleLinkOK,
		"CREATE ROLE " + AuthRoleLinkNoTgt,
		"CREATE ROLE " + AuthRoleConsume,
		"CREATE ROLE " + AuthRoleConsumeDirect,
		"CREATE ROLE " + AuthRoleDiskFull,
		"CREATE ROLE " + AuthRoleTxRevoke,
		"CREATE ROLE " + AuthRoleTokChange,
		"CREATE ROLE " + AuthRoleExpiry,
		"CREATE ROLE " + AuthRoleRotateBase,
		"GRANT SELECT ON TABLE public." + AuthOrdersTable + " TO " + AuthRoleLinkOK,
		"GRANT SELECT ON TABLE public." + AuthCustomersTable + " TO " + AuthRoleLinkOK,
		"GRANT SELECT ON TABLE public." + AuthOrdersTable + " TO " + AuthRoleLinkNoTgt,
		"GRANT CONSUME ON CONSUMER public." + AuthTenConsumer + " TO " + AuthRoleConsume,
		"GRANT ANY TENANT ON TENANT TYPE " + AuthTenantType + " TO " + AuthRoleConsume,
		"GRANT CONSUME ON CONSUMER public." + AuthConsumer + " TO " + AuthRoleConsumeDirect,
		"GRANT ANY TENANT ON TENANT TYPE " + AuthTenantType + " TO " + AuthRoleConsumeDirect,
		"GRANT CONSUME ON CONSUMER public." + AuthConsumer + " TO " + AuthRoleDiskFull,
		"GRANT ANY TENANT ON TENANT TYPE " + AuthTenantType + " TO " + AuthRoleDiskFull,
		"GRANT SELECT, INSERT ON TABLE public." + AuthOrdersTable + " TO " + AuthRoleTxRevoke,
		"GRANT INSERT ON TABLE public." + MarkerTable + " TO " + AuthRoleTxRevoke,
		"GRANT CONSUME ON CONSUMER public." + AuthConsumer + " TO " + AuthRoleTokChange,
		"GRANT ANY TENANT ON TENANT TYPE " + AuthTenantType + " TO " + AuthRoleTokChange,
		"GRANT CONSUME ON CONSUMER public." + AuthConsumer + " TO " + AuthRoleExpiry,
		"GRANT ANY TENANT ON TENANT TYPE " + AuthTenantType + " TO " + AuthRoleExpiry,
		"GRANT SELECT, INSERT ON TABLE public." + AuthCustomersTable + " TO " + AuthRoleRotateBase,
		"GRANT INSERT ON TABLE public." + MarkerTable + " TO " + AuthRoleRotateBase,
	}
	for _, r := range AuthDynRoles() {
		roleStmts = append(roleStmts,
			"CREATE ROLE "+r,
			"GRANT INSERT ON TABLE public."+MarkerTable+" TO "+r,
		)
	}
	for _, g := range p.InitGrants {
		roleStmts = append(roleStmts, authGrantSQL(g.Role, g.Priv, g.Target))
	}
	return []TxOp{
		AuthDDLOp(authSetupMarkerBase+1,
			"CREATE TENANT TYPE "+AuthTenantType+" AS STRING",
			"CREATE TABLE "+MarkerTable+" (id INT64, PRIMARY KEY (id))",
			CreateTenantMarkerTable,
			"CREATE TABLE "+AuthCustomersTable+" (id INT64, label STRING, PRIMARY KEY (id))",
			"CREATE TABLE "+AuthOrdersTable+" (id INT64, cid INT64, note STRING, INDEX (cid), LINK customer (cid) TO "+AuthCustomersTable+" ENFORCED, PRIMARY KEY (id))",
			"CREATE TABLE "+AuthTenOrdersTable+" (tn "+AuthTenantType+", id INT64, note STRING, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
			"CREATE TABLE "+AuthDynTable+" (id INT64, v INT64, PRIMARY KEY (id))",
			ConsumerStreams[0].Create(),
			ConsumerSpecs[0].Create(),
			OutboxStreams[0].Create(),
		),
		AuthDDLOp(authSetupMarkerBase+2, roleStmts...),
	}
}

// AuthCreateTokensOp returns the admin DDL batch that registers all tokens in
// p using their caller-supplied SHA-256 hex digests keyed by token name.
func AuthCreateTokensOp(p AuthLoadPlan, shaByName map[string]string) TxOp {
	stmts := make([]string, 0, len(p.TokenSpecs))
	for _, spec := range p.TokenSpecs {
		hexSum := shaByName[spec.Name]
		if expAt, ok := spec.ExpiresAt.Get(); ok {
			stmts = append(stmts, fmt.Sprintf("CREATE TOKEN %s WITH (role = '%s', sha256 = '%s', expires_at = '%s')", spec.Name, spec.Role, hexSum, expAt.UTC().Format(time.RFC3339)))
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

// AuthDiskFullRevokeOp attempts a non-exempt REVOKE while DISK_FULL is active
// (or again after space is restored) using the provided unique marker.
func AuthDiskFullRevokeOp(marker int64) TxOp {
	return AuthDDLOp(marker, "REVOKE CONSUME ON CONSUMER public."+AuthConsumer+" FROM "+AuthRoleDiskFull)
}

// AuthDiskFullRevokeMarkers returns the distinct markers for the DISK_FULL
// REVOKE attempt and the post-restore REVOKE.
func AuthDiskFullRevokeMarkers() (duringFull, afterRestore int64) {
	return authWorker2Base + 3, authWorker2Base + 7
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

// AuthUnplannedDDLOp builds the admin DDL op for an unplanned grant or revoke.
func AuthUnplannedDDLOp(op AuthUnplannedOp) TxOp {
	role := AuthDynRoles()[op.RoleSlot]
	if op.Kind == AuthOpGrant {
		return AuthDDLOp(op.Marker, authGrantSQL(role, op.Priv, op.Target))
	}
	return AuthDDLOp(op.Marker, authRevokeSQL(role, op.Priv, op.Target))
}

// AuthUnplannedReadOp builds the Query op for an AuthOpRead.
func AuthUnplannedReadOp(op AuthUnplannedOp) TxOp {
	switch op.ReadShape {
	case AuthReadCustomers:
		return QueryStepOp("", history.Step{SQL: "SELECT id FROM " + AuthCustomersTable + " ORDER BY id"})
	case AuthReadOrders:
		return QueryStepOp("", history.Step{SQL: "SELECT id FROM " + AuthOrdersTable + " ORDER BY id"})
	case AuthReadDynTable:
		return QueryStepOp("", history.Step{SQL: "SELECT id FROM " + AuthDynTable + " ORDER BY id"})
	case AuthReadLinkPKShortcut:
		return AuthLinkPKShortcutQuery()
	case AuthReadMode3Fences:
		return AuthMode3FenceQuery()
	case AuthReadMode3Outbox:
		return AuthMode3OutboxQuery()
	default:
		panic(fmt.Sprintf("unknown AuthReadShape %d", op.ReadShape))
	}
}

// AuthUnplannedWriteOp builds the keyed ExecuteTx op for an AuthOpWrite (and
// is reused verbatim for AuthOpReplay).
func AuthUnplannedWriteOp(op AuthUnplannedOp) TxOp {
	tx := ExecuteTxOp("",
		history.Step{SQL: fmt.Sprintf("INSERT INTO %s (id, v) VALUES (%d, %d)", AuthDynTable, op.RowID, op.RowID*10)},
		MarkerStep(op.Marker),
	)
	ex, _ := tx.ExecuteTx()
	ex.Idempotency = opt.Some(BatchIdempotency{Key: op.Key, TTLSeconds: LongTTLSeconds})
	tx.Body = ex
	return tx
}

// AuthUnplannedOpsForWorker returns the slice of ops assigned to worker w in
// ascending Seq order.
func AuthUnplannedOpsForWorker(p AuthLoadPlan, w int) []AuthUnplannedOp {
	var out []AuthUnplannedOp
	for _, op := range p.Unplanned {
		if op.Worker == w {
			out = append(out, op)
		}
	}
	slices.SortFunc(out, func(a, b AuthUnplannedOp) int { return a.Seq - b.Seq })
	return out
}
