package workload

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Fixed table and stream names used by the DML job workload helpers.
const (
	DMLJobGlobalTable   = "dmlj_global"
	DMLJobSourceTable   = "dmlj_src"
	DMLJobTargetTable   = "dmlj_dst"
	DMLJobTenantTable   = "dmlj_tn"
	DMLJobDeleteStream  = "ev_dmlj_del"
	DMLJobLargeColBytes = 700
)

// DMLJobDeleteStreamSpec describes the stream receiving ON DELETE hook events
// emitted by DMLJobGlobalTable.
var DMLJobDeleteStreamSpec = StreamSpec{
	Name: DMLJobDeleteStream,
	Shape: EventShape{
		Cols:  "(id INT64, note STRING)",
		Names: []string{"id", "note"},
	},
}

// DMLJobOpKind identifies one generated background DML job operation.
type DMLJobOpKind uint8

const (
	DMLJobOpGlobalUpdate DMLJobOpKind = iota + 1
	DMLJobOpGlobalDeleteWithHook
	DMLJobOpGlobalInsertSelect
	DMLJobOpSingleTenantUpdate
	DMLJobOpCrossTenantUpdate
	DMLJobOpPause
	DMLJobOpResume
	DMLJobOpKill
)

// DMLJobStepSpec describes one deterministic DML START JOB or ControlJob step
// constructed by free functions so *workload.Planner gains no methods.
type DMLJobStepSpec struct {
	Kind          DMLJobOpKind
	Protocol      history.JobProtocol
	Tenant        opt.Val[string]
	Tag           string
	SQL           string
	Params        []history.Value
	ControlAction opt.Val[history.JobControlAction]
	TargetJobID   opt.Val[string]
}

// DMLJobConfig configures PlanDMLJobOp and DMLJobPlan.
type DMLJobConfig struct {
	GlobalTable  string
	SourceTable  string
	TargetTable  string
	TenantTable  string
	DeleteStream string
	Tenant       string
	TargetJobID  string
}

func resolveDMLJobConfig(cfg DMLJobConfig) DMLJobConfig {
	if cfg.GlobalTable == "" {
		cfg.GlobalTable = DMLJobGlobalTable
	}
	if cfg.SourceTable == "" {
		cfg.SourceTable = DMLJobSourceTable
	}
	if cfg.TargetTable == "" {
		cfg.TargetTable = DMLJobTargetTable
	}
	if cfg.TenantTable == "" {
		cfg.TenantTable = DMLJobTenantTable
	}
	if cfg.DeleteStream == "" {
		cfg.DeleteStream = DMLJobDeleteStream
	}
	if cfg.Tenant == "" {
		cfg.Tenant = "tenant-0"
	}
	if cfg.TargetJobID == "" {
		cfg.TargetJobID = "019512ef-0000-7000-8000-000000000d01"
	}
	return cfg
}

// DMLJobCreateSteps returns the DDL steps creating global, source, target,
// tenant, and delete-hook stream objects for DML job workloads, including a
// BYTES column that exceeds the 512 B external row_cell threshold.
func DMLJobCreateSteps() []history.Step {
	return []history.Step{
		{SQL: CreateTenantType},
		{SQL: "CREATE STREAM " + DMLJobDeleteStream + " (id INT64, note STRING)"},
		{SQL: "CREATE TABLE " + DMLJobGlobalTable + " (id INT64, n INT64, big BYTES, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO " + DMLJobDeleteStream + " (id, note) VALUES (id, note))"},
		{SQL: "CREATE TABLE " + DMLJobSourceTable + " (id INT64, n INT64, big BYTES, PRIMARY KEY (id))"},
		{SQL: "CREATE TABLE " + DMLJobTargetTable + " (id INT64, n INT64, big BYTES, PRIMARY KEY (id))"},
		{SQL: "CREATE TABLE " + DMLJobTenantTable + " (g h_tenant, id INT64, n INT64, big BYTES, PRIMARY KEY (id)) TENANT KEY (g)"},
	}
}

// DMLJobSetupSteps returns seed rows exercising > 512 B external cells,
// zero-match predicates (n = 0), and multi-chunk scans.
func DMLJobSetupSteps() []history.Step {
	largeA := history.BytesValue(bytes.Repeat([]byte("a"), DMLJobLargeColBytes))
	largeB := history.BytesValue(bytes.Repeat([]byte("b"), DMLJobLargeColBytes))
	return []history.Step{
		{
			SQL:    "INSERT INTO " + DMLJobGlobalTable + " (id, n, big, note) VALUES (1, 10, $p1, 'keep1'), (2, 0, $p2, 'zero2'), (3, 20, $p1, 'del3'), (4, 30, $p2, 'del4')",
			Params: []history.Value{largeA, largeB},
		},
		{
			SQL:    "INSERT INTO " + DMLJobSourceTable + " (id, n, big) VALUES (1, 10, $p1), (2, 20, $p2), (3, 0, $p1)",
			Params: []history.Value{largeA, largeB},
		},
		{
			SQL:    "INSERT INTO " + DMLJobTargetTable + " (id, n, big) VALUES (1, 99, $p1)",
			Params: []history.Value{largeB},
		},
	}
}

// PlanDMLJobOp builds one DML job START JOB or ControlJob specification as a
// free function so *workload.Planner gains no methods.
func PlanDMLJobOp(kind DMLJobOpKind, cfg DMLJobConfig) DMLJobStepSpec {
	c := resolveDMLJobConfig(cfg)
	switch kind {
	case DMLJobOpGlobalUpdate:
		return DMLJobStepSpec{
			Kind:     kind,
			Protocol: history.JobProtocolGRPC,
			Tag:      "dml.job.global_update",
			SQL:      fmt.Sprintf("START JOB UPDATE %s SET n = n + 1, big = $p1 WHERE n > 0", c.GlobalTable),
			Params:   []history.Value{history.BytesValue(bytes.Repeat([]byte("u"), DMLJobLargeColBytes))},
		}
	case DMLJobOpGlobalDeleteWithHook:
		return DMLJobStepSpec{
			Kind:     kind,
			Protocol: history.JobProtocolGRPC,
			Tag:      "dml.job.global_delete",
			SQL:      fmt.Sprintf("START JOB DELETE FROM %s WHERE n >= 20", c.GlobalTable),
		}
	case DMLJobOpGlobalInsertSelect:
		return DMLJobStepSpec{
			Kind:     kind,
			Protocol: history.JobProtocolGRPC,
			Tag:      "dml.job.global_insert_select",
			SQL:      fmt.Sprintf("START JOB INSERT INTO %s (id, n, big) SELECT id, n, big FROM %s WHERE n > 0 ON CONFLICT (id) DO NOTHING", c.TargetTable, c.SourceTable),
		}
	case DMLJobOpSingleTenantUpdate:
		return DMLJobStepSpec{
			Kind:     kind,
			Protocol: history.JobProtocolGRPC,
			Tenant:   opt.Some(c.Tenant),
			Tag:      "dml.job.single_tenant_update",
			SQL:      fmt.Sprintf("START JOB UPDATE %s SET n = n + 1, big = $p1 WHERE id >= 1 AND id <= 3 AND n > 0", c.TenantTable),
			Params:   []history.Value{history.BytesValue(bytes.Repeat([]byte("t"), DMLJobLargeColBytes))},
		}
	case DMLJobOpCrossTenantUpdate:
		return DMLJobStepSpec{
			Kind:     kind,
			Protocol: history.JobProtocolGRPC,
			Tag:      "dml.job.cross_tenant_update",
			SQL:      fmt.Sprintf("START JOB CROSS TENANT UPDATE %s SET n = n + 1 WHERE n > 0", c.TenantTable),
		}
	case DMLJobOpPause:
		return DMLJobStepSpec{
			Kind:          kind,
			Protocol:      history.JobProtocolGRPC,
			Tenant:        opt.Some(c.Tenant),
			Tag:           "dml.job.pause",
			SQL:           fmt.Sprintf("PAUSE JOB '%s'", c.TargetJobID),
			ControlAction: opt.Some(history.JobControlPause),
			TargetJobID:   opt.Some(c.TargetJobID),
		}
	case DMLJobOpResume:
		return DMLJobStepSpec{
			Kind:          kind,
			Protocol:      history.JobProtocolGRPC,
			Tenant:        opt.Some(c.Tenant),
			Tag:           "dml.job.resume",
			SQL:           fmt.Sprintf("RESUME JOB '%s'", c.TargetJobID),
			ControlAction: opt.Some(history.JobControlResume),
			TargetJobID:   opt.Some(c.TargetJobID),
		}
	case DMLJobOpKill:
		return DMLJobStepSpec{
			Kind:          kind,
			Protocol:      history.JobProtocolGRPC,
			Tenant:        opt.Some(c.Tenant),
			Tag:           "dml.job.kill",
			SQL:           fmt.Sprintf("KILL JOB '%s'", c.TargetJobID),
			ControlAction: opt.Some(history.JobControlKill),
			TargetJobID:   opt.Some(c.TargetJobID),
		}
	default:
		panic(fmt.Sprintf("unknown DMLJobOpKind %d", kind))
	}
}

// DMLJobDropCascadeWitness returns the SQL sequence for registering a
// single-tenant DML job, pausing it, and dropping its table with CASCADE so
// post-drop 0x2a cleanup is verified deterministically.
func DMLJobDropCascadeWitness(table, tenant string) (createSQL, seedSQL, startSQL, dropSQL string) {
	pad := strings.Repeat("x", DMLJobLargeColBytes)
	createSQL = fmt.Sprintf("CREATE TABLE %s (g h_tenant, id INT64, n INT64, big BYTES, PRIMARY KEY (id)) TENANT KEY (g)", table)
	seedSQL = fmt.Sprintf("INSERT INTO %s (g, id, n, big) VALUES ('%s', 1, 1, X'%x'), ('%s', 2, 1, X'%x'), ('%s', 3, 1, X'%x')",
		table, tenant, []byte(pad), tenant, []byte(pad), tenant, []byte(pad))
	startSQL = fmt.Sprintf("START JOB UPDATE %s SET n = n + 1", table)
	dropSQL = fmt.Sprintf("DROP TABLE %s CASCADE", table)
	return createSQL, seedSQL, startSQL, dropSQL
}

// DMLJobPlan returns a compact deterministic sequence exercising
// single-tenant, global, and cross-tenant DML jobs, ON DELETE hooks,
// INSERT ... SELECT, PAUSE/RESUME/KILL, and > 512 B columns.
func DMLJobPlan(cfg DMLJobConfig) []DMLJobStepSpec {
	return []DMLJobStepSpec{
		PlanDMLJobOp(DMLJobOpGlobalUpdate, cfg),
		PlanDMLJobOp(DMLJobOpGlobalInsertSelect, cfg),
		PlanDMLJobOp(DMLJobOpGlobalDeleteWithHook, cfg),
		PlanDMLJobOp(DMLJobOpSingleTenantUpdate, cfg),
		PlanDMLJobOp(DMLJobOpPause, cfg),
		PlanDMLJobOp(DMLJobOpResume, cfg),
		PlanDMLJobOp(DMLJobOpSingleTenantUpdate, cfg),
		PlanDMLJobOp(DMLJobOpKill, cfg),
		PlanDMLJobOp(DMLJobOpCrossTenantUpdate, cfg),
	}
}
