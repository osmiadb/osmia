package queryprocessor

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// StartJob takes one START JOB statement, with its parameters, and checks
// it as a statement binds: this server runs no job, so a statement that
// passes the checks fails with UNIMPLEMENTED. A request with a tenant ID
// cannot send START JOB ALTER TABLE or START JOB CROSS TENANT. ControlJob
// and Control check the class of their statement and the names of its
// parameters.
func TestTheRequestsOfJobsAndControlCheckTheirStatements(t *testing.T) {
	l := newEnv(t, true).start(t, clock.Real{})
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE t (tn tk_string, id INT64, s Nullable(STRING), PRIMARY KEY (id)) TENANT KEY (tn)"))
	tn, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	id := paramsOf(types.Int64Value(1))
	for _, c := range []struct {
		name   string
		tn     tenant.Key
		sql    string
		params ParamMap
		want   reasons.Error
	}{
		{"an UPDATE of one tenant", tn, "START JOB UPDATE t SET s = 'x' WHERE id = $p1", id, reasons.Error{}},
		{"a DELETE across the tenants", tenant.Key{}, "START JOB CROSS TENANT DELETE FROM t WHERE id = $p1", id, reasons.Error{}},
		{"an ALTER TABLE", tenant.Key{}, "START JOB ALTER TABLE t ADD INDEX (s)", nil, reasons.Error{}},
		{"an ALTER TABLE with a tenant ID", tn, "START JOB ALTER TABLE t ADD INDEX (s)", nil, reasons.InvalidRequest},
		{"CROSS TENANT with a tenant ID", tn, "START JOB CROSS TENANT DELETE FROM t", nil, reasons.InvalidRequest},
		{"an ALTER TABLE that runs in no job", tenant.Key{}, "START JOB ALTER TABLE t DROP COLUMN s", nil, reasons.InvalidRequest},
		{"a table that does not exist", tenant.Key{}, "START JOB DELETE FROM u", nil, reasons.ObjectNotFound},
		{"a statement that is not START JOB", tenant.Key{}, "DELETE FROM t", nil, reasons.InvalidRequest},
		{"a parameter that the request omits", tn, "START JOB DELETE FROM t WHERE id = $p1", nil, reasons.InvalidRequest},
		{"a parameter that the statement does not have", tn, "START JOB DELETE FROM t", id, reasons.InvalidRequest},
		{"a parameter with a name that breaks the rule", tn, "START JOB DELETE FROM t WHERE id = $P1", nil, reasons.InvalidValue},
		{"a syntax error", tn, "START JOB DELETE FROM t WHERE", nil, reasons.SqlSyntax},
		{"IN BACKGROUND", tn, "DELETE FROM t IN BACKGROUND", nil, reasons.SqlSyntax},
	} {
		_, _, err := l.StartJob(t.Context(), StartJobRequest{Tenant: c.tn, Fence: fencetoken.Digest{}, SQL: c.sql, Cap: internalcap.MintLoopbackJob()}, c.params)
		if c.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("StartJob of %s = %v, want nil", c.name, err)
			}
			continue
		}
		wantReason(t, "StartJob of "+c.name, err, c.want)
	}
	for _, c := range []struct {
		name   string
		tn     tenant.Key
		sql    string
		params ParamMap
		want   reasons.Error
	}{
		{"PAUSE JOB of a job of one tenant", tn, "PAUSE JOB $p1", id, reasons.TypeMismatch},
		{"PAUSE JOB of a missing job of one tenant", tn, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, reasons.ObjectNotFound},
		{"KILL JOB of a missing job of no tenant", tenant.Key{}, "KILL JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, reasons.ObjectNotFound},
		{"KILL JOB of an invalid UUID", tenant.Key{}, "KILL JOB 'j'", nil, reasons.InvalidValue},
		{"a parameter that the request omits", tn, "RESUME JOB $p1", nil, reasons.InvalidRequest},
		{"a parameter that the statement does not have", tn, "RESUME JOB 'j'", id, reasons.InvalidRequest},
		{"a statement of operational control", tenant.Key{}, "PAUSE CONSUMER c", nil, reasons.InvalidRequest},
		{"START JOB", tenant.Key{}, "START JOB DELETE FROM t", nil, reasons.InvalidRequest},
	} {
		_, err := l.ControlJob(t.Context(), c.tn, fencetoken.Digest{}, c.sql, c.params, internalcap.MintLoopbackJob())
		wantReason(t, "ControlJob of "+c.name, err, c.want)
	}
	for _, c := range []struct {
		name   string
		sql    string
		params ParamMap
		want   reasons.Error
	}{
		{"ALTER CLUSTER", "ALTER CLUSTER", nil, reasons.Unimplemented},
		{"KILL QUERY with a non-UUID parameter", "KILL QUERY $p1", id, reasons.TypeMismatch},
		{"KILL QUERY with a valid UUID", "KILL QUERY '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, reasons.Error{}},
		{"PAUSE OUTBOX with a parameter that the statement does not have", "PAUSE OUTBOX", id, reasons.InvalidRequest},
		{"DROP OUTBOX with a parameter that the statement does not have", "DROP OUTBOX TO GLOBAL", id, reasons.InvalidRequest},
		{"DROP OUTBOX without the shards of a node", "DROP OUTBOX FROM GLOBAL", nil, reasons.Unimplemented},
		{"DROP OUTBOX with a parameter that the request omits", "DROP OUTBOX FROM TENANT tk_string $p1", nil, reasons.InvalidRequest},
		{"a parameter that the request omits", "KILL QUERY $p1", nil, reasons.InvalidRequest},
		{"a statement of job control", "PAUSE JOB 'j'", nil, reasons.InvalidRequest},
		{"DDL", "DROP TABLE t", nil, reasons.InvalidRequest},
	} {
		_, err := l.Control(t.Context(), c.sql, c.params, internalcap.MintLoopbackControl())
		if c.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("Control of %s = %v, want nil", c.name, err)
			}
			continue
		}
		wantReason(t, "Control of "+c.name, err, c.want)
	}
}

// EXPLAIN START JOB checks its request as START JOB does, through each RPC
// that sends EXPLAIN: a request with a tenant ID cannot send EXPLAIN START
// JOB CROSS TENANT, and the named parameters of the request must match the
// statement, before the server reports that it does not build the job.
func TestExplainStartJobChecksTheTenantAndTheParametersFirst(t *testing.T) {
	l := newEnv(t, true).start(t, clock.Real{})
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	tn, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	id := paramsOf(types.Int64Value(1))
	cases := []struct {
		name   string
		tn     tenant.Key
		sql    string
		params ParamMap
		want   reasons.Error
	}{
		{"a DELETE of one tenant", tn, "EXPLAIN START JOB DELETE FROM t WHERE id = $p1", id, reasons.Error{}},
		{"a DELETE across the tenants", tenant.Key{}, "EXPLAIN START JOB CROSS TENANT DELETE FROM t", nil, reasons.Error{}},
		{"CROSS TENANT with a tenant ID", tn, "EXPLAIN START JOB CROSS TENANT DELETE FROM t", nil, reasons.InvalidRequest},
		{"a parameter that the request omits", tn, "EXPLAIN START JOB DELETE FROM t WHERE id = $p1", nil, reasons.InvalidRequest},
		{"a parameter that the statement does not have", tn, "EXPLAIN START JOB DELETE FROM t", id, reasons.InvalidRequest},
		{"a parameter with a name that breaks the rule", tn, "EXPLAIN START JOB DELETE FROM t WHERE id = $P1", nil, reasons.InvalidValue},
	}
	for _, c := range cases {
		check := func(name string, err error) {
			if c.want == (reasons.Error{}) {
				if err != nil {
					t.Errorf("%s = %v, want nil", name, err)
				}
				return
			}
			wantReason(t, name, err, c.want)
		}
		check("Query of "+c.name, l.Query(t.Context(), c.tn, c.sql, c.params, discardRows{}))
		_, err := l.ExecuteTx(t.Context(), c.tn, []Step{{SQL: c.sql, Params: c.params}}, nil, nil)
		check("ExecuteTx of "+c.name, err)
		err = l.Transaction(t.Context(), Begin{Tenant: c.tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			_, err := it.Execute(Step{SQL: c.sql, Params: c.params})
			return Rollback, err
		})
		check("Transaction of "+c.name, err)
	}
}

// The first keywords of a START JOB statement and the tenant ID of the
// request alone decide the shard that checks it: START JOB ALTER TABLE and
// START JOB CROSS TENANT go to the Meta Shard, whose catalog the request
// reads with no catch up, a statement with a tenant ID to the shard of the
// tenant, and one without to the Global Shard.
func TestStartJobGoesToOneShardByItsFirstKeywordsAndTenant(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TABLE jt (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
	e.ddl(step("CREATE TABLE g (id INT64, PRIMARY KEY (id))"))
	e.ddl(step("CREATE QUEUE jhq (tn tk_string, id INT64) TENANT KEY (tn)"), step("CREATE TABLE jht (tn tk_string, id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO jhq (id) VALUES (id)) TENANT KEY (tn)"))
	e.ddl(step("CREATE QUEUE jgq (id INT64)"), step("CREATE TABLE jgh (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO jgq (id) VALUES (id))"))
	tnStr := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)["shard_2"][0]
	tn, err := tkString(e.query, tnStr)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name   string
		tn     tenant.Key
		sql    string
		dryRun bool
		shards []ids.ShardID
		want   reasons.Error
	}{
		{"ALTER TABLE", tenant.Key{}, "START JOB ALTER TABLE jt ADD INDEX (tn)", false, nil, reasons.Error{}},
		{"CROSS TENANT", tenant.Key{}, "START JOB CROSS TENANT DELETE FROM jt", false, []ids.ShardID{"global", "shard_1", "shard_2", "shard_3", "shard_4", "shard_5", "shard_6", "shard_7", "shard_8"}, reasons.Error{}},
		{"one tenant", tn, "START JOB DELETE FROM jht", true, []ids.ShardID{"shard_2"}, reasons.Error{}},
		{"CROSS TENANT hooked", tenant.Key{}, "START JOB CROSS TENANT DELETE FROM jht", false, []ids.ShardID{"global", "shard_1", "shard_2", "shard_3", "shard_4", "shard_5", "shard_6", "shard_7", "shard_8"}, reasons.Error{}},
		{"no tenant", tenant.Key{}, "START JOB DELETE FROM jgh", true, []ids.ShardID{shardmap.GlobalID}, reasons.Error{}},
	} {
		e.router.catchUpCalls = nil
		_, _, err := e.query.StartJob(t.Context(), StartJobRequest{Tenant: c.tn, Fence: fencetoken.Digest{}, SQL: c.sql, DryRun: c.dryRun, Cap: internalcap.MintLoopbackJob()}, nil)
		if c.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("StartJob of %s = %v, want nil", c.name, err)
			}
		} else {
			wantReason(t, "StartJob of "+c.name, err, c.want)
		}
		var got []ids.ShardID
		for _, call := range e.router.catchUpCalls {
			got = append(got, call.shardIDs...)
		}
		if !slices.Equal(got, c.shards) {
			t.Errorf("StartJob of %s caught up the catalog of the shards %v, want %v", c.name, got, c.shards)
		}
	}
}
