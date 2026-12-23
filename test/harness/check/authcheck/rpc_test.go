package authcheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

func mustValid(t *testing.T, kind dberr.ConstMsg, s string) types.ValidName {
	t.Helper()
	v, err := types.ParseName(kind, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func grantSet(reqs ...authz.RequiredPrivilege) GrantFunc {
	return func(_ []authz.RoleName, got authz.RequiredPrivilege) bool {
		for _, want := range reqs {
			if got.Privilege == want.Privilege && got.Target == want.Target {
				return true
			}
		}
		return false
	}
}

func TestCheckControl(t *testing.T) {
	pub := mustValid(t, "schema", "public")
	cons := authz.ConsumerTarget(pub, mustValid(t, "consumer", "c"))
	queue := authz.QueueTarget(pub, mustValid(t, "queue", "q"))
	sched := authz.ScheduleTarget(pub, mustValid(t, "schedule", "sc"))
	const ttID = ids.TenantTypeID(2)
	const otherTT = ids.TenantTypeID(3)
	tnA, err := tenant.Parse(ttID, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	workerRole, _ := authz.ParseRoleName("worker")

	admin := RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{authz.RoleAdmin()}}
	scopedAdmin := RPCCaller{Scope: authz.TenantScope(tnA), Roles: []authz.RoleName{authz.RoleAdmin()}}
	pauser := RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{workerRole}}
	pauseGrants := grantSet(
		authz.RequiredPrivilege{Privilege: authz.PrivPause, Target: cons},
		authz.RequiredPrivilege{Privilege: authz.PrivPause, Target: queue},
	)
	dropGrants := grantSet(
		authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(ttID)},
		authz.RequiredPrivilege{Privilege: authz.PrivPurge, Target: authz.TenantTypeTarget(ttID)},
	)
	anyOnly := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(ttID)})
	purgeOnly := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivPurge, Target: authz.TenantTypeTarget(ttID)})

	cases := []struct {
		name   string
		caller RPCCaller
		op     ControlOp
		grants GrantFunc
		want   bool
	}{
		{"admin pause consumer", admin, PauseTargetOp{Target: cons}, nil, true},
		{"scoped admin rejected on control", scopedAdmin, PauseTargetOp{Target: cons}, nil, false},
		{"pauser allowed on consumer", pauser, PauseTargetOp{Target: cons}, pauseGrants, true},
		{"pauser allowed on queue", pauser, PauseTargetOp{Target: queue}, pauseGrants, true},
		{"pauser denied on schedule", pauser, PauseTargetOp{Target: sched}, pauseGrants, false},
		{"admin pause outbox", admin, PauseOutboxOp{}, nil, true},
		{"pauser denied pause outbox", pauser, PauseOutboxOp{}, pauseGrants, false},
		{"admin resume outbox", admin, ResumeOutboxOp{}, nil, true},
		{"pauser denied resume outbox", pauser, ResumeOutboxOp{}, pauseGrants, false},
		{"admin pause background", admin, PauseBackgroundOp{}, nil, true},
		{"pauser denied pause background", pauser, PauseBackgroundOp{}, pauseGrants, false},
		{"scoped admin denied pause background", scopedAdmin, PauseBackgroundOp{}, nil, false},
		{"admin resume background", admin, ResumeBackgroundOp{}, nil, true},
		{"pauser denied resume background", pauser, ResumeBackgroundOp{}, pauseGrants, false},
		{"scoped admin denied resume background", scopedAdmin, ResumeBackgroundOp{}, nil, false},
		{"admin drop outbox global", admin, DropOutboxGlobalOp{}, nil, true},
		{"drop grants denied on global", pauser, DropOutboxGlobalOp{}, dropGrants, false},
		{"admin drop outbox tenant", admin, DropOutboxTenantOp{TenantType: ttID}, nil, true},
		{"any+purge allowed on matching tenant type", pauser, DropOutboxTenantOp{TenantType: ttID}, dropGrants, true},
		{"any only denied on drop outbox tenant", pauser, DropOutboxTenantOp{TenantType: ttID}, anyOnly, false},
		{"purge only denied on drop outbox tenant", pauser, DropOutboxTenantOp{TenantType: ttID}, purgeOnly, false},
		{"any+purge denied on other tenant type", pauser, DropOutboxTenantOp{TenantType: otherTT}, dropGrants, false},
		{"scoped admin denied on drop outbox tenant", scopedAdmin, DropOutboxTenantOp{TenantType: ttID}, dropGrants, false},
		{"zero scope denied", RPCCaller{}, PauseOutboxOp{}, nil, false},
	}
	for _, tc := range cases {
		if got := CheckControl(tc.caller, tc.op, tc.grants); got != tc.want {
			t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestCheckConsumeAndExtend(t *testing.T) {
	pub := mustValid(t, "schema", "public")
	cons := authz.ConsumerTarget(pub, mustValid(t, "consumer", "c"))
	stream := authz.StreamTarget(pub, mustValid(t, "stream", "s"))
	queue := authz.QueueTarget(pub, mustValid(t, "queue", "q"))
	sched := authz.ScheduleTarget(pub, mustValid(t, "schedule", "sc"))
	const ttID = ids.TenantTypeID(2)
	tnA, _ := tenant.Parse(ttID, "a", "tenant")
	tnB, _ := tenant.Parse(ttID, "b", "tenant")
	workerRole, _ := authz.ParseRoleName("worker")

	unbound := RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{workerRole}}
	scopedA := RPCCaller{Scope: authz.TenantScope(tnA), Roles: []authz.RoleName{workerRole}}

	consumeOnly := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivConsume, Target: cons})
	consumeAndAny := grantSet(
		authz.RequiredPrivilege{Privilege: authz.PrivConsume, Target: cons},
		authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(ttID)},
	)
	emitOnly := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivEmit, Target: stream})
	queueConsume := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivConsume, Target: queue})
	queueEmit := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivEmit, Target: queue})
	schedConsume := grantSet(authz.RequiredPrivilege{Privilege: authz.PrivConsume, Target: sched})

	// Consume checks.
	for _, tc := range []struct {
		name   string
		caller RPCCaller
		op     ConsumeOp
		grants GrantFunc
		want   bool
	}{
		{"unbound global consumer", unbound, ConsumeOp{Target: cons}, consumeOnly, true},
		{"unbound tenanted consumer omitted tenant without ANY TENANT", unbound, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID)}, consumeOnly, false},
		{"unbound tenanted consumer omitted tenant with ANY TENANT", unbound, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID)}, consumeAndAny, true},
		{"unbound single-tenant without ANY TENANT", unbound, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID), Tenant: opt.Some(tnA)}, consumeOnly, false},
		{"unbound single-tenant with ANY TENANT", unbound, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID), Tenant: opt.Some(tnA)}, consumeAndAny, true},
		{"scopedA own tenant without ANY TENANT", scopedA, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID), Tenant: opt.Some(tnA)}, consumeOnly, true},
		{"scopedA other tenant denied", scopedA, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID), Tenant: opt.Some(tnB)}, consumeAndAny, false},
		{"scopedA omitted tenant denied", scopedA, ConsumeOp{Target: cons, TargetTenantType: opt.Some(ttID)}, consumeAndAny, false},
	} {
		if got := CheckConsume(tc.caller, tc.op, tc.grants); got != tc.want {
			t.Errorf("Consume %s: got %t, want %t", tc.name, got, tc.want)
		}
	}

	// Extend checks.
	for _, tc := range []struct {
		name   string
		caller RPCCaller
		op     ExtendOp
		grants GrantFunc
		want   bool
	}{
		{"delivery consumer with CONSUME", unbound, ExtendOp{Kind: ExtendDelivery, Target: cons}, consumeOnly, true},
		{"delivery consumer without CONSUME", unbound, ExtendOp{Kind: ExtendDelivery, Target: cons}, emitOnly, false},
		{"delivery queue with CONSUME", unbound, ExtendOp{Kind: ExtendDelivery, Target: queue}, queueConsume, true},
		{"delivery queue with EMIT only", unbound, ExtendOp{Kind: ExtendDelivery, Target: queue}, queueEmit, false},
		{"delivery schedule with CONSUME", unbound, ExtendOp{Kind: ExtendDelivery, Target: sched}, schedConsume, true},
		{"scheduled stream with EMIT", unbound, ExtendOp{Kind: ExtendScheduled, Target: stream}, emitOnly, true},
		{"scheduled stream with CONSUME only", unbound, ExtendOp{Kind: ExtendScheduled, Target: stream}, consumeOnly, false},
		{"scheduled queue with EMIT", unbound, ExtendOp{Kind: ExtendScheduled, Target: queue}, queueEmit, true},
		{"scheduled queue with CONSUME only", unbound, ExtendOp{Kind: ExtendScheduled, Target: queue}, queueConsume, false},
		{"scopedA extend own delivery", scopedA, ExtendOp{Kind: ExtendDelivery, Target: cons, Tenant: opt.Some(tnA)}, consumeOnly, true},
		{"scopedA extend other tenant denied", scopedA, ExtendOp{Kind: ExtendDelivery, Target: cons, Tenant: opt.Some(tnB)}, consumeAndAny, false},
		{"scopedA extend missing tenant denied", scopedA, ExtendOp{Kind: ExtendDelivery, Target: cons}, consumeAndAny, false},
	} {
		if got := CheckExtend(tc.caller, tc.op, tc.grants); got != tc.want {
			t.Errorf("Extend %s: got %t, want %t", tc.name, got, tc.want)
		}
	}

	var findings checkcore.Findings
	VerifyRPCObservation(&findings, 1, "mismatch", true, false)
	VerifyRPCObservation(&findings, 2, "match", true, true)
	if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "authorization" {
		t.Fatalf("VerifyRPCObservation violations = %+v, want 1 authorization violation", vs)
	}
}
