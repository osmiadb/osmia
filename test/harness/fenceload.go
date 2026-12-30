package harness

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// A run of the fences is a run on a server whose first life runs the setup
// of the load, then the batches of fenceSetup, and then the drive of the
// fences (fenceDrive) with a worker of other requests at the same time. The
// drive fences tenants of two tenant types that share one tenant ID, and
// goes through the paths of FENCE TENANT and UNFENCE TENANT once:
//
//   - It takes deliveries of the Consumer c_idle on a stream of Consume of
//     every tenant, and keeps them, so that the fenced tenant has events in
//     delivery. It DEFERs one delivery of the tenant with a short DELAY, so
//     that the tenant also has an event that waits for a redelivery.
//   - A Transaction of the tenant without a fence_token sends its first
//     statement, and its client then sends FENCE TENANT with SET
//     AUTO_INCREMENT and an insert into apTable, which gives the deliveries
//     of the tenant back. The Transaction then fails with TENANT_FENCED.
//   - While the tenant has the fence, the requests of the tenant without
//     the fence_token fail with TENANT_FENCED: a Query, a batch, a
//     Transaction, the lone ACK and Extend of a kept delivery, and a CROSS
//     TENANT read of apTable. A Query and a batch with the fence_token, a
//     CROSS TENANT read whose WHERE leaves the tenant out, a read with
//     EXCLUDING FENCED, the reads of system.tenant_fences and of
//     system.auto_increments, and the requests of the tenant of the other
//     type succeed, and a tenant of the same shard takes deliveries while
//     the fenced tenant has events that wait. The metric
//     osmia_fenced_tenants of each shard counts the fences that
//     system.tenant_fences shows.
//   - Two more Transactions run across a FENCE TENANT REPLACE and a FENCE
//     TENANT FORCE, and a third across UNFENCE TENANT FORCE without a
//     fence_token, which removes the fence: each fails with TENANT_FENCED.
//   - After the fence, the batch of the first fence_token goes again with
//     its idempotency key, and the server replays it, the deliveries that
//     the fence gave back and the deferred event come again, and the drive
//     ACKs them. A request with the old fence_token fails with
//     TENANT_FENCED.
//   - Then a FENCE TENANT with PURGE TENANT, SET AUTO_INCREMENT, and an
//     insert, and an UNFENCE TENANT with the fence_token, and the same on
//     the tenant of the other type with FENCE TENANT REPLACE, PURGE TENANT,
//     and a resend of that batch with its idempotency key, and a FENCE
//     TENANT with the fence_token of the fence, which keeps it.
//
// The worker of other requests writes and reads the fenced tenant without a
// fence_token, the tenant of the other type, and the other tenant of the
// shard, which also emits the events that it takes, while the drive runs.
//
// With a kill, the drive ends the server with SIGKILL right after a FENCE
// TENANT or an UNFENCE TENANT that committed, as the seed chooses. With
// cuts, the clients of the requests of the worker of other requests cut
// their connections. With a changed bit of a WAL frame, the first life
// makes no checkpoint, and the drive fences fenceTenant again and ends the
// life with SIGKILL, so that its WAL holds every frame, and the lives after
// it stop with data_corrupted until the bit is back. Each life without load that serves
// reads system.tenant_fences and the metrics of the fences, sends a request
// of the fenced tenant without a fence_token, and then UNFENCE TENANT FORCE,
// so that the reads of every table of the load read every tenant. After a
// kill right after a FENCE TENANT, the deliveries that the fence gave back
// and the deferred event then come again.

// The tenants of the run of the fences. fenceTenant is a tenant of h_tenant,
// fenceOrg the tenant of h_org with the same tenant ID, and the other
// tenant of the shard of fenceTenant is the first of fenceSiblingPrefix and
// a number on that shard (fenceSibling).
const (
	fenceTenant        = "fence-a"
	fenceOrg           = "h_org" + sqlmodel.TenantRefSep + fenceTenant
	fenceSiblingPrefix = "fence-s"
)

// fenceSibling returns the tenant of h_tenant on the shard of fenceTenant
// under layout that the run of the fences takes as the other tenant of the
// shard.
func fenceSibling(layout sqlmodel.TenantLayout) string {
	sm := shardmap.Default()
	want := sm.ShardForTenant(layout.Base(), fenceTenant)
	for k := 0; ; k++ {
		id := fmt.Sprintf("%s%d", fenceSiblingPrefix, k)
		if sm.ShardForTenant(layout.Base(), id) == want {
			return id
		}
	}
}

// The pace of the drive of the fences. fenceTakeWait is the longest time for
// which the drive waits for deliveries, fenceTraffic the most requests of
// the worker of other requests, which stops when the drive ends, and
// fenceTrafficPause the time between two of them, fenceMetricTries the most
// reads of the metrics, fenceMetricPoll apart, until they show the fences of
// the view, fenceEvents the number of the events of a batch that emits
// events of c_idle, and fenceDeferDelay the DELAY of the DEFER of a kept
// delivery, which ends after the FENCE TENANT that follows it.
const (
	fenceDeferDelay   = 500 * time.Millisecond
	fenceTakeWait     = 3 * time.Second
	fenceTraffic      = 96
	fenceTrafficPause = 3 * time.Millisecond
	fenceMetricTries  = 200
	fenceMetricPoll   = 10 * time.Millisecond
	fenceEvents       = 3
)

// streamFenceDrive is the stream of the random numbers of the drive of the
// fences.
const streamFenceDrive = workload.StreamConsumerWorkers + 3<<16

// fenceFault is the fault of a run of the fences.
type fenceFault int

const (
	// fenceNoFault injects no fault.
	fenceNoFault fenceFault = iota
	// fenceKill ends the first life with SIGKILL right after a FENCE
	// TENANT or an UNFENCE TENANT.
	fenceKill
	// fenceCut makes the clients of the refused requests cut their
	// connections.
	fenceCut
	// fenceFlip changes a bit of a committed WAL frame after the first
	// life, and back after a life that stopped on it.
	fenceFlip
)

// fenceFaultRun returns the run of the fences with the fault kind.
func fenceFaultRun(kind fenceFault) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runServerFault(ctx, root, fenceRun(s, kind, defects))
	}
}

// FenceRun is the run of the fences of the seed s with no fault, with the
// defect switches defects.
func FenceRun(ctx context.Context, root string, s Seed, defects []string) (*Result, error) {
	res, _, err := runServerFault(ctx, root, fenceRun(s, fenceNoFault, defects))
	return res, err
}

// fenceRun returns the run of the fences of the seed s with the fault kind.
func fenceRun(s Seed, kind fenceFault, defects []string) serverRun {
	rng := s.Rand(streamFenceDrive)
	d := &fenceDrive{kind: kind, rng: rng, sibling: fenceSibling(sqlmodel.DefaultTenantLayout()), killAfterUnfence: rng.IntN(2) == 0}
	lives := []serverLife{{load: true, small: true}, {small: true}}
	switch kind {
	case fenceCut:
		lives[0].cut = workload.CutInRequest
	case fenceFlip:
		corrupted := events.DataCorrupted(dberr.Msg{}).Event()
		// The first life keeps its WAL whole: it makes no checkpoint while
		// it serves, and a kill ends it.
		lives = []serverLife{{load: true}, {flip: &Flip{Seed: rng.Uint64()}, want: corrupted}, {want: corrupted, restore: true}, {small: true}}
	case fenceNoFault, fenceKill:
	}
	return serverRun{seed: s, defects: defects, includeTTL: kind == fenceCut, lives: lives, script: d.script, drive: d.run, restart: d.restart}
}

// fenceDrive is the drive of a run of the fences.
type fenceDrive struct {
	kind fenceFault
	rng  *rand.Rand
	// sibling is the other tenant of the shard of fenceTenant.
	sibling string
	// killAfterUnfence says that a kill ends the life after an UNFENCE
	// TENANT, and not after a FENCE TENANT.
	killAfterUnfence bool
	// tokens are the fence tokens of the drive, in their order of use.
	tokens []string
	// deferred is the event ID of the delivery of fenceTenant that the drive
	// DEFERs before the fence, and givenBack those of the deliveries of
	// fenceTenant that it keeps in delivery across the fence, which then
	// come again. purged says that a PURGE TENANT of fenceTenant committed,
	// after which fenceTenant has no event of c_idle.
	deferred  string
	givenBack []string
	purged    bool
	// The requests of the drive, which script plans with their markers.
	plan fencePlan
	// traffic are the requests of the worker of other requests.
	traffic []workload.TxOp
	srv     scriptServer
	client  *serverClient
	cw      *consumerWorker
}

// fencePlan holds the requests of the drive.
type fencePlan struct {
	race0, race1, race2, race3            workload.TxOp
	fence, fenceKill, unfenceKill         workload.TxOp
	refusedBatch, withToken, keyed        workload.TxOp
	refusedTx, orgWrite, siblingEmit      workload.TxOp
	fencedEmit, fencedTTL                 workload.TxOp
	purgeFence, purgeUnfence              workload.TxOp
	orgFence, orgReplace, orgKeep, orgOff workload.TxOp
	orgRefused, tenantWrite, tenantAfter  workload.TxOp
	// scheduled emits an event of fenceTenant that becomes visible in an
	// hour, whose receipt the drive extends while the tenant is fenced.
	scheduled workload.TxOp
	// lastFence fences fenceTenant at the end of a drive with a changed bit
	// of a WAL frame, so that the lives after it keep the fence.
	lastFence workload.TxOp
}

// newFenceToken returns a fence token from the random numbers of rng.
func newFenceToken(rng *rand.Rand) (string, error) {
	var b []byte
	for range 4 {
		b = binary.LittleEndian.AppendUint64(b, rng.Uint64())
	}
	return fencetoken.GenerateFenceToken(bytes.NewReader(b))
}

// script plans the requests of the drive with the markers of p, and
// returns the batches that the life with the load sends after its setup:
// rows of apTable and events of c_idle of fenceTenant and of the sibling,
// and a row of the tenant of the other type.
func (d *fenceDrive) script(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
	for range 6 {
		tok, err := newFenceToken(d.rng)
		if err != nil {
			panic(fmt.Sprintf("make a fence token: %v", err))
		}
		d.tokens = append(d.tokens, tok)
	}
	t1, t2, t3, t4, t5, t6 := d.tokens[0], d.tokens[1], d.tokens[2], d.tokens[3], d.tokens[4], d.tokens[5]
	f, org, sib := fenceTenant, fenceOrg, d.sibling
	w := p.Writer
	insert := func() history.Step {
		return history.Step{SQL: "INSERT INTO " + workload.ApTable + " (n, w) VALUES ($p1, $p2)", Params: []history.Value{history.Int64Value(workload.StartAmount), w()}}
	}
	raise := func() history.Step {
		return history.Step{SQL: "SET AUTO_INCREMENT ON " + workload.ApTable + " (id) = $p1", Params: []history.Value{history.Int64Value(p.Rules.NextRaise(d.rng))}}
	}
	read := history.Step{SQL: "SELECT id, n FROM " + workload.ApTable + " ORDER BY id"}
	batch := func(tn, tok string, steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
		op.FenceToken = tok
		return op
	}
	events := func(tn string, n int) ([]history.Step, []history.Emit) {
		m := p.Markers + 1
		evs := make([]workload.LoadEvent, n)
		for k := range evs {
			evs[k] = workload.LoadEvent{Stream: workload.CwFanStream, Typ: workload.CwJobType, Payload: []byte(workload.EventTag(m, k)), Structured: true}
		}
		return p.EmitSteps(tn, evs)
	}
	emitting := func(tn, tok string, n int) workload.TxOp {
		steps, emits := events(tn, n)
		op := batch(tn, tok, steps...)
		ex, _ := op.ExecuteTx()
		ex.Emits = emits
		op.Body = ex
		return op
	}
	// race returns a Transaction of the tenant with the fence_token tok that
	// reads apTable, and whose client sends between before it inserts a row
	// and its marker.
	race := func(kind, tok string, between workload.TxOp) workload.TxOp {
		rest := p.MarkedIn(f, []history.Step{insert()})
		op := workload.BetweenTxOp(f, []history.Step{read}, workload.NewBetweenFenceRace(kind, between), func([]history.StepResult) ([]history.Step, bool) { return slices.Clone(rest), false })
		op.FenceToken = tok
		return op
	}
	fence := func(tn, tok, how string, more ...history.Step) workload.TxOp {
		return batch(tn, tok, slices.Concat([]history.Step{{SQL: "FENCE TENANT" + how}}, more)...)
	}
	replaceParam := []history.Value{history.UUIDValue("00000000-0000-0000-0000-000000000000")}
	unfence := func(tn, tok string) workload.TxOp {
		op := batch(tn, tok)
		ex, _ := op.ExecuteTx()
		ex.Steps = append(ex.Steps, history.Step{SQL: "UNFENCE TENANT"})
		op.Body = ex
		return op
	}
	pl := &d.plan
	pl.fence = fence(f, t1, "", raise(), insert())
	pl.fenceKill = pl.fence
	pl.race0 = race("fence", "", pl.fence)
	pl.refusedBatch = batch(f, "", insert())
	pl.refusedTx = workload.InteractiveTxOp(f, read)
	pl.withToken = batch(f, t1, raise(), insert())
	pl.keyed = batch(f, t1, insert())
	keyedEx, _ := pl.keyed.ExecuteTx()
	keyedEx.Idempotency = opt.Some(workload.BatchIdempotency{Key: fmt.Sprintf("fence-key-%d", p.Markers), TTLSeconds: 0})
	pl.keyed.Body = keyedEx
	pl.orgWrite = batch(org, "")
	pl.siblingEmit = emitting(sib, "", fenceEvents)
	pl.fencedEmit = emitting(f, t1, fenceEvents)
	if d.kind == fenceCut {
		ttlSpec := workload.PlanTTLOp(workload.TTLOpFenceInsert, f, 201, "2020-01-01T00:00:00Z", "2020-01-01T00:00:00Z")
		pl.fencedTTL = batch(f, t1, history.Step{SQL: ttlSpec.SQL, Params: ttlSpec.Params})
		pl.fencedTTL.MinLatestCatalog = true
	}
	replace := fence(f, t2, " REPLACE $p1")
	replace.Steps()[0].Params = replaceParam
	pl.race1 = race("replace", t1, replace)
	pl.race2 = race("force", t2, fence(f, t3, " FORCE"))
	pl.race3 = race("unfence_force", t3, workload.ExecuteTxOp(f, history.Step{SQL: "UNFENCE TENANT FORCE"}))
	pl.tenantWrite = batch(f, "", insert())
	pl.tenantAfter = batch(f, "", insert())
	pl.orgRefused = batch(org, "")
	pl.unfenceKill = unfence(f, t4)
	pl.purgeFence = fence(f, t4, "", history.Step{SQL: "PURGE TENANT FORCE"}, raise(), insert())
	pl.purgeUnfence = pl.unfenceKill
	pl.orgFence = fence(org, t5, "")
	pl.orgReplace = fence(org, t6, " REPLACE $p1", history.Step{SQL: "PURGE TENANT"})
	pl.orgReplace.Steps()[0].Params = replaceParam
	orgRepEx, _ := pl.orgReplace.ExecuteTx()
	orgRepEx.Idempotency = opt.Some(workload.BatchIdempotency{Key: fmt.Sprintf("fence-key-%d", p.Markers), TTLSeconds: 0})
	pl.orgReplace.Body = orgRepEx
	pl.orgKeep = fence(org, t6, "")
	pl.orgOff = unfence(org, t6)
	pl.lastFence = fence(f, t5, "")
	{
		m := p.Markers + 1
		steps, emits := p.EmitSteps(f, []workload.LoadEvent{{Stream: workload.CwFanStream, Typ: workload.CwJobType, Payload: []byte(workload.EventTag(m, 0)), Structured: true, Vis: workload.Visibility{Kind: workload.VisAfter, After: time.Hour}}})
		pl.scheduled = batch(f, "", steps...)
		schedEx, _ := pl.scheduled.ExecuteTx()
		schedEx.Emits = emits
		pl.scheduled.Body = schedEx
	}
	// The worker of other requests.
	for k := range fenceTraffic {
		switch k % 6 {
		case 0:
			d.traffic = append(d.traffic, batch(f, "", insert()))
		case 1:
			d.traffic = append(d.traffic, workload.QueryStepOp(f, read))
		case 2:
			d.traffic = append(d.traffic, batch(sib, "", insert()))
		case 3:
			d.traffic = append(d.traffic, emitting(sib, "", 1))
		case 4:
			d.traffic = append(d.traffic, batch(org, ""))
		default:
			d.traffic = append(d.traffic, workload.InteractiveTxOp(f, p.MarkedIn(f, []history.Step{insert()})...))
		}
	}
	if d.kind == fenceCut {
		for k := range d.traffic {
			d.traffic[k].Body = d.traffic[k].Match(workload.TxOpBodyCases[workload.TxOpBody]{
				ExecuteTx: func(b workload.ExecuteTxBody) workload.TxOpBody {
					if d.rng.IntN(3) == 0 {
						b.Cut = opt.Some(workload.BatchCut{Delay: workload.CutDelay(d.rng)})
					}
					return b
				},
				ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) workload.TxOpBody { return b },
				Query:             func(b workload.QueryBody) workload.TxOpBody { return b },
				QueryPageWalk:     func(b workload.QueryPageWalkBody) workload.TxOpBody { return b },
				Transaction: func(b workload.TransactionBody) workload.TxOpBody {
					if d.rng.IntN(2) == 0 {
						b.Cut = opt.Some(workload.NewCutAtStep(1, d.rng.IntN(2) == 0))
					}
					return b
				},
				TransactionPageWalk: func(b workload.TransactionPageWalkBody) workload.TxOpBody { return b },
			})
		}
	}
	ops := []workload.TxOp{
		batch(f, "", insert(), insert()),
		batch(sib, "", insert()),
		batch(org, ""),
		emitting(f, "", fenceEvents),
		emitting(sib, "", fenceEvents),
	}
	if d.kind == fenceCut {
		ops = append(workload.TTLPlan(p), ops...)
	}
	return ops
}

// run runs the drive on the server srv, with the worker of other requests
// at the same time.
func (d *fenceDrive) run(ctx context.Context, srv scriptServer) error {
	d.srv = srv
	var stop atomic.Bool
	calls := testworkers.Start(2, func(part int) error {
		if part == 1 {
			return d.runTraffic(ctx, &stop)
		}
		defer stop.Store(true)
		return d.drive(ctx)
	})
	return calls.Wait()
}

// runTraffic sends the requests of the worker of other requests until stop
// is set.
func (d *fenceDrive) runTraffic(ctx context.Context, stop *atomic.Bool) error {
	for _, op := range d.traffic {
		if stop.Load() {
			return nil
		}
		op.Wait = fenceTrafficPause
		if err := sendAll(ctx, d.srv.addr, history.EntryGRPC, d.srv.auth, 0, d.srv.worker+1, []workload.TxOp{op}, d.srv.rec); err != nil {
			return err
		}
	}
	return nil
}

// send sends the request op as the driver, and returns its end.
func (d *fenceDrive) send(ctx context.Context, op workload.TxOp) (history.EndRequestEvent, error) {
	end, _, err := d.client.sendOpEnd(ctx, 0, d.srv.worker, op, "", d.srv.rec)
	return end, err
}

// query sends a Query of the tenant tn with the fence_token tok.
func (d *fenceDrive) query(ctx context.Context, tn, tok, sql string, params ...history.Value) (history.EndRequestEvent, error) {
	op := workload.QueryStepOp(tn, history.Step{SQL: sql, Params: params})
	op.FenceToken = tok
	return d.send(ctx, op)
}

// fenceIDs reads system.tenant_fences, and returns the fence ID of each
// fenced tenant, by its tenant ref.
func (d *fenceDrive) fenceIDs(ctx context.Context, client *serverClient, life int) (map[string]string, error) {
	end, _, err := client.sendOpEnd(ctx, life, d.srv.worker, workload.QueryStepOp("", history.Step{SQL: check.FenceViewSQL}), "", d.srv.rec)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	resp, ok := end.Response.Get()
	if !ok || len(resp.Results) != 1 {
		return out, nil
	}
	for _, row := range resp.Results[0].Rows {
		if len(row) != 3 || row[0].String == nil || row[1].String == nil || row[2].UUID == nil {
			continue
		}
		ref := *row[1].String
		if typ := strings.TrimPrefix(*row[0].String, "public."); typ != sqlmodel.TenantTypeName {
			ref = typ + sqlmodel.TenantRefSep + ref
		}
		out[ref] = *row[2].UUID
	}
	return out, nil
}

// checkMetrics reads the metrics of the server until osmia_fenced_tenants of
// each shard counts the fences of ids, the fences that system.tenant_fences
// showed, or the tries run out. It notes a violation of TN-4 for metrics
// that do not.
func (d *fenceDrive) checkMetrics(ctx context.Context, addr string, ids map[string]string) error {
	want := map[string]float64{}
	for ref := range ids {
		want[d.srv.layout.ShardOfTenant(shardmap.Default(), ref)]++
	}
	var last map[string]float64
	for range fenceMetricTries {
		m, err := readMetrics(ctx, addr, d.srv.auth)
		if err != nil {
			return err
		}
		last = map[string]float64{}
		for _, s := range m {
			if s.name == "osmia_fenced_tenants" && s.value != 0 {
				last[s.labels["shard_id"]] = s.value
			}
		}
		if mapsEqual(last, want) {
			d.srv.scenes[SceneFenceMetricMatched]++
			return nil
		}
		<-clock.NewTimer(clock.Real{}, fenceMetricPoll).C()
	}
	d.srv.violate(history.Violation{Check: history.CheckNameHistory, Invariant: "TN-4", Message: fmt.Sprintf("the metric osmia_fenced_tenants counts the fences %v by shard, and system.tenant_fences shows the fences %v", last, want)})
	return nil
}

// mapsEqual reports whether a and b hold the same values.
func mapsEqual(a, b map[string]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// take takes deliveries of the stream of Consume of the drive for up to
// fenceTakeWait, until want reports that it has what it waits for, and
// keeps them. It returns the deliveries that it took.
func (d *fenceDrive) take(want func(got []*osmiav1.DeliveredMessage) bool) []*osmiav1.DeliveredMessage {
	var got []*osmiav1.DeliveredMessage
	rc := clock.Real{}
	deadline := rc.MonoNow().Add(fenceTakeWait)
	for !want(got) && rc.MonoNow().Before(deadline) {
		msg, ok, ended := d.cw.conn.take()
		switch {
		case ok:
			d.cw.record(msg)
			d.cw.conn.credit(1)
			got = append(got, msg)
		case ended:
			return got
		default:
			<-clock.NewElapsedTimer(consumerPoll).C()
		}
	}
	return got
}

// of returns a function that reports whether deliveries hold one of each
// tenant of tns.
func of(tns ...string) func([]*osmiav1.DeliveredMessage) bool {
	return func(got []*osmiav1.DeliveredMessage) bool {
		for _, tn := range tns {
			if !slices.ContainsFunc(got, func(m *osmiav1.DeliveredMessage) bool { return deliveryTenant(m) == tn }) {
				return false
			}
		}
		return true
	}
}

// countOf returns the number of the deliveries of got of the tenant tn.
func countOf(got []*osmiav1.DeliveredMessage, tn string) int {
	n := 0
	for _, m := range got {
		if deliveryTenant(m) == tn {
			n++
		}
	}
	return n
}

// deferOne DEFERs the first delivery of fenceTenant of kept with the DELAY
// fenceDeferDelay, when kept has another delivery of fenceTenant that stays
// in delivery, and notes the events of both. It returns kept without the
// deferred delivery.
func (d *fenceDrive) deferOne(ctx context.Context, kept []*osmiav1.DeliveredMessage) ([]*osmiav1.DeliveredMessage, error) {
	if countOf(kept, fenceTenant) < 2 {
		return kept, nil
	}
	k := slices.IndexFunc(kept, func(m *osmiav1.DeliveredMessage) bool { return deliveryTenant(m) == fenceTenant })
	msg := kept[k]
	delay := fenceDeferDelay.Microseconds()
	if err := d.cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleDefer, DelayMicros: &delay}); err != nil {
		return nil, err
	}
	rest := slices.Delete(slices.Clone(kept), k, k+1)
	if d.cw.settled {
		d.deferred = msg.GetEventId()
	}
	for _, m := range rest {
		if deliveryTenant(m) == fenceTenant {
			d.givenBack = append(d.givenBack, m.GetEventId())
		}
	}
	return rest, nil
}

// cameBack reports whether got holds a delivery of the deferred event and
// of each event that the fence gave back, or a delivery of fenceTenant when
// the drive noted none of them.
func (d *fenceDrive) cameBack(got []*osmiav1.DeliveredMessage) bool {
	if d.deferred == "" && len(d.givenBack) == 0 {
		return of(fenceTenant)(got)
	}
	for _, id := range append([]string{d.deferred}, d.givenBack...) {
		if id != "" && !slices.ContainsFunc(got, func(m *osmiav1.DeliveredMessage) bool { return m.GetEventId() == id }) {
			return false
		}
	}
	return true
}

// purge sends the FENCE TENANT with PURGE TENANT of fenceTenant, and notes
// that fenceTenant has no event of c_idle after it.
func (d *fenceDrive) purge(ctx context.Context) error {
	end, err := d.send(ctx, d.plan.purgeFence)
	if err != nil {
		return err
	}
	if end.Outcome == history.OK {
		d.purged = true
	}
	return nil
}

// extendScheduled sends an Extend of the scheduled event of fenceTenant
// with the receipt receipt, without a fence_token, and records it as a lone
// extension.
func (d *fenceDrive) extendScheduled(ctx context.Context, receipt string) error {
	s := history.Settlement{Receipt: receipt, Action: history.SettleExtendScheduled, Target: workload.CwFanStream, Tenant: fenceTenant}
	rec := &history.SettleRecord{Invoked: d.srv.rec.position(), Actions: []history.Settlement{s}}
	sendErr := sendSettlement(ctx, d.client.db, s)
	o, reason, err := settlementOutcome(sendErr)
	if err != nil {
		return fmt.Errorf("worker %d: %s: %w", d.cw.w, s.Action, err)
	}
	rec.Outcome = o
	if sendErr != nil {
		rec.Error = sendErr.Error()
	}
	if o == history.OK {
		rec.Reasons = []string{reason}
	} else {
		rec.Reason = reason
	}
	d.srv.rec.consume(history.ConsumeRecord{Worker: d.cw.w, Life: 0, Kind: history.ConsumeSettle, Consumer: workload.CwFanStream, Settle: rec})
	return nil
}

// drive runs the requests of the drive one after the other.
func (d *fenceDrive) drive(ctx context.Context) (err error) {
	if d.client, err = newServerClient(d.srv.addr, history.EntryGRPC, d.srv.auth); err != nil {
		return err
	}
	defer d.client.close()
	d.cw = &consumerWorker{
		w: d.srv.worker + 2, consumer: workload.CwIdleName, layout: d.srv.layout, rng: rand.New(rand.NewPCG(uint64(d.kind), 1)), rec: d.srv.rec, client: d.client,
		markers: consumerMarkers + int64(len(consumerWorkerOf)+8)*consumerMarkerSpan, acked: map[string]int{}, termed: map[string]int{},
	}
	if err := d.cw.open(ctx); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, d.cw.closeConn()) }()
	f, pl := fenceTenant, &d.plan
	kept := d.take(func(got []*osmiav1.DeliveredMessage) bool {
		return of(d.sibling)(got) && countOf(got, f) >= 2
	})
	end, err := d.send(ctx, pl.scheduled)
	if err != nil {
		return err
	}
	var scheduled string
	if resp, ok := end.Response.Get(); ok && len(resp.Emits) == 1 {
		scheduled = resp.Emits[0].Receipt
	}
	if kept, err = d.deferOne(ctx, kept); err != nil {
		return err
	}
	if d.kind == fenceKill && !d.killAfterUnfence {
		end, err := d.send(ctx, pl.fenceKill)
		if err != nil {
			return err
		}
		if end.Outcome == history.OK {
			d.srv.scenes[SceneFenceKillAfterFence]++
		}
		return d.srv.kill()
	}
	if _, err := d.send(ctx, pl.race0); err != nil {
		return err
	}
	if d.kind == fenceCut {
		if _, err := d.send(ctx, pl.fencedTTL); err != nil {
			return err
		}
	}
	t1 := d.tokens[0]
	for _, msg := range kept {
		if deliveryTenant(msg) != f {
			continue
		}
		if err := d.cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}); err != nil {
			return err
		}
		if err := d.cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleExtend}); err != nil {
			return err
		}
		break
	}
	if scheduled != "" {
		if err := d.extendScheduled(ctx, scheduled); err != nil {
			return err
		}
	}
	read := "SELECT id, n FROM " + workload.ApTable + " ORDER BY id"
	sib := history.StringValue(d.sibling)
	tokQuery := func(sql string) workload.TxOp {
		op := workload.QueryStepOp(f, history.Step{SQL: sql})
		op.FenceToken = t1
		return op
	}
	tokRO := workload.ReadOnlyExecuteTxOp(f, history.Step{SQL: workload.AutoIncrementsSQL})
	tokRO.FenceToken = t1
	for _, op := range []workload.TxOp{
		workload.QueryStepOp(f, history.Step{SQL: read}),
		pl.refusedBatch, pl.refusedTx,
		tokQuery(read),
		pl.withToken, pl.keyed, pl.fencedEmit, pl.orgWrite, pl.siblingEmit,
		tokQuery(workload.AutoIncrementsSQL),
		tokRO,
		workload.QueryStepOp("", history.Step{SQL: check.FenceCrossSQL}),
		workload.QueryStepOp("", history.Step{SQL: check.FenceCrossSQL + " WHERE g = $p1", Params: []history.Value{sib}}),
		workload.QueryStepOp("", history.Step{SQL: check.FenceExcludingSQL}),
		workload.QueryStepOp("", history.Step{SQL: "CROSS TENANT " + workload.AutoIncrementsSQL}),
	} {
		if _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	// The sibling takes deliveries while the fenced tenant has events that
	// wait.
	for _, msg := range d.take(of(d.sibling)) {
		if deliveryTenant(msg) == d.sibling {
			if err := d.cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}); err != nil {
				return err
			}
		}
	}
	ids, err := d.fenceIDs(ctx, d.client, 0)
	if err != nil {
		return err
	}
	if err := d.checkMetrics(ctx, d.srv.addr, ids); err != nil {
		return err
	}
	if id, ok := ids[f]; ok {
		tx1, _ := pl.race1.Transaction()
		cont, _ := tx1.Continuation.Get()
		btw, _ := cont.Between.Get()
		btw.Ops()[0].Steps()[0].Params = []history.Value{history.UUIDValue(id)}
	}
	for _, op := range []workload.TxOp{pl.race1, pl.race2} {
		if _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	if _, err := d.query(ctx, f, t1, read); err != nil {
		return err
	}
	if _, err := d.send(ctx, pl.race3); err != nil {
		return err
	}
	again := pl.keyed
	for _, op := range []workload.TxOp{again, pl.tenantWrite} {
		if _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	if _, err := d.query(ctx, f, t1, read); err != nil {
		return err
	}
	// The deliveries that the fence gave back, and the deferred event, come
	// again.
	for _, msg := range slices.Concat(kept, d.take(d.cameBack)) {
		if err := d.cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}); err != nil {
			return err
		}
	}
	d.deferred, d.givenBack = "", nil
	if d.kind == fenceKill {
		if err := d.purge(ctx); err != nil {
			return err
		}
		end, err := d.send(ctx, pl.unfenceKill)
		if err != nil {
			return err
		}
		if end.Outcome == history.OK {
			d.srv.scenes[SceneFenceKillAfterUnfence]++
		}
		return d.srv.kill()
	}
	if err := d.purge(ctx); err != nil {
		return err
	}
	for _, op := range []workload.TxOp{pl.purgeUnfence, pl.orgFence, pl.tenantAfter} {
		if _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	if ids, err = d.fenceIDs(ctx, d.client, 0); err != nil {
		return err
	}
	if id, ok := ids[fenceOrg]; ok {
		pl.orgReplace.Steps()[0].Params = []history.Value{history.UUIDValue(id)}
	}
	for _, op := range []workload.TxOp{pl.orgReplace, pl.orgReplace, pl.orgKeep, pl.orgRefused, pl.orgOff} {
		if _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	ids, err = d.fenceIDs(ctx, d.client, 0)
	if err != nil {
		return err
	}
	if err := d.checkMetrics(ctx, d.srv.addr, ids); err != nil {
		return err
	}
	if d.kind != fenceFlip {
		return nil
	}
	if _, err := d.send(ctx, pl.lastFence); err != nil {
		return err
	}
	return d.srv.kill()
}

// restart runs at the start of a life without load that serves: it reads
// the fences that the server kept, checks the metrics of the fences
// against them, sends a request of each fenced tenant without a fence_token,
// and removes each fence with UNFENCE TENANT FORCE.
func (d *fenceDrive) restart(ctx context.Context, srv scriptServer, life int) error {
	d.srv = srv
	client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
	if err != nil {
		return err
	}
	defer client.close()
	ids, err := d.fenceIDs(ctx, client, life)
	if err != nil {
		return err
	}
	if err := d.checkMetrics(ctx, srv.addr, ids); err != nil {
		return err
	}
	if len(ids) > 0 {
		d.srv.scenes[SceneFenceKeptAcrossRestart]++
	}
	read := "SELECT id, n FROM " + workload.ApTable + " ORDER BY id"
	for _, ref := range []string{fenceTenant, fenceOrg} {
		ops := []workload.TxOp{workload.QueryStepOp(ref, history.Step{SQL: read})}
		if ref == fenceOrg {
			ops = nil
		}
		if _, ok := ids[ref]; ok {
			ops = append(ops, workload.ExecuteTxOp(ref, history.Step{SQL: "UNFENCE TENANT FORCE"}))
		}
		for _, op := range ops {
			if _, _, err := client.sendOpEnd(ctx, life, srv.worker, op, "", srv.rec); err != nil {
				return err
			}
		}
	}
	if _, ok := ids[fenceTenant]; !ok || d.purged {
		return nil
	}
	// The events that the fence gave back, and those that waited while the
	// tenant was fenced, come again after the restart and the UNFENCE TENANT
	// FORCE. After a PURGE TENANT, the tenant has no event of c_idle.
	d.client = client
	d.cw = &consumerWorker{
		w: srv.worker + 2, consumer: workload.CwIdleName, layout: srv.layout, life: life, rng: rand.New(rand.NewPCG(uint64(life), 2)), rec: srv.rec, client: client,
		markers: consumerMarkers + int64(len(consumerWorkerOf)+9)*consumerMarkerSpan, acked: map[string]int{}, termed: map[string]int{},
	}
	if err := d.cw.open(ctx); err != nil {
		return err
	}
	got := d.take(d.cameBack)
	if of(fenceTenant)(got) && d.cameBack(got) {
		srv.scenes[SceneFenceDeliveredAfterRestart]++
	}
	for _, msg := range got {
		if err := d.cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}); err != nil {
			return errors.Join(err, d.cw.closeConn())
		}
	}
	return d.cw.closeConn()
}

// The scenes of the runs of the fences that the drive counts.
// SceneFenceMetricMatched is a read of the metrics of the fences whose
// osmia_fenced_tenants of each shard counts the fences of
// system.tenant_fences, and SceneFenceKeptAcrossRestart a life after a stop
// whose server kept a fence.
// SceneFenceKillAfterFence and SceneFenceKillAfterUnfence are a kill of the
// server right after a FENCE TENANT and an UNFENCE TENANT that committed.
const (
	SceneFenceMetricMatched     = "fence_metric_matches_view"
	SceneFenceKeptAcrossRestart = "fence_kept_across_restart"
	SceneFenceKillAfterFence    = "fence_kill_after_fence"
	SceneFenceKillAfterUnfence  = "fence_kill_after_unfence"
	// SceneFenceDeliveredAfterRestart is a delivery of an event of a tenant
	// that a life before kept fenced, after the restart and UNFENCE TENANT
	// FORCE.
	SceneFenceDeliveredAfterRestart = "fence_delivered_after_restart"
)

// FenceRunSceneNames are the scenes of check.FenceSceneNames and the scenes
// of the drive that each run of the fences without a fault reaches, and
// FenceFaultSceneNames those that the runs of the fences with their faults
// reach.
var (
	FenceRunSceneNames   = slices.Concat(check.FenceSceneNames, []string{SceneFenceMetricMatched})
	FenceFaultSceneNames = slices.Concat(FenceRunSceneNames, []string{SceneFenceKeptAcrossRestart, SceneFenceKillAfterFence, SceneFenceKillAfterUnfence, SceneFenceDeliveredAfterRestart, check.SceneFenceCutWhileFenced})
)
