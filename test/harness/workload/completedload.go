package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// CompletedOpKind classifies one generated completed_event workload operation.
type CompletedOpKind uint8

const (
	CompletedOpAlter CompletedOpKind = iota + 1
	CompletedOpSettleAndEmit
	CompletedOpRead
)

// CompletedDelivery describes one delivered event whose receipt and event ID
// are settled in a CompletedOpSettleAndEmit batch.
type CompletedDelivery struct {
	EventID string
	Receipt string
	Target  string
	Tenant  string
}

// CompletedLoadStep holds one deterministic operation emitted by
// NewCompletedLoad together with its SQL steps and pre-send causal history
// metadata.
type CompletedLoadStep struct {
	Kind              CompletedOpKind
	Tag               string
	Tenant            string
	Steps             []history.Step
	CausalSettlements []history.CausalSettlement
	CausalEmits       []history.CausalEmit
}

// CompletedLoadConfig configures NewCompletedLoad with small thresholds.
// When Deliveries is non-empty, CompletedOpSettleAndEmit draws real receipts
// and event IDs from it; otherwise deterministic placeholder receipts and
// event IDs are generated for structural, syntax, and bind validation.
type CompletedLoadConfig struct {
	Seed       uint64
	Consumer   string
	Queue      string
	Schedule   string
	Stream     string
	Tenants    []string
	Deliveries []CompletedDelivery
	Steps      int
}

// NewCompletedLoad generates a deterministic sequence of ALTER
// completed_max_age/completed_max_size statements, multi-step reordered
// ACK/NAK/DEFER/TERM settlements paired with EMIT / EMIT ASYNC INTO
// statements (carrying matching pre-send CausalSettlements and CausalEmits),
// and completed_events() reads.
func NewCompletedLoad(cfg CompletedLoadConfig) []CompletedLoadStep {
	consumer := cfg.Consumer
	if consumer == "" {
		consumer = CwFanName
	}
	queue := cfg.Queue
	if queue == "" {
		queue = "m33_q"
	}
	schedule := cfg.Schedule
	if schedule == "" {
		schedule = "m33_sched"
	}
	stream := cfg.Stream
	if stream == "" {
		stream = CwFanStream
	}
	tenants := cfg.Tenants
	if len(tenants) == 0 {
		tenants = []string{"t0", "t1"}
	}
	n := cfg.Steps
	if n <= 0 {
		n = 12
	}
	rng := rand.New(rand.NewPCG(cfg.Seed, 0x26_c0_4d))
	settleActions := []string{history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm}
	ageChoices := []string{"0 seconds", "10 seconds", "60 seconds"}
	sizeChoices := []string{"1 MiB", "2 MiB"}
	targets := []string{consumer, queue, schedule}

	pool := slices.Clone(cfg.Deliveries)
	pickDelivery := func(target, tenant string, nextUUID func() string, seq uint64) CompletedDelivery {
		for i, d := range pool {
			if d.Target == target && d.Tenant == tenant {
				pool = slices.Delete(pool, i, i+1)
				return d
			}
		}
		evID := nextUUID()
		return CompletedDelivery{
			EventID: evID,
			Receipt: fmt.Sprintf("rcpt-%s-%d", target, seq),
			Target:  target,
			Tenant:  tenant,
		}
	}

	out := make([]CompletedLoadStep, 0, n)
	var seq uint64
	nextUUID := func() string {
		seq++
		return fmt.Sprintf("019512ef-0000-7000-8000-%012x", seq)
	}
	for i := range n {
		tn := tenants[rng.IntN(len(tenants))]
		target := targets[rng.IntN(len(targets))]
		switch i % 3 {
		case 0:
			age := ageChoices[rng.IntN(len(ageChoices))]
			sz := sizeChoices[rng.IntN(len(sizeChoices))]
			stmtKind := "CONSUMER"
			switch target {
			case queue:
				stmtKind = "QUEUE"
			case schedule:
				stmtKind = "SCHEDULE"
			}
			out = append(out, CompletedLoadStep{
				Kind:  CompletedOpAlter,
				Tag:   fmt.Sprintf("m33.completed.alter.%d", i),
				Steps: []history.Step{{SQL: fmt.Sprintf("ALTER %s %s SET (completed_max_age = '%s', completed_max_size = '%s')", stmtKind, target, age, sz)}},
			})
		case 1:
			// Schedules are global and carry no tenant.
			stepTenant := tn
			if target == schedule {
				stepTenant = ""
			}
			d1 := pickDelivery(target, stepTenant, nextUUID, seq)
			d2 := pickDelivery(target, stepTenant, nextUUID, seq)
			a1 := settleActions[rng.IntN(len(settleActions))]
			a2 := settleActions[rng.IntN(len(settleActions))]
			pairs := []struct {
				d      CompletedDelivery
				action string
			}{
				{d: d1, action: a1},
				{d: d2, action: a2},
			}
			if rng.IntN(2) == 1 {
				pairs[0], pairs[1] = pairs[1], pairs[0]
			}
			steps := make([]history.Step, 0, len(pairs)+1)
			causal := make([]history.CausalSettlement, 0, len(pairs))
			for _, p := range pairs {
				sql := fmt.Sprintf("%s ON %s '%s'", strings.ToUpper(p.action), target, p.d.Receipt)
				if p.action == history.SettleDefer {
					sql += " DELAY INTERVAL '1 second'"
				}
				steps = append(steps, history.Step{SQL: sql})
				causal = append(causal, history.CausalSettlement{
					EventID: p.d.EventID,
					Action:  p.action,
					Target:  target,
					Tenant:  stepTenant,
				})
			}
			var emit history.CausalEmit
			var emitSQL string
			// Use EMIT ASYNC when targeting a global schedule so tenant-keyed
			// streams receive an explicit destination tenant.
			if stepTenant == "" || rng.IntN(2) == 1 {
				dst := tenants[rng.IntN(len(tenants))]
				emit = history.CausalEmit{Kind: history.CausalEmitOutbox, Target: stream, Tenant: dst}
				emitSQL = fmt.Sprintf("EMIT ASYNC INTO %s (g, type, payload) VALUES ('%s', 'm33', x'02')", stream, dst)
			} else {
				emit = history.CausalEmit{Kind: history.CausalEmitStream, Target: stream, Tenant: stepTenant}
				emitSQL = fmt.Sprintf("EMIT INTO %s (type, payload) VALUES ('m33', x'01')", stream)
			}
			steps = append(steps, history.Step{SQL: emitSQL})
			out = append(out, CompletedLoadStep{
				Kind:              CompletedOpSettleAndEmit,
				Tag:               fmt.Sprintf("m33.completed.settle_emit.%d", i),
				Tenant:            stepTenant,
				Steps:             steps,
				CausalSettlements: causal,
				CausalEmits:       []history.CausalEmit{emit},
			})
		case 2:
			readTenant := tn
			prefix := ""
			if target == schedule || rng.IntN(4) == 0 {
				readTenant = ""
				if target != schedule {
					prefix = "CROSS TENANT "
				}
			}
			out = append(out, CompletedLoadStep{
				Kind:   CompletedOpRead,
				Tag:    fmt.Sprintf("m33.completed.read.%d", i),
				Tenant: readTenant,
				Steps:  []history.Step{{SQL: fmt.Sprintf("%sSELECT _event_id, _seq, _completed_at, _outcome FROM completed_events(%s) ORDER BY _completed_at ASC, _event_id ASC", prefix, target)}},
			})
		}
	}
	return out
}

// CompletedStepRequest converts step into a pre-send history.Request ready for
// InvokeRequestEvent recording before RPC dispatch.
func CompletedStepRequest(entry string, life int, step CompletedLoadStep) history.Request {
	tenant := opt.None[string]()
	if step.Tenant != "" {
		tenant = opt.Some(step.Tenant)
	}
	if step.Kind == CompletedOpRead {
		var s history.Step
		if len(step.Steps) > 0 {
			s = step.Steps[0]
		}
		return history.Request{
			EntryPoint: entry,
			Life:       life,
			Tenant:     tenant,
			Tag:        opt.Some(step.Tag),
			Body:       history.QueryRequest{Step: s},
		}
	}
	return history.Request{
		EntryPoint: entry,
		Life:       life,
		Tenant:     tenant,
		Tag:        opt.Some(step.Tag),
		Body: history.ExecuteTxRequest{
			Steps:             slices.Clone(step.Steps),
			CausalSettlements: slices.Clone(step.CausalSettlements),
			CausalEmits:       slices.Clone(step.CausalEmits),
		},
	}
}
