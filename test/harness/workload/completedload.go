package workload

import (
	"fmt"
	"math/rand/v2"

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

// CompletedLoadStep holds one deterministic operation emitted by
// NewCompletedLoad together with its pre-send causal history metadata.
type CompletedLoadStep struct {
	Kind              CompletedOpKind
	Tag               string
	Tenant            string
	SQL               string
	CausalSettlements []history.CausalSettlement
	CausalEmits       []history.CausalEmit
}

// CompletedLoadConfig configures NewCompletedLoad with small thresholds.
type CompletedLoadConfig struct {
	Seed     uint64
	Consumer string
	Queue    string
	Schedule string
	Stream   string
	Tenants  []string
	Steps    int
}

// NewCompletedLoad generates a deterministic sequence of ALTER
// completed_max_age/completed_max_size statements, reordered
// ACK/NAK/DEFER/TERM settlements paired with EMIT / EMIT ASYNC INTO
// statements (carrying pre-send CausalSettlements and CausalEmits), and
// completed_events() reads. It adds no methods to Planner and touches neither
// load.go nor txload.go.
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
				Kind: CompletedOpAlter,
				Tag:  fmt.Sprintf("m33.completed.alter.%d", i),
				SQL:  fmt.Sprintf("ALTER %s %s SET (completed_max_age = '%s', completed_max_size = '%s')", stmtKind, target, age, sz),
			})
		case 1:
			first := nextUUID()
			second := nextUUID()
			a1 := settleActions[rng.IntN(len(settleActions))]
			a2 := settleActions[rng.IntN(len(settleActions))]
			// Include a duplicate first settlement to exercise deduplication
			// and first-settlement order in _caused_by checks.
			causal := []history.CausalSettlement{
				{EventID: first, Action: a1, Target: target, Tenant: tn},
				{EventID: second, Action: a2, Target: target, Tenant: tn},
				{EventID: first, Action: history.SettleExtend, Target: target, Tenant: tn},
			}
			emitKind := history.CausalEmitStream
			emitSQL := fmt.Sprintf("EMIT INTO %s (type, payload) VALUES ('m33', x'01')", stream)
			if rng.IntN(2) == 1 {
				emitKind = history.CausalEmitOutbox
				dst := tenants[(rng.IntN(len(tenants)))]
				emitSQL = fmt.Sprintf("EMIT ASYNC INTO %s (g, type, payload) VALUES ('%s', 'm33', x'02')", stream, dst)
			}
			out = append(out, CompletedLoadStep{
				Kind:              CompletedOpSettleAndEmit,
				Tag:               fmt.Sprintf("m33.completed.settle_emit.%d", i),
				Tenant:            tn,
				SQL:               emitSQL,
				CausalSettlements: causal,
				CausalEmits:       []history.CausalEmit{{Kind: emitKind, Target: stream, Tenant: tn}},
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
				SQL:    fmt.Sprintf("%sSELECT _event_id, _seq, _completed_at, _outcome FROM completed_events(%s) ORDER BY _completed_at ASC, _event_id ASC", prefix, target),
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
		return history.Request{
			EntryPoint: entry,
			Life:       life,
			Tenant:     tenant,
			Tag:        opt.Some(step.Tag),
			Body:       history.QueryRequest{Step: history.Step{SQL: step.SQL}},
		}
	}
	return history.Request{
		EntryPoint: entry,
		Life:       life,
		Tenant:     tenant,
		Tag:        opt.Some(step.Tag),
		Body: history.ExecuteTxRequest{
			Steps:             []history.Step{{SQL: step.SQL}},
			CausalSettlements: step.CausalSettlements,
			CausalEmits:       step.CausalEmits,
		},
	}
}
