package check

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const StatePaused = checkcore.StatePaused

func ConsumerRead(s syntax.Statement) (consumer string, ok bool) {
	return checkcore.ConsumerRead(s)
}

type consumerHooks struct{ c *TxChecker }

var _ consumercheck.Hooks = consumerHooks{}

func (h consumerHooks) LoadEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error) {
	return h.c.loadEmits(i, j, w, s, params)
}

func (h consumerHooks) QuietWindows() func(i int) (lo, hi logentry.LSN, ok bool) {
	return h.c.quietWindows()
}

func (h consumerHooks) CommitResults(lsn logentry.LSN, op int) (int, []history.StepResult, bool) {
	return h.c.commitResults(lsn, op)
}

func (c *TxChecker) consumerEnv() consumercheck.Env {
	return consumercheck.Env{
		History:     c.historyIndex(),
		Idem:        &c.idem,
		Model:       c.modelView(),
		EventSchema: eventSchemaView{c: c},
		Streams:     &c.streams,
		Fences:      &c.fences,
		Findings:    &c.findings,
		Consumes:    c.consumes,
		Hooks:       consumerHooks{c: c},
	}
}

func (c *TxChecker) readSettlements(consumes []history.ConsumeRecord) {
	c.streams.ReadExtends(consumes)
	c.consumers.ReadSettlements(c.historyIndex(), consumes)
}

func (c *TxChecker) applyConsumers(lsn logentry.LSN, i int, ch *entryChanges) error {
	return c.consumers.Apply(c.consumerEnv(), lsn, i, consumercheck.ApplyChanges{
		CState:        ch.cstate,
		ConsumerNames: ch.consumerNames,
		Consumers:     ch.consumers,
		StreamNames:   ch.streamNames,
		Queues:        ch.queues,
		ScheduleNames: ch.scheduleNames,
		Schedules:     ch.schedules,
	})
}

func (c *TxChecker) dlqFails(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error) {
	return c.consumers.DLQFails(c.consumerEnv(), s, params, tn)
}

func (c *TxChecker) checkConsumerEnds() {
	c.checkExtends()
	c.consumers.CheckEnds(c.consumerEnv())
}

func (c *TxChecker) checkConsumerReads() {
	c.consumers.CheckReads(c.consumerEnv())
}

func (c *TxChecker) checkConsumerDefs(b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
	for _, name := range slices.Sorted(maps.Keys(ch.consumerNames)) {
		id := ch.consumerNames[name]
		if _, ok := b.createdConsumers[name]; !ok {
			add("TX-2", "changes the name of the Consumer %s, which no statement of the batch creates", name)
			continue
		}
		spec, ok := workload.ConsumerSpecOf(name)
		d := ch.consumers[id]
		if !ok || d == nil {
			add("TX-2", "creates the Consumer %s, which the load does not have, or with no definition", name)
			continue
		}
		want := spec.Def
		want.ID, want.Stream, want.StreamSchema, want.StreamName = id, d.Stream, d.StreamSchema, spec.Stream
		if sid, ok := ch.streamNames[spec.Stream]; ok && sid != d.Stream {
			add("TX-2", "creates the Consumer %s on the Stream %d, and its Stream %s is the Stream %d", name, d.Stream, spec.Stream, sid)
		}
		if *d != want {
			add("TX-2", "creates the Consumer %s with the definition %+v, and its statement gives %+v", name, *d, want)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.consumers)) {
		if slices.Contains(slices.Collect(maps.Values(ch.consumerNames)), id) {
			continue
		}
		name, ok := c.consumers.ConsumerName(ids.ObjectID(id))
		if !ok {
			name = fmt.Sprintf("%d", id)
		}
		i := slices.IndexFunc(b.alteredConsumers, func(a *syntax.AlterConsumer) bool { return a.Name.Name.Name == name })
		alter, ok := workload.ConsumerAlterOf(name)
		if i < 0 {
			add("TX-2", "writes the definition of the Consumer %s, which no statement of the batch changes", name)
			continue
		}
		old, hasOld := c.consumers.ConsumerDef(ids.ObjectID(id))
		if !ok || !hasOld {
			add("TX-2", "changes the Consumer %s, which the load does not change, or which has no definition before", name)
			continue
		}
		want := old
		alter.Apply(&want)
		if *ch.consumers[id] != want {
			add("TX-2", "changes the Consumer %s to the definition %+v, and its statement gives %+v", name, *ch.consumers[id], want)
		}
	}
}

func attachesConsumer(b *batchRun, d *catalog.Stream) bool {
	return slices.ContainsFunc(d.Consumers, func(a catalog.AttachedConsumer) bool {
		_, ok := b.createdConsumers[a.Name]
		return ok
	})
}
