package consumercheck

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// CheckDefs verifies CREATE CONSUMER and ALTER CONSUMER descriptors and names
// written by a committed entry against the batch's statements.
func CheckDefs(
	cc checkcore.ConsumerView,
	createdConsumers map[string]*syntax.CreateConsumer,
	alteredConsumers []*syntax.AlterConsumer,
	consumerNames map[string]catalog.ObjectID,
	consumers map[catalog.ObjectID]*catalog.Consumer,
	streamNames map[string]catalog.ObjectID,
	add func(invariant, format string, args ...any),
) {
	for _, name := range slices.Sorted(maps.Keys(consumerNames)) {
		id := consumerNames[name]
		if _, ok := createdConsumers[name]; !ok {
			add("TX-2", "changes the name of the Consumer %s, which no statement of the batch creates", name)
			continue
		}
		spec, ok := workload.ConsumerSpecOf(name)
		d := consumers[id]
		if !ok || d == nil {
			add("TX-2", "creates the Consumer %s, which the load does not have, or with no definition", name)
			continue
		}
		want := spec.Def
		want.ID, want.Stream, want.StreamSchema, want.StreamName = id, d.Stream, d.StreamSchema, spec.Stream
		if sid, ok := streamNames[spec.Stream]; ok && sid != d.Stream {
			add("TX-2", "creates the Consumer %s on the Stream %d, and its Stream %s is the Stream %d", name, d.Stream, spec.Stream, sid)
		}
		if *d != want {
			add("TX-2", "creates the Consumer %s with the definition %+v, and its statement gives %+v", name, *d, want)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(consumers)) {
		if slices.Contains(slices.Collect(maps.Values(consumerNames)), id) {
			continue
		}
		name, ok := cc.ConsumerName(ids.ObjectID(id))
		if !ok {
			name = fmt.Sprintf("%d", id)
		}
		i := slices.IndexFunc(alteredConsumers, func(a *syntax.AlterConsumer) bool { return a.Name.Name.Name == name })
		alter, ok := workload.ConsumerAlterOf(name)
		if i < 0 {
			add("TX-2", "writes the definition of the Consumer %s, which no statement of the batch changes", name)
			continue
		}
		old, hasOld := cc.ConsumerDef(ids.ObjectID(id))
		if !ok || !hasOld {
			add("TX-2", "changes the Consumer %s, which the load does not change, or which has no definition before", name)
			continue
		}
		want := old
		alter.Apply(&want)
		if *consumers[id] != want {
			add("TX-2", "changes the Consumer %s to the definition %+v, and its statement gives %+v", name, *consumers[id], want)
		}
	}
}

// AttachesConsumer reports whether d attaches a Consumer created in createdConsumers.
func AttachesConsumer(createdConsumers map[string]*syntax.CreateConsumer, d *catalog.Stream) bool {
	return slices.ContainsFunc(d.Consumers, func(a catalog.AttachedConsumer) bool {
		_, ok := createdConsumers[a.Name]
		return ok
	})
}
