package check

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TickTag(id string) string               { return checkcore.TickTag(id) }
func changesSchedules(e logentry.Entry) bool { return schedulecheck.ChangesSchedules(e) }

func (c *TxChecker) scheduleEnv() schedulecheck.Env {
	return schedulecheck.Env{
		History:     c.historyIndex(),
		Idem:        &c.idem,
		EventSchema: eventSchemaView{c: c},
		Streams:     &c.streams,
		Consumers:   &c.consumers,
		Findings:    &c.findings,
		Consumes:    c.consumes,
	}
}

func (b *batchRun) schedule(s syntax.Statement) error {
	exists := func(name string) bool {
		_, ok := b.m.schedules[name]
		return ok
	}
	switch s := s.(type) {
	case *syntax.CreateSchedule:
		name := s.Name.Name.Name
		if exists(name) {
			if s.IfNotExists {
				return nil
			}
			return fmt.Errorf("a Schedule has the name %s", name)
		}
		delete(b.keyDeletes, string(catalog.NameKey(catalog.PublicID, name)))
	case *syntax.DropSchedule:
		name := s.Name.Name.Name
		id, ok := b.m.schedules[name]
		if !ok {
			if s.IfExists {
				return nil
			}
			return fmt.Errorf("no Schedule has the name %s", name)
		}
		b.keyDeletes[string(catalog.NameKey(catalog.PublicID, name))] = true
		b.keyDeletes[string(catalog.DescriptorKey(id))] = true
	case *syntax.AlterSchedule:
		if !exists(s.Name.Name.Name) {
			return fmt.Errorf("no Schedule has the name %s", s.Name.Name.Name)
		}
	case *syntax.TriggerSchedule:
		if !exists(s.Name.Name.Name) {
			return fmt.Errorf("no Schedule has the name %s", s.Name.Name.Name)
		}
	}
	return nil
}

func scheduleSettings(d *catalog.Schedule, settings []*syntax.Setting) error {
	for _, st := range settings {
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return sqlmodel.NotRunForm("the value of the setting %s that is not a literal", st.Name.Name)
		}
		text := lit.Text
		var err error
		switch name := st.Name.Name; name {
		case "cron":
			d.Cron = text
		case "time_zone":
			d.TimeZone = text
		case "max_size":
			d.MaxSizeBytes, err = sizeOfText(text)
		case "ack_wait", "retry_delay_min", "retry_delay_max":
			var iv timeval.Interval
			iv, err = timeval.ParseInterval(text)
			switch name {
			case "ack_wait":
				d.AckWait = ids.DurationMicros(iv.Micros())
			case "retry_delay_min":
				d.RetryDelayMin = ids.DurationMicros(iv.Micros())
			default:
				d.RetryDelayMax = ids.DurationMicros(iv.Micros())
			}
		case "max_inflight", "max_deliver", "max_defer":
			var n uint64
			n, err = strconv.ParseUint(text, 10, 64)
			switch name {
			case "max_inflight":
				d.MaxInflight = opt.Some(n)
			case "max_deliver":
				d.MaxDeliver = n
			default:
				d.MaxDefer = n
			}
		default:
			return sqlmodel.NotRunForm("the setting %s of a Schedule", name)
		}
		if err != nil {
			return sqlmodel.NotRunForm("the value %q of the setting %s: %v", text, st.Name.Name, err)
		}
	}
	return nil
}

func sizeOfText(text string) (uint64, error) {
	num, unit, _ := strings.Cut(text, " ")
	n, err := strconv.ParseUint(num, 10, 64)
	if err != nil {
		return 0, err
	}
	switch unit {
	case "KiB":
		return n << 10, nil
	case "MiB":
		return n << 20, nil
	}
	return 0, fmt.Errorf("the unit %q", unit)
}

func defaultSchedule(id catalog.ObjectID) *catalog.Schedule {
	return &catalog.Schedule{
		ID: id, TimeZone: "UTC", MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: workload.Micros(5 * time.Minute), MaxDeliver: 5, MaxDefer: 100,
			RetryDelayMin: workload.Micros(5 * time.Second), RetryDelayMax: workload.Micros(5 * time.Minute),
		},
	}
}

func (c *TxChecker) checkScheduleDefs(lsn logentry.LSN, b *batchRun, ch *entryChanges, stmts []syntax.Statement, add func(invariant, format string, args ...any)) (created bool, err error) {
	at := ids.EpochMicrosOf(c.leaderTime[lsn])
	explained := map[catalog.ObjectID]bool{}
	names := map[string]bool{}
	for _, s := range stmts {
		switch s := s.(type) {
		case *syntax.CreateSchedule:
			name := s.Name.Name.Name
			if _, ok := b.m.schedules[name]; ok {
				continue
			}
			created, names[name] = true, true
			id, ok := ch.scheduleNames[name]
			if !ok {
				add("TX-2", "does not give the name %s to the Schedule of its CREATE SCHEDULE", name)
				continue
			}
			explained[id] = true
			want := defaultSchedule(id)
			want.Anchor = catalog.StampAt(at)
			if err := scheduleSettings(want, s.Settings); err != nil {
				return false, err
			}
			if got := ch.schedules[id]; got == nil || *got != *want {
				add("TX-2", "writes the definition %+v of the Schedule %s, and its CREATE SCHEDULE gives %+v", got, name, *want)
			}
		case *syntax.AlterSchedule:
			name := s.Name.Name.Name
			id := b.m.schedules[name]
			old, hasOld := c.schedules.ScheduleDef(id)
			if !hasOld {
				continue
			}
			explained[id] = true
			want := old
			if err := scheduleSettings(&want, s.Settings); err != nil {
				return false, err
			}
			if want.Cron != old.Cron || want.TimeZone != old.TimeZone {
				want.Anchor = catalog.StampAt(at)
			}
			if got := ch.schedules[id]; got == nil || *got != want {
				add("TX-2", "writes the definition %+v of the Schedule %s, and its ALTER SCHEDULE gives %+v", got, name, want)
			}
		case *syntax.DropSchedule:
			id, ok := b.m.schedules[s.Name.Name.Name]
			if !ok {
				continue
			}
			explained[id] = true
			if !slices.Contains(ch.droppedObjects, id) {
				add("TX-2", "does not delete the definition of the Schedule %s of its DROP SCHEDULE", s.Name.Name.Name)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(ch.schedules)) {
		if !explained[id] {
			add("TX-2", "writes the definition of the Schedule %d, which no statement of the batch creates or changes", id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.scheduleNames)) {
		if !names[name] {
			add("TX-2", "gives the name %s to the Schedule %d, which no statement of the batch creates", name, ch.scheduleNames[name])
		}
	}
	return created, nil
}

func (c *TxChecker) applySchedules(lsn logentry.LSN, i int, ch *entryChanges) error {
	return c.schedules.Apply(c.scheduleEnv(), lsn, i, schedulecheck.ApplyChanges{
		SchedState:     ch.schedState,
		ScheduleNames:  ch.scheduleNames,
		Schedules:      ch.schedules,
		DroppedObjects: ch.droppedObjects,
	})
}

func (c *TxChecker) checkScheduleEnds() {
	c.schedules.CheckEnds(c.scheduleEnv())
}
