package schedulecheck

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func scheduleSettings(d *catalog.Schedule, settings []*syntax.Setting) error {
	for _, st := range settings {
		lit, ok := st.Value.(*syntax.Literal)
		if !ok {
			return sqlmodel.NotRunForm("the value of the setting %s that is not a literal", st.Name.Name)
		}
		text := lit.Text.Raw()
		size := func(allowLegacyString bool) (uint64, error) {
			switch lit.Kind {
			case syntax.LiteralSize:
				return sqlmodel.ParseSizeBytes(text)
			case syntax.LiteralString:
				if allowLegacyString {
					return sizeOfText(text)
				}
			case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat,
				syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralInterval:
			}
			return 0, fmt.Errorf("the value %q is not a size literal", text)
		}
		interval := func() (timeval.Interval, error) {
			switch lit.Kind {
			case syntax.LiteralInterval:
				return timeval.ParseUnitInterval(text)
			case syntax.LiteralString:
				return timeval.ParseInterval(text)
			case syntax.LiteralInt, syntax.LiteralDecimal, syntax.LiteralFloat,
				syntax.LiteralBytes, syntax.LiteralBool, syntax.LiteralNull, syntax.LiteralSize:
			}
			return timeval.Interval{}, fmt.Errorf("the value %q is not an interval literal", text)
		}
		var err error
		switch name := st.Name.Name; name {
		case "cron":
			if lit.Kind != syntax.LiteralString {
				err = fmt.Errorf("the value %q is not a string literal", text)
			} else {
				d.Cron = text
			}
		case "time_zone":
			if lit.Kind != syntax.LiteralString {
				err = fmt.Errorf("the value %q is not a string literal", text)
			} else {
				d.TimeZone = text
			}
		case "max_bytes", "max_size":
			d.MaxSizeBytes, err = size(name == "max_size")
		case "completed_max_bytes", "completed_max_size":
			var sz uint64
			sz, err = size(name == "completed_max_size")
			if err == nil {
				d.CompletedMaxSize = opt.Some(sz)
			}
		case "ack_wait", "retry_delay_min", "retry_delay_max", "completed_max_age":
			var iv timeval.Interval
			iv, err = interval()
			if err == nil {
				switch name {
				case "ack_wait":
					d.AckWait = ids.DurationMicros(iv.Micros())
				case "retry_delay_min":
					d.RetryDelayMin = ids.DurationMicros(iv.Micros())
				case "retry_delay_max":
					d.RetryDelayMax = ids.DurationMicros(iv.Micros())
				default:
					d.CompletedMaxAge = opt.Some(ids.DurationMicros(iv.Micros()))
				}
			}
		case "max_delivering", "max_inflight", "max_deliver", "max_defer":
			if lit.Kind != syntax.LiteralInt {
				err = fmt.Errorf("the value %q is not an integer literal", text)
				break
			}
			var n uint64
			n, err = strconv.ParseUint(text, 10, 64)
			switch name {
			case "max_delivering", "max_inflight":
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
	case "B":
		return n, nil
	case "KiB":
		return n << 10, nil
	case "MiB":
		return n << 20, nil
	case "GiB":
		return n << 30, nil
	case "TiB":
		return n << 40, nil
	}
	return 0, fmt.Errorf("the unit %q", unit)
}

func defaultSchedule(id catalog.ObjectID) *catalog.Schedule {
	return &catalog.Schedule{
		ID: id, TimeZone: "UTC", MaxSizeBytes: 64 << 20,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: opt.Some[uint64](1), AckWait: workload.Micros(5 * time.Minute), MaxDeliver: 5, MaxDefer: 100,
			RetryDelayMin: workload.Micros(5 * time.Second), RetryDelayMax: workload.Micros(5 * time.Minute),
			CompletedMaxAge: opt.Some(catalog.ScheduleCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
	}
}

// CheckDefs verifies CREATE SCHEDULE, ALTER SCHEDULE, and DROP SCHEDULE
// descriptors, names, and dropped definitions written by a committed entry.
func (sc *Checker) CheckDefs(
	leaderTime time.Time,
	hasSchedule func(name string) (catalog.ObjectID, bool),
	scheduleNames map[string]catalog.ObjectID,
	schedules map[catalog.ObjectID]*catalog.Schedule,
	droppedObjects []catalog.ObjectID,
	stmts []syntax.Statement,
	add func(invariant, format string, args ...any),
) (created bool, err error) {
	at := ids.EpochMicrosOf(leaderTime)
	explained := map[catalog.ObjectID]bool{}
	names := map[string]bool{}
	for _, s := range stmts {
		switch s := s.(type) {
		case *syntax.CreateSchedule:
			name := s.Name.Name.Name
			if _, ok := hasSchedule(name); ok {
				continue
			}
			created, names[name] = true, true
			id, ok := scheduleNames[name]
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
			if got := schedules[id]; got == nil || *got != *want {
				add("TX-2", "writes the definition %+v of the Schedule %s, and its CREATE SCHEDULE gives %+v", got, name, *want)
			}
		case *syntax.AlterSchedule:
			name := s.Name.Name.Name
			id, _ := hasSchedule(name)
			old, hasOld := sc.ScheduleDef(id)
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
			if got := schedules[id]; got == nil || *got != want {
				add("TX-2", "writes the definition %+v of the Schedule %s, and its ALTER SCHEDULE gives %+v", got, name, want)
			}
		case *syntax.DropSchedule:
			id, ok := hasSchedule(s.Name.Name.Name)
			if !ok {
				continue
			}
			explained[id] = true
			if !slices.Contains(droppedObjects, id) {
				add("TX-2", "does not delete the definition of the Schedule %s of its DROP SCHEDULE", s.Name.Name.Name)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(schedules)) {
		if !explained[id] {
			add("TX-2", "writes the definition of the Schedule %d, which no statement of the batch creates or changes", id)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(scheduleNames)) {
		if !names[name] {
			add("TX-2", "gives the name %s to the Schedule %d, which no statement of the batch creates", name, scheduleNames[name])
		}
	}
	return created, nil
}
