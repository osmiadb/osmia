package ddlsettings

import (
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/tzdata"
)

// Schedule is the settings of a Schedule that WITH (...) of CREATE SCHEDULE
// and SET (...) of ALTER SCHEDULE write: the cron expression and its time
// zone, the size limit of the ticks, and the settings of the deliveries of
// a global Queue, with defaults for a periodic job. CheckSchedule checks
// them.
var Schedule = Schema{
	Object: "schedule",
	Settings: []Setting{
		{Name: "cron", Kind: Text, Mutable: true, Text: checkCron},
		{Name: "time_zone", Kind: Text, Mutable: true, Text: checkTimeZone, Default: Value{Text: "UTC"}},
		{Name: "max_size", Kind: Size, Mutable: true, Min: minMaxSize, Default: Value{Size: 64 << 20}},
		{Name: "max_inflight", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightMax, Default: Value{Int: 1}},
		{Name: "ack_wait", Kind: Interval, Mutable: true, Min: catalog.ConsumerAckWaitMinMicros, Max: catalog.ConsumerAckWaitMaxMicros, Default: seconds(5 * 60)},
		{Name: "max_deliver", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxDeliverMin, Max: catalog.ConsumerMaxDeliverMax, Default: Value{Int: 5}},
		{Name: "max_defer", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxDeferMin, Max: catalog.ConsumerMaxDeferMax, Default: Value{Int: catalog.ConsumerMaxDeferDefault}},
		{Name: "retry_delay_min", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5)},
		{Name: "retry_delay_max", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5 * 60)},
		{Name: "dead_letter_max_age", Kind: Interval, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxAgeMinMicros, Default: Value{Null: true}},
		{Name: "dead_letter_max_size", Kind: Size, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
		{Name: "completed_max_age", Kind: Interval, Mutable: true, Default: seconds(7 * 24 * 60 * 60)},
		{Name: "completed_max_size", Kind: Size, Mutable: true, Default: Value{Size: 64 << 20}},
	},
}

// CheckSchedule checks the settings list of a CREATE SCHEDULE or an ALTER
// SCHEDULE, as Schedule.Check does, with these differences:
//
//   - NULL for a setting that does not take NULL fails with INVALID_VALUE:
//     a Schedule has a limit of the size of its ticks, and a value for each
//     setting of its deliveries.
//   - A CREATE SCHEDULE that does not write cron fails with
//     INVALID_REQUEST: cron has no default.
//   - completed_max_age and completed_max_size fail with UNIMPLEMENTED, as
//     they do on a Queue, and the values do not have them.
func CheckSchedule(op Op, list []*syntax.Setting) (map[string]Value, error) {
	s := &Schedule
	for _, w := range list {
		if st := s.lookup(w.Name); st != nil && !st.Nullable && isNull(w.Value) {
			//msgcheck:allow the name of a setting names no data
			return nil, dberr.New(reasons.InvalidValue, "the setting "+st.Name+" of a schedule does not take NULL")
		}
	}
	values, err := s.Check(op, list)
	if err != nil {
		return nil, err
	}
	for _, name := range []string{"completed_max_age", "completed_max_size"} {
		if s.written(list, name) {
			//msgcheck:allow the message holds the name of a setting, which names no data
			return nil, dberr.New(reasons.Unimplemented, "this server does not keep the records of completed events, and takes no setting "+name)
		}
		delete(values, name)
	}
	if op == Create && !s.written(list, "cron") {
		return nil, dberr.New(reasons.InvalidRequest, "CREATE SCHEDULE has no setting cron; write WITH (cron = '<expression>'), such as cron = '0 9 * * *'")
	}
	return values, nil
}

// isNull reports whether e is the literal NULL.
func isNull(e syntax.Expr) bool {
	lit, ok := e.(*syntax.Literal)
	return ok && lit.Kind == syntax.LiteralNull
}

// checkCron checks the text of a cron expression. The expression does not
// depend on the time zone, which checkTimeZone checks.
func checkCron(expr string) error {
	_, err := cron.Parse(expr, "UTC")
	return err
}

// checkTimeZone checks that name is the name of a zone of the IANA Time Zone
// Database that the server has.
func checkTimeZone(name string) error {
	if _, ok := tzdata.LoadLocation(name); !ok {
		return dberr.New(reasons.InvalidValue, "the name is not a time zone of the IANA Time Zone Database that the server has; a name is case-sensitive, such as Asia/Tokyo")
	}
	return nil
}
