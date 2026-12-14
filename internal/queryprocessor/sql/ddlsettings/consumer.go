package ddlsettings

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Consumer is the settings of a Consumer that WITH (...) of CREATE CONSUMER
// and SET (...) of ALTER CONSUMER write: the settings of the deliveries,
// which a Queue has too. START AT is no setting: it is a clause of CREATE
// CONSUMER, so WITH (...) takes no start_at, as it takes no filter.
// CheckConsumer checks them.
var Consumer = Schema{
	Object:   "consumer",
	Settings: deliverySettings(),
}

// UntypedConsumer is the settings of the untyped form CREATE CONSUMER
// <consumer> ON <stream> (<setting> = <value>, ...): filter and start_at,
// which do not change after CREATE CONSUMER, and the settings of the
// deliveries of a Consumer whose Stream has events of every tenant.
// CheckUntypedConsumer checks them.
var UntypedConsumer = Schema{
	Object: "consumer",
	Settings: []Setting{
		{Name: "filter", Kind: Text, Text: catalog.CheckFilter, Default: Value{Text: "#"}},
		{Name: "start_at", Kind: Timestamp, Choices: []string{"EARLIEST", "LATEST"}, Default: Value{Enum: "LATEST"}},
		{Name: "max_inflight_per_tenant", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightPerTenantMax, Default: Value{Int: 16}},
		{Name: "ack_wait", Kind: Interval, Mutable: true, Min: catalog.ConsumerAckWaitMinMicros, Max: catalog.ConsumerAckWaitMaxMicros, Default: seconds(30)},
		{Name: "max_deliver", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxDeliverMin, Max: catalog.ConsumerMaxDeliverMax, Default: Value{Int: 20}},
		{Name: "retry_delay_min", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(1)},
		{Name: "retry_delay_max", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5 * 60)},
		{Name: "dead_letter_max_age", Kind: Interval, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxAgeMinMicros, Default: Value{Null: true}},
		{Name: "dead_letter_max_size", Kind: Size, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Null: true}},
	},
}

// seconds returns the value of an interval of n seconds.
func seconds(n int64) Value {
	i, _ := timeval.IntervalFromMicros(n * 1_000_000)
	return Value{Interval: i}
}

// CheckConsumer checks the settings list of a CREATE CONSUMER or an ALTER
// CONSUMER, as CheckQueue checks the settings of a Queue: perTenant says
// that the Consumer takes max_inflight_per_tenant, and else it takes
// max_inflight.
func CheckConsumer(op Op, list []*syntax.Setting, perTenant bool) (map[string]Value, error) {
	return checkDelivery(&Consumer, op, list, perTenant)
}

// CheckUntypedConsumer checks the settings list of the untyped form of
// CREATE CONSUMER, as UntypedConsumer.Check does. workQueue says that the
// Stream of the Consumer is a 'WORKQUEUE' Stream, whose Consumers receive
// every event that it keeps: a statement on it that writes start_at fails
// with INVALID_REQUEST.
func CheckUntypedConsumer(list []*syntax.Setting, workQueue bool) (map[string]Value, error) {
	values, err := UntypedConsumer.Check(Create, list)
	if err != nil {
		return nil, err
	}
	if workQueue && UntypedConsumer.written(list, "start_at") {
		return nil, dberr.New(reasons.InvalidRequest, "a consumer of a 'WORKQUEUE' stream receives every event that the stream keeps, and takes no setting start_at")
	}
	return values, nil
}

// CheckRetryDelays checks that retry_delay_min, minMicros, is at most
// retry_delay_max, maxMicros, in the definition of a Consumer or a Queue
// after a CREATE or an ALTER. A retry_delay_min above retry_delay_max fails
// with INVALID_VALUE.
func CheckRetryDelays(minMicros, maxMicros int64) error {
	if minMicros > maxMicros {
		//msgcheck:allow the message holds two settings of a consumer, which name no data
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the setting retry_delay_min of %s is above the setting retry_delay_max of %s", formatMicros(minMicros), formatMicros(maxMicros)))
	}
	return nil
}

// StartTime returns the time of START AT TIMESTAMP <literal> of a CREATE
// CONSUMER: e is the literal, TIMESTAMP and a string literal in the form of
// the text of a TIMESTAMP with its offset. Another expression, such as a
// parameter, fails with INVALID_REQUEST: the time is a part of the
// definition, which a statement writes as a literal, as it writes a setting.
// A text that is no such time fails with INVALID_VALUE.
func StartTime(e syntax.Expr) (timeval.Timestamp, error) {
	lit, ok := e.(*syntax.TypedLiteral)
	if !ok || lit.Type != syntax.TypeTimestamp {
		return timeval.Timestamp{}, dberr.New(reasons.InvalidRequest, "START AT TIMESTAMP takes a string literal of a time, such as TIMESTAMP '2026-04-01T00:00:00Z'")
	}
	ts, err := timeval.ParseTimestamp(lit.Text)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			return timeval.Timestamp{}, e.Within("START AT TIMESTAMP")
		}
		return timeval.Timestamp{}, err
	}
	return ts, nil
}
