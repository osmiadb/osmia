package ddlsettings

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Consumer is the settings of a Consumer, which CREATE CONSUMER and ALTER
// CONSUMER write. CheckConsumer checks them.
var Consumer = Schema{
	Object: "consumer",
	Settings: []Setting{
		{Name: "filter", Kind: Text, Text: catalog.CheckFilter, Default: Value{Text: "#"}},
		{Name: "start_at", Kind: Timestamp, Choices: []string{"EARLIEST", "LATEST"}, Default: Value{Enum: "LATEST"}},
		{Name: "max_inflight_per_tenant", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxInflightMin, Max: catalog.ConsumerMaxInflightPerTenantMax, Default: Value{Int: 16}},
		{Name: "ack_wait", Kind: Interval, Mutable: true, Min: catalog.ConsumerAckWaitMinMicros, Max: catalog.ConsumerAckWaitMaxMicros, Default: seconds(30)},
		{Name: "max_deliver", Kind: Integer, Mutable: true, Min: catalog.ConsumerMaxDeliverMin, Max: catalog.ConsumerMaxDeliverMax, Default: Value{Int: 20}},
		{Name: "retry_delay_min", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(1)},
		{Name: "retry_delay_max", Kind: Interval, Mutable: true, Min: catalog.ConsumerRetryDelayMinMicros, Max: catalog.ConsumerRetryDelayMaxMicros, Default: seconds(5 * 60)},
		{Name: "dead_letter_max_age", Kind: Interval, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxAgeMinMicros, Default: seconds(14 * 24 * 60 * 60)},
		{Name: "dead_letter_max_size", Kind: Size, Nullable: true, Mutable: true, Min: catalog.DeadLetterMaxSizeMinBytes, Default: Value{Size: 1 << 30}},
	},
}

// seconds returns the value of an interval of n seconds.
func seconds(n int64) Value {
	i, _ := timeval.IntervalFromMicros(n * 1_000_000)
	return Value{Interval: i}
}

// CheckConsumer checks the settings list of a CREATE CONSUMER or an ALTER
// CONSUMER, as Consumer.Check does. workQueue says that the Stream of the
// Consumer is a 'WORKQUEUE' Stream, whose Consumers receive every event
// that it keeps: a CREATE CONSUMER on it that writes start_at fails with
// INVALID_REQUEST.
func CheckConsumer(op Op, list []*syntax.Setting, workQueue bool) (map[string]Value, error) {
	values, err := Consumer.Check(op, list)
	if err != nil {
		return nil, err
	}
	if workQueue {
		for _, written := range list {
			if Consumer.lookup(written.Name).Name == "start_at" {
				return nil, dberr.New(reasons.InvalidRequest, "a consumer of a 'WORKQUEUE' stream receives every event that the stream keeps, and takes no setting start_at")
			}
		}
	}
	return values, nil
}

// CheckRetryDelays checks that retry_delay_min, minMicros, is at most
// retry_delay_max, maxMicros, in the definition of a Consumer after a
// CREATE CONSUMER or an ALTER CONSUMER. A retry_delay_min above
// retry_delay_max fails with INVALID_VALUE.
func CheckRetryDelays(minMicros, maxMicros int64) error {
	if minMicros > maxMicros {
		//msgcheck:allow the message holds two settings of a consumer, which name no data
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the setting retry_delay_min of %s is above the setting retry_delay_max of %s", formatMicros(minMicros), formatMicros(maxMicros)))
	}
	return nil
}
