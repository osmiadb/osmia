package ddlsettings

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

var consumerSettingSpecs = systemviews.ConsumersSettings[Setting]{
	MaxDeliveringPerTenant:      queueSettingSpecs.MaxDeliveringPerTenant,
	MaxDelivering:               queueSettingSpecs.MaxDelivering,
	AckWait:                     queueSettingSpecs.AckWait,
	MaxDeliver:                  queueSettingSpecs.MaxDeliver,
	MaxDefer:                    queueSettingSpecs.MaxDefer,
	RetryDelayMin:               queueSettingSpecs.RetryDelayMin,
	RetryDelayMax:               queueSettingSpecs.RetryDelayMax,
	DeadLetterMaxAge:            queueSettingSpecs.DeadLetterMaxAge,
	DeadLetterMaxBytes:          queueSettingSpecs.DeadLetterMaxBytes,
	DeadLetterMaxBytesPerTenant: queueSettingSpecs.DeadLetterMaxBytesPerTenant,
	CompletedMaxAge:             queueSettingSpecs.CompletedMaxAge,
	CompletedMaxBytes:           queueSettingSpecs.CompletedMaxBytes,
}

// Consumer is the settings of a Consumer written by CREATE CONSUMER and ALTER
// CONSUMER. START AT is a clause of CREATE CONSUMER, not a setting.
// CheckConsumer checks them.
var Consumer = Schema{
	Object: "consumer",
	Settings: []Setting{
		consumerSettingSpecs.MaxDeliveringPerTenant,
		consumerSettingSpecs.MaxDelivering,
		consumerSettingSpecs.AckWait,
		consumerSettingSpecs.MaxDeliver,
		consumerSettingSpecs.MaxDefer,
		consumerSettingSpecs.RetryDelayMin,
		consumerSettingSpecs.RetryDelayMax,
		consumerSettingSpecs.DeadLetterMaxAge,
		consumerSettingSpecs.DeadLetterMaxBytes,
		consumerSettingSpecs.DeadLetterMaxBytesPerTenant,
		consumerSettingSpecs.CompletedMaxAge,
		consumerSettingSpecs.CompletedMaxBytes,
	},
}

// seconds returns the value of an interval of n seconds.
func seconds(n int64) Value {
	i, _ := timeval.IntervalFromMicros(n * 1_000_000)
	return Value{Interval: i}
}

// CheckConsumer checks the settings list of a CREATE CONSUMER or an ALTER
// CONSUMER written in form: perTenant says that the Consumer takes
// max_delivering_per_tenant, otherwise it takes max_delivering.
func CheckConsumer(op Op, list []*syntax.Setting, form syntax.SettingsForm, perTenant bool) (map[string]Value, error) {
	return checkDelivery(&Consumer, op, list, form, perTenant)
}

// CheckRetryDelays checks that retry_delay_min, minMicros, is at most
// retry_delay_max, maxMicros, in the definition of a Consumer, Queue, or
// Schedule after a CREATE or an ALTER. A retry_delay_min above retry_delay_max
// fails with INVALID_VALUE.
func CheckRetryDelays(minMicros, maxMicros ids.DurationMicros) error {
	if minMicros > maxMicros {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the setting retry_delay_min of %s is above the setting retry_delay_max of %s", formatMicrosMsg(int64(minMicros)), formatMicrosMsg(int64(maxMicros))))
	}
	return nil
}

// StartTime returns the time of START AT TIMESTAMP <literal> of a CREATE
// CONSUMER: e is the literal, TIMESTAMP and a string literal in the form of
// the text of a TIMESTAMP with its offset. Another expression, such as a
// parameter, fails with INVALID_REQUEST. A text that is no such time fails
// with INVALID_VALUE.
func StartTime(e syntax.Expr) (timeval.Timestamp, error) {
	lit, ok := e.(*syntax.TypedLiteral)
	if !ok || lit.Type != syntax.TypeTimestamp {
		return timeval.Timestamp{}, dberr.New(reasons.InvalidRequest, "START AT TIMESTAMP takes a string literal of a time, such as TIMESTAMP '2026-04-01T00:00:00Z'")
	}
	ts, err := timeval.ParseTimestamp(lit.Text.Raw())
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			return timeval.Timestamp{}, e.Within("START AT TIMESTAMP")
		}
		return timeval.Timestamp{}, err
	}
	return ts, nil
}
