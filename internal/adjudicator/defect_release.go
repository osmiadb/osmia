//go:build !osmiatest

package adjudicator

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
)

// The release build has no defect switch, so it calls none of these
// functions. Each stands for a function of the test-only build that breaks
// a rule, and does nothing.

func (*streamRun) forgetQueue(*runConsumer, *runCTenant) bool { return false }

func (*streamRun) keptInProcess(*runConsumer, *runCTenant, [16]byte) (held, ok bool, err error) {
	return false, false, nil
}

func (*streamRun) redeliverAcked(*runConsumer, *runCTenant, consumerkey.ConsumerBand, [16]byte, consumerkey.ConsumerInflight, *consumerkey.ConsumerInflight) {
}

func (*streamRun) skipWhenFull(ids.ObjectID, *runFiring, ScheduleFiring, ids.EpochMicros, uint64) {}

func overdueTicks(ScheduleFiring, ids.EpochMicros, ids.EpochMicros) (times []ids.EpochMicros) {
	return nil
}

func (*streamRun) blockingTick(ids.ObjectID, [16]byte, uint64) bool { return false }
