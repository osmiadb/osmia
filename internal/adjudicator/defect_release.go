//go:build !osmiatest

package adjudicator

import "github.com/osmiadb/osmia/internal/format/keyspace"

// The release build has no defect switch, so it calls none of these
// functions. Each stands for a function of the test-only build that breaks
// a rule, and does nothing.

func (*streamRun) forgetQueue(*runConsumer, *runCTenant) bool { return false }

func (*streamRun) keptInProcess(*runConsumer, *runCTenant, [16]byte) (held, ok bool, err error) {
	return false, false, nil
}

func (*streamRun) redeliverAcked(*runConsumer, *runCTenant, keyspace.ConsumerBand, [16]byte, keyspace.ConsumerInflight, *keyspace.ConsumerInflight) {
}

func (*streamRun) skipWhenFull(uint64, *runFiring, ScheduleFiring, int64, uint64) {}

func overdueTicks(ScheduleFiring, int64, int64) (times []int64) { return nil }

func (*streamRun) blockingTick(uint64, [16]byte, uint64) bool { return false }
