//go:build !osmiatest

package adjudicator

import (
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// The release build has no defect switch, so it calls none of these
// functions. Each stands for a function of the test-only build that breaks
// a rule, and does nothing.

func (*consumerSeeker) forgetQueue(*runConsumer, *runCTenant) kvstage.Step[struct{}] {
	return kvstage.Missing[struct{}]()
}

func (*consumerSeeker) keptInProcess(*runConsumer, *runCTenant, [16]byte) kvstage.Step[bool] {
	return kvstage.Missing[bool]()
}

func (*consumerSettler) redeliverAcked(*runConsumer, *runCTenant, consumerkey.ConsumerBand, [16]byte, consumerkey.ConsumerInflight, *consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	return kvstage.Missing[struct{}]()
}

func (*scheduleDecider) skipWhenFull(ids.ObjectID, *runFiring, ScheduleFiring, ids.EpochMicros, uint64) {
}

func overdueTicks(ScheduleFiring, ids.EpochMicros, ids.EpochMicros) (times []ids.EpochMicros) {
	return nil
}

func (*scheduleDecider) blockingTick(ids.ObjectID, [16]byte, ids.StreamSeq) kvstage.Step[struct{}] {
	return kvstage.Missing[struct{}]()
}

type receiverStamps struct{}

func newReceiverStamps(opt.Val[ids.Stamp]) receiverStamps { return receiverStamps{} }

func (*receiverStamps) took(ids.Stamp) {}

func (*receiverStamps) last() opt.Val[ids.Stamp] { return opt.None[ids.Stamp]() }

func unadvancedReceiverStamp(_ []commitrequest.StreamOp, _ opt.Val[ids.Stamp], stamp ids.Stamp) ids.Stamp {
	return stamp
}
