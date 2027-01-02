package workload

import "math/rand/v2"

// Stream IDs used to derive deterministic per-subsystem PRNG streams from a
// uint64 seed. Values match test/harness so existing fixed seeds remain stable.
const (
	StreamShape uint64 = iota
	StreamClock
	StreamFaults
	StreamWorker
)

const (
	StreamLongBatches uint64 = 1<<32 + iota
	StreamContention
	StreamTenants
	StreamCuts
	StreamKeys
)

const StreamSendModes uint64 = 1 << 33

const (
	StreamTypeShape uint64 = 1 << 34
	StreamTypes     uint64 = 1<<34 + 1
)

const (
	StreamExprShape uint64 = 1 << 35
	StreamExprs     uint64 = 1<<35 + 1
)

const StreamQueries uint64 = 1 << 36

const (
	StreamRuleShape uint64 = 1 << 37
	StreamRules     uint64 = 1<<37 + 1
)

const StreamPages uint64 = 1 << 38
const StreamBitmapMemProbe uint64 = 1 << 39
const StreamEvents uint64 = 1 << 40
const StreamStreamShape uint64 = 1 << 41
const StreamSkipMix uint64 = 1 << 42

const (
	StreamScheduled      uint64 = 1 << 46
	StreamScheduledShape uint64 = 1 << 47
)

const (
	StreamAlterShape uint64 = 1 << 49
	StreamAlterPlan  uint64 = 1<<49 + 1
	StreamAlters     uint64 = 1 << 50
)

const (
	StreamConsumers       uint64 = 1 << 51
	StreamConsumerShape   uint64 = 1 << 52
	StreamConsumerWorkers uint64 = 1<<52 + 1
)

const StreamRedriveProbe uint64 = 1 << 53
const StreamDynamic uint64 = 1 << 54
const StreamTenantTypes uint64 = 1 << 55

const (
	StreamAnalyticsShape uint64 = 1 << 56
	StreamColumnarPlan   uint64 = 1<<56 + 1
	StreamAnalytics      uint64 = 1 << 57
)

const StreamDMLBlindspots uint64 = 1 << 58

const (
	StreamAuth           uint64 = 1 << 59
	StreamAuthAdminToken uint64 = 1<<59 + 1
)

const StreamBackup uint64 = 1 << 60
const StreamEventLogs uint64 = 1 << 61

func seedRand(seed, stream uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, stream))
}
