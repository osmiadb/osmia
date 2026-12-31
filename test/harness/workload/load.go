package workload

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The names, the markers, and the shapes of the load that the checks read.

const (
	AltTypes = "alty"
)

const (
	AltChild = "altr"
)

const (
	AltGen = "altq"
)

const (
	AltTenantTypes = "d_alty"
)

const (
	AltTenantBitmap = TenantTablePrefix + "_altb"
)

const (
	StraddleReadOnly = "read_only"
)

const (
	StraddleDisjointWrite = "disjoint_write"
)

const (
	StraddleWriteDropped = "write_dropped"
)

const (
	StraddleReadDroppedWrite = "read_dropped_write"
)

const (
	// StraddleIndexScannedWrite scans a bitmap index and writes a column of
	// the table across DROP INDEX of the scanned index, expecting TX_CONFLICT.
	StraddleIndexScannedWrite = "index_scanned_write"
)

const (
	// StraddleUsedPartWrite uses a part of the definition of a column that
	// the change changes, and writes: the DEFAULT of a column that an
	// INSERT leaves out, the expression of a generated column of a row that
	// it writes, or the type of a column that it reads or writes.
	StraddleUsedPartWrite = "used_part_write"
)

const (
	// StraddleUnusedPartWrite uses no part that the change changes, and
	// writes. An insert that used the DEFAULT alone of a column that the
	// change drops is one too.
	StraddleUnusedPartWrite = "unused_part_write"
)

const (
	// StraddleAddColumnWrite reads the events of a Stream, and emits an
	// event without a column that ADD COLUMN added across it.
	StraddleAddColumnWrite = "add_column_write"
)

const (
	ActionPause = "PAUSE"
)

const (
	ActionResume = "RESUME"
)

// IsQueueName reports whether name is the name of a Queue of the load.
func IsQueueName(name string) bool {
	return slices.ContainsFunc(LoadQueues, func(s StreamSpec) bool { return s.Name == name && s.Queue })
}

const (
	CwTable = "cw_done"
)

const (
	CwTenantTable = "cw_tdone"
)

// ConsumerSpecOf returns the Consumer of the load with the name name.
func ConsumerSpecOf(name string) (ConsumerSpec, bool) {
	i := slices.IndexFunc(ConsumerSpecs, func(s ConsumerSpec) bool { return s.Name == name })
	if i < 0 {
		return ConsumerSpec{}, false
	}
	return ConsumerSpecs[i], true
}

// ConsumerAlterOf returns the ALTER CONSUMER of the load for consumer.
func ConsumerAlterOf(consumer string) (ConsumerAlter, bool) {
	i := slices.IndexFunc(ConsumerAlters, func(a ConsumerAlter) bool { return a.Consumer == consumer })
	if i < 0 {
		return ConsumerAlter{}, false
	}
	return ConsumerAlters[i], true
}

const (
	FloodEvents = 16
)

// ParseEffectKey returns the Consumer and the event ID of the key of a row
// of a table of the effects.
func ParseEffectKey(key string) (consumer, id string, ok bool) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return "", "", false
	}
	return parts[0], parts[1], true
}

const (
	ConsumerWindow = 4
)

const (
	ProbeExtendScheduled = "probe_extend_scheduled"
)

const (
	ProbeExtendVisibleAt = "probe_extend_visible_at_rejected"
)

const (
	GenTable = "gen"
)

// ClockJump is a jump of the clock under the leader clock: from the reading
// with the number At on, the clock is By later than before.
type ClockJump struct {
	At int
	By time.Duration
}

// ClockStepKind is a sealed planned step of a server clock fault.
type ClockStepKind interface {
	isClockStepKind()
}

// StepWall shifts the pinned wall clock W by By without moving M.
type StepWall struct{ By time.Duration }

// StepAdvance advances both W and M by By.
type StepAdvance struct{ By time.Duration }

func (StepWall) isClockStepKind()    {}
func (StepAdvance) isClockStepKind() {}

// ClockStep applies Kind once the history has at least At events.
type ClockStep struct {
	At   int
	Kind ClockStepKind
}

// ClockMoveKind is a sealed harness-recorded move of W and/or M.
type ClockMoveKind interface {
	isClockMoveKind()
}

// ClockSet pins the server wall clock W to Target without advancing M.
type ClockSet struct{ Target time.Time }

// ClockAdvance advances both W and M by By.
type ClockAdvance struct{ By time.Duration }

// ClockShift shifts a ticking real wall clock W by By without moving M.
type ClockShift struct{ By time.Duration }

func (ClockSet) isClockMoveKind()     {}
func (ClockAdvance) isClockMoveKind() {}
func (ClockShift) isClockMoveKind()   {}

// ClockMove records one harness move of a run's clock, bracketed by history
// event indices and elapsed harness monotonic time from the start of its life.
type ClockMove struct {
	Kind         ClockMoveKind
	BeforeEvents int
	AfterEvents  opt.Val[int]
	BeforeMono   time.Duration
	AfterMono    time.Duration
	WallAfter    opt.Val[time.Time]
}

// LifeEndLSNs records the highest committed LSN per shard observed at the end
// of a life.
type LifeEndLSNs struct {
	ByShard map[ids.ShardID]logentry.LSN
}

// LifeClock holds the harness-observed clock timeline of one life.
type LifeClock struct {
	Life              int
	WallStart         time.Time
	WallEnd           time.Time
	MonoElapsed       time.Duration
	UptimeFilePresent bool
	ClockPattern      bool
	// EndLSN is set when the life's WAL was scanned at shutdown and None when
	// scanning was skipped (for example, flip or want-stop lives, or a server
	// that exited before serving).
	EndLSN opt.Val[LifeEndLSNs]
	Moves  []ClockMove
}

// BootPinned reports whether lc booted directly on a pinned ClockSet move
// before any history event or monotonic time elapsed.
func (lc LifeClock) BootPinned() (time.Time, bool) {
	if len(lc.Moves) == 0 {
		return time.Time{}, false
	}
	m0 := lc.Moves[0]
	afterEv, hasAfter := m0.AfterEvents.Get()
	if m0.BeforeEvents != 0 || !hasAfter || afterEv != 0 || m0.BeforeMono != 0 || m0.AfterMono != 0 {
		return time.Time{}, false
	}
	set, isSet := m0.Kind.(ClockSet)
	if !isSet {
		return time.Time{}, false
	}
	return set.Target, true
}

// EventTiming holds the harness-observed life, elapsed monotonic time since
// life start, and wall clock time of one history event.
type EventTiming struct {
	Life int
	Mono time.Duration
	Wall time.Time
}

// LongTTL is the shortest TTL that outlasts a normal run: a normal run lasts
// seconds of wall time. In a life with one of the clock fault patterns,
// beforeExpiryOnShard treats every key as possibly expired and clockcheck
// judges second runs instead.
const LongTTL = time.Hour

// FingerprintMarker begins each idempotency_fingerprint of the load, which
// EL-1 checks: no error and no log line holds it.
const FingerprintMarker = "osmia_harness_secret_fp_el1_"

// PageTokenMarker is a distinctive opaque sentinel passed in invalid page_token
// probes to verify EL-1 (page_token values never appear in logs or errors).
const PageTokenMarker = "osmia_harness_secret_page_token_el1_marker"

// SwitchLabelMarker is a label of ORDER BY SWITCH that no branch has, which
// the label probes send to verify EL-1: no error and no log line holds it.
const SwitchLabelMarker = "osmia_harness_secret_switch_label_el1_marker"

// StepParamSentinel is a distinctive string cell/parameter marker used in
// step_params failure checks so EL-1 can detect value leakage without false
// positives on legitimate metadata.
const StepParamSentinel = "osmia_harness_secret_step_param_el1_marker"

// AssertTargetSentinel is a distinctive non-negative integer parameter target
// used in dynamic CountBound failure checks so EL-1 can detect target leakage
// without false positives on small counts or step indices.
const AssertTargetSentinel int64 = 739184625013

// The markers of the outputs of the scheduled events. A receipt and a name
// of an event are data that no error and no log line may hold (EL-1).
// MarkerReceipt is a string that a CANCEL sends in place of a receipt, and
// each name of the load begins with MarkerEventName.
const (
	MarkerReceipt   = "osmia_harness_receipt_el1_marker"
	MarkerEventName = "osmia_harness_event_name_el1_marker"
)

// CommittedReturning is the RETURNING of an EMIT of the columns that the
// commit gives the event, and of its receipt.
const CommittedReturning = "_seq, _emitted_at, _visible_at, _receipt"

// VisibleLimit is the longest time from NOW() at which VISIBLE AT and
// VISIBLE AFTER make an event visible.
const VisibleLimit = 365 * 24 * time.Hour

// Clock fault pattern jump bounds shared by serverClockPattern, limitProbes,
// and probeExtend so client-clock probes keep clear margins across every
// injected wall-clock step.
const (
	ClockPatternMinForwardDays = 2
	ClockPatternMaxForwardDays = 7
	ClockPatternMaxForward     = ClockPatternMaxForwardDays * 24 * time.Hour
	ClockPatternMaxBackward    = time.Hour
	// ClockPatternMargin exceeds ClockPatternMaxForward and
	// ClockPatternMaxBackward with headroom for clock advances, consumerJump,
	// and real elapsed test time.
	ClockPatternMargin = 30 * 24 * time.Hour
)

// Compile-time guard: ClockPatternMargin must exceed ClockPatternMaxForward.
const _ = uint(ClockPatternMargin - ClockPatternMaxForward - 1)

// KindSchedule is the kind of the target of Control of a Schedule.
const KindSchedule = "SCHEDULE"

// ScheduleStatsSQL reads the state of the firing of each Schedule, in
// ScheduleStatsColumns columns.
const (
	ScheduleStatsSQL     = "SELECT schedule_name, state, paused_at, next_at, blocked_reason, last_scheduled_at, skipped_count FROM system.schedule_stats ORDER BY schedule_name"
	ScheduleStatsColumns = 7
)

// ValueTime returns the time of the TIMESTAMP v, and false for NULL.
func ValueTime(v history.Value) (time.Time, bool) {
	if v.Timestamp == nil {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, *v.Timestamp)
	return t, err == nil
}

// StreamSpec is a Stream or a Queue of the load: its name, the shape of its
// events, the settings of its CREATE STREAM or CREATE QUEUE, and the limits
// that the settings give.
type StreamSpec struct {
	Name     string
	Shape    EventShape
	Settings string
	// Queue says that the object is a Queue, with the definition qdef, with
	// no object ID and no columns.
	Queue bool
	QDef  catalog.Queue
	// MaxSize and MaxSizePerTenant are the limits in bytes, or 0 for none,
	// and maxAge the time that the Stream keeps an event, or 0 for no limit.
	MaxSize, MaxSizePerTenant uint64
	MaxAge                    time.Duration
	DropOldest                bool
}

// EventColumns returns the type and the payload of an event of the load,
// from the bytes of its columns. An event of a Stream without columns has
// neither, and returns "" for each.
func EventColumns(data []byte) (typ, payload string, err error) {
	if len(data) == 0 {
		return "", "", nil
	}
	vals := make([]types.Value, len(EventDecodeColumns))
	if err := codec.DecodeEventColumnsInto(EventDecodeColumns, nil, data, vals); err != nil {
		return "", "", err
	}
	switch {
	case vals[0].IsNull() && vals[1].IsNull():
		return "", "", nil
	case vals[0].IsNull() || vals[1].IsNull():
		return "", "", errors.New("the event has a type and no payload, or a payload and no type")
	}
	return vals[0].AsString(), vals[1].AsBytes(), nil
}

const (
	GlobalKeepStream = "ev_gkeep"
)

// IsStreamName reports whether name is a Stream or Queue name of the load.
func IsStreamName(name string) bool { return strings.HasPrefix(name, streamPrefix) }

// StreamSpecOf returns the Stream or Queue spec named name.
func StreamSpecOf(name string) (StreamSpec, bool) {
	if name == CrashStream {
		return CrashStreamSpec, true
	}
	if name == DMLJobDeleteStream {
		return DMLJobDeleteStreamSpec, true
	}
	all := slices.Concat(LoadStreams, ConsumerStreams, OtherStreams, LoadQueues, TypeProbeObjects, OutboxStreams, TTLStreams)
	if i := slices.IndexFunc(all, func(s StreamSpec) bool { return s.Name == name }); i >= 0 {
		return all[i], true
	}
	return StreamSpec{}, false
}

// TagHeader is the header that holds the tag of an event of a Stream
// without columns.
const TagHeader = "tag"

// KeepStream is the Stream of the load that keeps its events: no limit of it
// is within the reach of the load, and it has no max_age.
const KeepStream = "ev_keep"

const (
	NpTable = "np"
)

const (
	NcTable = "nc"
)

const (
	ApTable = "ap"
)

const (
	AcTable = "ac"
)

const (
	EmTable = "em"
)

const (
	BmTable = "bm"
)

const (
	TbmTable = "tn_bm"
)

const (
	CpTable = "cp"
)

const (
	CcTable = "cc"
)

const (
	CcPKTable = "cc_pk"
)

const (
	ShCfgTable = "sh_cfg"
)

// The forms of the reads of the tables of the rules whose scenes the
// harness counts. PathsAndChildren follows a link two steps and reads the
// children of each row with ARRAY(<query>).
const PathsAndChildren = "SELECT e.id, e.m, e.ml.w, e.ml.ml.id, ARRAY(SELECT r.id FROM " + EmTable + " AS r WHERE r.m = e.id AND r.g = e.g ORDER BY id) AS rs FROM " + EmTable + " AS e"

const (
	MarkerTable = "marker"
)

const (
	TenantMarkerTable = "tn_marker"
)

// TenantTablePrefix begins the names of the tables of the data with a tenant
// column, and no other name of a table of the load.
const TenantTablePrefix = "tn"

// IsTenantTable reports whether the table name of the load has a tenant
// column.
func IsTenantTable(name string) bool {
	return strings.HasPrefix(name, TenantTablePrefix) || slices.Contains(RuleTenantTables, name)
}

// WriterMarker returns the marker of the batch that wrote the value w of the
// column w, which writer returned. ok is false for another value.
func WriterMarker(w string) (int64, bool) {
	text, ok := strings.CutPrefix(w, "m")
	if !ok {
		return 0, false
	}
	text, _, _ = strings.Cut(text, ".")
	m, err := strconv.ParseInt(text, 10, 64)
	return m, err == nil
}

// ParseDDLMarker returns the marker of the idempotency key key when it has
// ddlMarkerPrefix.
func ParseDDLMarker(key string) (int64, bool) {
	rest, ok := strings.CutPrefix(key, DdlMarkerPrefix)
	if !ok {
		return 0, false
	}
	m, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || m <= 0 {
		return 0, false
	}
	return m, true
}

// TenantMarkerTables returns the tables of the markers of the batches with a
// tenant, of each tenant type of TenantTypes.
func TenantMarkerTables() []string {
	out := make([]string, 0, len(sqlmodel.TenantTypes))
	for _, tt := range sqlmodel.TenantTypes {
		out = append(out, TenantMarkerTableOf(tt.Name+sqlmodel.TenantRefSep))
	}
	return out
}

// IsMarkerTable reports whether name is MarkerTable or a table of
// TenantMarkerTables.
func IsMarkerTable(name string) bool {
	return name == MarkerTable || slices.Contains(TenantMarkerTables(), name)
}

// IsMarkerInsert reports whether the statement sql inserts a marker.
func IsMarkerInsert(sql string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	ins, ok := p.Statement.(*syntax.Insert)
	return ok && ins.Table != nil && IsMarkerTable(ins.Table.Name.Name)
}

// CodeInternal is the code of an error of a defect in the DB.
var CodeInternal = connect.CodeInternal.String()

// HasPagedStep reports whether any step in steps has pagination enabled.
func HasPagedStep(steps []history.Step) bool {
	for _, s := range steps {
		if s.PageSize > 0 {
			return true
		}
	}
	return false
}

// The kinds of the Transactions whose client sends a batch of the same
// worker after their first statement, on optTable. The rows of each such
// Transaction are its own: no other request writes them.
//
//   - ForcedOptionalOmitted reads a range of its keys with an OPTIONAL term
//     on the indexed column n that the request leaves out. The batch then
//     changes n and b of another of its rows, outside the range. The
//     Transaction commits: the term that the request left out reads no
//     index, and records no read.
//   - ForcedOptionalActive reads the rows whose n has a value, with an
//     OPTIONAL term that the request gives. The batch then gives that value
//     to n of another of its rows. The Transaction fails with TX_CONFLICT:
//     the row would be in its read, in the commit order.
//
// Both then update the row that they read, and insert their marker.
const (
	ForcedOptionalOmitted = "optional_omitted"
	ForcedOptionalActive  = "optional_active"
)

// LifeEnds is what the lives of a run on a server did that its checks need:
// the lives that a kill ended, and the jumps of the clock back that the
// lives made.
type LifeEnds struct {
	Killed []int
	Back   []ClockJump
	// Starts holds the time at which each life stopped the clock of the
	// operating system, as the server reads it, before the server opened
	// its storage, or the zero time for a life that did not.
	Starts []time.Time
	// WallClockMovedFromLife is the earliest life index in which a life
	// moved the wall clock alone without advancing the monotonic clock.
	WallClockMovedFromLife opt.Val[int]
	// WallClockBackLives marks each life index in which the wall clock
	// stepped backward.
	WallClockBackLives map[int]bool
	// ClockPatternLives marks each life index running one of the four clock
	// fault patterns.
	ClockPatternLives map[int]bool
	// Lives holds the harness-observed clock timeline of each life.
	Lives []LifeClock
	// Events holds per-history-event timing indexed by history.Event.Index.
	Events []EventTiming
}

const (
	KtShx = "kt_shx"
)

// The kinds of Request.Forced of the load of the tenant types: the batch
// without a tenant writes a row of ktGlob, or of ktShx, after the first
// statement of the Transaction: before its first read of ktShx, or between
// its two reads of ktShx.
const (
	ForcedGlobalBeforeRead  = "global_before_shared_read"
	ForcedGlobalBetweenRead = "global_between_shared_reads"
	ForcedSharedBeforeRead  = "shared_before_shared_read"
	ForcedSharedBetweenRead = "shared_between_shared_reads"
)

const (
	ConsumeRefusal = "refusal"
)

// The paths of the scan of unsettled_events().
const (
	PathOrderingKey   = "ORDERING_KEY"
	PathDeliveryState = "DELIVERY_STATE"
	PathEventSeq      = "EVENT_SEQ"
)

// The states of an unsettled event.
const (
	StatePending      = "PENDING"
	StateInflight     = "INFLIGHT"
	StateRetryWaiting = "RETRY_WAITING"
	StateDeferred     = "DEFERRED"
)

// UnsettledTarget is a Consumer or a Queue whose unsettled events the probes
// read: its name, the tenant type of its events, or "" for a target
// without TENANT KEY, whether it is a Queue, and the table of the link el
// of its events and the key of that table, or "" for no link. Each table of
// a link has the column w. A Queue has the limits of its events in process,
// of its deliveries, and of its DEFERs, which no ALTER changes.
type UnsettledTarget struct {
	Name, TenantType string
	Queue            bool
	LinkTable        string
	LinkKey          string
	MaxInflight      uint64
	MaxDeliver       uint64
	MaxDefer         uint64
	// View names the system views of its kind: consumer or queue.
	View string
}

// UnsettledTargetOf returns the target of the probes with the name name.
func UnsettledTargetOf(name string) (UnsettledTarget, bool) {
	i := slices.IndexFunc(ReconcileTargets, func(t UnsettledTarget) bool { return t.Name == name })
	if i < 0 {
		return UnsettledTarget{}, false
	}
	return ReconcileTargets[i], true
}

// RefusalSceneNames are the requests of the probes of the refusals, each a
// scene when the server answered as the request says.
var RefusalSceneNames = []string{
	RefusalUnsettledInBatch, RefusalUnsettledInTransaction, RefusalBareQueue, RefusalBareConsumer, RefusalExtendWrongKind,
	RefusalDropStreamType, RefusalDropQueueType, RefusalEmitNotNull, RefusalEmitCheck, RefusalEmitTenant, RefusalEmitVisible,
	RefusalDLQNotNull, RefusalDLQCheck, RefusalDLQTenant, RefusalDLQReason,
	RefusalExtendStale, RefusalExtendTenant, RefusalExtendTarget,
}

// RefusalInvariant is the invariant that a request of the probes checks
// when the server does not answer as it says.
var RefusalInvariant = map[string]string{
	RefusalUnsettledInBatch: "TX-3", RefusalUnsettledInTransaction: "TX-3", RefusalBareQueue: "TX-3", RefusalBareConsumer: "TX-3",
	RefusalExtendWrongKind: "EV-4", RefusalDropStreamType: "TX-5", RefusalDropQueueType: "TX-5",
	RefusalEmitNotNull: "TX-5", RefusalEmitCheck: "TX-5", RefusalEmitTenant: "TN-1", RefusalEmitVisible: "EV-5",
	RefusalDLQNotNull: "TX-5", RefusalDLQCheck: "TX-5", RefusalDLQTenant: "TN-1", RefusalDLQReason: "TX-5",
	RefusalExtendStale: "EV-4", RefusalExtendTenant: "TN-1", RefusalExtendTarget: "EV-4",
	RefusalScheduleEmit: "CR-1", RefusalScheduleCancel: "CR-1", RefusalScheduleRead: "TX-3",
	RefusalScheduleTriggerTenant: "TN-1", RefusalScheduleTriggerNull: "CR-1",
	RefusalEmitAsyncVisible: "EV-11", RefusalEmitAsyncReceipt: "EV-11", RefusalEmitAsyncTenantKey: "TN-1",
	RefusalPurgePending: "TN-2", RefusalPurgeDLQ: "TN-2", RefusalPurgeScheduled: "TN-2", RefusalPurgeOutbox: "TN-2",
}

// The SQL of the reads of the state of a Consumer and of a Queue.
const (
	ConsumerStatsSQL = "SELECT state, paused_at FROM system.consumer_stats WHERE consumer_name = '"
	QueueStatsSQL    = "SELECT state, paused_at FROM system.queue_stats WHERE queue_name = '"
)

// ConsumerStreams are the Streams of the Consumers: the Stream of c_work,
// the Stream of c_fan and c_idle, and the Stream that the workers of the
// Consumers emit to when they settle an event. Their limits are out of the
// reach of the load. The Stream of c_work has the columns of baseShape
// alone: the load of the compaction of the Stream Store fills its segments
// with events of a size (newCrashTxLoad).
var ConsumerStreams = []StreamSpec{
	{Name: "ev_cw", Shape: baseShape, Settings: "max_bytes = 16MiB", MaxSize: 16 << 20},
	{Name: "ev_cl", Shape: TypedShape, Settings: "max_bytes = 16MiB", MaxSize: 16 << 20},
	{Name: "ev_out", Shape: TypedShape, Settings: "max_bytes = 16MiB", MaxSize: 16 << 20},
}

// LoadQueues are the Queues of the load, and the Stream of the probes.
var LoadQueues = []StreamSpec{
	{Name: QueueName, Shape: TypedShape, Queue: true, Settings: "max_bytes = 16MiB, max_delivering_per_tenant = 3, " + queueSettings, MaxSize: 16 << 20, QDef: queueDef(3, 0, 16<<20)},
	{Name: GqueueName, Shape: globalShape, Queue: true, Settings: "max_bytes = 16MiB, max_delivering = 4, " + queueSettings, MaxSize: 16 << 20, QDef: queueDef(0, 4, 16<<20)},
	{Name: OrgQueueName, Shape: orgShape, Queue: true, Settings: "max_delivering_per_tenant = 2, " + queueSettings, QDef: queueDef(2, 0, 0)},
	{
		Name: CapQueue, Shape: TypedShape, Queue: true, Settings: "max_bytes = 1536KiB, max_bytes_per_tenant = 1MiB, max_delivering_per_tenant = 2, " + strings.Replace(queueSettings, "ack_wait = 1s", "ack_wait = 30s", 1),
		MaxSize: 1536 << 10, MaxSizePerTenant: 1 << 20,
		QDef: func() catalog.Queue {
			q := queueDef(2, 0, 1536<<10)
			q.MaxSizePerTenant, q.AckWait = opt.Some[uint64](1<<20), Micros(30*time.Second)
			return q
		}(),
	},
	{Name: CapStream, Shape: TypedShape, Settings: "max_bytes = 1536KiB, max_bytes_per_tenant = 1MiB", MaxSize: 1536 << 10, MaxSizePerTenant: 1 << 20},
}

// ConsumerSpec is a Consumer of the load: its name, its Stream, the START AT
// and the settings of its CREATE CONSUMER, and the definition that they
// give, with no object IDs.
type ConsumerSpec struct {
	Name, Stream, Start, Settings string
	Def                           catalog.Consumer
}

// ConsumerSpecs are the Consumers of the load. c_work takes every event of
// its Stream, two at a time for each tenant, and its DLQ keeps an event for
// a second. A server makes it deliver after its first pass over the times
// of its Consumers, up to a second after its start. c_fan takes the events
// of its Stream that become visible after its creation, at once, and its
// DLQ keeps 1 MiB of events of each tenant, and 2 MiB of the shard, so that
// the limit of a tenant alone deletes the events of the tenant. c_idle
// takes them too, and no worker attaches to it, so its events wait for
// their deliveries for the whole run.
var ConsumerSpecs = []ConsumerSpec{
	{
		Name: CwWorkName, Stream: CwWorkStream, Start: " START AT EARLIEST",
		Settings: "max_delivering_per_tenant = 2, ack_wait = 1s, max_deliver = 3, retry_delay_min = 5ms, retry_delay_max = 20ms, dead_letter_max_age = 1s, dead_letter_max_bytes = 1MiB",
		Def: catalog.Consumer{
			Start: catalog.StartEarliest{},
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait: Micros(time.Second), MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault,
				RetryDelayMin: Micros(5 * time.Millisecond), RetryDelayMax: Micros(20 * time.Millisecond),
				DeadLetterMaxAge: opt.Some(Micros(time.Second)), DeadLetterMaxSize: opt.Some[uint64](1 << 20), CompletedMaxAge: opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](2)},
		},
	},
	{
		Name: CwFanName, Stream: CwFanStream,
		Settings: "max_delivering_per_tenant = 6, ack_wait = 1s, max_deliver = 2, retry_delay_min = 5ms, retry_delay_max = 20ms, dead_letter_max_bytes = 2MiB, dead_letter_max_bytes_per_tenant = 1MiB",
		Def: catalog.Consumer{
			Start: catalog.StartLatest{},
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait: Micros(time.Second), MaxDeliver: 2, MaxDefer: catalog.ConsumerMaxDeferDefault,
				RetryDelayMin: Micros(5 * time.Millisecond), RetryDelayMax: Micros(20 * time.Millisecond),
				DeadLetterMaxSize: opt.Some[uint64](2 << 20), CompletedMaxAge: opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](6), DeadLetterMaxSizePerTenant: opt.Some[uint64](1 << 20)},
		},
	},
	{
		Name: CwIdleName, Stream: CwFanStream,
		Def: catalog.Consumer{
			Start: catalog.StartLatest{},
			DeliveryPolicy: catalog.DeliveryPolicy{
				AckWait: Micros(30 * time.Second), MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
				RetryDelayMin: Micros(time.Second), RetryDelayMax: Micros(5 * time.Minute), CompletedMaxAge: opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
			},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
		},
	},
}

// Micros returns d in microseconds.
func Micros(d time.Duration) ids.DurationMicros { return ids.DurationMicrosOf(d) }

// ConsumerAlter is an ALTER CONSUMER of the load: its statement, and the
// change that it makes to the definition of the Consumer.
type ConsumerAlter struct {
	Consumer, SQL string
	Apply         func(*catalog.Consumer)
}

// ConsumerAlters are the ALTER CONSUMER statements of the load. A load has
// one of them.
var ConsumerAlters = []ConsumerAlter{
	{Consumer: CwFanName, SQL: "ALTER CONSUMER " + CwFanName + " SET max_delivering_per_tenant = 7, ack_wait = 2s", Apply: func(c *catalog.Consumer) {
		c.MaxInflightPerTenant, c.AckWait = opt.Some[uint64](7), Micros(2*time.Second)
	}},
	{Consumer: CwWorkName, SQL: "ALTER CONSUMER " + CwWorkName + " SET max_deliver = 4, max_delivering_per_tenant = 3", Apply: func(c *catalog.Consumer) {
		c.MaxDeliver, c.MaxInflightPerTenant = 4, opt.Some[uint64](3)
	}},
}

// The refusals of the requests that a Schedule does not take, each a
// scene when the server answered with its reason.
const (
	RefusalScheduleEmit          = "refused_emit_into_schedule"
	RefusalScheduleCancel        = "refused_cancel_on_schedule"
	RefusalScheduleRead          = "refused_bare_from_schedule"
	RefusalScheduleTriggerTenant = "refused_trigger_schedule_with_tenant"
	RefusalScheduleTriggerNull   = "refused_trigger_schedule_at_null"
)

// EventShape is the columns of the events of a Stream or a Queue of the
// load: the text of its column definitions after its name, with TENANT KEY,
// or "" for none, the names of its columns, and the tenant type of its
// TENANT KEY, or "" for none.
type EventShape struct {
	Cols       string
	Names      []string
	TenantType string
}

// EventDecodeColumns are the columns type and payload of the event shapes,
// with the column IDs that CREATE STREAM gives them.
func mustColumn(id catalog.ColumnID, name string, typ types.Type) catalog.Column {
	vn, err := types.ParseName("column", name)
	if err != nil {
		panic(err)
	}
	return catalog.NewColumn(id, vn, typ)
}

var EventDecodeColumns = []catalog.Column{
	mustColumn(2, "type", types.Of(types.String)),
	mustColumn(3, "payload", types.Of(types.Bytes)),
}

// LoadStreams are the Streams of the load of h_tenant. A name of a Stream or
// a Queue of the load, and no name of a table, begins with streamPrefix.
var LoadStreams = []StreamSpec{
	{
		Name: "ev_reject", Shape: TypedShape,
		Settings: "max_bytes = 1MiB, on_full = 'REJECT'",
		MaxSize:  1 << 20,
	},
	{
		Name: "ev_quota", Shape: TypedShape,
		Settings:         "max_bytes = 4MiB, max_bytes_per_tenant = 1MiB",
		MaxSize:          4 << 20,
		MaxSizePerTenant: 1 << 20,
	},
	{
		Name: "ev_drop", Shape: TypedShape,
		Settings:         "max_age = 1s, max_bytes = 1MiB, max_bytes_per_tenant = 1MiB, on_full = 'DROP_OLDEST'",
		MaxSize:          1 << 20,
		MaxSizePerTenant: 1 << 20,
		MaxAge:           time.Second,
		DropOldest:       true,
	},
	{
		Name: "ev_keep", Shape: TypedShape,
		Settings:   "max_bytes = 64MiB, on_full = 'DROP_OLDEST'",
		MaxSize:    64 << 20,
		DropOldest: true,
	},
	{
		Name: SchedStream, Shape: schedShape,
		Settings:         "max_bytes = 16MiB, max_bytes_per_tenant = 4MiB",
		MaxSize:          16 << 20,
		MaxSizePerTenant: 4 << 20,
	},
}

// OtherStreams are the Streams of the load of other shapes than loadStreams.
var OtherStreams = []StreamSpec{
	GlobalKeepSpec,
	{Name: OrgStream, Shape: orgShape, Settings: "max_bytes = 16MiB", MaxSize: 16 << 20},
	{Name: EmptyStream, Shape: noneShape, Settings: "max_bytes = 16MiB", MaxSize: 16 << 20},
}

// CrashStream is a Stream created, emitted to, and dropped in crashTxLoad.
const CrashStream = "ev_crash"

var CrashStreamSpec = StreamSpec{
	Name: CrashStream, Shape: plainShape,
	Settings: "max_bytes = 1MiB",
	MaxSize:  1 << 20,
}

// streamPrefix begins the name of each Stream and each Queue of the load.
const streamPrefix = "ev_"

var (
	RuleTenantTables = []string{ApTable, AcTable, EmTable, TbmTable, CpTable, Cp2Table, CcTable, CcPKTable, TnShOutTable}
)

const (
	DdlMarkerPrefix = "ddl-m-"
)

// TenantMarkerTableOf returns the table of the markers of the batches with
// the tenant ref tn: tenantMarkerTable for h_tenant, and the marker table of
// the tenant type of tn in the load of the tenant types for another type.
// Each has the columns of tenantMarkerTable.
func TenantMarkerTableOf(tn string) string {
	name := RefTypeName(tn)
	if name == sqlmodel.TenantTypeName {
		return TenantMarkerTable
	}
	return ktMarkerPrefix + strings.TrimPrefix(name, "h_")
}

var (
	ReconcileTargets = slices.Concat(WalkTargets, []UnsettledTarget{
		{Name: CwIdleName, TenantType: sqlmodel.TenantTypeName, View: "consumer"},
		{Name: OrgQueueName, TenantType: "h_org", Queue: true, MaxInflight: 2, MaxDeliver: 3, MaxDefer: 2, View: "queue"},
		{Name: CapQueue, TenantType: sqlmodel.TenantTypeName, Queue: true, MaxInflight: 2, MaxDeliver: 3, MaxDefer: 2, View: "queue"},
	})
)

// The requests of the probes of the refusals, refusalSteps and
// refuseStaleExtend, which name their scenes. Each fails with its reason.
const (
	RefusalUnsettledInBatch       = "refused_unsettled_events_in_write_batch"
	RefusalUnsettledInTransaction = "refused_unsettled_events_in_write_transaction"
	RefusalBareQueue              = "refused_bare_from_queue"
	RefusalBareConsumer           = "refused_bare_from_consumer"
	RefusalExtendWrongKind        = "refused_extend_scheduled_of_consumer"
	RefusalDropStreamType         = "refused_drop_type_of_stream"
	RefusalDropQueueType          = "refused_drop_type_of_queue"
	RefusalEmitNotNull            = "refused_emit_not_null"
	RefusalEmitCheck              = "refused_emit_check"
	RefusalEmitTenant             = "refused_emit_tenant_mismatch"
	RefusalEmitVisible            = "refused_emit_visible_after_365_days"
	RefusalDLQNotNull             = "refused_dlq_insert_not_null"
	RefusalDLQCheck               = "refused_dlq_insert_check"
	RefusalDLQTenant              = "refused_dlq_insert_tenant_mismatch"
	RefusalDLQReason              = "refused_dlq_insert_invalid_reason"
	RefusalExtendStale            = "refused_extend_of_acked_delivery"
	RefusalExtendTenant           = "refused_extend_of_another_tenant"
	RefusalExtendTarget           = "refused_extend_of_scheduled_as_delivery"
)

// TypeProbeObjects are the Stream and the Queue of the probes of DROP
// TYPE, which no request emits to.
var TypeProbeObjects = []StreamSpec{
	{Name: TpsStream, Shape: EventShape{Cols: "(g " + TpsType + ", n INT64) TENANT KEY (g)", Names: []string{"g", "n"}, TenantType: TpsType}},
	{Name: TpqQueue, Shape: EventShape{Cols: "(t " + TpqType + ", type STRING, payload BYTES, lk Nullable(INT64), LINK el (lk) TO " + ShCfgTable + ")", Names: []string{"t", "type", "payload", "lk"}}, Queue: true, Settings: "max_delivering = 2, " + queueSettings, QDef: queueDef(0, 2, 0)},
}

// The Queues of the load. Two workers of the Consumers share ev_q, which
// has TENANT KEY of h_tenant, one takes ev_gq, which has none, and one
// takes the events of one tenant of h_org of ev_qo, with
// SubscribeInit.tenant. The workers DEFER the events of cwDeferType until
// max_defer moves them to the DLQ. ev_qcap and ev_scap are the Queue and the
// Stream of the probes of the limits (consumerprobe), which only the worker
// of the probes writes.
const (
	QueueName    = "ev_q"
	GqueueName   = "ev_gq"
	OrgQueueName = "ev_qo"
	CapQueue     = "ev_qcap"
	CapStream    = "ev_scap"
)

// queueSettings are the settings of the deliveries of the Queues of the
// workers, after their limit of the events in process.
const queueSettings = "ack_wait = 1s, max_deliver = 3, max_defer = 2, retry_delay_min = 5ms, retry_delay_max = 20ms, dead_letter_max_bytes = 1MiB"

// queueDef returns the definition of a Queue of the load with
// queueSettings, the limit of the events in process of a Queue with TENANT
// KEY perTenant or of one without global, and the max_bytes size. A limit of
// 0 is one that the Queue does not have.
func queueDef(perTenant, global, size uint64) catalog.Queue {
	return catalog.Queue{
		MaxSize: countOf(size),
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight: countOf(global), AckWait: Micros(time.Second), MaxDeliver: 3, MaxDefer: 2,
			RetryDelayMin: Micros(5 * time.Millisecond), RetryDelayMax: Micros(20 * time.Millisecond),
			DeadLetterMaxSize: opt.Some[uint64](1 << 20), CompletedMaxAge: opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: countOf(perTenant)},
	}
}

// countOf returns n, or no count when n is 0.
func countOf(n uint64) opt.Val[uint64] {
	if n == 0 {
		return opt.None[uint64]()
	}
	return opt.Some(n)
}

const (
	CwWorkStream = "ev_cw"
)

const (
	CwFanStream = "ev_cl"
)

const (
	CwWorkName = "c_work"
)

const (
	CwFanName = "c_fan"
)

const (
	CwIdleName = "c_idle"
)

// SchedStream is the Stream of the load that the scheduled events go to,
// and that the load drops and creates again.
const SchedStream = "ev_sched"

// The event shapes of the load. TypedShape has TENANT KEY of h_tenant and a
// link to a table of the same tenant type, globalShape no TENANT KEY and a
// link to a table without one, orgShape TENANT KEY of h_org and a link to a
// SHARED table, and noneShape no column. baseShape is the shape of the
// Streams of the checks of the scale and of the package, whose nodes have no
// other table, and plainShape the shape of the Stream of the crash load.
var (
	TypedShape = EventShape{
		Cols:  "(g h_tenant, type STRING, payload BYTES, " + typedEventColumns + ", LINK el (lk) TO " + ApTable + ") TENANT KEY (g)",
		Names: typedEventNames, TenantType: sqlmodel.TenantTypeName,
	}
	globalShape = EventShape{
		Cols:  "(g Nullable(STRING), type STRING, payload BYTES, " + typedEventColumns + ", LINK el (lk) TO " + NpTable + ")",
		Names: typedEventNames,
	}
	orgShape = EventShape{
		Cols:  "(g h_org, type STRING, payload BYTES, n INT64 DEFAULT 1, n2 INT64 AS (n * 2) STORED, lk Nullable(INT64), CHECK (n >= 0), LINK el (lk) TO " + ShCfgTable + ") TENANT KEY (g)",
		Names: []string{"g", "type", "payload", "n", "n2", "lk"}, TenantType: "h_org",
	}
	// schedShape is typedShape without the link: the load drops and
	// creates the Stream of the scheduled events again, and the definition
	// of the target of a link lists the objects whose links name it.
	schedShape = EventShape{Cols: "(g h_tenant, type STRING, payload BYTES, " + typedEventColumns + ") TENANT KEY (g)", Names: typedEventNames, TenantType: sqlmodel.TenantTypeName}
	noneShape  = EventShape{}
	baseShape  = EventShape{Cols: LoadEventColumns, Names: []string{"g", "type", "payload"}, TenantType: sqlmodel.TenantTypeName}
	plainShape = EventShape{Cols: "(g Nullable(STRING), type STRING, payload BYTES)", Names: []string{"g", "type", "payload"}}
)

// globalKeepStream is the Stream of the load without TENANT KEY: the
// requests without a tenant ID that seed and fill the segments of the
// Global Shard emit to it, and it keeps their events. OrgStream is the
// Stream of h_org, and EmptyStream the Stream without columns, whose
// events the requests without a tenant ID emit with no column.
const (
	OrgStream   = "ev_org"
	EmptyStream = "ev_g0"
)

var GlobalKeepSpec = StreamSpec{
	Name: GlobalKeepStream, Shape: globalShape,
	Settings:   "max_bytes = 64MiB, on_full = 'DROP_OLDEST'",
	MaxSize:    64 << 20,
	DropOldest: true,
}

const (
	TnShOutTable = "tn_sh_out"
)

const (
	// ktMarkerPrefix begins the name of the marker table of each tenant type
	// but h_tenant (tenantMarkerTableOf).
	ktMarkerPrefix = "kt_m_"
)

// WalkTargets are the targets of the reads while the load runs, and
// reconcileTargets those of the reads after it.
var (
	WalkTargets = []UnsettledTarget{
		{Name: QueueName, TenantType: sqlmodel.TenantTypeName, Queue: true, LinkTable: ApTable, LinkKey: "id", MaxInflight: 3, MaxDeliver: 3, MaxDefer: 2, View: "queue"},
		{Name: GqueueName, Queue: true, MaxInflight: 4, MaxDeliver: 3, MaxDefer: 2, View: "queue"},
		{Name: CwFanName, TenantType: sqlmodel.TenantTypeName, LinkTable: ApTable, LinkKey: "id", View: "consumer"},
		{Name: CwWorkName, TenantType: sqlmodel.TenantTypeName, View: "consumer"},
		{Name: TpqQueue, Queue: true, LinkTable: ShCfgTable, LinkKey: "k", MaxInflight: 2, MaxDeliver: 3, MaxDefer: 2, View: "queue"},
	}
)

// The objects that only the probes use: the tenant type TpsType, which only
// the Stream TpsStream uses, for its TENANT KEY, and TpqType, which only the
// Queue TpqQueue uses, for a column of its events. TpqQueue has no TENANT
// KEY, the columns type and payload, which the checks read (eventColumns),
// and a link to sh_cfg. No worker takes its events.
const (
	TpsType   = "h_tps"
	TpsStream = "ev_tps"
	TpqType   = "h_tpq"
	TpqQueue  = "ev_tpq"
)

// typedEventColumns are the typed columns of typedShape and globalShape
// after type and payload, and typedEventNames the names of all the columns
// of these shapes.
const typedEventColumns = "n INT64 DEFAULT 1, amt DECIMAL(10, 2) DEFAULT 0, meta Nullable(Struct(a INT64, b Nullable(STRING))), " +
	"tags Array(STRING) DEFAULT ARRAY[], code Nullable(" + NomCodeType + "), n2 INT64 AS (n * 2) STORED, lk Nullable(INT64), CHECK (n >= 0)"

var typedEventNames = []string{"g", "type", "payload", "n", "amt", "meta", "tags", "code", "n2", "lk"}

// LoadEventColumns are the columns of the events of baseShape: the column g
// of TENANT KEY, then type and payload, which the checks read
// (eventColumns).
const LoadEventColumns = "(g h_tenant, type STRING, payload BYTES) TENANT KEY (g)"

const (
	NomCodeType = "nom_code"
)

const (
	Cp2Table = "cp2"
)

// ParamMarks returns the parameters that take the n values from index from
// of the Params of a Step, separated by commas.
func ParamMarks(from, n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = Mark(from + i)
	}
	return strings.Join(out, ", ")
}

// StepParamsMatch reports whether the parameters of the parsed statement p
// are $p1 up to $p<n> of a Step with n values, each once or more.
func StepParamsMatch(p *syntax.Parsed, n int) bool {
	if len(p.ParamNames) != n {
		return false
	}
	for _, name := range p.ParamNames {
		if _, ok := sqlmodel.ParamIndex(name, n); !ok {
			return false
		}
	}
	return true
}

// Global reports whether the object has no TENANT KEY.
func (s StreamSpec) Global() bool { return s.Shape.TenantType == "" }

// UnsettledTicksSQL returns the read of the ticks of the Schedule name that
// the load sends, which checkTickReads checks.
func UnsettledTicksSQL(name string) string {
	return "SELECT _event_id, _seq, _scheduled_at, _trigger, _state FROM unsettled_events(" + name + ") ORDER BY _seq"
}

// Mark returns the parameter that takes the value at index i of the Params
// of a Step: $p<i+1>.
func Mark(i int) string { return "$p" + strconv.Itoa(i+1) }

// Create returns the CREATE STREAM or the CREATE QUEUE of s.
func (s StreamSpec) Create() string {
	kind := "STREAM"
	if s.Queue {
		kind = "QUEUE"
	}
	sql := "CREATE " + kind + " " + s.Name
	if s.Shape.Cols != "" {
		sql += " " + s.Shape.Cols
	}
	if s.Settings != "" {
		sql += " SET " + s.Settings
	}
	return sql
}

// Create returns the CREATE CONSUMER of c.
func (c ConsumerSpec) Create() string {
	sql := "CREATE CONSUMER " + c.Name + " ON " + c.Stream + c.Start
	if c.Settings != "" {
		sql += " SET " + c.Settings
	}
	return sql
}

// ParamTuples returns the rows rows of VALUES, each with width parameters,
// from $p1 on.
func ParamTuples(rows, width int) string {
	out := make([]string, rows)
	for r := range out {
		out[r] = "(" + ParamMarks(r*width, width) + ")"
	}
	return strings.Join(out, ", ")
}

// The kinds of the interactive transactions that run across a DROP COLUMN,
// across a DROP INDEX, and across a change of a part of the definition of a
// column, as Request.Straddle names them.
const (
	// StraddleIndexDisjointWrite reads its row by its key (or scans only
	// unaffected indexes), and writes another column of the row, across the
	// drop of a disjoint index of the table.
	StraddleIndexDisjointWrite = "index_disjoint_write"
)

// The actions and the kinds of the targets of Control. KindOutbox is the
// kind of PAUSE OUTBOX, RESUME OUTBOX, and DROP OUTBOX, which have no named
// target.
const (
	KindConsumer = "CONSUMER"
	KindQueue    = "QUEUE"
	KindOutbox   = "OUTBOX"
)

const (
	CwJobType = "cw.job"
)

// EffectKey returns the key of the row of the table of the effects that a
// worker of the Consumer consumer writes when it processes the delivery
// number n of the event id.
func EffectKey(consumer, id string, n uint64) string {
	return fmt.Sprintf("%s/%s/%d", consumer, id, n)
}

// FirstTenant is the first tenant of the load: the first candidate of the
// tenants, whose shard no tenant before it has.
const FirstTenant = "tenant-0"

const (
	ProbeQueueTenantQuota = "probe_queue_tenant_quota_rejected"
)

const (
	ProbeQueueFull = "probe_queue_full_rejected"
)

const (
	ProbeQueueReclaimAck = "probe_queue_reclaimed_on_ack"
)

// StepProbeRecord returns the record of the step step of the probes of the
// limits, sent at event position invoked, which succeeds, whose batch ended
// with end.
func StepProbeRecord(step string, invoked int, end history.EndRequestEvent) *history.ProbeRecord {
	return &history.ProbeRecord{Step: step, Invoked: opt.Some(invoked), Outcome: ProbeOutcome(end.Outcome, reasonOrEmpty(end.Reason), true), Reason: reasonOrEmpty(end.Reason)}
}

func reasonOrEmpty(v opt.Val[string]) string {
	s, _ := v.Get()
	return s
}

// NoAnswer reports whether a request that failed with the reason has no
// answer of a server that ran it: no reason, of an error of the connection
// or of a server that a fault ended, or LEADER_UNAVAILABLE, of a server that
// stops.
func NoAnswer(reason string) bool {
	return reason == "" || reason == reasons.LeaderUnavailable.Reason()
}

// RefTypeName returns the name of the tenant type of the tenant ref.
func RefTypeName(ref string) string {
	if name, _, found := strings.Cut(ref, sqlmodel.TenantRefSep); found {
		return name
	}
	return sqlmodel.TenantTypeName
}

// AutoIncrementsSQL reads the counter of the key of ApTable of each tenant
// of the scope of the request.
const AutoIncrementsSQL = "SELECT table_name, column_name, tenant_type, tenant, last_value FROM system.auto_increments WHERE table_name = '" + ApTable + "'"

// ExtendProbeRecord returns the record of the step step of the probes of
// the limits, an Extend of a scheduled event sent at event position invoked,
// which settlementOutcome gives the outcome o and the reason reason, with the
// error metadata objectType and objectName. An Extend that the server answers
// with a reason, such as RECEIPT_INVALID, fails: the step of an event with
// VISIBLE AT fails so on STREAM public.ev_scap, and the step of an event with
// VISIBLE AFTER succeeds.
func ExtendProbeRecord(step string, invoked int, o history.Outcome, reason, objectType, objectName string) *history.ProbeRecord {
	pr := &history.ProbeRecord{Step: step, Invoked: opt.Some(invoked), Outcome: ProbeOutcome(o, reason, false), Reason: reason, ObjectType: objectType, ObjectName: objectName}
	if step == ProbeExtendVisibleAt {
		pr.Want = reasons.ReceiptInvalid.Reason()
		pr.WantType = "STREAM"
		pr.WantName = "public." + CapStream
	}
	if pr.Outcome == history.OK && reason != "" {
		pr.Outcome = history.Fail
	}
	return pr
}

// ProbeOutcome returns the outcome of a step of the probes of the limits
// that the server answered with the outcome o and the reason reason. A
// failure that says nothing of the limits has the outcome Unknown: the
// server did not answer (noAnswer), did not know the result of the commit,
// or, for a batch, ran it while other batches kept conflicting with it
// (keptConflicting).
func ProbeOutcome(o history.Outcome, reason string, batch bool) history.Outcome {
	switch {
	case o != history.Fail:
		return o
	case NoAnswer(reason), reason == reasons.CommitResultUnknown.Reason(), batch && reason == reasons.TxConflict.Reason():
		return history.Unknown
	}
	return o
}

const (
	LongTTLSeconds = 2 * 60 * 60
)

const (
	ShortTTLSeconds = 1
)

// FingerprintFor returns the idempotency_fingerprint number n of the key.
func FingerprintFor(key string, n int) string {
	return fmt.Sprintf("%s%d_%s", FingerprintMarker, n, key)
}

// ClockStart is the time at which the clock of every run starts.
var ClockStart = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// ScheduledRead is the Query of every scheduled event of the Stream of the
// scheduled events.
const ScheduledRead = "SELECT * FROM scheduled_events(" + SchedStream + ")"

// EventTag returns the tag that begins the payload of event k of the batch
// with the marker m.
func EventTag(m int64, k int) string { return fmt.Sprintf("e%d.%d;", m, k) }

const (
	DataColumns = "(k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k))"
)

const (
	TenantDataColumns = "(g h_tenant, k INT64, w STRING, b Nullable(BOOL), n INT64, PRIMARY KEY (k)) TENANT KEY (g)"
)

// CreateData returns the statement that creates the unindexed table name of the data.
func CreateData(name string, ifNotExists bool) string {
	columns := DataColumns
	if IsTenantTable(name) {
		columns = TenantDataColumns
	}
	if ifNotExists {
		return "CREATE TABLE IF NOT EXISTS " + name + " " + columns
	}
	return "CREATE TABLE " + name + " " + columns
}

// MarkerStep returns the statement that inserts the marker m into markerTable.
func MarkerStep(m int64) history.Step {
	return history.Step{SQL: "INSERT INTO " + MarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(m)}}
}

// MarkerStepIn returns the statement that inserts the marker m into the
// marker table of the tenant ref tn (tenantMarkerTableOf) when tn is
// non-empty, or into markerTable otherwise.
func MarkerStepIn(tn string, m int64) history.Step {
	if tn != "" {
		return history.Step{SQL: "INSERT INTO " + TenantMarkerTableOf(tn) + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(m)}}
	}
	return MarkerStep(m)
}

// PauseStatsSQL returns the Query of the state of the Consumer or the Queue
// name of the kind kind (KindConsumer or KindQueue), which the checks of the
// pauses read.
func PauseStatsSQL(kind, name string) string {
	if kind == KindQueue {
		return QueueStatsSQL + name + "'"
	}
	return ConsumerStatsSQL + name + "'"
}

// CreatedTable returns the name of the table that the statement CREATE TABLE
// sql creates, or "" when sql is not such a statement of the load.
func CreatedTable(sql string) string {
	p, err := syntax.Parse(sql)
	if err != nil {
		return ""
	}
	ct, ok := p.Statement.(*syntax.CreateTable)
	if !ok || ct.Name == nil || ct.Name.Name == nil {
		return ""
	}
	return ct.Name.Name.Name
}

// The refusals of the requests of the outboxes, each a scene when the
// server answered with its reason: an EMIT ASYNC INTO with VISIBLE AFTER,
// with _receipt in its RETURNING, and without the column of TENANT KEY of
// its target, and a PURGE TENANT of a tenant with events of each category
// that it has not finished.
const (
	RefusalEmitAsyncVisible   = "refused_emit_async_visible"
	RefusalEmitAsyncReceipt   = "refused_emit_async_returning_receipt"
	RefusalEmitAsyncTenantKey = "refused_emit_async_without_tenant_key"
	RefusalPurgePending       = "refused_purge_pending"
	RefusalPurgeDLQ           = "refused_purge_dlq"
	RefusalPurgeScheduled     = "refused_purge_scheduled"
	RefusalPurgeOutbox        = "refused_purge_outbox"
)

// OutboxDropStream is the Stream of the runs of the outboxes that the drive
// drops while events to it wait, and OutboxStreams the Streams of those
// runs.
const OutboxDropStream = "ev_obdrop"

var OutboxStreams = []StreamSpec{{Name: OutboxDropStream, Shape: baseShape}}
