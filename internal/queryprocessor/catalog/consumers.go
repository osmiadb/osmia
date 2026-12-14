package catalog

import (
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// A Consumer receives the events of one Stream whose TYPE matches its
// filter. The filter is a pattern of TYPEs in the notation of AMQP topics:
// segments that '.' separates, each a word, '*', which matches one segment,
// or '#', which matches zero or more segments. A TYPE of an event that the
// DB emits begins with '_', and a filter can name such TYPEs too.
//
// The definition of a Consumer has the ID and the name of its Stream, and
// the definition of the Stream has an AttachedConsumer for each of its
// Consumers, with the filter. A DROP of the Stream so finds its Consumers in
// every namespace, and a CREATE CONSUMER on a 'WORKQUEUE' Stream compares
// the filter of the new Consumer with the filters of the others, without
// reading their definitions.

// The bounds of a filter.
const (
	// FilterMaxBytes is the longest filter, as the longest TYPE.
	FilterMaxBytes = 255
	// FilterMaxSegments is the most segments of a filter, as of a TYPE.
	FilterMaxSegments = 16
)

// The bounds of the settings of a Consumer and of a Queue, in their units:
// microseconds for a time, and bytes for a size.
const (
	// ConsumerMaxInflightMin is the lowest max_inflight_per_tenant and
	// max_inflight. ConsumerMaxInflightPerTenantMax is the highest
	// max_inflight_per_tenant, and ConsumerMaxInflightMax the highest
	// max_inflight.
	ConsumerMaxInflightMin          = 1
	ConsumerMaxInflightPerTenantMax = 1_000
	ConsumerMaxInflightMax          = 10_000
	// ConsumerMaxDeferMin and ConsumerMaxDeferMax bound max_defer, and
	// ConsumerMaxDeferDefault is its value when a statement does not write
	// it.
	ConsumerMaxDeferMin      = 1
	ConsumerMaxDeferMax      = 1_000
	ConsumerMaxDeferDefault  = 100
	ConsumerAckWaitMinMicros = 1_000_000
	ConsumerAckWaitMaxMicros = 60 * 60 * 1_000_000
	ConsumerMaxDeliverMin    = 1
	ConsumerMaxDeliverMax    = 1000
	// ConsumerRetryDelayMinMicros and ConsumerRetryDelayMaxMicros bound
	// retry_delay_min and retry_delay_max. retry_delay_min is also at most
	// retry_delay_max.
	ConsumerRetryDelayMinMicros = 1_000
	ConsumerRetryDelayMaxMicros = 24 * 60 * 60 * 1_000_000
	// DeadLetterMaxAgeMinMicros is the shortest dead_letter_max_age, and
	// DeadLetterMaxSizeMinBytes the smallest dead_letter_max_size: an event
	// of the largest size fits.
	DeadLetterMaxAgeMinMicros = 1_000_000
	DeadLetterMaxSizeMinBytes = 1 << 20
)

// ConsumerStartAt is where a Consumer starts to receive the events of its
// Stream.
type ConsumerStartAt uint8

// The places where a Consumer starts.
const (
	// StartEarliest starts at the first event that the Stream keeps. A
	// Consumer of a 'WORKQUEUE' Stream starts there.
	StartEarliest ConsumerStartAt = iota + 1
	// StartLatest starts at the first event that becomes visible after the
	// Consumer is created.
	StartLatest
	// StartTime starts at the first event whose visible_at is at
	// StartAtMicros or after it.
	StartTime
)

// Consumer is the definition of a Consumer. A limit that the Consumer does
// not have has its Has field false and its value 0.
type Consumer struct {
	// ID is the object ID of the Consumer. It is the part of the descriptor
	// key, and not a part of the value.
	ID ObjectID
	// Stream is the object ID of the Stream of the Consumer, StreamSchema
	// the name of its namespace, and StreamName its name.
	Stream       ObjectID
	StreamSchema string
	StreamName   string
	Filter       string
	StartAt      ConsumerStartAt
	// StartAtMicros is the time of StartTime, in microseconds since the
	// Unix epoch, and 0 for another StartAt.
	StartAtMicros int64
	// MaxInflightPerTenant is the most events in process for one tenant,
	// and MaxInflight the most for the whole Consumer. A Consumer has one
	// of them, and the other is 0.
	MaxInflightPerTenant uint64
	MaxInflight          uint64
	AckWaitMicros        int64
	MaxDeliver           uint64
	// MaxDefer is the most DEFERs of one event: the next DEFER moves it to
	// the DLQ.
	MaxDefer             uint64
	RetryDelayMinMicros  int64
	RetryDelayMaxMicros  int64
	HasDeadLetterMaxAge  bool
	DeadLetterMaxAge     int64
	HasDeadLetterMaxSize bool
	DeadLetterMaxSize    uint64
}

// AttachedConsumer is a Consumer of a Stream, in the definition of the
// Stream.
type AttachedConsumer struct {
	ID ObjectID
	// Namespace is the namespace of the Consumer, Schema the name of the
	// namespace, and Name the name of the Consumer in it.
	Namespace ObjectID
	Schema    string
	Name      string
	Filter    string
}

// Full returns the name of the Consumer with its namespace.
func (a AttachedConsumer) Full() string { return a.Schema + "." + a.Name }

// NewConsumer returns the definition of a new Consumer of the Stream stream,
// which has the name name in the namespace schema, with the object ID 0 and
// MaxDefer ConsumerMaxDeferDefault. A statement sets the other settings.
func NewConsumer(stream ObjectID, schema, name string) *Consumer {
	return &Consumer{Stream: stream, StreamSchema: schema, StreamName: name, MaxDefer: ConsumerMaxDeferDefault}
}

// Object returns the kind and the ID of the Consumer.
func (c *Consumer) Object() NameTarget { return NameTarget{Kind: KindConsumer, ID: c.ID} }

// Clone returns a copy of c that a change can edit while c stays as it is.
func (c *Consumer) Clone() *Consumer {
	d := *c
	return &d
}

// StreamFull returns the name of the Stream of c with its namespace.
func (c *Consumer) StreamFull() string { return c.StreamSchema + "." + c.StreamName }

// validate checks that c is a definition that a build can read and write:
// it has an object ID and a Stream, a valid filter, a known start, and each
// setting within its bounds.
func (c *Consumer) validate() error {
	switch {
	case c.ID == 0:
		return fmt.Errorf("the consumer has the object ID 0")
	case c.Stream == 0 || c.StreamSchema == "" || c.StreamName == "":
		return fmt.Errorf("the consumer %d has no stream", c.ID)
	case CheckFilter(c.Filter) != nil:
		return fmt.Errorf("the consumer %d has a filter that is not valid", c.ID)
	case c.StartAt != StartEarliest && c.StartAt != StartLatest && c.StartAt != StartTime:
		return fmt.Errorf("the consumer %d has a start_at that this build does not know", c.ID)
	case c.StartAt != StartTime && c.StartAtMicros != 0:
		return fmt.Errorf("the consumer %d starts at no time and has the time %d", c.ID, c.StartAtMicros)
	case (c.MaxInflightPerTenant == 0) == (c.MaxInflight == 0):
		return fmt.Errorf("the consumer %d has a max_inflight_per_tenant of %d and a max_inflight of %d, and has one of them", c.ID, c.MaxInflightPerTenant, c.MaxInflight)
	}
	return delivery{
		maxInflightPerTenant: c.MaxInflightPerTenant, maxInflight: c.MaxInflight,
		ackWaitMicros: c.AckWaitMicros, maxDeliver: c.MaxDeliver, maxDefer: c.MaxDefer,
		retryDelayMinMicros: c.RetryDelayMinMicros, retryDelayMaxMicros: c.RetryDelayMaxMicros,
		hasDeadLetterMaxAge: c.HasDeadLetterMaxAge, deadLetterMaxAge: c.DeadLetterMaxAge,
		hasDeadLetterMaxSize: c.HasDeadLetterMaxSize, deadLetterMaxSize: c.DeadLetterMaxSize,
	}.validate(fmt.Sprintf("the consumer %d", c.ID))
}

// delivery is the settings of the deliveries of a Consumer or of a Queue,
// which share their bounds.
type delivery struct {
	maxInflightPerTenant, maxInflight        uint64
	ackWaitMicros                            int64
	maxDeliver, maxDefer                     uint64
	retryDelayMinMicros, retryDelayMaxMicros int64
	hasDeadLetterMaxAge                      bool
	deadLetterMaxAge                         int64
	hasDeadLetterMaxSize                     bool
	deadLetterMaxSize                        uint64
}

// validate checks that each setting of d, the settings of the object that
// owner names, is within its bounds. A max_inflight_per_tenant or a
// max_inflight of 0 is one that the object does not have.
func (d delivery) validate(owner string) error {
	switch {
	case d.maxInflightPerTenant != 0 && (d.maxInflightPerTenant < ConsumerMaxInflightMin || d.maxInflightPerTenant > ConsumerMaxInflightPerTenantMax):
		return fmt.Errorf("%s has a max_inflight_per_tenant of %d", owner, d.maxInflightPerTenant)
	case d.maxInflight != 0 && (d.maxInflight < ConsumerMaxInflightMin || d.maxInflight > ConsumerMaxInflightMax):
		return fmt.Errorf("%s has a max_inflight of %d", owner, d.maxInflight)
	case d.ackWaitMicros < ConsumerAckWaitMinMicros || d.ackWaitMicros > ConsumerAckWaitMaxMicros:
		return fmt.Errorf("%s has an ack_wait of %d microseconds", owner, d.ackWaitMicros)
	case d.maxDeliver < ConsumerMaxDeliverMin || d.maxDeliver > ConsumerMaxDeliverMax:
		return fmt.Errorf("%s has a max_deliver of %d", owner, d.maxDeliver)
	case d.maxDefer < ConsumerMaxDeferMin || d.maxDefer > ConsumerMaxDeferMax:
		return fmt.Errorf("%s has a max_defer of %d", owner, d.maxDefer)
	case d.retryDelayMinMicros < ConsumerRetryDelayMinMicros || d.retryDelayMaxMicros > ConsumerRetryDelayMaxMicros || d.retryDelayMinMicros > d.retryDelayMaxMicros:
		return fmt.Errorf("%s has the retry delays from %d to %d microseconds", owner, d.retryDelayMinMicros, d.retryDelayMaxMicros)
	case d.hasDeadLetterMaxAge && d.deadLetterMaxAge < DeadLetterMaxAgeMinMicros || !d.hasDeadLetterMaxAge && d.deadLetterMaxAge != 0:
		return fmt.Errorf("%s has a dead_letter_max_age of %d microseconds", owner, d.deadLetterMaxAge)
	case d.hasDeadLetterMaxSize && d.deadLetterMaxSize < DeadLetterMaxSizeMinBytes || !d.hasDeadLetterMaxSize && d.deadLetterMaxSize != 0:
		return fmt.Errorf("%s has a dead_letter_max_size of %d bytes", owner, d.deadLetterMaxSize)
	}
	return nil
}

// validateAttached checks the Consumers of the Stream s: each has an object
// ID, a namespace, a name, and a valid filter, and the IDs grow.
func (s *Stream) validateAttached() error {
	var last ObjectID
	for _, a := range s.Consumers {
		switch {
		case a.ID <= last:
			return fmt.Errorf("the stream %d has the consumer %d after the consumer %d", s.ID, a.ID, last)
		case a.Namespace == 0 || a.Schema == "" || a.Name == "":
			return fmt.Errorf("the stream %d has the consumer %d with no name", s.ID, a.ID)
		case CheckFilter(a.Filter) != nil:
			return fmt.Errorf("the stream %d has the consumer %d with a filter that is not valid", s.ID, a.ID)
		}
		last = a.ID
	}
	return nil
}

// consumerMessage returns the message of the definition c, which is valid.
func consumerMessage(c *Consumer) *internalv1.ConsumerDescriptor {
	msg := &internalv1.ConsumerDescriptor{
		StreamId:               uint64(c.Stream),
		StreamSchema:           c.StreamSchema,
		StreamName:             c.StreamName,
		Filter:                 c.Filter,
		StartAtMicros:          c.StartAtMicros,
		MaxInflightPerTenant:   c.MaxInflightPerTenant,
		MaxInflight:            c.MaxInflight,
		AckWaitMicros:          c.AckWaitMicros,
		MaxDeliver:             c.MaxDeliver,
		MaxDefer:               c.MaxDefer,
		RetryDelayMinMicros:    c.RetryDelayMinMicros,
		RetryDelayMaxMicros:    c.RetryDelayMaxMicros,
		HasDeadLetterMaxAge:    c.HasDeadLetterMaxAge,
		DeadLetterMaxAgeMicros: c.DeadLetterMaxAge,
		HasDeadLetterMaxSize:   c.HasDeadLetterMaxSize,
		DeadLetterMaxSizeBytes: c.DeadLetterMaxSize,
	}
	switch c.StartAt {
	case StartEarliest:
		msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST
	case StartLatest:
		msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST
	case StartTime:
		msg.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME
	}
	return msg
}

// consumer returns the definition of the Consumer id in msg. A start that
// this build does not know stays 0, which validate refuses.
func consumer(id ObjectID, msg *internalv1.ConsumerDescriptor) *Consumer {
	c := &Consumer{
		ID:                   id,
		Stream:               ObjectID(msg.GetStreamId()),
		StreamSchema:         msg.GetStreamSchema(),
		StreamName:           msg.GetStreamName(),
		Filter:               msg.GetFilter(),
		StartAtMicros:        msg.GetStartAtMicros(),
		MaxInflightPerTenant: msg.GetMaxInflightPerTenant(),
		MaxInflight:          msg.GetMaxInflight(),
		AckWaitMicros:        msg.GetAckWaitMicros(),
		MaxDeliver:           msg.GetMaxDeliver(),
		MaxDefer:             msg.GetMaxDefer(),
		RetryDelayMinMicros:  msg.GetRetryDelayMinMicros(),
		RetryDelayMaxMicros:  msg.GetRetryDelayMaxMicros(),
		HasDeadLetterMaxAge:  msg.GetHasDeadLetterMaxAge(),
		DeadLetterMaxAge:     msg.GetDeadLetterMaxAgeMicros(),
		HasDeadLetterMaxSize: msg.GetHasDeadLetterMaxSize(),
		DeadLetterMaxSize:    msg.GetDeadLetterMaxSizeBytes(),
	}
	switch msg.GetStartAtKind() {
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST:
		c.StartAt = StartEarliest
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST:
		c.StartAt = StartLatest
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME:
		c.StartAt = StartTime
	case internalv1.ConsumerStartAt_CONSUMER_START_AT_UNSPECIFIED:
	}
	return c
}

// attachedMessages returns the messages of the Consumers list.
func attachedMessages(list []AttachedConsumer) []*internalv1.AttachedConsumer {
	if len(list) == 0 {
		return nil
	}
	out := make([]*internalv1.AttachedConsumer, len(list))
	for i, a := range list {
		out[i] = &internalv1.AttachedConsumer{
			ConsumerId:   uint64(a.ID),
			NamespaceId:  uint64(a.Namespace),
			SchemaName:   a.Schema,
			ConsumerName: a.Name,
			Filter:       a.Filter,
		}
	}
	return out
}

// attached returns the Consumers of the messages msgs.
func attached(msgs []*internalv1.AttachedConsumer) []AttachedConsumer {
	if len(msgs) == 0 {
		return nil
	}
	out := make([]AttachedConsumer, len(msgs))
	for i, m := range msgs {
		out[i] = AttachedConsumer{
			ID:        ObjectID(m.GetConsumerId()),
			Namespace: ObjectID(m.GetNamespaceId()),
			Schema:    m.GetSchemaName(),
			Name:      m.GetConsumerName(),
			Filter:    m.GetFilter(),
		}
	}
	return out
}

// CheckFilter checks the filter of a Consumer: 1 to FilterMaxBytes bytes, 1
// to FilterMaxSegments segments that '.' separates, each '*', '#', or one
// or more of the lower case letters, the digits, '_', and '-'. A filter that
// breaks them fails with INVALID_VALUE.
func CheckFilter(f string) error {
	switch {
	case f == "":
		return dberr.New(reasons.InvalidValue, "the filter is empty; write '#' for every TYPE")
	case len(f) > FilterMaxBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the filter has %d bytes, more than the limit of %d bytes", len(f), FilterMaxBytes))
	}
	segments := strings.Split(f, ".")
	if len(segments) > FilterMaxSegments {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the filter has %d segments, more than the limit of %d segments", len(segments), FilterMaxSegments))
	}
	for i, seg := range segments {
		switch {
		case seg == "":
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the segment %d of the filter is empty; write a word, *, or # between two dots", i+1))
		case seg == "*" || seg == "#":
		case strings.IndexFunc(seg, func(r rune) bool { return !wordChar(r) }) >= 0:
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the segment %d of the filter is neither *, #, nor a word; a word has the lower case letters, the digits, _, and -", i+1))
		}
	}
	return nil
}

// wordChar reports whether r is a character of a word of a TYPE: a lower
// case letter, a digit, '_', or '-'.
func wordChar(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-'
}

// MatchTopic reports whether the valid filter matches the TYPE eventType.
func MatchTopic(filter, eventType string) bool {
	return matchSegments(strings.Split(filter, "."), strings.Split(eventType, "."))
}

// matchSegments reports whether the segments of a filter f match the
// segments t of a TYPE. ok[j] says that the filter segments read so far
// match t[:j]. Each step reads one filter segment, so it takes
// len(f)*len(t) steps.
func matchSegments(f, t []string) bool {
	ok := make([]bool, len(t)+1)
	ok[0] = true
	next := make([]bool, len(t)+1)
	for _, seg := range f {
		clear(next)
		for j := range ok {
			switch {
			case seg == "#":
				// '#' takes t[:j] at j and each segment after it.
				next[j] = next[j] || ok[j] || j > 0 && next[j-1]
			case j < len(t) && ok[j] && (seg == "*" || seg == t[j]):
				next[j+1] = true
			}
		}
		ok, next = next, ok
	}
	return ok[len(t)]
}

// FiltersOverlap reports whether some TYPE matches both of the valid
// filters a and b. The TYPE has 1 to FilterMaxSegments segments and at most
// FilterMaxBytes bytes, so two filters that only a longer TYPE matches do
// not overlap.
//
// The shortest TYPE that both match comes from a table over (i, j, n): the
// fewest bytes of n segments, each with the '.' after it, that match a[i:]
// and b[j:] together. A segment of the TYPE is a word of a or of b, or "x"
// where both have '*' or '#'. The table has at most 17*17*17 cells.
func FiltersOverlap(a, b string) bool {
	sa, sb := strings.Split(a, "."), strings.Split(b, ".")
	o := overlap{a: sa, b: sb, memo: map[[3]int]int{}}
	for n := 1; n <= FilterMaxSegments; n++ {
		if o.cost(0, 0, n) <= FilterMaxBytes+1 {
			return true
		}
	}
	return false
}

// noTopic is a cost larger than that of every TYPE.
const noTopic = 1 << 30

// overlap holds the table of FiltersOverlap.
type overlap struct {
	a, b []string
	memo map[[3]int]int
}

// cost returns the fewest bytes of exactly n segments, each with the '.'
// after it, that match both a[i:] and b[j:], or noTopic.
func (o *overlap) cost(i, j, n int) int {
	key := [3]int{i, j, n}
	if c, ok := o.memo[key]; ok {
		return c
	}
	c := o.compute(i, j, n)
	o.memo[key] = c
	return c
}

func (o *overlap) compute(i, j, n int) int {
	endA, endB := i == len(o.a), j == len(o.b)
	if endA && endB {
		if n == 0 {
			return 0
		}
		return noTopic
	}
	best := noTopic
	// A '#' that matches no more segments.
	if !endA && o.a[i] == "#" {
		best = min(best, o.cost(i+1, j, n))
	}
	if !endB && o.b[j] == "#" {
		best = min(best, o.cost(i, j+1, n))
	}
	if n == 0 {
		return best
	}
	// One segment of the TYPE, which a[i] and b[j] match. A '#' stays to
	// match more segments.
	seg, ok := segment(o.a, i, o.b, j)
	if !ok {
		return best
	}
	ni, nj := i+1, j+1
	if o.a[i] == "#" {
		ni = i
	}
	if o.b[j] == "#" {
		nj = j
	}
	if rest := o.cost(ni, nj, n-1); rest < noTopic {
		best = min(best, seg+1+rest)
	}
	return best
}

// segment returns the length of the shortest segment that both a[i] and
// b[j] match, and false when none does or when a filter has no segment
// left.
func segment(a []string, i int, b []string, j int) (int, bool) {
	if i == len(a) || j == len(b) {
		return 0, false
	}
	x, y := a[i], b[j]
	wildX, wildY := x == "*" || x == "#", y == "*" || y == "#"
	switch {
	case wildX && wildY:
		return 1, true
	case wildX:
		return len(y), true
	case wildY:
		return len(x), true
	case x == y:
		return len(x), true
	}
	return 0, false
}
