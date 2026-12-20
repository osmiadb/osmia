package streamkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// The key of the kind schedule_state of a Schedule holds the state of its
// automatic firing, a ScheduleState, in a value of scheduleStateValueSize
// bytes. Only the Global Shard has such keys, because every Schedule is
// there. The value has these fields, in this order, with each integer in
// big endian order:
//
//   - 1 byte: 1 when the DB counted a scheduled time, and 0 when not.
//   - 8 bytes: the last scheduled time that the DB counted, in
//     microseconds since the Unix epoch. 0 when it counted none.
//   - 8 bytes: the number of the skipped times of the reason 'MISSED'.
//   - 8 bytes: the number of the skipped times of the reason
//     'STILL_RUNNING'.
//   - 1 byte: the reason of the last skipped time, a ScheduleSkipReason.
//     SkipNone exactly when both counts are 0.
//   - 1 byte: why the firing waits, a ScheduleBlockedReason.
//   - 1 byte: 1 when the automatic firing added a tick, and 0 when not.
//   - 16 bytes: the event ID of the last tick that the automatic firing
//     added. Zero bytes when it added none.
//   - 8 bytes: the sequence number of that tick, 1 or more. 0 when the
//     automatic firing added none.
//
// A decoder refuses any other value, so that each state has one encoding.
const scheduleStateValueSize = 1 + 8 + 8 + 8 + 1 + 1 + 1 + 16 + 8

// ScheduleSkipReason is why the automatic firing skipped a scheduled time.
type ScheduleSkipReason uint8

// The reasons of a skipped time.
const (
	// SkipNone is the reason of the last skipped time when no time was
	// skipped.
	SkipNone ScheduleSkipReason = iota
	// SkipMissed is a scheduled time that passed with a later one, which
	// the automatic firing took in its place.
	SkipMissed
	// SkipStillRunning is a scheduled time that passed while the tick of
	// the automatic firing before it was not settled.
	SkipStillRunning
)

// ScheduleBlockedReason is why the automatic firing waits with a scheduled
// time that passed.
type ScheduleBlockedReason uint8

// The reasons of a wait.
const (
	// BlockedNone is a firing that does not wait.
	BlockedNone ScheduleBlockedReason = iota
	// BlockedBufferFull is a firing that waits because the ticks that are
	// not settled reached max_size.
	BlockedBufferFull
	// BlockedDiskFull is a firing that waits for free disk space.
	BlockedDiskFull
)

// ScheduleState is the state of the automatic firing of one Schedule.
type ScheduleState struct {
	// HasLastScheduled tells whether the DB counted a scheduled time, and
	// LastScheduledMicros is the last one, in microseconds since the Unix
	// epoch. It is 0 when HasLastScheduled is false.
	HasLastScheduled    bool
	LastScheduledMicros ids.EpochMicros
	// SkippedMissedCount and SkippedStillRunningCount count the skipped
	// times by their reason. LastSkipReason is the reason of the last
	// one, SkipNone when both counts are 0.
	SkippedMissedCount       uint64
	SkippedStillRunningCount uint64
	LastSkipReason           ScheduleSkipReason
	BlockedReason            ScheduleBlockedReason
	// HasLastAutoTick tells whether the automatic firing added a tick, and
	// LastAutoTickID and LastAutoTickSeq are the event ID and the sequence
	// number of the last one. They are zero when HasLastAutoTick is false.
	HasLastAutoTick bool
	LastAutoTickID  [16]byte
	LastAutoTickSeq ids.StreamSeq
}

// EncodeScheduleState returns the value of the key of the kind
// schedule_state.
func EncodeScheduleState(s ScheduleState) []byte {
	v := make([]byte, 0, scheduleStateValueSize)
	v = append(v, flagByte(s.HasLastScheduled))
	v = binary.BigEndian.AppendUint64(v, uint64(s.LastScheduledMicros))
	v = binary.BigEndian.AppendUint64(v, s.SkippedMissedCount)
	v = binary.BigEndian.AppendUint64(v, s.SkippedStillRunningCount)
	v = append(v, byte(s.LastSkipReason), byte(s.BlockedReason), flagByte(s.HasLastAutoTick))
	v = append(v, s.LastAutoTickID[:]...)
	return binary.BigEndian.AppendUint64(v, uint64(s.LastAutoTickSeq))
}

func flagByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// DecodeScheduleState reads a value that EncodeScheduleState made.
func DecodeScheduleState(value []byte) (ScheduleState, error) {
	if len(value) != scheduleStateValueSize {
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the value has %d bytes, want %d", len(value), scheduleStateValueSize)
	}
	s := ScheduleState{
		LastScheduledMicros:      ids.EpochMicros(binary.BigEndian.Uint64(value[1:])),
		SkippedMissedCount:       binary.BigEndian.Uint64(value[9:]),
		SkippedStillRunningCount: binary.BigEndian.Uint64(value[17:]),
		LastSkipReason:           ScheduleSkipReason(value[25]),
		BlockedReason:            ScheduleBlockedReason(value[26]),
		LastAutoTickSeq:          ids.StreamSeq(binary.BigEndian.Uint64(value[44:])),
	}
	copy(s.LastAutoTickID[:], value[28:44])
	var err error
	if s.HasLastScheduled, err = decodeFlag(value[0], "the flag of the last scheduled time"); err != nil {
		return ScheduleState{}, err
	}
	if s.HasLastAutoTick, err = decodeFlag(value[27], "the flag of the last tick"); err != nil {
		return ScheduleState{}, err
	}
	switch {
	case !s.HasLastScheduled && s.LastScheduledMicros != 0:
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the last scheduled time is %d with no scheduled time counted, want 0", s.LastScheduledMicros)
	case s.LastSkipReason > SkipStillRunning:
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the reason of the last skipped time is %d, which is no reason", s.LastSkipReason)
	case (s.LastSkipReason == SkipNone) != (s.SkippedMissedCount == 0 && s.SkippedStillRunningCount == 0):
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the reason of the last skipped time is %d with %d missed and %d still running times", s.LastSkipReason, s.SkippedMissedCount, s.SkippedStillRunningCount)
	case s.LastSkipReason == SkipMissed && s.SkippedMissedCount == 0, s.LastSkipReason == SkipStillRunning && s.SkippedStillRunningCount == 0:
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the reason of the last skipped time is %d, which counted no time", s.LastSkipReason)
	case s.BlockedReason > BlockedDiskFull:
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the reason of the wait is %d, which is no reason", s.BlockedReason)
	case s.HasLastAutoTick && s.LastAutoTickSeq == 0:
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the last tick has the sequence number 0, want 1 or more")
	case !s.HasLastAutoTick && (s.LastAutoTickSeq != 0 || s.LastAutoTickID != [16]byte{}):
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the last tick has an event ID or a sequence number with no tick added, want zeros")
	}
	return s, nil
}

// decodeFlag reads a byte that is 0 or 1.
func decodeFlag(b byte, what string) (bool, error) {
	if b > 1 {
		return false, fmt.Errorf("decode the state of a Schedule: %s is %d, want 0 or 1", what, b)
	}
	return b == 1, nil
}
