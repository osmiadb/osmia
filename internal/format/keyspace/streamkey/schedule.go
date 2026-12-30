package streamkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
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
//   - 1 byte: 1 when the firing reset its baseline after the clock stepped
//     back over a planned time, and 0 when not.
//   - 8 bytes: the reset baseline, in microseconds since the Unix epoch. 0
//     when no reset is stored.
//   - 8 bytes: the catalog anchor replaced by the reset. 0 when no reset is
//     stored.
//   - 1 byte: 1 when the reset also replaced an instance resume time, and 0
//     when not.
//   - 8 bytes: the replaced instance resume time. 0 when none was replaced.
//
// A decoder refuses any other value, so that each state has one encoding.
const scheduleStateValueSize = 1 + 8 + 8 + 8 + 1 + 1 + 1 + 16 + 8 + 1 + 8 + 8 + 1 + 8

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
	// HasResetBase tells whether the firing reset its baseline after the wall
	// clock stepped back over a planned time. While HasResetBase is true,
	// ResetBaseMicros replaces LastScheduledMicros, and also replaces the
	// catalog anchor while it equals ReplacedAnchorMicros and the instance
	// resume time while it equals (HasReplacedResume, ReplacedResumeMicros).
	// All reset fields are zero when HasResetBase is false;
	// ReplacedResumeMicros is zero when HasReplacedResume is false.
	HasResetBase         bool
	ResetBaseMicros      ids.EpochMicros
	ReplacedAnchorMicros ids.EpochMicros
	HasReplacedResume    bool
	ReplacedResumeMicros ids.EpochMicros
}

// RawScheduleBase returns the maximum of anchor, resume, and
// st.LastScheduledMicros without applying any stored reset baseline.
func RawScheduleBase(anchor ids.EpochMicros, resume opt.Val[ids.EpochMicros], st ScheduleState) ids.EpochMicros {
	base := anchor
	if r, ok := resume.Get(); ok {
		base = max(base, r)
	}
	if st.HasLastScheduled {
		base = max(base, st.LastScheduledMicros)
	}
	return base
}

// SetReset stores resetBase as the baseline replacing anchor and resume.
func (s *ScheduleState) SetReset(resetBase, anchor ids.EpochMicros, resume opt.Val[ids.EpochMicros]) {
	s.HasResetBase = true
	s.ResetBaseMicros = resetBase
	s.ReplacedAnchorMicros = anchor
	if r, ok := resume.Get(); ok {
		s.HasReplacedResume = true
		s.ReplacedResumeMicros = r
	} else {
		s.HasReplacedResume = false
		s.ReplacedResumeMicros = 0
	}
}

// ReconcileReset updates or clears stored reset fields after the effective
// baseline advances to base. It clears the reset when all raw components are
// at or below base and at least one equals base so ResetBaseMicros is never
// dropped as a floor; otherwise it records any changed component at or below
// base as replaced so it cannot later suppress a newer timestamp.
func (s *ScheduleState) ReconcileReset(anchor ids.EpochMicros, resume opt.Val[ids.EpochMicros], base ids.EpochMicros) {
	if !s.HasResetBase {
		return
	}
	if RawScheduleBase(anchor, resume, *s) == base {
		s.ClearReset()
		return
	}
	if anchor != s.ReplacedAnchorMicros && anchor <= base {
		s.ReplacedAnchorMicros = anchor
	}
	if r, ok := resume.Get(); ok {
		if (!s.HasReplacedResume || r != s.ReplacedResumeMicros) && r <= base {
			s.HasReplacedResume = true
			s.ReplacedResumeMicros = r
		}
	} else if s.HasReplacedResume {
		s.HasReplacedResume = false
		s.ReplacedResumeMicros = 0
	}
}

// ClearReset clears any stored baseline reset fields.
func (s *ScheduleState) ClearReset() {
	s.HasResetBase = false
	s.ResetBaseMicros = 0
	s.ReplacedAnchorMicros = 0
	s.HasReplacedResume = false
	s.ReplacedResumeMicros = 0
}

// StoredScheduleBase returns the effective baseline from anchor, resume, and
// st before checking whether now stepped back over a planned time. While
// st.HasResetBase is true, st.LastScheduledMicros is ignored, anchor is
// included only when it differs from st.ReplacedAnchorMicros, and resume is
// included only when it differs from the replaced resume time.
func StoredScheduleBase(anchor ids.EpochMicros, resume opt.Val[ids.EpochMicros], st ScheduleState) ids.EpochMicros {
	if !st.HasResetBase {
		return RawScheduleBase(anchor, resume, st)
	}
	base := st.ResetBaseMicros
	if anchor != st.ReplacedAnchorMicros {
		base = max(base, anchor)
	}
	if r, ok := resume.Get(); ok && (!st.HasReplacedResume || r != st.ReplacedResumeMicros) {
		base = max(base, r)
	}
	return base
}

// ScheduleBase returns the baseline from which a Schedule firing counts its
// next planned time at date now, and whether now stepped strictly behind a
// planned time before the stored baseline so that the firing must record the
// reset in ScheduleState.
func ScheduleBase(rule cron.Schedule, anchor ids.EpochMicros, resume opt.Val[ids.EpochMicros], st ScheduleState, now ids.EpochMicros) (base ids.EpochMicros, reset bool) {
	base = StoredScheduleBase(anchor, resume, st)
	if next, ok := rule.Next(int64(now)); ok && ids.EpochMicros(next) < base {
		return now, true
	}
	return base, false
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
	v = binary.BigEndian.AppendUint64(v, uint64(s.LastAutoTickSeq))
	v = append(v, flagByte(s.HasResetBase))
	v = binary.BigEndian.AppendUint64(v, uint64(s.ResetBaseMicros))
	v = binary.BigEndian.AppendUint64(v, uint64(s.ReplacedAnchorMicros))
	v = append(v, flagByte(s.HasReplacedResume))
	return binary.BigEndian.AppendUint64(v, uint64(s.ReplacedResumeMicros))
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
		ResetBaseMicros:          ids.EpochMicros(binary.BigEndian.Uint64(value[53:])),
		ReplacedAnchorMicros:     ids.EpochMicros(binary.BigEndian.Uint64(value[61:])),
		ReplacedResumeMicros:     ids.EpochMicros(binary.BigEndian.Uint64(value[70:])),
	}
	copy(s.LastAutoTickID[:], value[28:44])
	var err error
	if s.HasLastScheduled, err = decodeFlag(value[0], "the flag of the last scheduled time"); err != nil {
		return ScheduleState{}, err
	}
	if s.HasLastAutoTick, err = decodeFlag(value[27], "the flag of the last tick"); err != nil {
		return ScheduleState{}, err
	}
	if s.HasResetBase, err = decodeFlag(value[52], "the flag of the reset baseline"); err != nil {
		return ScheduleState{}, err
	}
	if s.HasReplacedResume, err = decodeFlag(value[69], "the flag of the replaced resume time"); err != nil {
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
	case !s.HasResetBase && (s.ResetBaseMicros != 0 || s.ReplacedAnchorMicros != 0 || s.HasReplacedResume || s.ReplacedResumeMicros != 0):
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: reset fields are set without a reset baseline")
	case !s.HasReplacedResume && s.ReplacedResumeMicros != 0:
		return ScheduleState{}, fmt.Errorf("decode the state of a Schedule: the replaced resume time is %d with no replaced resume time, want 0", s.ReplacedResumeMicros)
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
