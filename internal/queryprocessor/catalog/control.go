package catalog

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// ControlState is the state of the operational controls of the instance, the
// value of the control_state key of the catalog. The zero ControlState is
// the state when the catalog has no such key: no control is set.
type ControlState struct {
	// OutboxPaused is true when PAUSE OUTBOX paused the delivery of the
	// events of EMIT ASYNC INTO, and RESUME OUTBOX has not resumed it.
	OutboxPaused bool
	// BackgroundPaused is true when PAUSE BACKGROUND or --quiesce paused the
	// autonomous background work of the instance, and RESUME BACKGROUND has
	// not resumed it.
	BackgroundPaused bool
	// ScheduleResumeMicros is the commit time of the last RESUME BACKGROUND
	// that switched BackgroundPaused from true to false, or missing when it
	// has never been resumed.
	ScheduleResumeMicros opt.Val[ids.EpochMicros]
	// BackgroundPausedAtMicros is the commit time of the transition that set
	// BackgroundPaused to true, or missing while BackgroundPaused is false.
	BackgroundPausedAtMicros opt.Val[ids.EpochMicros]
}

func validateControlState(s ControlState) error {
	if s.BackgroundPaused != s.BackgroundPausedAtMicros.IsSome() {
		if s.BackgroundPaused {
			return errors.New("background_paused is true without background_paused_at_micros")
		}
		return errors.New("background_paused_at_micros is set while background_paused is false")
	}
	return nil
}

// EncodeControlState returns the value of the control_state key.
func EncodeControlState(s ControlState) ([]byte, error) {
	if err := validateControlState(s); err != nil {
		return nil, fmt.Errorf("encode the value of the control_state key: %w", err)
	}
	msg := &internalv1.ControlState{
		OutboxPaused:     s.OutboxPaused,
		BackgroundPaused: s.BackgroundPaused,
	}
	if v, ok := s.ScheduleResumeMicros.Get(); ok {
		msg.ScheduleResumeMicros = new(int64(v))
	}
	if v, ok := s.BackgroundPausedAtMicros.Get(); ok {
		msg.BackgroundPausedAtMicros = new(int64(v))
	}
	value, err := marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode the value of the control_state key: %w", err)
	}
	return value, nil
}

// DecodeControlState decodes the value of the control_state key.
func DecodeControlState(value []byte) (ControlState, error) {
	var msg internalv1.ControlState
	if err := unmarshal(value, &msg); err != nil {
		return ControlState{}, fmt.Errorf("decode the value of the control_state key: %w", err)
	}
	s := ControlState{
		OutboxPaused:     msg.GetOutboxPaused(),
		BackgroundPaused: msg.GetBackgroundPaused(),
	}
	if msg.ScheduleResumeMicros != nil {
		s.ScheduleResumeMicros = opt.Some(ids.EpochMicros(*msg.ScheduleResumeMicros))
	}
	if msg.BackgroundPausedAtMicros != nil {
		s.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(*msg.BackgroundPausedAtMicros))
	}
	if err := validateControlState(s); err != nil {
		return ControlState{}, fmt.Errorf("decode the value of the control_state key: %w", err)
	}
	return s, nil
}

// ControlState returns the state of the operational controls: it reads the
// control_state key with g, and decodes its value. A state with no such key
// has the zero ControlState.
func (g Get) ControlState() (ControlState, error) {
	value, found, err := g(keyspace.ControlStateKey())
	if err != nil || !found {
		return ControlState{}, err
	}
	return DecodeControlState(value)
}
