package catalog

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// ControlState is the state of the operational controls of the instance, the
// value of the control_state key of the catalog. The zero ControlState is
// the state when the catalog has no such key: no control is set.
type ControlState struct {
	// OutboxPaused is true when PAUSE OUTBOX paused the delivery of the
	// events of EMIT ASYNC INTO, and RESUME OUTBOX has not resumed it.
	OutboxPaused bool
}

// EncodeControlState returns the value of the control_state key.
func EncodeControlState(s ControlState) ([]byte, error) {
	value, err := marshal(&internalv1.ControlState{OutboxPaused: s.OutboxPaused})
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
	return ControlState{OutboxPaused: msg.GetOutboxPaused()}, nil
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
