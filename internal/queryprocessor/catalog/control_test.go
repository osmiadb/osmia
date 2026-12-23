package catalog

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestControlStateIsZeroWithoutItsKey(t *testing.T) {
	values := map[string][]byte{}
	get := Get(func(key []byte) ([]byte, bool, error) {
		v, ok := values[string(key)]
		return v, ok, nil
	})
	if s, err := get.ControlState(); err != nil || s != (ControlState{}) {
		t.Fatalf("ControlState of a catalog with no control_state key = %+v, %v, want the zero state", s, err)
	}
	for _, want := range []ControlState{
		{OutboxPaused: true},
		{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(0))},
		{
			OutboxPaused:             true,
			BackgroundPaused:         true,
			ScheduleResumeMicros:     opt.Some(ids.EpochMicros(123456)),
			BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(654321)),
		},
		{},
	} {
		v, err := EncodeControlState(want)
		if err != nil {
			t.Fatal(err)
		}
		values[string(keyspace.ControlStateKey())] = v
		if s, err := get.ControlState(); err != nil || s != want {
			t.Fatalf("ControlState = %+v, %v, want %+v", s, err, want)
		}
	}
	values[string(keyspace.ControlStateKey())] = []byte{0xff}
	if _, err := get.ControlState(); err == nil {
		t.Fatal("ControlState decoded a value that is not a ControlState")
	}
	broken := errors.New("the read failed")
	get = func([]byte) ([]byte, bool, error) { return nil, false, broken }
	if _, err := get.ControlState(); !errors.Is(err, broken) {
		t.Fatalf("ControlState = %v, want the error of the read", err)
	}
}

func TestControlStateRejectsBackgroundPausedTimestampMismatch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state ControlState
		msg   *internalv1.ControlState
	}{
		{
			name:  "paused_without_timestamp",
			state: ControlState{BackgroundPaused: true},
			msg:   &internalv1.ControlState{BackgroundPaused: true},
		},
		{
			name:  "unpaused_with_timestamp",
			state: ControlState{BackgroundPaused: false, BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(100))},
			msg:   &internalv1.ControlState{BackgroundPaused: false, BackgroundPausedAtMicros: new(int64(100))},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := EncodeControlState(tc.state); err == nil {
				t.Errorf("EncodeControlState(%+v) succeeded, want error", tc.state)
			}
			raw, err := marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeControlState(raw); err == nil {
				t.Errorf("DecodeControlState(%+v) succeeded, want error", tc.msg)
			}
		})
	}
}

// FuzzDecodeControlState decodes the bytes as the value of the
// control_state key. A state that it takes encodes and decodes to the same
// state.
func FuzzDecodeControlState(f *testing.F) {
	for _, s := range []ControlState{
		{},
		{OutboxPaused: true},
		{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(0))},
		{
			OutboxPaused:             true,
			BackgroundPaused:         true,
			ScheduleResumeMicros:     opt.Some(ids.EpochMicros(100)),
			BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(200)),
		},
	} {
		v, err := EncodeControlState(s)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, value []byte) {
		var s ControlState
		var err error
		fuzzcheck.AllocPerByte(t, len(value), 128, func() {
			s, err = DecodeControlState(value)
		})
		if err != nil {
			return
		}
		again, err := EncodeControlState(s)
		if err != nil {
			t.Fatalf("EncodeControlState of the decoded %+v: %v", s, err)
		}
		if got, err := DecodeControlState(again); err != nil || got != s {
			t.Errorf("the decoded %+v encodes and decodes to %+v, %v", s, got, err)
		}
	})
}
