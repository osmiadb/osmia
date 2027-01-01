package catalog

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
)

func atCommitLEBytes() []byte {
	v := atCommitMicros
	return binary.LittleEndian.AppendUint64(nil, uint64(v))
}

func TestEncodeDescriptorCommitFillAdversarialPayloads(t *testing.T) {
	needleBytes := atCommitLEBytes()
	commitAt := ids.EpochMicros(1_796_200_000_123_456)
	commitAtLE := binary.LittleEndian.AppendUint64(nil, uint64(commitAt))

	assertOnlySpanChanged := func(t *testing.T, raw, filled []byte, wantOff int, wantVal []byte) {
		t.Helper()
		if len(filled) != len(raw) {
			t.Fatalf("filled len = %d, want %d", len(filled), len(raw))
		}
		if !bytes.Equal(filled[:wantOff], raw[:wantOff]) || !bytes.Equal(filled[wantOff+8:], raw[wantOff+8:]) {
			t.Fatalf("bytes outside target span [%d:%d] changed", wantOff, wantOff+8)
		}
		if !bytes.Equal(filled[wantOff:wantOff+8], wantVal) {
			t.Fatalf("target span = %x, want %x", filled[wantOff:wantOff+8], wantVal)
		}
	}

	t.Run("consumer_start_committed_at_preserves_paused_at_and_raw_strings", func(t *testing.T) {
		c := newConsumer(7)
		c.PausedAt = opt.Some(ids.EpochMicros(atCommitMicros))
		c.Start = StartTime{At: 42, CommittedAt: PendingCommitTime()}

		tmpl, ok, err := EncodeDescriptorCommitFill(c)
		if err != nil || !ok {
			t.Fatalf("EncodeDescriptorCommitFill = (ok=%v, err=%v), want (true, nil)", ok, err)
		}
		if tmpl.PlaceholderLen() != tmpl.MaxEncodedLen() {
			t.Fatalf("PlaceholderLen=%d != MaxEncodedLen=%d", tmpl.PlaceholderLen(), tmpl.MaxEncodedLen())
		}
		if got := bytes.Count(tmpl.Placeholder(), needleBytes); got != 2 {
			t.Fatalf("expected 2 occurrences of needle bytes (paused_at, start_committed_at), got %d", got)
		}
		mat, err := tmpl.Materialize(commitAt, commitrequest.CommitPos{})
		if err != nil {
			t.Fatalf("Materialize: %v", err)
		}
		dec, err := DecodeDescriptor(c.ID, mat)
		if err != nil {
			t.Fatalf("DecodeDescriptor: %v", err)
		}
		gotC := dec.(*Consumer)
		if gotC.PausedAt != opt.Some(ids.EpochMicros(atCommitMicros)) {
			t.Fatalf("PausedAt corrupted: %+v", gotC.PausedAt)
		}
		st := gotC.Start.(StartTime)
		if st.At != 42 || st.CommittedAt != CommitTimeAt(commitAt) {
			t.Fatalf("Start = %+v, want At=42 CommittedAt=%v", st, CommitTimeAt(commitAt))
		}

		// Raw wire ConsumerDescriptor embedding literal math.MinInt64 LE bytes
		// in stream_schema (field 2), stream_name (field 3), paused_at (19),
		// and start_committed_at (25) — only the selected field is replaced.
		var inner []byte
		inner = protowire.AppendBytes(protowire.AppendTag(inner, 2, protowire.BytesType), append([]byte("s_"), needleBytes...))
		inner = protowire.AppendBytes(protowire.AppendTag(inner, 3, protowire.BytesType), append([]byte("n_"), needleBytes...))
		inner = protowire.AppendFixed64(protowire.AppendTag(inner, consumerPausedAtField, protowire.Fixed64Type), binary.LittleEndian.Uint64(needleBytes))
		pausedOff := len(inner) - 8
		inner = protowire.AppendFixed64(protowire.AppendTag(inner, consumerStartCommittedAtField, protowire.Fixed64Type), binary.LittleEndian.Uint64(needleBytes))
		startOff := len(inner) - 8
		outer := protowire.AppendBytes(protowire.AppendTag(nil, descriptorConsumerField, protowire.BytesType), inner)
		innerStart := len(outer) - len(inner)
		for _, tc := range []struct {
			field protowire.Number
			off   int
		}{
			{consumerPausedAtField, innerStart + pausedOff},
			{consumerStartCommittedAtField, innerStart + startOff},
		} {
			rawTmpl, err := descriptorFieldTemplate(outer, descriptorConsumerField, tc.field)
			if err != nil {
				t.Fatalf("descriptorFieldTemplate(field %d): %v", tc.field, err)
			}
			filled, err := rawTmpl.Materialize(commitAt, commitrequest.CommitPos{})
			if err != nil {
				t.Fatal(err)
			}
			assertOnlySpanChanged(t, outer, filled, tc.off, commitAtLE)
		}
	})

	t.Run("consumer_paused_at_preserves_start_committed_at", func(t *testing.T) {
		c := newConsumer(8)
		c.Start = StartTime{At: ids.EpochMicros(atCommitMicros), CommittedAt: CommitTimeAt(55)}

		tmpl, err := EncodePausedDescriptorCommitFill(c)
		if err != nil {
			t.Fatalf("EncodePausedDescriptorCommitFill: %v", err)
		}
		mat, err := tmpl.Materialize(commitAt, commitrequest.CommitPos{})
		if err != nil {
			t.Fatalf("Materialize: %v", err)
		}
		dec, err := DecodeDescriptor(c.ID, mat)
		if err != nil {
			t.Fatalf("DecodeDescriptor: %v", err)
		}
		gotC := dec.(*Consumer)
		if gotC.PausedAt != opt.Some(commitAt) {
			t.Fatalf("PausedAt = %+v, want %v", gotC.PausedAt, commitAt)
		}
		if gotC.Start != c.Start {
			t.Fatalf("Start corrupted: %+v, want %+v", gotC.Start, c.Start)
		}
	})

	t.Run("queue_paused_at_preserves_origin_default_bytes", func(t *testing.T) {
		q := newQueue(9)
		q.Schema.Columns[3].HasOriginDefault = true
		payload := append([]byte("pfx_"), needleBytes...)
		q.Schema.Columns[3].OriginDefault = append([]byte{byte(len(payload) + 1)}, payload...)

		tmpl, err := EncodePausedDescriptorCommitFill(q)
		if err != nil {
			t.Fatalf("EncodePausedDescriptorCommitFill: %v", err)
		}
		if got := bytes.Count(tmpl.Placeholder(), needleBytes); got != 2 {
			t.Fatalf("expected 2 occurrences of needle bytes (origin_default, paused_at), got %d", got)
		}
		mat, err := tmpl.Materialize(commitAt, commitrequest.CommitPos{})
		if err != nil {
			t.Fatalf("Materialize: %v", err)
		}
		dec, err := DecodeDescriptor(q.ID, mat)
		if err != nil {
			t.Fatalf("DecodeDescriptor: %v", err)
		}
		gotQ := dec.(*Queue)
		if !bytes.Equal(gotQ.Schema.Columns[3].OriginDefault, q.Schema.Columns[3].OriginDefault) {
			t.Fatalf("origin_default corrupted: %x, want %x", gotQ.Schema.Columns[3].OriginDefault, q.Schema.Columns[3].OriginDefault)
		}
		if gotQ.PausedAt != opt.Some(commitAt) {
			t.Fatalf("PausedAt = %+v, want %v", gotQ.PausedAt, commitAt)
		}
	})

	t.Run("schedule_anchor_and_paused_at_preserve_other_fields_and_raw_cron_bytes", func(t *testing.T) {
		s := newSchedule(10)
		s.PausedAt = opt.Some(ids.EpochMicros(atCommitMicros))
		s.Anchor = PendingCommitTime()

		tmpl, ok, err := EncodeDescriptorCommitFill(s)
		if err != nil || !ok {
			t.Fatalf("EncodeDescriptorCommitFill = (ok=%v, err=%v), want (true, nil)", ok, err)
		}
		if got := bytes.Count(tmpl.Placeholder(), needleBytes); got != 2 {
			t.Fatalf("expected 2 occurrences of needle bytes (paused_at, anchor), got %d", got)
		}
		mat, err := tmpl.Materialize(commitAt, commitrequest.CommitPos{})
		if err != nil {
			t.Fatalf("Materialize: %v", err)
		}
		dec, err := DecodeDescriptor(s.ID, mat)
		if err != nil {
			t.Fatalf("DecodeDescriptor: %v", err)
		}
		gotS := dec.(*Schedule)
		if gotS.PausedAt != opt.Some(ids.EpochMicros(atCommitMicros)) {
			t.Fatalf("PausedAt corrupted: %+v", gotS.PausedAt)
		}
		if gotS.Anchor != CommitTimeAt(commitAt) {
			t.Fatalf("Anchor = %+v, want %v", gotS.Anchor, CommitTimeAt(commitAt))
		}

		// Raw wire ScheduleDescriptor whose cron bytes embed literal
		// math.MinInt64 LE bytes — protowire skips field 1 bytes and modifies
		// only the requested fixed64 field (15 or 16).
		var inner []byte
		inner = protowire.AppendBytes(protowire.AppendTag(inner, 1, protowire.BytesType), append(append([]byte("cron_"), needleBytes...), "_end"...))
		inner = protowire.AppendFixed64(protowire.AppendTag(inner, schedulePausedAtField, protowire.Fixed64Type), binary.LittleEndian.Uint64(needleBytes))
		pausedOff := len(inner) - 8
		inner = protowire.AppendFixed64(protowire.AppendTag(inner, scheduleAnchorField, protowire.Fixed64Type), binary.LittleEndian.Uint64(needleBytes))
		anchorOff := len(inner) - 8
		outer := protowire.AppendBytes(protowire.AppendTag(nil, descriptorScheduleField, protowire.BytesType), inner)
		innerStart := len(outer) - len(inner)
		for _, tc := range []struct {
			field protowire.Number
			off   int
		}{
			{schedulePausedAtField, innerStart + pausedOff},
			{scheduleAnchorField, innerStart + anchorOff},
		} {
			rawTmpl, err := descriptorFieldTemplate(outer, descriptorScheduleField, tc.field)
			if err != nil {
				t.Fatalf("descriptorFieldTemplate(field %d): %v", tc.field, err)
			}
			filled, err := rawTmpl.Materialize(commitAt, commitrequest.CommitPos{})
			if err != nil {
				t.Fatal(err)
			}
			assertOnlySpanChanged(t, outer, filled, tc.off, commitAtLE)
		}
	})
}

func TestEncodeDescriptorAndControlStateCommitFillEdges(t *testing.T) {
	if _, ok, err := EncodeDescriptorCommitFill(nil); err != nil || ok {
		t.Fatalf("nil: (%v, %v)", ok, err)
	}
	if _, ok, err := EncodeDescriptorCommitFill((*Consumer)(nil)); err != nil || ok {
		t.Fatalf("typed nil Consumer: (%v, %v)", ok, err)
	}
	if _, ok, err := EncodeDescriptorCommitFill((*Schedule)(nil)); err != nil || ok {
		t.Fatalf("typed nil Schedule: (%v, %v)", ok, err)
	}
	for _, d := range []Descriptor{
		&Namespace{ID: 1},
		NewStream(2),
		NewTable(3),
		newQueue(4),
		newConsumer(5),
		newSchedule(6),
	} {
		if _, ok, err := EncodeDescriptorCommitFill(d); err != nil || ok {
			t.Fatalf("%T non-pending: (%v, %v), want (false, nil)", d, ok, err)
		}
	}

	// Unix epoch (0) is emitted and preserved on pending Consumer and Schedule.
	c := newConsumer(7)
	c.Start = StartTime{At: 1, CommittedAt: PendingCommitTime()}
	ct, ok, err := EncodeDescriptorCommitFill(c)
	if err != nil || !ok {
		t.Fatalf("Consumer pending: (%v, %v)", ok, err)
	}
	mat, err := ct.Materialize(ids.EpochMicrosOf(time.Unix(0, 0)), commitrequest.CommitPos{})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := DecodeDescriptor(c.ID, mat)
	if err != nil {
		t.Fatal(err)
	}
	if got := dec.(*Consumer).Start.(StartTime); got.CommittedAt != CommitTimeAt(0) {
		t.Fatalf("Consumer epoch CommittedAt = %+v, want 0", got.CommittedAt)
	}

	// EncodePausedDescriptorCommitFill rejects nil, non-pausable, and pending descriptors.
	pendingSched := newSchedule(8)
	pendingSched.Anchor = PendingCommitTime()
	for _, bad := range []Descriptor{nil, (*Consumer)(nil), (*Queue)(nil), (*Schedule)(nil), &Namespace{ID: 1}, NewTable(2), NewStream(3), c, pendingSched} {
		if _, err := EncodePausedDescriptorCommitFill(bad); err == nil {
			t.Errorf("EncodePausedDescriptorCommitFill(%T) succeeded, want error", bad)
		}
	}

	// EncodePausedDescriptorCommitFill succeeds for Schedule.
	st, err := EncodePausedDescriptorCommitFill(newSchedule(9))
	if err != nil {
		t.Fatal(err)
	}
	smat, err := st.Materialize(ids.EpochMicros(777), commitrequest.CommitPos{})
	if err != nil {
		t.Fatal(err)
	}
	sdec, err := DecodeDescriptor(9, smat)
	if err != nil {
		t.Fatal(err)
	}
	if sdec.(*Schedule).PausedAt != opt.Some(ids.EpochMicros(777)) {
		t.Fatalf("Schedule PausedAt = %+v, want 777", sdec.(*Schedule).PausedAt)
	}

	// EncodeControlStateCommitFill round-trips pause and resume with exact width.
	base := ControlState{
		OutboxPaused:         true,
		ScheduleResumeMicros: opt.Some(ids.EpochMicros(555)),
	}
	for _, pause := range []bool{true, false} {
		cur := base
		if !pause {
			cur.BackgroundPaused = true
			cur.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(999))
		}
		tmpl, err := EncodeControlStateCommitFill(cur, pause)
		if err != nil {
			t.Fatalf("EncodeControlStateCommitFill(pause=%v): %v", pause, err)
		}
		if tmpl.PlaceholderLen() != tmpl.MaxEncodedLen() {
			t.Fatalf("pause=%v PlaceholderLen=%d != MaxEncodedLen=%d", pause, tmpl.PlaceholderLen(), tmpl.MaxEncodedLen())
		}
		for _, at := range []ids.EpochMicros{0, 1, 1_796_200_000_123_456, -1, math.MaxInt64, math.MinInt64} {
			val, err := tmpl.Materialize(at, commitrequest.CommitPos{})
			if err != nil {
				t.Fatalf("Materialize(pause=%v, at=%d): %v", pause, at, err)
			}
			got, err := DecodeControlState(val)
			if err != nil {
				t.Fatalf("DecodeControlState(pause=%v, at=%d): %v", pause, at, err)
			}
			want := cur
			if pause {
				want.BackgroundPaused = true
				want.BackgroundPausedAtMicros = opt.Some(at)
			} else {
				want.BackgroundPaused = false
				want.BackgroundPausedAtMicros = opt.None[ids.EpochMicros]()
				want.ScheduleResumeMicros = opt.Some(at)
			}
			if got != want {
				t.Fatalf("pause=%v at=%d: got %+v, want %+v", pause, at, got, want)
			}
		}
	}

	if _, err := EncodeControlStateCommitFill(ControlState{BackgroundPaused: true}, true); err == nil {
		t.Fatal("EncodeControlStateCommitFill accepted invalid base ControlState")
	}

	// findProtoFieldValueOffset rejects missing, wrong type, duplicate, and truncated wire data.
	var wire []byte
	wire = protowire.AppendTag(wire, 1, protowire.Fixed64Type)
	wire = protowire.AppendFixed64(wire, 123)
	if _, _, err := findProtoFieldValueOffset(wire, 2, protowire.Fixed64Type); err == nil {
		t.Error("expected missing field error")
	}
	if _, _, err := findProtoFieldValueOffset(wire, 1, protowire.VarintType); err == nil {
		t.Error("expected wrong wire type error")
	}
	dup := append(bytes.Clone(wire), wire...)
	if _, _, err := findProtoFieldValueOffset(dup, 1, protowire.Fixed64Type); err == nil {
		t.Error("expected duplicate field error")
	}
	if _, _, err := findProtoFieldValueOffset(wire[:3], 1, protowire.Fixed64Type); err == nil {
		t.Error("expected truncated field error")
	}
	if _, _, err := findProtoFieldValueOffset([]byte{0xff}, 1, protowire.Fixed64Type); err == nil {
		t.Error("expected truncated tag error")
	}
}

func TestCommitTimeRejectsPendingWireSentinel(t *testing.T) {
	// math.MinInt64 collides with the pending wire sentinel, so EncodeDescriptor
	// must reject it instead of letting DecodeDescriptor return PendingCommitTime.
	c := newConsumer(71)
	c.Start = StartTime{At: 42, CommittedAt: CommitTimeAt(ids.EpochMicros(math.MinInt64))}
	if _, err := EncodeDescriptor(c); err == nil {
		t.Error("Consumer EncodeDescriptor accepted CommitTimeAt(math.MinInt64), want error")
	}
	c.Start = StartTime{At: 42, CommittedAt: CommitTimeAt(ids.EpochMicros(math.MinInt64 + 1))}
	raw, err := EncodeDescriptor(c)
	if err != nil {
		t.Fatalf("Consumer EncodeDescriptor(math.MinInt64+1): %v", err)
	}
	dec, err := DecodeDescriptor(c.ID, raw)
	if err != nil {
		t.Fatalf("Consumer DecodeDescriptor(math.MinInt64+1): %v", err)
	}
	if got := dec.(*Consumer).Start.(StartTime).CommittedAt; got != CommitTimeAt(ids.EpochMicros(math.MinInt64+1)) || got.IsPending() {
		t.Errorf("Consumer math.MinInt64+1 round-trip = %+v (pending=%v)", got, got.IsPending())
	}

	s := newSchedule(72)
	s.Anchor = CommitTimeAt(ids.EpochMicros(math.MinInt64))
	if _, err := EncodeDescriptor(s); err == nil {
		t.Error("Schedule EncodeDescriptor accepted CommitTimeAt(math.MinInt64), want error")
	}
	s.Anchor = CommitTimeAt(ids.EpochMicros(math.MinInt64 + 1))
	raw, err = EncodeDescriptor(s)
	if err != nil {
		t.Fatalf("Schedule EncodeDescriptor(math.MinInt64+1): %v", err)
	}
	dec, err = DecodeDescriptor(s.ID, raw)
	if err != nil {
		t.Fatalf("Schedule DecodeDescriptor(math.MinInt64+1): %v", err)
	}
	if got := dec.(*Schedule).Anchor; got != CommitTimeAt(ids.EpochMicros(math.MinInt64+1)) || got.IsPending() {
		t.Errorf("Schedule math.MinInt64+1 round-trip = %+v (pending=%v)", got, got.IsPending())
	}
}
