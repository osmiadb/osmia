package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	descriptorConsumerField protowire.Number = 4
	descriptorQueueField    protowire.Number = 6
	descriptorScheduleField protowire.Number = 7

	consumerPausedAtField         protowire.Number = 19
	consumerStartCommittedAtField protowire.Number = 25
	queuePausedAtField            protowire.Number = 18
	schedulePausedAtField         protowire.Number = 15
	scheduleAnchorField           protowire.Number = 16

	controlStateScheduleResumeField     protowire.Number = 3
	controlStateBackgroundPausedAtField protowire.Number = 4
)

// EncodeDescriptorCommitFill encodes d as a ValueTemplate when d holds a
// pending commit time (*Consumer start_committed_at_micros or *Schedule
// anchor_micros). It returns (zero, false, nil) when d has no pending commit
// time. The span offset is extracted by walking Protobuf wire tags so user
// strings matching the placeholder bytes are never touched.
func EncodeDescriptorCommitFill(d Descriptor) (commitrequest.ValueTemplate, bool, error) {
	if d == nil {
		return commitrequest.ValueTemplate{}, false, nil
	}
	switch v := d.(type) {
	case *Consumer:
		if v == nil || !v.FillsCommitTime() {
			return commitrequest.ValueTemplate{}, false, nil
		}
		raw, err := EncodeDescriptor(v)
		if err != nil {
			return commitrequest.ValueTemplate{}, false, err
		}
		tmpl, err := descriptorFieldTemplate(raw, descriptorConsumerField, consumerStartCommittedAtField)
		if err != nil {
			return commitrequest.ValueTemplate{}, false, err
		}
		return tmpl, true, nil
	case *Schedule:
		if v == nil || !v.FillsCommitTime() {
			return commitrequest.ValueTemplate{}, false, nil
		}
		raw, err := EncodeDescriptor(v)
		if err != nil {
			return commitrequest.ValueTemplate{}, false, err
		}
		tmpl, err := descriptorFieldTemplate(raw, descriptorScheduleField, scheduleAnchorField)
		if err != nil {
			return commitrequest.ValueTemplate{}, false, err
		}
		return tmpl, true, nil
	case *Namespace, *NominalType, *Table, *Stream, *Queue, *Event:
		return commitrequest.ValueTemplate{}, false, nil
	}
	return commitrequest.ValueTemplate{}, false, nil
}

// EncodePausedDescriptorCommitFill returns a ValueTemplate encoding a clone
// of d (*Consumer, *Queue, or *Schedule) with PausedAt set to the commit-time
// placeholder and a FillCommitTimeMicrosLE64 span over paused_at_micros. It
// rejects a *Consumer or *Schedule that also has a pending start or anchor
// commit time so no second placeholder remains unfilled.
func EncodePausedDescriptorCommitFill(d Descriptor) (commitrequest.ValueTemplate, error) {
	if d == nil {
		return commitrequest.ValueTemplate{}, errors.New("encode paused descriptor commit fill: descriptor is nil")
	}
	var (
		clone       Descriptor
		kindField   protowire.Number
		targetField protowire.Number
	)
	switch v := d.(type) {
	case *Consumer:
		if v == nil {
			return commitrequest.ValueTemplate{}, errors.New("encode paused descriptor commit fill: consumer descriptor is nil")
		}
		if v.FillsCommitTime() {
			return commitrequest.ValueTemplate{}, fmt.Errorf("encode paused descriptor commit fill: consumer %d has pending start commit time", v.ID)
		}
		c := v.Clone()
		c.PausedAt = opt.Some(ids.EpochMicros(atCommitMicros))
		clone, kindField, targetField = c, descriptorConsumerField, consumerPausedAtField
	case *Queue:
		if v == nil {
			return commitrequest.ValueTemplate{}, errors.New("encode paused descriptor commit fill: queue descriptor is nil")
		}
		q := v.Clone()
		q.PausedAt = opt.Some(ids.EpochMicros(atCommitMicros))
		clone, kindField, targetField = q, descriptorQueueField, queuePausedAtField
	case *Schedule:
		if v == nil {
			return commitrequest.ValueTemplate{}, errors.New("encode paused descriptor commit fill: schedule descriptor is nil")
		}
		if v.FillsCommitTime() {
			return commitrequest.ValueTemplate{}, fmt.Errorf("encode paused descriptor commit fill: schedule %d has pending anchor commit time", v.ID)
		}
		s := v.Clone()
		s.PausedAt = opt.Some(ids.EpochMicros(atCommitMicros))
		clone, kindField, targetField = s, descriptorScheduleField, schedulePausedAtField
	case *Namespace, *NominalType, *Table, *Stream, *Event:
		return commitrequest.ValueTemplate{}, fmt.Errorf("encode paused descriptor commit fill: descriptor %T cannot be paused", d)
	}
	raw, err := EncodeDescriptor(clone)
	if err != nil {
		return commitrequest.ValueTemplate{}, err
	}
	return descriptorFieldTemplate(raw, kindField, targetField)
}

// EncodeControlStateCommitFill returns a ValueTemplate for a control_state
// transition from base to paused (pause == true) or resumed (pause == false).
// The target optional int64 field uses -1 as its placeholder so it occupies
// the maximum 10-byte varint width (PlaceholderLen == MaxEncodedLen).
func EncodeControlStateCommitFill(base ControlState, pause bool) (commitrequest.ValueTemplate, error) {
	if err := validateControlState(base); err != nil {
		return commitrequest.ValueTemplate{}, fmt.Errorf("encode control_state commit fill: %w", err)
	}
	provisional := base
	targetField := controlStateScheduleResumeField
	if pause {
		provisional.BackgroundPaused = true
		provisional.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(-1))
		targetField = controlStateBackgroundPausedAtField
	} else {
		provisional.BackgroundPaused = false
		provisional.BackgroundPausedAtMicros = opt.None[ids.EpochMicros]()
		provisional.ScheduleResumeMicros = opt.Some(ids.EpochMicros(-1))
	}
	raw, err := EncodeControlState(provisional)
	if err != nil {
		return commitrequest.ValueTemplate{}, err
	}
	off, valLen, err := findProtoFieldValueOffset(raw, targetField, protowire.VarintType)
	if err != nil {
		return commitrequest.ValueTemplate{}, fmt.Errorf("locate control_state field %d: %w", targetField, err)
	}
	if valLen != binary.MaxVarintLen64 {
		return commitrequest.ValueTemplate{}, fmt.Errorf("control_state field %d placeholder has varint length %d, want %d", targetField, valLen, binary.MaxVarintLen64)
	}
	return commitrequest.NewValueTemplate(raw, commitrequest.FillSpan{
		Offset: off,
		Len:    valLen,
		Value:  commitrequest.FillCommitTimeProtoInt64,
	})
}

func descriptorFieldTemplate(raw []byte, kindField, targetField protowire.Number) (commitrequest.ValueTemplate, error) {
	outerStart, outerLen, err := findProtoFieldValueOffset(raw, kindField, protowire.BytesType)
	if err != nil {
		return commitrequest.ValueTemplate{}, fmt.Errorf("locate descriptor field %d: %w", kindField, err)
	}
	inner, totalLen := protowire.ConsumeBytes(raw[outerStart : outerStart+outerLen])
	if totalLen < 0 {
		return commitrequest.ValueTemplate{}, fmt.Errorf("decode descriptor field %d bytes: %w", kindField, protowire.ParseError(totalLen))
	}
	innerStart := outerStart + (totalLen - len(inner))
	relOff, valLen, err := findProtoFieldValueOffset(inner, targetField, protowire.Fixed64Type)
	if err != nil {
		return commitrequest.ValueTemplate{}, fmt.Errorf("locate field %d in descriptor kind %d: %w", targetField, kindField, err)
	}
	if valLen != 8 {
		return commitrequest.ValueTemplate{}, fmt.Errorf("descriptor kind %d field %d has fixed64 length %d, want 8", kindField, targetField, valLen)
	}
	return commitrequest.NewValueTemplate(raw, commitrequest.FillSpan{
		Offset: innerStart + relOff,
		Len:    8,
		Value:  commitrequest.FillCommitTimeMicrosLE64,
	})
}

// findProtoFieldValueOffset walks top-level wire tags in msg and returns the
// byte offset and length of wantNum's value bytes (excluding the tag). Length-
// delimited fields are skipped in O(1) per length prefix.
func findProtoFieldValueOffset(msg []byte, wantNum protowire.Number, wantType protowire.Type) (offset, length int, err error) {
	pos := 0
	found := false
	for pos < len(msg) {
		num, typ, tagLen := protowire.ConsumeTag(msg[pos:])
		if tagLen < 0 {
			return 0, 0, fmt.Errorf("consume protobuf tag at offset %d: %w", pos, protowire.ParseError(tagLen))
		}
		valStart := pos + tagLen
		valLen := protowire.ConsumeFieldValue(num, typ, msg[valStart:])
		if valLen < 0 {
			return 0, 0, fmt.Errorf("consume protobuf field %d value at offset %d: %w", num, valStart, protowire.ParseError(valLen))
		}
		if num == wantNum {
			if typ != wantType {
				return 0, 0, fmt.Errorf("protobuf field %d has wire type %d, want %d", num, typ, wantType)
			}
			if found {
				return 0, 0, fmt.Errorf("protobuf field %d appears more than once", num)
			}
			offset = valStart
			length = valLen
			found = true
		}
		pos = valStart + valLen
	}
	if !found {
		return 0, 0, fmt.Errorf("protobuf field %d not found", wantNum)
	}
	return offset, length, nil
}
