package jobfmt

import (
	"bytes"
	"encoding/binary"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestRangeFieldsOffsetWalkSkipsDecoyPlaceholderBytesInStringFields(t *testing.T) {
	// Embed valid protowire tag+fixed64(PlaceholderCommitTime) sequences inside
	// every string payload field (statement, tenant.tenant_id, jwt.subject,
	// failure.message) directly on the wire to prove rangeFields skips payload
	// bytes rather than scanning raw content.
	makeDecoy := func(fieldNum protowire.Number) []byte {
		var b []byte
		b = protowire.AppendTag(b, fieldNum, protowire.Fixed64Type)
		return protowire.AppendFixed64(b, uint64(PlaceholderCommitTime))
	}
	decoy5 := makeDecoy(jobStartedAtField)
	decoy6 := makeDecoy(jobFinishedAtField)
	decoy14 := makeDecoy(dmlFrozenNowField)
	allDecoys := bytes.Join([][]byte{decoy5, decoy6, decoy14}, nil)

	var dmlMsg []byte
	var tenantMsg []byte
	tenantMsg = protowire.AppendTag(tenantMsg, 2, protowire.BytesType)
	tenantMsg = protowire.AppendBytes(tenantMsg, allDecoys)
	dmlMsg = protowire.AppendTag(dmlMsg, 6, protowire.BytesType)
	dmlMsg = protowire.AppendBytes(dmlMsg, tenantMsg)
	dmlMsg = protowire.AppendTag(dmlMsg, dmlFrozenNowField, protowire.Fixed64Type)
	wantFrozenRel := len(dmlMsg)
	dmlMsg = protowire.AppendFixed64(dmlMsg, uint64(PlaceholderCommitTime))

	var jwtMsg []byte
	jwtMsg = protowire.AppendTag(jwtMsg, 2, protowire.BytesType)
	jwtMsg = protowire.AppendBytes(jwtMsg, allDecoys)
	var credMsg []byte
	credMsg = protowire.AppendTag(credMsg, 2, protowire.BytesType)
	credMsg = protowire.AppendBytes(credMsg, jwtMsg)
	var ownerMsg []byte
	ownerMsg = protowire.AppendTag(ownerMsg, 4, protowire.BytesType)
	ownerMsg = protowire.AppendBytes(ownerMsg, credMsg)

	var failureMsg []byte
	failureMsg = protowire.AppendTag(failureMsg, 2, protowire.BytesType)
	failureMsg = protowire.AppendBytes(failureMsg, allDecoys)

	var msg []byte
	msg = protowire.AppendTag(msg, 2, protowire.BytesType)
	msg = protowire.AppendBytes(msg, allDecoys)
	msg = protowire.AppendTag(msg, jobStartedAtField, protowire.Fixed64Type)
	wantStarted := len(msg)
	msg = protowire.AppendFixed64(msg, uint64(PlaceholderCommitTime))
	msg = protowire.AppendTag(msg, jobFinishedAtField, protowire.Fixed64Type)
	wantFinished := len(msg)
	msg = protowire.AppendFixed64(msg, uint64(PlaceholderCommitTime))
	msg = protowire.AppendTag(msg, 8, protowire.BytesType)
	msg = protowire.AppendBytes(msg, ownerMsg)
	msg = protowire.AppendTag(msg, 9, protowire.BytesType)
	msg = protowire.AppendBytes(msg, failureMsg)
	msg = protowire.AppendTag(msg, jobDMLSpecField, protowire.BytesType)
	msg = protowire.AppendBytes(msg, dmlMsg)
	wantFrozen := len(msg) - len(dmlMsg) + wantFrozenRel

	gotStarted, gotFrozen, err := findStartedAndFrozenOffsets(msg)
	if err != nil {
		t.Fatalf("findStartedAndFrozenOffsets: %v", err)
	}
	if gotStarted != wantStarted || gotFrozen != wantFrozen {
		t.Fatalf("got (started=%d, frozen=%d), want (%d, %d)", gotStarted, gotFrozen, wantStarted, wantFrozen)
	}
	gotFinished, err := findFixed64FieldOffset(msg, jobFinishedAtField, "finished_at_micros")
	if err != nil {
		t.Fatalf("findFixed64FieldOffset(finished_at_micros): %v", err)
	}
	if gotFinished != wantFinished {
		t.Fatalf("got finished=%d, want %d", gotFinished, wantFinished)
	}
	for name, off := range map[string]int{
		"started":  gotStarted,
		"finished": gotFinished,
		"frozen":   gotFrozen,
	} {
		if v := binary.LittleEndian.Uint64(msg[off : off+8]); v != uint64(PlaceholderCommitTime) {
			t.Fatalf("%s offset %d holds %x, want %x", name, off, v, uint64(PlaceholderCommitTime))
		}
	}
}
