//go:build osmiatest

package testport

import (
	"encoding/json/v2"
	"strings"
	"testing"
	"time"
)

func TestSpaceControlOpAndRejections(t *testing.T) {
	// Reset global state cleanly.
	_, cleanup := OnDiskSpace(nil)
	cleanup()
	t.Cleanup(func() {
		_, rm := OnDiskSpace(nil)
		rm()
	})

	// Pending startup override before handler registration is consumed once.
	_, genStart, err := SetDiskSpace(DiskSpaceRequest{Mode: DiskSpaceCap, CapBytes: 1234, ENOSPC: true})
	if err != nil {
		t.Fatal(err)
	}
	if genStart == 0 {
		t.Fatal("expected positive space_gen")
	}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	called := 0
	initReq, remove := OnDiskSpace(func(req DiskSpaceRequest) (DiskSpaceReply, error) {
		called++
		// Verify neither testport.mu nor spaceMu is held during handler execution.
		_ = Fault(Disk, SyncStall)
		_ = DiskSpaceGen()
		switch req.Mode {
		case DiskSpaceAvail:
			return DiskSpaceReply{AvailBytes: req.AvailBytes, UsedBytes: 11, Now: now}, nil
		case DiskSpaceCap:
			return DiskSpaceReply{AvailBytes: req.CapBytes - 22, UsedBytes: 22, Now: now}, nil
		case DiskSpaceClear:
			return DiskSpaceReply{AvailBytes: 99, UsedBytes: 22, Now: now}, nil
		}
		return DiskSpaceReply{Now: now}, nil
	})
	t.Cleanup(remove)
	gotInit, ok := initReq.Get()
	if !ok || gotInit != (DiskSpaceRequest{Mode: DiskSpaceCap, CapBytes: 1234, ENOSPC: true}) {
		t.Fatalf("pending initial request = (%+v, %v), want cap=1234 enospc=true", gotInit, ok)
	}

	// Second OnDiskSpace sees no leftover pending request.
	secondInit, rm2 := OnDiskSpace(nil)
	rm2()
	if secondInit.IsSome() {
		t.Fatalf("expected pending request to be consumed, got %+v", secondInit)
	}
	// Re-bind handler for JSON tests.
	_, remove = OnDiskSpace(func(req DiskSpaceRequest) (DiskSpaceReply, error) {
		called++
		_ = Fault(Disk, SyncStall)
		_ = DiskSpaceGen()
		switch req.Mode {
		case DiskSpaceAvail:
			return DiskSpaceReply{AvailBytes: req.AvailBytes, UsedBytes: 11, Now: now}, nil
		case DiskSpaceCap:
			return DiskSpaceReply{AvailBytes: req.CapBytes - 22, UsedBytes: 22, Now: now}, nil
		case DiskSpaceClear:
			return DiskSpaceReply{AvailBytes: 99, UsedBytes: 22, Now: now}, nil
		}
		return DiskSpaceReply{Now: now}, nil
	})
	t.Cleanup(remove)

	// avail_bytes=0 must appear in JSON reply along with used_bytes, now, space_gen.
	rAvail := handle([]byte(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":0}`), func() {})
	if rAvail.Error != "" {
		t.Fatalf("space avail failed: %s", rAvail.Error)
	}
	raw, err := json.Marshal(rAvail)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"avail_bytes", "used_bytes", "now", "space_gen"} {
		if _, ok := m[k]; !ok {
			t.Fatalf("space reply missing %q: %s", k, raw)
		}
	}
	if _, err := time.Parse(time.RFC3339Nano, rAvail.Now); err != nil {
		t.Fatalf("invalid RFC3339Nano now %q: %v", rAvail.Now, err)
	}
	if *rAvail.AvailBytes != 0 || *rAvail.UsedBytes != 11 || *rAvail.SpaceGen <= genStart {
		t.Fatalf("unexpected avail reply: %+v", rAvail)
	}

	rCap := handle([]byte(`{"op":"space","name":"disk_space","mode":"cap","cap_bytes":1000,"enospc":true}`), func() {})
	if rCap.Error != "" || *rCap.AvailBytes != 978 || *rCap.UsedBytes != 22 || *rCap.SpaceGen <= *rAvail.SpaceGen {
		t.Fatalf("unexpected cap reply: %+v", rCap)
	}
	rClear := handle([]byte(`{"op":"space","name":"disk_space","mode":"clear"}`), func() {})
	if rClear.Error != "" || *rClear.AvailBytes != 99 || *rClear.SpaceGen <= *rCap.SpaceGen {
		t.Fatalf("unexpected clear reply: %+v", rClear)
	}
	if called != 3 {
		t.Fatalf("handler called %d times, want 3", called)
	}

	// fault, stalled, and pass reject disk_space and point callers to space.
	for _, req := range []string{
		`{"op":"fault","kind":"disk","name":"disk_space","on":true}`,
		`{"op":"stalled","kind":"disk","name":"disk_space"}`,
		`{"op":"pass","kind":"disk","name":"disk_space"}`,
	} {
		resp := handle([]byte(req), func() {})
		if !strings.Contains(resp.Error, "space") {
			t.Errorf("%s error = %q, want mention of space", req, resp.Error)
		}
	}

	// Invalid space requests fail cleanly.
	for _, req := range []string{
		`{"op":"space","name":"stall","mode":"clear"}`,
		`{"op":"space","name":"unknown_disk","mode":"clear"}`,
		`{"op":"space","name":"disk_space","mode":"avail"}`,
		`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":1,"cap_bytes":2}`,
		`{"op":"space","name":"disk_space","mode":"cap"}`,
		`{"op":"space","name":"disk_space","mode":"cap","cap_bytes":1,"avail_bytes":2}`,
		`{"op":"space","name":"disk_space","mode":"clear","enospc":true}`,
		`{"op":"space","name":"disk_space","mode":"bad"}`,
	} {
		resp := handle([]byte(req), func() {})
		if resp.Error == "" {
			t.Errorf("%s unexpectedly succeeded", req)
		}
	}

	// Unknown op lists space.
	rUnknown := handle([]byte(`{"op":"nope"}`), func() {})
	if !strings.Contains(rUnknown.Error, "space") {
		t.Errorf("unknown op error = %q, want mention of space", rUnknown.Error)
	}
}
