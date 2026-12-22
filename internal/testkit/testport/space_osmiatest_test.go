//go:build osmiatest

package testport

import (
	"encoding/json/v2"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func resetDiskSpaceForTest(t *testing.T) {
	t.Helper()
	reset := func() {
		spaceMu.Lock()
		clear(spaceHandlers)
		spacePending = nil
		spaceApplying = nil
		spaceMu.Unlock()
	}
	reset()
	clockMu.Lock()
	prevClock := spaceClock
	clockMu.Unlock()
	t.Cleanup(func() {
		reset()
		clockMu.Lock()
		spaceClock = prevClock
		clockMu.Unlock()
	})
}

func TestSpaceControlOpAndRejections(t *testing.T) {
	resetDiskSpaceForTest(t)

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	SetClock(func() time.Time { return now })

	// Pre-bind space control request while os_clock is running returns non-empty now.
	rPre := handle([]byte(`{"op":"space","name":"disk_space","mode":"cap","cap_bytes":1234,"enospc":true}`), func() {})
	if rPre.Error != "" {
		t.Fatalf("pre-bind space cap failed: %s", rPre.Error)
	}
	if rPre.Now != now.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("pre-bind space reply now = %q, want %q", rPre.Now, now.UTC().Format(time.RFC3339Nano))
	}
	if rPre.SpaceGen == nil || *rPre.SpaceGen == 0 {
		t.Fatalf("expected positive space_gen, got %+v", rPre.SpaceGen)
	}
	genStart := *rPre.SpaceGen

	// Concurrent SetDiskSpace arriving during initial override apply waits and runs after it.
	synctest.Test(t, func(t *testing.T) {
		var order []DiskSpaceRequest
		entered := make(chan struct{})
		release := make(chan struct{})
		var rm1 func()
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				var err error
				rm1, err = OnDiskSpace(func(req DiskSpaceRequest) (DiskSpaceReply, error) {
					order = append(order, req)
					if _, isCap := req.(DiskSpaceCap); isCap {
						close(entered)
						<-release
					}
					return DiskSpaceReply{Now: now}, nil
				})
				return err
			}
			<-entered
			_, _, err := SetDiskSpace(DiskSpaceAvail{AvailBytes: 77})
			return err
		})
		<-entered
		synctest.Wait()
		if len(order) != 1 {
			t.Fatalf("SetDiskSpace ran before initial override finished: order = %#v", order)
		}
		close(release)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(rm1)
		if len(order) != 2 || order[0] != (DiskSpaceCap{CapBytes: 1234, ENOSPC: true}) || order[1] != (DiskSpaceAvail{AvailBytes: 77}) {
			t.Fatalf("apply order = %#v, want [Cap(1234,true), Avail(77)]", order)
		}
	})

	// Removing an older registration leaves a newer registration active.
	h1Called := 0
	rm1, err := OnDiskSpace(func(DiskSpaceRequest) (DiskSpaceReply, error) {
		h1Called++
		return DiskSpaceReply{Now: now}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	called := 0
	rm2, err := OnDiskSpace(func(req DiskSpaceRequest) (DiskSpaceReply, error) {
		called++
		// Verify neither testport.mu nor spaceMu is held during handler execution.
		_ = Fault(Disk, SyncStall)
		_ = DiskSpaceGen()
		switch r := req.(type) {
		case DiskSpaceAvail:
			return DiskSpaceReply{AvailBytes: r.AvailBytes, UsedBytes: 11, Now: now}, nil
		case DiskSpaceCap:
			return DiskSpaceReply{AvailBytes: r.CapBytes - 22, UsedBytes: 22, Now: now}, nil
		case DiskSpaceClear:
			return DiskSpaceReply{AvailBytes: 99, UsedBytes: 22, Now: now}, nil
		default:
			return DiskSpaceReply{Now: now}, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rm2)
	rm1()

	// avail_bytes=0 must appear in JSON reply along with used_bytes, now, space_gen.
	rAvail := handle([]byte(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":0}`), func() {})
	if rAvail.Error != "" {
		t.Fatalf("space avail failed: %s", rAvail.Error)
	}
	if h1Called != 0 {
		t.Fatalf("detached older handler called %d times, want 0", h1Called)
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

func TestOnDiskSpaceClearsApplyingOnPanic(t *testing.T) {
	resetDiskSpaceForTest(t)
	if _, _, err := SetDiskSpace(DiskSpaceCap{CapBytes: 100, ENOSPC: true}); err != nil {
		t.Fatal(err)
	}
	var panickingCalls int
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = OnDiskSpace(func(DiskSpaceRequest) (DiskSpaceReply, error) {
			panickingCalls++
			panic("boom")
		})
	}()
	if recovered != "boom" {
		t.Fatalf("recovered = %v, want boom", recovered)
	}
	spaceMu.Lock()
	applying := spaceApplying
	handlers := len(spaceHandlers)
	spaceMu.Unlock()
	if applying != nil {
		t.Fatal("spaceApplying remained non-nil after handler panic")
	}
	if handlers != 0 {
		t.Fatalf("spaceHandlers has %d entries after handler panic, want 0", handlers)
	}
	if _, _, err := SetDiskSpace(DiskSpaceAvail{AvailBytes: 42}); err != nil {
		t.Fatalf("SetDiskSpace after handler panic failed: %v", err)
	}
	if panickingCalls != 1 {
		t.Fatalf("panicking handler called %d times, want 1", panickingCalls)
	}
}
