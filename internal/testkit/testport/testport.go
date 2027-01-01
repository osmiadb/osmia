// Package testport holds the ports of the test-only build of osmia. The
// test-only build is the build with the osmiatest build tag. It has four
// ports:
//
//   - fault injection, which makes the disk, the clock, or the network fail at
//     a named point, or stall there until the test turns the fault off,
//   - scene counters, which count how many times a named scene happened,
//   - defect switches, which turn on a named defect on purpose,
//   - small thresholds, which make internal sizes small, so that a short run
//     reaches the paths that these sizes start.
//
// The release build has none of them. In the release build, each function of
// this package does nothing and returns the zero value. The compiler inlines
// these functions and removes them, so the release binary contains no code and
// no data of this package. The ports are not public RPCs.
//
// A test outside the process drives the ports through a control connection.
// The test listens on a Unix domain socket and puts its path in the
// environment variable that ControlEnv names. At start, the test-only build
// connects to that socket and waits until the test sends the resume request.
// So the test can set faults and defects before the process does anything
// else. The release build ignores the variable.
//
// The control connection carries one JSON object on each line. Each request
// gets one response line. A request has the member "op". A response has the
// member "error" when the request failed. The stalled request answers when
// at least one goroutine stalls at the point of the fault, with the number of
// the goroutines that stall there. With a count, it answers when at least
// that number of goroutines stall there. So the test learns that the process
// reached the point before it goes on. The pass request lets the goroutines
// that stall at the point go on, with the number of them, and leaves the
// fault on. So a goroutine that comes to the point again stalls there
// again, and the test can stop a loop of the process at each of its turns.
// A waiter that must not wait, such as a step of a background task, counts
// as a stall through Hold, and the ports wake it when a stall would go on.
//
// The clock request is the fault of the clock of the operating system, as
// the process reads it through OSClock. Its name is the clock fault
// os_clock. Until the first clock request, that clock is the clock
// of the operating system. The first clock request sets it to a time, and
// stops it there. From then on, it moves only when a clock request sets it
// to a time, or advances it by a duration. So a test can put the time
// exactly where a limit is. The response has the time of the clock after
// the request. A move fires no timer of the operating system, so a waiter
// for a time of that clock reads the clock again at each move, through
// OnOSClockMove.
//
//	{"op":"ports"}                                   {"ports":["fault","scene","defect","threshold"],"fault_kinds":["disk","clock","network"]}
//	{"op":"fault","kind":"disk","name":"n","on":true} {}
//	{"op":"stalled","kind":"disk","name":"n"}        {"count":1}
//	{"op":"stalled","kind":"disk","name":"n","count":3} {"count":3}
//	{"op":"pass","kind":"disk","name":"n"}           {"count":1}
//	{"op":"defect","name":"n","on":true}             {}
//	{"op":"scene","name":"n"}                        {"count":0}
//	{"op":"threshold","on":true}                     {}
//	{"op":"clock","name":"os_clock","set":"2100-01-01T00:00:00Z"} {"now":"2100-01-01T00:00:00Z"}
//	{"op":"clock","name":"os_clock","advance":"5m"}  {"now":"2100-01-01T00:05:00Z"}
//	{"op":"space","name":"disk_space","mode":"avail","avail_bytes":1024} {"avail_bytes":1024,"used_bytes":0,"now":"2100-01-01T00:05:00Z","space_gen":1}
//	{"op":"space","name":"disk_space","mode":"cap","cap_bytes":4096,"enospc":true} {"avail_bytes":4096,"used_bytes":0,"now":"2100-01-01T00:05:00Z","space_gen":2}
//	{"op":"space","name":"disk_space","mode":"clear"} {"avail_bytes":0,"used_bytes":0,"now":"2100-01-01T00:05:00Z","space_gen":3}
//	{"op":"clone_pinned"}                            {"pinned_clone_bytes":0}
//	{"op":"resume"}                                  {}
package testport

import "time"

// ControlEnv names the environment variable that holds the path of the Unix
// domain socket of the control connection.
const ControlEnv = "OSMIA_TEST_CONTROL"

// FaultKind is the kind of thing outside the process that a fault makes fail.
type FaultKind string

const (
	Disk    FaultKind = "disk"
	Clock   FaultKind = "clock"
	Network FaultKind = "network"
)

// DiskSpaceRequest describes a simulated disk-space transition.
// The types DiskSpaceAvail, DiskSpaceCap, and DiskSpaceClear are the only
// implementations.
//
//sumtype:decl
type DiskSpaceRequest interface {
	isDiskSpaceRequest()
}

// DiskSpaceAvail overrides reported available space to AvailBytes.
type DiskSpaceAvail struct {
	AvailBytes uint64
}

// DiskSpaceCap enforces a simulated capacity limit of CapBytes. When ENOSPC is
// true, growing writes and truncates past CapBytes fail with ENOSPC.
type DiskSpaceCap struct {
	CapBytes uint64
	ENOSPC   bool
}

// DiskSpaceClear disables any active simulated disk-space override.
type DiskSpaceClear struct{}

func (DiskSpaceAvail) isDiskSpaceRequest() {}
func (DiskSpaceCap) isDiskSpaceRequest()   {}
func (DiskSpaceClear) isDiskSpaceRequest() {}

// DiskSpaceReply reports the effective simulated disk-space state and the
// server clock reading at the time of the transition.
type DiskSpaceReply struct {
	AvailBytes uint64
	UsedBytes  uint64
	Now        time.Time
}
