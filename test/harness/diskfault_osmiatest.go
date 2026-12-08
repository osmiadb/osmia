//go:build osmiatest

package harness

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// diskFaultsBuilt says whether this build can inject the faults of the disk.
const diskFaultsBuilt = true

// faultDisk returns a disk that passes each operation to disk, and makes the
// operations of faults fail. It calls injected, when it is not nil, before
// each operation that it makes fail, and before a kill of a fault with Kill.
// It checks SE-10 after a failed operation that changes a file of the
// storage engine, as se10State says. It gives after, when it is not nil, the
// violation that it finds, and "" when a break of the engine takes that
// violation back. It sets the hook of the breaks of the storage engine of
// the process.
func faultDisk(disk vfs.FS, faults []DiskFault, injected func(), after func(what string)) (vfs.FS, error) {
	if len(faults) == 0 {
		return disk, nil
	}
	in, err := newInjector(faults, injected, after)
	if err != nil {
		return nil, err
	}
	kv.SetBreakHook(in.broke)
	columnar.SetBreakHook(in.broke)
	stream.SetBreakHook(in.broke)
	columnar.SetWriterHook(watchWriter)
	stream.SetStepHook(watchStreamStep)
	return vfs.NewFault(disk, in.inject), nil
}

// newInjector returns the injector of faults, with the functions injected
// and after of faultDisk.
func newInjector(faults []DiskFault, injected func(), after func(what string)) (*injector, error) {
	in := &injector{faults: faults, seen: make([]int, len(faults)), injected: injected, after: after}
	for _, f := range faults {
		c, ok := diskClasses[f.Op]
		if !ok {
			return nil, fmt.Errorf("a fault of the disk has the class %q; the classes are %s, %s, and %s", f.Op, DiskWrite, DiskSync, DiskRead)
		}
		switch f.Step {
		case "", StepFlush, StepMerge, StepColumnarFlush, StepColumnarMerge, StepColumnarRewrite, StepStreamCompact:
		default:
			return nil, fmt.Errorf("a fault of the disk waits for the step %q; the steps are %s, %s, %s, %s, %s, and %s", f.Step, StepFlush, StepMerge, StepColumnarFlush, StepColumnarMerge, StepColumnarRewrite, StepStreamCompact)
		}
		in.classes = append(in.classes, c)
	}
	return in, nil
}

// diskClasses holds the class of vfs.Fault of each class of a DiskFault.
var diskClasses = map[string]vfs.Class{
	DiskWrite: vfs.ClassWrite,
	DiskSync:  vfs.ClassSync,
	DiskRead:  vfs.ClassRead,
}

// se10State is the state of the check of SE-10 on the operations that
// change a file of the storage engine.
//
// A failure of such an operation breaks the engine. The goroutine that gets
// the failure breaks it, after the operation returns, with the error of the
// operation as the first error. The break waits for the operations that
// change the disk and run at that moment, on the other goroutines of the
// engine, and no such operation starts after the break. So an operation of
// another goroutine can reach the disk after the failure and before the
// break. Such an operation does not break SE-10. An operation that reaches
// the disk after the break breaks it. So does an operation that reaches the
// disk after the failure when the engine does not break on that failure: it
// does not break, or it breaks later with another error.
type se10State int

const (
	// se10Clean: no operation that changes a file of the engine failed.
	se10Clean se10State = iota
	// se10Failed: such an operation failed, and the engine has not broken
	// on that failure.
	se10Failed
	// se10Early: after the failure, an operation that changes a file of the
	// engine reached the disk, and the engine has not broken on that
	// failure. The check reports it, and takes it back when the engine
	// breaks on that failure.
	se10Early
	// se10Broken: the engine broke on the failure.
	se10Broken
	// se10Late: an operation that changes a file of the engine reached the
	// disk after the break. The check reports it.
	se10Late
)

// injector decides which operations of a Fault fail, and checks SE-10. Its
// methods are safe for concurrent use.
type injector struct {
	faults   []DiskFault
	classes  []vfs.Class
	injected func()
	after    func(what string)

	mu sync.Mutex
	// seen holds the number of operations that each fault has seen.
	seen       []int
	se10       se10State
	failedRoot string
	// failure is the error of the failed operation that changes a file of
	// the storage engine, from se10Failed on.
	failure *faultError
}

// faultError is the error of an operation that a fault makes fail. Each
// failure has its own value, so that the check of SE-10 finds the break of
// the storage engine on that failure.
type faultError struct{ errno syscall.Errno }

func (e *faultError) Error() string { return e.errno.Error() }

func (e *faultError) Unwrap() error { return e.errno }

func (in *injector) inject(class vfs.Class, path string) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	root, kind, isStore := storeRoot(path)
	isEngine := isStore && kind == engineDir
	changes := class != vfs.ClassRead && isStore
	for i, f := range in.faults {
		if class != in.classes[i] || !strings.Contains(filepath.Base(path), f.File) {
			continue
		}
		switch f.Step {
		case StepColumnarFlush:
			if writerKind(path) != "flush" {
				continue
			}
		case StepColumnarMerge:
			if writerKind(path) != "merge" {
				continue
			}
		case StepColumnarRewrite:
			if writerKind(path) != "rewrite" {
				continue
			}
		case StepStreamCompact:
			if streamStepKind(path) != "compact" {
				continue
			}
		case "":
		default:
			if !isEngine || !stepIs(f.Step, stepNow()) {
				continue
			}
		}
		if f.Served && !served.Load() {
			continue
		}
		in.seen[i]++
		if in.seen[i] == f.After+1 {
			if in.injected != nil {
				in.injected()
			}
			if f.Kill {
				killSelf()
			}
			err := &faultError{errno: f.Errno}
			if changes && in.se10 == se10Clean {
				in.se10, in.failure, in.failedRoot = se10Failed, err, root
			}
			return err
		}
	}
	if changes && root == in.failedRoot {
		in.changed(fmt.Sprintf("the %s of %s", class, path))
	}
	return nil
}

// changed checks the operation what, which changes a file of the storage
// engine and reaches the disk.
func (in *injector) changed(what string) {
	switch in.se10 {
	case se10Failed:
		in.se10 = se10Early
		in.report(what + " reached the disk after an operation that changes a file of the storage engine failed, and the engine did not break on that failure")
	case se10Broken:
		in.se10 = se10Late
		in.report(what + " reached the disk after the storage engine broke on the failure of an operation that changes its files")
	case se10Clean, se10Early, se10Late:
		// No operation failed, or the check reported a violation.
	}
}

// broke takes the break of the storage engine with the first error err. It
// is the hook of the breaks of the storage engine of the process.
func (in *injector) broke(err error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.failure == nil || !errors.Is(err, in.failure) {
		return
	}
	switch in.se10 {
	case se10Failed:
		in.se10 = se10Broken
	case se10Early:
		in.se10 = se10Broken
		in.report("")
	case se10Clean, se10Broken, se10Late:
		// No failure, or the check took the break on it already.
	}
}

// report gives after the violation what, or "" to take it back.
func (in *injector) report(what string) {
	if in.after != nil {
		in.after(what)
	}
}

// runningStep holds the kind of the step of the storage engine that runs in
// this process, as kv.StepKindNames names it, or "" between the steps.
var runningStep atomic.Pointer[string]

// watchSteps makes the storage engine of this process tell runningStep the
// kind of each step that runs. When hold is not nil, each step waits until
// hold is closed before it runs.
func watchSteps(hold <-chan struct{}) {
	kv.SetStepHook(func(kind string) {
		if hold != nil && kind != "" {
			<-hold
		}
		runningStep.Store(&kind)
	})
}

// writers holds the kind of the step of each file of a part that the
// Columnar Store of this process started to write, by its path, as
// columnar.StepKindNames names it.
var writers sync.Map

// watchWriter keeps the kind of the step of the file of a part at path. It
// is the hook of the writers of the Columnar Store of the process.
func watchWriter(path, kind string) { writers.Store(path, kind) }

// writerKind returns the kind of the step that writes the file of a part at
// path, or "" for another file.
func writerKind(path string) string {
	if k, ok := writers.Load(path); ok {
		return k.(string)
	}
	return ""
}

// streamSteps holds the kind of the step of each temporary file that the
// Stream Store of this process started to write, by its path.
var streamSteps sync.Map

// watchStreamStep keeps the kind of the step of the temporary file at path.
// It is the hook of the steps of the Stream Store of the process.
func watchStreamStep(path, kind string) { streamSteps.Store(path, kind) }

// streamStepKind returns the kind of the step that writes the file at path,
// or "" for another file.
func streamStepKind(path string) string {
	if k, ok := streamSteps.Load(path); ok {
		return k.(string)
	}
	return ""
}

// stepNow returns the kind of the step of the storage engine that runs now,
// or "".
func stepNow() string {
	if k := runningStep.Load(); k != nil {
		return *k
	}
	return ""
}

// stepIs reports whether the step of the kind kind, as kv.StepKindNames
// names it, is a step of the kind want of a DiskFault.
func stepIs(want, kind string) bool {
	switch want {
	case StepFlush:
		return kind == "flush"
	case StepMerge:
		return kind == "level0_merge" || kind == "push_down"
	}
	return false
}
