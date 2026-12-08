package harness

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
)

// The scenes of the faults of the Stream Store on a server.
const (
	// SceneStreamByteChanged is a change of a bit of a segment file of the
	// Stream Store, after which the server reads every table and stream.
	SceneStreamByteChanged = "stream_byte_changed"
	// SceneKillInStreamCompact is a kill of a server with SIGKILL at a write
	// of a temporary segment file while a compaction of the Stream Store runs.
	SceneKillInStreamCompact = "kill_in_stream_compact"
	// SceneStopOnStreamCompactFailure is a stop with write_failed after a
	// failed write or sync of a temporary segment file during compaction.
	SceneStopOnStreamCompactFailure = "stop_on_stream_compact_failure"
	// SceneStopOnStreamWriteFailure is a stop with write_failed after a failed
	// foreground write or sync to a segment file of the Stream Store.
	SceneStopOnStreamWriteFailure = "stop_on_stream_write_failure"
)

// streamFlipValue is a unique ASCII marker embedded in an event emitted to
// ev_keep when a server life sets streamSeed, so flipStreamValue can locate
// and flip one payload bit in-place after startup without corrupting framing.
const streamFlipValue = "the payload of the event that a changed bit of a segment of the stream store reaches"

// streamSeedMarker is a reserved marker above regular load markers and below
// finalMarkers used by streamSeedOp.
const streamSeedMarker = finalMarkers - 1024

// streamCompactCheckpointMarker is a reserved marker used by the checkpoint
// trigger batch after driveCompactStreamConsumer.
const streamCompactCheckpointMarker = finalMarkers - 1023

// streamSeedOp returns a batch that emits one event carrying streamFlipValue
// to keepStream so that a segment file holding it exists after workers finish.
func streamSeedOp() txOp {
	payload := append([]byte(eventTag(streamSeedMarker, 0)), []byte(streamFlipValue)...)
	return txOp{
		method: MethodExecuteTx,
		steps: []Step{
			{
				SQL:    "EMIT INTO " + keepStream + " TYPE ? PAYLOAD ?",
				Params: []Value{StringValue(eventTypes[0]), BytesValue(payload)},
			},
			markerStep(streamSeedMarker),
		},
	}
}

// streamCompactCheckpointOp returns a batch large enough (~4.5 KiB) to exceed
// smallCheckpointAmount so the node triggers Checkpoint and Stream Reclaim.
func streamCompactCheckpointOp(seq int) txOp {
	m := streamCompactCheckpointMarker - int64(seq)
	key := int64(uniqueKeys) + 100000 + int64(seq)
	return txOp{
		method: MethodExecuteTx,
		steps: []Step{
			{
				SQL:    "INSERT INTO t0 (k, w, b, n) VALUES (?, ?, true, 1)",
				Params: []Value{Int64Value(key), StringValue(strings.Repeat("c", 4600))},
			},
			markerStep(m),
		},
	}
}

// streamSegmentFiles returns the paths of generation-0 and compacted (gen >= 1)
// .seg files across all shard stream directories under shardsDir, sorted.
func streamSegmentFiles(shardsDir string) (gen0, compacted []string, err error) {
	err = filepath.WalkDir(shardsDir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() {
			return werr
		}
		if !strings.HasSuffix(d.Name(), ".seg") {
			return nil
		}
		_, kind, ok := storeRoot(path)
		if !ok || kind != streamDir {
			return nil
		}
		if strings.HasSuffix(d.Name(), "-00000000.seg") {
			gen0 = append(gen0, path)
		} else {
			compacted = append(compacted, path)
		}
		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("list the segments of the stream store: %w", err)
	}
	slices.Sort(gen0)
	slices.Sort(compacted)
	return gen0, compacted, nil
}

// flipStream changes one bit of a .seg file under shardsDir (alternating
// between compacted gen >= 1 and gen 0 when both exist) and returns the change.
func flipStream(shardsDir string, f Flip) (engineChange, error) {
	gen0, compacted, err := streamSegmentFiles(shardsDir)
	if err != nil {
		return engineChange{}, err
	}
	if len(gen0) == 0 && len(compacted) == 0 {
		return engineChange{}, fmt.Errorf("the shards in %s have no segment file of the stream store", shardsDir)
	}
	r := rand.New(rand.NewPCG(f.Seed, 1))
	candidates := gen0
	if len(compacted) > 0 && (len(gen0) == 0 || r.IntN(2) == 0) {
		candidates = compacted
	}
	path := candidates[r.IntN(len(candidates))]
	data, err := os.ReadFile(path)
	if err != nil {
		return engineChange{}, err
	}
	if len(data) == 0 {
		return engineChange{}, fmt.Errorf("the segment file %s of the stream store is empty", path)
	}
	return writeEngineChange(path, data, r.Int64N(int64(len(data))), 1<<r.IntN(8))
}

// flipStreamValue changes one ASCII bit inside streamFlipValue in the .seg
// file under shardsDir that holds it, in-place without truncating the file.
// Keeping the byte ASCII preserves protobuf framing so ReadPosition returns
// the mutated payload when checksum verification is disabled.
func flipStreamValue(shardsDir string, f Flip) (engineChange, error) {
	gen0, compacted, err := streamSegmentFiles(shardsDir)
	if err != nil {
		return engineChange{}, err
	}
	paths := slices.Concat(gen0, compacted)
	if len(paths) == 0 {
		return engineChange{}, fmt.Errorf("the shards in %s have no segment file of the stream store", shardsDir)
	}
	var (
		found []byte
		path  string
		at    int
		n     int
	)
	needle := []byte(streamFlipValue)
	for _, p := range paths {
		data, rerr := os.ReadFile(p)
		if rerr != nil {
			return engineChange{}, rerr
		}
		c := bytes.Count(data, needle)
		if c > 0 && n == 0 {
			found, path, at = data, p, bytes.Index(data, needle)
		}
		n += c
	}
	if n != 1 {
		return engineChange{}, fmt.Errorf("the segment files in %s hold the target event payload %d times, want once", shardsDir, n)
	}
	r := rand.New(rand.NewPCG(f.Seed, 1))
	off := int64(at + r.IntN(len(needle)))
	bit := byte(1 << r.IntN(7))
	fh, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return engineChange{}, err
	}
	mutated := []byte{found[off] ^ bit}
	_, werr := fh.WriteAt(mutated, off)
	cerr := fh.Close()
	if werr != nil {
		return engineChange{}, werr
	}
	if cerr != nil {
		return engineChange{}, cerr
	}
	return engineChange{
		change: bitChange{path: path, off: off, bit: bit, removable: true},
		name:   filepath.Base(path),
	}, nil
}

// consumeMark records the recording-op mark window [invokeMark, doneMark] of a
// ConsumeRecord emitted by driveCompactStreamConsumer so crash-boundary history
// checks can slice consumer deliveries and settlements accurately at boundary b.
type consumeMark struct {
	invoke int
	done   int
}

// driveCompactStreamConsumer attaches to c_work via Consume, delivers 3 events
// one credit at a time, ACKs the first 2 so segment 0 drops below 50% live
// (records=3, live=1), and leaves the 3rd delivery unacked in-flight. Every
// delivery and settlement is recorded in rec. If the server disconnects or
// stops mid-way (e.g. under a fault), it returns nil so the caller checks stop.
func driveCompactStreamConsumer(ctx context.Context, addr string, life, w int, rec *recorder) error {
	_, err := driveCompactStreamConsumerMarked(ctx, addr, life, w, rec)
	return err
}

func driveCompactStreamConsumerMarked(ctx context.Context, addr string, life, w int, rec *recorder) ([]consumeMark, error) {
	markNow := func() int {
		if rec.mark == nil {
			return 0
		}
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.mark()
	}
	client, err := newServerClient(addr, EntryGRPC)
	if err != nil {
		return nil, err
	}
	defer client.close()

	consumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.db.Consume(consumeCtx)
	if err != nil {
		return nil, nil
	}
	initReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Consumer: cwWorkName}}}
	if err := stream.Send(initReq); err != nil {
		return nil, nil
	}
	if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
		return nil, nil
	}
	var marks []consumeMark
	unsettled := 0
	for i := range 3 {
		inv := markNow()
		res, rerr := stream.Receive()
		if rerr != nil {
			break
		}
		done := markNow()
		msg := res.GetMessage()
		d := &DeliveryRecord{
			Receipt: msg.GetReceipt(), EventID: msg.GetEventId(), Seq: msg.GetSeq(), Type: msg.GetType(), Tenant: msg.GetTenant(),
			OrderingKey: msg.GetOrderingKey(), DeliverCount: msg.GetDeliverCount(), AckWaitMicros: msg.GetAckWait().AsDuration().Microseconds(),
			Tag: payloadTag(msg.GetPayload()),
		}
		rec.consume(ConsumeRecord{Worker: w, Life: life, Kind: ConsumeDelivery, Consumer: cwWorkName, Conn: 1, Delivery: d})
		marks = append(marks, consumeMark{invoke: inv, done: done})
		if i < 2 {
			actions := []Settlement{{Receipt: msg.GetReceipt(), Action: SettleAck}}
			in, perr := protoSettleActions(actions)
			if perr != nil {
				return marks, perr
			}
			srec := &SettleRecord{Invoked: rec.position(), Actions: actions}
			sInv := markNow()
			out, serr := client.db.Settle(ctx, &osmiav1.SettleRequest{Actions: in})
			sDone := markNow()
			o, _, reason, oerr := outcomeOf(serr)
			if oerr != nil {
				return marks, fmt.Errorf("worker %d: compact stream Settle: %w", w, oerr)
			}
			srec.Outcome, srec.Reason = o, reason
			if serr != nil {
				srec.Error = serr.Error()
			}
			if o == OK {
				for _, r := range out.GetResults() {
					srec.Reasons = append(srec.Reasons, r.GetErrorReason())
				}
			}
			rec.consume(ConsumeRecord{Worker: w, Life: life, Kind: ConsumeSettle, Consumer: cwWorkName, Settle: srec})
			marks = append(marks, consumeMark{invoke: sInv, done: sDone})
			if o != OK {
				unsettled++
				break
			}
			if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
				break
			}
		} else {
			unsettled++
		}
	}
	cancel()
	_ = stream.Close()
	discMark := markNow()
	rec.consume(ConsumeRecord{Worker: w, Life: life, Kind: ConsumeDisconnect, Consumer: cwWorkName, Conn: 1, Unsettled: unsettled})
	marks = append(marks, consumeMark{invoke: discMark, done: discMark})
	return marks, nil
}

// planServerStreamWrite returns the lives of a run with a foreground write or
// sync EIO fault on a .seg file of the Stream Store.
func planServerStreamWrite(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, File: ".seg", After: r.IntN(4), Errno: syscall.EIO}
	if r.IntN(2) == 0 {
		f.Op, f.After = DiskSync, 0
	}
	return []serverLife{
		{load: true, small: true, compactLoad: true, disk: []DiskFault{f}, want: events.WriteFailed("").Event()},
		{small: true},
	}
}

// planServerStreamCompactKill returns the lives of a run that kills the server
// mid-compaction on a .seg.tmp file of the Stream Store.
func planServerStreamCompactKill(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, compactLoad: true, compactStream: true, disk: []DiskFault{{Op: DiskWrite, Step: StepStreamCompact, After: r.IntN(3), Kill: true}}},
		{small: true},
	}
}

// planServerStreamCompactWrite returns the lives of a run with a write or sync
// EIO fault on a .seg.tmp file during Stream Store compaction.
func planServerStreamCompactWrite(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, Step: StepStreamCompact, After: r.IntN(3), Errno: syscall.EIO}
	if r.IntN(2) == 0 {
		f.Op, f.After = DiskSync, 0
	}
	return []serverLife{
		{load: true, small: true, compactLoad: true, compactStream: true, disk: []DiskFault{f}, want: events.WriteFailed("").Event()},
		{small: true},
	}
}

// planServerStreamFlip returns the lives of a run that flips one bit of a .seg
// file (gen 0 or compacted gen >= 1) before restart, verifies data_corrupted
// naming the file, restores the bit, and verifies clean recovery.
func planServerStreamFlip(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, compactLoad: true, compactStream: true, streamSeed: true},
		{small: true},
		{small: true, streamFlip: &Flip{Seed: r.Uint64()}, restore: true},
		{small: true},
	}
}

// planServerStreamReadFlip returns the lives of a run that flips one ASCII bit
// inside a live event payload in ev_keep's .seg file after startup, verifying
// ReadPosition checksum enforcement (data_corrupted) and clean restore.
func planServerStreamReadFlip(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, compactLoad: true, streamSeed: true},
		{small: true},
		{small: true, streamReadFlip: &Flip{Seed: r.Uint64()}, restore: true},
		{small: true},
	}
}
