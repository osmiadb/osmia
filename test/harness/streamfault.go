package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
// ev_gkeep when a server life sets streamSeed, so flipStreamValue can locate
// and flip one payload bit in-place after startup without corrupting framing.
const streamFlipValue = "the payload of the event that a changed bit of a segment of the stream store reaches"

// streamSeedMarker is a reserved marker above regular load markers and below
// finalMarkers used by streamSeedOp.
const streamSeedMarker = workload.FinalMarkers - 1024

// streamCompactCheckpointMarker is a reserved marker used by the checkpoint
// trigger batch after driveCompactStreamConsumer.
const streamCompactCheckpointMarker = workload.FinalMarkers - 1023

// The tenants of the events of the first segment of cwWorkStream in the
// load of the compaction (newCrashTxLoad): compactTenant has one of its
// three events, and compactTruncatedTenant, on the same shard, two, which
// streamCompactTruncateOp deletes before the drive of the compaction, so
// that the segment drops below 50% live.
const compactTenant = "compact-a"

// compactTruncatedTenant returns the tenant of the events of the first
// segment of cwWorkStream that streamCompactTruncateOp deletes.
func compactTruncatedTenant(layout sqlmodel.TenantLayout) string {
	return workload.TenantOnShardOf(layout, compactTenant, "compact-b")
}

// streamCompactTruncateMarker is a reserved marker used by
// streamCompactTruncateOp.
const streamCompactTruncateMarker = workload.FinalMarkers - 2048

// streamCompactTruncateOp returns the batch of compactTruncatedTenant that
// truncates cwWorkStream, so that the first segment of the Stream on the
// shard of compactTenant keeps one live record of three.
func streamCompactTruncateOp(layout sqlmodel.TenantLayout) workload.TxOp {
	tn := compactTruncatedTenant(layout)
	return workload.ExecuteTxOp(tn, history.Step{SQL: "TRUNCATE STREAM " + workload.CwWorkStream}, workload.MarkerStepIn(tn, streamCompactTruncateMarker))
}

// streamSeedOp returns a batch that emits one event carrying streamFlipValue
// to globalKeepStream so that a segment file holding it exists after workers
// finish.
func streamSeedOp() workload.TxOp {
	payload := append([]byte(workload.EventTag(streamSeedMarker, 0)), []byte(streamFlipValue)...)
	return workload.ExecuteTxOp("",
		history.Step{
			SQL:    "EMIT INTO " + workload.GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(workload.EventTypes[0]), history.BytesValue(payload)},
		},
		workload.MarkerStep(streamSeedMarker),
	)
}

// streamCompactCheckpointOp returns a batch large enough (~4.5 KiB) to exceed
// smallCheckpointAmount so the node triggers Checkpoint and Stream Reclaim.
func streamCompactCheckpointOp(seq int) workload.TxOp {
	m := streamCompactCheckpointMarker - int64(seq)
	key := int64(workload.UniqueKeys) + 100000 + int64(seq)
	return workload.ExecuteTxOp("",
		history.Step{
			SQL:    "INSERT INTO t0 (k, w, b, n) VALUES ($p1, $p2, true, 1)",
			Params: []history.Value{history.Int64Value(key), history.StringValue(strings.Repeat("c", 4600))},
		},
		workload.MarkerStep(m),
	)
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

// compactAcks is the number of the deliveries of c_work that the drive of a
// compaction acknowledges before it leaves one in process. A segment fewer
// than half of whose records are live is compactable: the truncate of
// streamCompactTruncateOp, which comes before the drive, makes the first
// segment of cwWorkStream so.
const compactAcks = 2

// driveCompactStreamConsumer attaches to c_work via Consume, takes its
// deliveries one credit at a time, and ACKs them until compactAcks ACKs
// succeeded. Then it leaves the next delivery unacked in-flight. An ACK that the server
// refuses, as it refuses the ACK of a delivery whose ack_wait passed, deletes
// no event, and the event comes again. Every delivery and settlement is
// recorded in rec. If the server disconnects or stops mid-way (e.g. under a
// fault), it returns nil so the caller checks stop.
//
// It reports stuck when c_work has no event to deliver before compactAcks
// ACKs succeeded. Then no segment of cwWorkStream becomes compactable.
func driveCompactStreamConsumer(ctx context.Context, addr string, auth authIdentity, life, w int, rec *recorder) (stuck bool, _ error) {
	_, stuck, err := driveCompactStreamConsumerMarked(ctx, addr, auth, life, w, rec)
	return stuck, err
}

func driveCompactStreamConsumerMarked(ctx context.Context, addr string, auth authIdentity, life, w int, rec *recorder) ([]consumeMark, bool, error) {
	client, err := newServerClient(addr, history.EntryGRPC, auth)
	if err != nil {
		return nil, false, err
	}
	defer client.close()

	consumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.db.Consume(consumeCtx)
	if err != nil {
		return nil, false, nil
	}
	return driveCompact(ctx, &compactConsume{client: client, stream: stream, cancel: cancel}, life, w, rec)
}

// compactSide is the server of the drive of a compaction: a stream of
// Consume of c_work, and the requests that the drive sends beside it.
type compactSide interface {
	// waiting reports whether c_work has an event that waits for a delivery
	// or is in process. While it has none, no delivery comes. Its error
	// wraps errNoAnswer when the server gave no answer.
	waiting(ctx context.Context) (bool, error)
	send(req *osmiav1.ConsumeRequest) error
	receive() (*osmiav1.ConsumeResponse, error)
	// settle sends the settlement s on its own, and returns its answer. It
	// fails when the answer is one that the drive does not expect.
	settle(ctx context.Context, s history.Settlement) (settleAnswer, error)
	// close ends the stream of Consume.
	close()
}

// compactConsume is the compactSide of a server.
type compactConsume struct {
	client *serverClient
	stream osmiav1connect.DatabaseServiceConsumeClientStream
	cancel context.CancelFunc
}

// compactWaitingSQL counts the Consumers c_work that have an event that waits
// for a delivery or is in process.
const compactWaitingSQL = "SELECT count(*) FROM system.consumer_stats WHERE consumer_name = '" + workload.CwWorkName + "' AND (pending_count > 0 OR inflight_count > 0)"

// errNoAnswer is the error of a request of the drive of a compaction to which
// the server gave no answer, or an error that a server that stops gives.
var errNoAnswer = errors.New("the server gave no answer")

func (c *compactConsume) waiting(ctx context.Context) (bool, error) {
	rows, err := c.query(ctx, compactWaitingSQL)
	if err != nil {
		o, _, reason, oerr := outcomeOf(err)
		if oerr == nil && (o == history.Unknown || reason == reasons.LeaderUnavailable.Reason()) {
			return false, fmt.Errorf("%w: %w", errNoAnswer, err)
		}
		return false, fmt.Errorf("count the Consumers %s that have an event to deliver: %w", workload.CwWorkName, errors.Join(err, oerr))
	}
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		return false, fmt.Errorf("the count of the Consumers %s that have an event to deliver has %d rows, want one row of one value", workload.CwWorkName, len(rows))
	}
	n, err := sqlmodel.ValueOfProto(rows[0].GetValues()[0])
	if err != nil {
		return false, err
	}
	if n.Int64 == nil {
		return false, fmt.Errorf("the count of the Consumers %s that have an event to deliver is not an INT64", workload.CwWorkName)
	}
	return *n.Int64 > 0, nil
}

// query sends the Query sql, and returns its rows.
func (c *compactConsume) query(ctx context.Context, sql string) (_ []*osmiav1.Row, err error) {
	in, err := c.client.db.Query(ctx, &osmiav1.QueryRequest{Sql: sql})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	var rows []*osmiav1.Row
	for {
		part, err := in.Receive()
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		rows = append(rows, part.GetRows()...)
	}
}

func (c *compactConsume) send(req *osmiav1.ConsumeRequest) error { return c.stream.Send(req) }

func (c *compactConsume) receive() (*osmiav1.ConsumeResponse, error) { return c.stream.Receive() }

func (c *compactConsume) settle(ctx context.Context, s history.Settlement) (settleAnswer, error) {
	serr := sendSettlement(ctx, c.client.db, s)
	o, reason, err := settlementOutcome(serr)
	a := settleAnswer{outcome: o, reason: reason}
	if serr != nil {
		a.err = serr.Error()
	}
	return a, err
}

// settleAnswer is the answer to a settlement that the drive of a compaction
// sent: its outcome, the reason of its failure, as settlementOutcome gives
// them, and the text of its error, or "" for none.
type settleAnswer struct {
	outcome     history.Outcome
	reason, err string
}

func (c *compactConsume) close() {
	c.cancel()
	_ = c.stream.Close()
}

// driveCompact runs the drive of a compaction of driveCompactStreamConsumer
// on side, and returns the marks of its records, and whether it is stuck.
func driveCompact(ctx context.Context, side compactSide, life, w int, rec *recorder) (_ []consumeMark, stuck bool, _ error) {
	markNow := func() int {
		if rec.mark == nil {
			return 0
		}
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.mark()
	}
	initReq := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: workload.CwWorkName}}}
	invSub := markNow()
	subInvoked := rec.position()
	if err := side.send(initReq); err != nil {
		side.close()
		return nil, false, nil
	}
	subRes, err := side.receive()
	if err != nil {
		side.close()
		if errors.Is(err, io.EOF) {
			return nil, false, fmt.Errorf("worker %d: compact stream ended with EOF before SubscribeResult", w)
		}
		return nil, false, nil
	}
	if subRes == nil || subRes.GetResult() == nil {
		side.close()
		return nil, false, fmt.Errorf("worker %d: compact stream received empty ConsumeResponse oneof", w)
	}
	sub, ok := subRes.GetResult().(*osmiav1.ConsumeResponse_Subscribed)
	if !ok || sub.Subscribed == nil {
		side.close()
		return nil, false, fmt.Errorf("worker %d: compact stream expected SubscribeResult handshake, got %T", w, subRes.GetResult())
	}
	doneSub := markNow()
	rec.consume(history.ConsumeRecord{
		Worker: w, Life: life, Kind: history.ConsumeSubscribed, Consumer: workload.CwWorkName, Conn: 1,
		Subscribed: &history.SubscribeRecord{
			SubscribedTarget:     sub.Subscribed.GetTarget(),
			SubscribedMaxDeliver: sub.Subscribed.GetMaxDeliver(),
			Invoked:              subInvoked,
		},
	})
	marks := []consumeMark{{invoke: invSub, done: doneSub}}
	credit := &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}
	if err := side.send(credit); err != nil {
		side.close()
		return marks, false, nil
	}
	acked, unsettled := 0, 0
	for {
		// A request without an answer tells that the server ended, as a
		// stream that ends does.
		more, err := side.waiting(ctx)
		if errors.Is(err, errNoAnswer) {
			break
		}
		if err != nil {
			return marks, false, err
		}
		if !more {
			stuck = acked < compactAcks
			break
		}
		inv := markNow()
		res, rerr := side.receive()
		if rerr != nil {
			break
		}
		done := markNow()
		if res == nil || res.GetResult() == nil {
			side.close()
			return marks, false, fmt.Errorf("worker %d: compact stream received empty ConsumeResponse oneof", w)
		}
		msgRes, ok := res.GetResult().(*osmiav1.ConsumeResponse_Message)
		if !ok || msgRes.Message == nil {
			side.close()
			return marks, false, fmt.Errorf("worker %d: compact stream expected DeliveredMessage, got %T", w, res.GetResult())
		}
		msg := msgRes.Message
		d := &history.DeliveryRecord{
			Receipt: msg.GetReceipt(), EventID: msg.GetEventId(), Seq: msg.GetSeq(), Type: deliveredType(msg), Tenant: deliveryTenant(msg),
			OrderingKey: msg.GetOrderingKey(), DeliverCount: msg.GetDeliverCount(), AckWaitMicros: msg.GetAckWait().AsDuration().Microseconds(),
			MaxDeliver: msg.GetMaxDeliver(), Tag: check.PayloadTag(deliveredPayload(msg)),
		}
		rec.consume(history.ConsumeRecord{Worker: w, Life: life, Kind: history.ConsumeDelivery, Consumer: workload.CwWorkName, Conn: 1, Delivery: d})
		marks = append(marks, consumeMark{invoke: inv, done: done})
		if acked == compactAcks {
			unsettled++
			break
		}
		s := history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck, Target: workload.CwWorkName, Tenant: deliveryTenant(msg)}
		srec := &history.SettleRecord{Invoked: rec.position(), Actions: []history.Settlement{s}}
		sInv := markNow()
		ans, serr := side.settle(ctx, s)
		sDone := markNow()
		if serr != nil {
			return marks, false, fmt.Errorf("worker %d: compact stream ACK: %w", w, serr)
		}
		o := ans.outcome
		srec.Outcome, srec.Error = o, ans.err
		if o == history.OK {
			srec.Reasons = []string{ans.reason}
		} else {
			srec.Reason = ans.reason
		}
		rec.consume(history.ConsumeRecord{Worker: w, Life: life, Kind: history.ConsumeSettle, Consumer: workload.CwWorkName, Settle: srec})
		marks = append(marks, consumeMark{invoke: sInv, done: sDone})
		if o != history.OK {
			unsettled++
			break
		}
		if len(srec.Reasons) == 1 && srec.Reasons[0] == "" {
			acked++
		}
		if err := side.send(credit); err != nil {
			break
		}
	}
	side.close()
	discMark := markNow()
	rec.consume(history.ConsumeRecord{Worker: w, Life: life, Kind: history.ConsumeDisconnect, Consumer: workload.CwWorkName, Conn: 1, Unsettled: unsettled})
	marks = append(marks, consumeMark{invoke: discMark, done: discMark})
	return marks, stuck, nil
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
		{load: true, small: true, compactLoad: true, disk: []DiskFault{f}, want: events.WriteFailed(dberr.Msg{}).Event()},
		{small: true},
	}
}

// eventCompactName is the TENANT KEY EVENT used by
// planServerEventStreamCompactKill with zero legacy STREAM or CONSUMER objects.
const eventCompactName = "el_compact"

// eventCompactTruncateMarker is the reserved marker of the TRUNCATE EVENT
// batch issued by compactTruncatedTenant in newEventCompactTxLoad.
const eventCompactTruncateMarker = workload.FinalMarkers - 3072

// newEventCompactTxLoad builds a minimal EVENT-only load with zero legacy
// STREAM, QUEUE, or CONSUMER objects. Tenant B writes 2 events (~290B encoded
// each) and tenant A writes 1 event (~290B encoded) in segment 0 (<= 1024B
// smallSegmentSize), followed by a 4th tenant A event (~700B encoded) rolling
// segment 0 -> 1, so TRUNCATE EVENT by tenant B drops segment 0 to 1/3 live
// while keeping tenant A's records live.
func newEventCompactTxLoad(layout sqlmodel.TenantLayout) workload.TxLoad {
	tnA, tnB := compactTenant, compactTruncatedTenant(layout)
	emitPayload := func(marker int64, k, size int) history.Value {
		tag := workload.EventTag(marker, k)
		pad := max(0, size-len(tag))
		return history.BytesValue(append([]byte(tag), slices.Repeat([]byte{byte('e' + k)}, pad)...))
	}
	const setupBase = workload.FinalMarkers - 3090
	ddl := slices.Concat(
		workload.TenantTypeCreateSteps(),
		[]history.Step{
			{SQL: workload.CreateMarkerTable},
			{SQL: workload.CreateTenantMarkerTable},
			{SQL: workload.CreateDataForLoad("t0", false)},
			{SQL: "CREATE EVENT " + eventCompactName + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) SET max_age = 10m, max_bytes = 4MiB"},
		},
	)
	ddlOp := workload.TxOp{
		Body: workload.ExecuteTxBody{
			Mode:        workload.BatchReadWrite(),
			Steps:       ddl,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(setupBase - 1), TTLSeconds: 0}),
			Limit:       0,
			Cut:         opt.None[workload.BatchCut](),
			Sched:       opt.None[workload.SchedFill](),
		},
		MinLatestCatalog: true,
	}
	emitB := workload.ExecuteTxOp(tnB,
		history.Step{SQL: "EMIT INTO " + eventCompactName + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(workload.EventTypes[0]), emitPayload(setupBase, 0, 180)}},
		history.Step{SQL: "EMIT INTO " + eventCompactName + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(workload.EventTypes[0]), emitPayload(setupBase, 1, 180)}},
		workload.MarkerStepIn(tnB, setupBase),
	)
	emitB.MinLatestCatalog = true
	emitA := workload.ExecuteTxOp(tnA,
		history.Step{SQL: "EMIT INTO " + eventCompactName + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(workload.EventTypes[0]), emitPayload(setupBase+1, 0, 180)}},
		history.Step{SQL: "EMIT INTO " + eventCompactName + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(workload.EventTypes[0]), emitPayload(setupBase+1, 1, 600)}},
		workload.MarkerStepIn(tnA, setupBase+1),
	)
	emitA.MinLatestCatalog = true
	truncB := workload.ExecuteTxOp(tnB,
		history.Step{SQL: "TRUNCATE EVENT " + eventCompactName},
		workload.MarkerStepIn(tnB, eventCompactTruncateMarker),
	)
	return workload.TxLoad{
		Layout:  layout,
		Tables:  []string{"t0"},
		Tenants: []string{tnA, tnB},
		Setup:   []workload.TxOp{ddlOp, emitB, emitA},
		Workers: []workload.TxWorker{{Entry: history.EntryGRPC, Ops: []workload.TxOp{truncB}}},
	}
}

// eventCompactFinalReads reads t0, marker, and el_compact after recovery
// without querying legacy Stream, Queue, or Consumer tables.
func eventCompactFinalReads(tenants []string) []workload.TxOp {
	ops := []workload.TxOp{
		workload.QueryStepOp("", workload.SelectAll("t0")),
		workload.QueryStepOp("", workload.SelectAll(workload.MarkerTable)),
		workload.QueryStepOp("", history.Step{SQL: "CROSS TENANT SELECT * FROM " + eventCompactName}),
	}
	for _, tn := range tenants {
		ops = append(ops, workload.QueryStepOp(tn, history.Step{SQL: "SELECT * FROM " + eventCompactName + " ORDER BY _seq"}))
	}
	return ops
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

// planServerEventStreamCompactKill returns the lives of an EVENT-only run that
// kills the server mid-compaction on a .seg.tmp file of the Stream Store with
// zero legacy STREAM or CONSUMER objects.
func planServerEventStreamCompactKill(Seed) []serverLife {
	// copyLive buffers up to readBufferSize (64 KiB) before WriteAt, so a
	// compaction retaining one small EVENT record performs one write.
	return []serverLife{
		{load: true, small: true, eventCompact: true, disk: []DiskFault{{Op: DiskWrite, Step: StepStreamCompact, After: 0, Kill: true}}},
		{small: true, eventCompact: true},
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
		{load: true, small: true, compactLoad: true, compactStream: true, disk: []DiskFault{f}, want: events.WriteFailed(dberr.Msg{}).Event()},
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
// inside a live event payload in ev_gkeep's .seg file after startup, verifying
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
