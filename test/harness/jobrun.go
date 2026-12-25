//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	fileJobHistory  = "job_history.jsonl"
	jobPollInterval = 10 * time.Millisecond
	jobPollTries    = 2000
)

var jobClockStart = time.Date(2100, 2, 1, 12, 0, 0, 0, time.UTC)

type jobRecorder struct {
	mu      sync.Mutex
	nextID  int
	nextSeq int
	curMark int
	sink    io.Writer
	recs    []history.JobRecord
}

func (r *jobRecorder) allocID() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	return r.nextID
}

func (r *jobRecorder) append(kind history.JobRecordKind) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	seq := r.nextSeq
	r.nextSeq++
	r.curMark++
	rec := history.JobRecord{Seq: seq, PrefixMark: r.curMark, Kind: kind}
	r.recs = append(r.recs, rec)
	if r.sink != nil {
		b, merr := json.Marshal(rec, json.Deterministic(true))
		if merr != nil {
			return fmt.Errorf("marshal job record %d: %w", seq, merr)
		}
		if _, werr := r.sink.Write(append(b, '\n')); werr != nil {
			return fmt.Errorf("write job record %d: %w", seq, werr)
		}
	}
	return nil
}

func (r *jobRecorder) snapshot() []history.JobRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]history.JobRecord(nil), r.recs...)
}

type jobEnv struct {
	dir        string
	dataDir    string
	keepWAL    string
	life       int
	proc       *serverProcess
	ctl        *control
	client     *serverClient
	jobRec     *jobRecorder
	opRec      *recorder
	marker     int64
	markerInit bool
	sm         shardmap.Map
	layout     sqlmodel.TenantLayout
	// consumes tracks PAUSE/RESUME BACKGROUND control RPCs for quiescecheck.
	consumes   []history.ConsumeRecord
	consumeSeq int
	// interactive holds recorded read-vs-backfill observations for jobcheck.
	interactive []jobcheck.InteractiveReadOutcome
	stopAcks    []jobcheck.StopBarrierAck
	ackSeq      int
}

func (e *jobEnv) nextMarker() int64 {
	e.marker++
	return e.marker
}

func (e *jobEnv) execCatalog(ctx context.Context, sqls ...string) error {
	steps := make([]history.Step, 0, len(sqls)+1)
	if !e.markerInit {
		steps = append(steps, history.Step{SQL: workload.CreateMarkerTable})
		e.markerInit = true
	}
	for _, s := range sqls {
		steps = append(steps, history.Step{SQL: s})
	}
	txReq := history.ExecuteTxRequest{
		Key:   opt.Some(workload.DDLMarkerKey(e.nextMarker())),
		Steps: steps,
	}
	return sendM33TxRequest(ctx, e.client, e.life, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m35.job.ddl"),
		Body:       txReq,
	}, txReq, e.opRec, true)
}

func (e *jobEnv) execTxSQL(ctx context.Context, sqls ...string) error {
	steps := make([]history.Step, 0, len(sqls)+1)
	steps = append(steps, workload.MarkerStep(e.nextMarker()))
	for _, s := range sqls {
		steps = append(steps, history.Step{SQL: s})
	}
	txReq := history.ExecuteTxRequest{Steps: steps}
	return sendM33TxRequest(ctx, e.client, e.life, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m35.job.dml"),
		Body:       txReq,
	}, txReq, e.opRec, true)
}

func (e *jobEnv) startJob(ctx context.Context, spec workload.JobStepSpec) (ids.JobID, error) {
	callID := e.jobRec.allocID()
	inv := history.JobStartInvokeRecord{
		CallID:                callID,
		Worker:                0,
		Life:                  e.life,
		Protocol:              history.JobProtocolGRPC,
		SQL:                   spec.SQL,
		Params:                spec.Params,
		IdempotencyKey:        spec.IdempotencyKey,
		IdempotencyTTLSeconds: spec.IdempotencyTTL,
		Tag:                   opt.Some(spec.Tag),
		DryRun:                spec.DryRun,
		SentAt:                opt.Some(clock.Real{}.Now().UTC()),
	}
	if err := e.jobRec.append(inv); err != nil {
		return ids.JobID{}, err
	}
	var idemKey string
	if k, ok := spec.IdempotencyKey.Get(); ok {
		idemKey = k
	}
	var ttl *durationpb.Duration
	if secs, ok := spec.IdempotencyTTL.Get(); ok {
		ttl = durationpb.New(time.Duration(secs) * time.Second)
	}
	resp, err := e.client.db.StartJob(ctx, &osmiav1.StartJobRequest{
		Sql:            spec.SQL,
		IdempotencyKey: idemKey,
		IdempotencyTtl: ttl,
		Tag:            spec.Tag,
		DryRun:         spec.DryRun,
	})
	if err != nil {
		o, code, reason, oerr := outcomeOf(err)
		if oerr != nil {
			return ids.JobID{}, errors.Join(err, oerr)
		}
		recErr := e.jobRec.append(history.JobStartEndRecord{
			CallID:  callID,
			Worker:  0,
			Outcome: o,
			Code:    optStr(code),
			Reason:  optStr(reason),
			Error:   opt.Some(err.Error()),
			EndedAt: opt.Some(clock.Real{}.Now().UTC()),
		})
		return ids.JobID{}, errors.Join(err, recErr)
	}
	var jobIDOpt opt.Val[string]
	var jid ids.JobID
	if resp.GetJobId() != "" {
		jobIDOpt = opt.Some(resp.GetJobId())
		parsed, perr := ids.ParseJobID(resp.GetJobId())
		if perr != nil {
			return ids.JobID{}, fmt.Errorf("StartJob returned invalid job_id %q: %w", resp.GetJobId(), perr)
		}
		jid = parsed
	}
	if err := e.jobRec.append(history.JobStartEndRecord{
		CallID:   callID,
		Worker:   0,
		Outcome:  history.OK,
		JobID:    jobIDOpt,
		Replayed: resp.GetReplayed(),
		EndedAt:  opt.Some(clock.Real{}.Now().UTC()),
	}); err != nil {
		return ids.JobID{}, err
	}
	return jid, nil
}

func (e *jobEnv) controlJob(ctx context.Context, action history.JobControlAction, target ids.JobID) (*osmiav1.ControlJobResponse, error) {
	callID := e.jobRec.allocID()
	sqlText := fmt.Sprintf("%s JOB '%s'", action, target)
	inv := history.JobControlInvokeRecord{
		CallID:      callID,
		Worker:      0,
		Life:        e.life,
		Protocol:    history.JobProtocolGRPC,
		Action:      action,
		TargetJobID: target.String(),
		SQL:         sqlText,
		Tag:         opt.Some("m35.job.control"),
		SentAt:      opt.Some(clock.Real{}.Now().UTC()),
	}
	if err := e.jobRec.append(inv); err != nil {
		return nil, err
	}
	resp, err := e.client.db.ControlJob(ctx, &osmiav1.ControlJobRequest{Sql: sqlText})
	if err != nil {
		o, code, reason, oerr := outcomeOf(err)
		if oerr != nil {
			return nil, errors.Join(err, oerr)
		}
		recErr := e.jobRec.append(history.JobControlEndRecord{
			CallID:  callID,
			Worker:  0,
			Outcome: o,
			Code:    optStr(code),
			Reason:  optStr(reason),
			Error:   opt.Some(err.Error()),
			EndedAt: opt.Some(clock.Real{}.Now().UTC()),
		})
		return nil, errors.Join(err, recErr)
	}
	if err := e.jobRec.append(history.JobControlEndRecord{
		CallID:  callID,
		Worker:  0,
		Outcome: history.OK,
		State:   optStr(resp.GetState()),
		Changed: resp.GetChanged(),
		EndedAt: opt.Some(clock.Real{}.Now().UTC()),
	}); err != nil {
		return nil, err
	}
	if action == history.JobControlPause || action == history.JobControlKill {
		if err := e.recordStopBarrierAcks(ctx, target, action == history.JobControlKill); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

func (e *jobEnv) recordStopBarrierAcks(ctx context.Context, target ids.JobID, terminal bool) error {
	e.ackSeq++
	into := filepath.Join(e.dir, fmt.Sprintf("ack-%d", e.ackSeq))
	frames, err := readLiveCommitLogFrames(ctx, filepath.Join(e.dataDir, serverWALDir), e.keepWAL, into)
	if err != nil {
		return fmt.Errorf("read live WAL after %s stop barrier: %w", target, err)
	}
	var stopSeq uint64
	var catVer logentry.LSN
	shardBarrier := map[ids.ShardID]logentry.LSN{}
	for _, fe := range frames {
		if fe.ShardID == shardmap.MetaID {
			ent, derr := logentry.DecodeEntry(fe.LSN, fe.Data)
			if derr != nil {
				continue
			}
			for _, m := range ent.Mutations {
				put, ok := m.(logentry.TablePut)
				if !ok || !bytes.HasPrefix(put.Key, keys.Job.Tag()) {
					continue
				}
				jid, kerr := keyspace.DecodeJobKey(put.Key)
				if kerr != nil || jid != target {
					continue
				}
				rec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					continue
				}
				stopSeq = rec.StopSeq
				catVer = fe.LSN
			}
			continue
		}
		if fe.LSN > shardBarrier[fe.ShardID] {
			shardBarrier[fe.ShardID] = fe.LSN
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(shardBarrier)) {
		e.stopAcks = append(e.stopAcks, jobcheck.StopBarrierAck{
			ShardID:         sid,
			JobID:           target,
			StopSeq:         stopSeq,
			CatalogVersion:  catVer,
			LocalBarrierLSN: shardBarrier[sid],
			Terminal:        terminal,
		})
	}
	return nil
}

func (e *jobEnv) controlBackground(ctx context.Context, action string) error {
	sqlText := action + " BACKGROUND"
	resp, err := e.client.db.Control(ctx, &osmiav1.ControlRequest{Sql: sqlText})
	if err != nil {
		return fmt.Errorf("%s: %w", sqlText, err)
	}
	e.consumeSeq++
	e.consumes = append(e.consumes, history.ConsumeRecord{
		Index: e.consumeSeq,
		Kind:  history.ConsumeControl,
		Control: &history.ControlRecord{
			Action:  action,
			Kind:    workload.KindBackground,
			Outcome: history.OK,
			Changed: resp.GetChanged(),
		},
	})
	return nil
}

func (e *jobEnv) jobState(ctx context.Context, jid ids.JobID) (string, error) {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{
		Sql: fmt.Sprintf("SELECT state FROM system.jobs WHERE id = '%s'", jid),
	})
	if err != nil {
		return "", err
	}
	var rows []*osmiav1.Row
	for {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return "", errors.Join(rerr, stream.Close())
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		return "", fmt.Errorf("system.jobs returned %d rows for %s, want 1", len(rows), jid)
	}
	return rows[0].GetValues()[0].GetStringValue(), nil
}

func (e *jobEnv) waitJobState(ctx context.Context, jid ids.JobID, want string) error {
	var last string
	for range jobPollTries {
		st, err := e.jobState(ctx, jid)
		if err != nil {
			return err
		}
		last = st
		if st == want {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, jobPollInterval).C()
	}
	return fmt.Errorf("job %s stayed in state %q, want %q", jid, last, want)
}

func (e *jobEnv) insertIntRows(ctx context.Context, table string, count int) error {
	const batch = 250
	for start := 1; start <= count; start += batch {
		end := min(count, start+batch-1)
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s (id, v) VALUES ", table)
		for i := start; i <= end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, %d)", i, i*10)
		}
		if err := e.execTxSQL(ctx, b.String()); err != nil {
			return fmt.Errorf("seed %s [%d..%d]: %w", table, start, end, err)
		}
	}
	return nil
}

func optStr(s string) opt.Val[string] {
	if s == "" {
		return opt.None[string]()
	}
	return opt.Some(s)
}

func interactiveCommitConflict(err error) (bool, string) {
	if err == nil {
		return false, ""
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return false, err.Error()
	}
	r, rerr := reasonOf(ce)
	if rerr != nil {
		return false, ce.Message()
	}
	return r == "TX_CONFLICT", r
}

func runJobScenario(
	ctx context.Context,
	root string,
	s Seed,
	defects []string,
	drive func(ctx context.Context, env *jobEnv) error,
) (*Result, int, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("job-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	jobRec := &jobRecorder{}
	sinkFile, serr := os.Create(filepath.Join(dir, fileJobHistory))
	if serr != nil {
		return nil, 0, serr
	}
	jobRec.sink = sinkFile
	closeSink := func() error {
		if sinkFile == nil {
			return nil
		}
		err := sinkFile.Close()
		sinkFile = nil
		return err
	}
	keepErr := func(err error) (*Result, int, error) {
		err = errors.Join(err, closeSink())
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return keepErr(fmt.Errorf("make removed WAL dir: %w", err))
	}
	var sock *controlSocket
	var initReqs []controlRequest
	if testport.Enabled {
		sock, err = listenControl()
		if err != nil {
			return keepErr(err)
		}
		defer func() { _ = sock.close() }()
		initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: jobClockStart.UTC().Format(time.RFC3339Nano)})
	}
	spec := serverSpec{
		Args:            serverArgs(dataDir),
		KeepWAL:         keepWAL,
		SmallThresholds: true,
		Defects:         defects,
	}
	proc, err := startServer(ctx, dir, "server.spec.json", spec, sock, initReqs...)
	if err != nil {
		return keepErr(err)
	}
	if proc.addr == "" {
		_, _, werr := proc.wait()
		return keepErr(fmt.Errorf("job server exited before server_started: err=%w stderr=%s", werr, proc.stderr()))
	}
	cl, err := newServerClient(proc.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = proc.waitOnly()
		return keepErr(err)
	}
	defer cl.close()

	env := &jobEnv{
		dir:     dir,
		dataDir: dataDir,
		keepWAL: keepWAL,
		proc:    proc,
		ctl:     proc.control,
		client:  cl,
		jobRec:  jobRec,
		opRec:   &recorder{},
		sm:      shardmap.Default(),
		layout:  sqlmodel.DefaultTenantLayout(),
	}
	driveErr := drive(ctx, env)
	if testport.Enabled && env.ctl != nil {
		if scResp, scErr := env.ctl.do(controlRequest{Op: "scenes", Names: check.JobServerSceneNames()}); scErr != nil {
			driveErr = errors.Join(driveErr, scErr)
		} else {
			res.Scenes.Add(check.Scenes(scResp.Scenes))
		}
	}
	sigErr := proc.signal(syscall.SIGTERM)
	code, killed, waitErr := proc.wait()
	if killed || code != 0 {
		waitErr = errors.Join(waitErr, fmt.Errorf("job server exited code=%d killed=%t stderr=%s", code, killed, proc.stderr()))
	}
	if err := errors.Join(driveErr, sigErr, waitErr, closeSink()); err != nil {
		return keepErr(err)
	}
	return verifyJobScenarioRun(ctx, dir, dataDir, keepWAL, res, env, jobRec)
}

func verifyJobScenarioRun(
	ctx context.Context,
	dir, dataDir, keepWAL string,
	res *Result,
	env *jobEnv,
	jobRec *jobRecorder,
) (*Result, int, error) {
	keepErr := func(err error) (*Result, int, error) {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "readback"))
	if err != nil {
		return keepErr(err)
	}
	rawJobFrames, err := check.ExtractJobFrames(mr.frames)
	if err != nil {
		return keepErr(err)
	}
	f := checkcore.NewFindings(nil, nil)
	if err := jobcheck.Check(jobcheck.Input{
		ShardMap:         env.sm,
		RawFrames:        rawJobFrames,
		StopAcks:         env.stopAcks,
		InteractiveReads: env.interactive,
		Findings:         f,
	}); err != nil {
		return keepErr(err)
	}
	res.Violations = append(res.Violations, f.Violations()...)
	res.Scenes.Add(f.Scenes())

	ops, err := history.Ops(env.opRec.history())
	if err != nil {
		return keepErr(fmt.Errorf("build job scenario ops: %w", err))
	}
	globalCommits, shardOf, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		return keepErr(err)
	}
	txc, err := check.CheckRunTransactions(ops, globalCommits, shardOf, env.consumes, env.opRec.diskSpaceWindows(), env.layout)
	if err != nil {
		return keepErr(err)
	}
	res.Violations = append(res.Violations, txc.Violations()...)
	res.Scenes.Add(txc.Scenes())

	res.Violations = append(res.Violations, check.CheckCatalogSync(mr.frames, nil)...)

	layers := make(map[ids.ShardID]history.Model, len(mr.byShard))
	progressByShard := make(map[ids.ShardID]map[ids.JobID]jobfmt.JobProgress, len(mr.byShard))
	for sid, sb := range mr.byShard {
		layers[sid] = sb.layers
		for k, v := range sb.layers.Tables {
			kb := []byte(k)
			if !bytes.HasPrefix(kb, keys.JobProgress.Tag()) {
				continue
			}
			_, _, keyJID, kerr := keyspace.DecodeJobProgressKey(kb)
			if kerr != nil {
				return keepErr(fmt.Errorf("decode job_progress key on %q: %w", sid, kerr))
			}
			prog, derr := jobfmt.DecodeJobProgress([]byte(v))
			if derr != nil {
				return keepErr(fmt.Errorf("decode job_progress value on %q: %w", sid, derr))
			}
			jid := prog.JobID
			if jid.IsZero() {
				jid = keyJID
			}
			if progressByShard[sid] == nil {
				progressByShard[sid] = map[ids.JobID]jobfmt.JobProgress{}
			}
			progressByShard[sid][jid] = prog
		}
	}
	merged, mergeVs := check.MergeShardLayers(layers)
	res.Violations = append(res.Violations, mergeVs...)
	res.Violations = append(res.Violations, check.CheckStateWithProgress(merged, env.layout, progressByShard)...)

	// Verify job_history.jsonl round-trips cleanly and recovers against Meta WAL.
	jf, err := os.Open(filepath.Join(dir, fileJobHistory))
	if err != nil {
		return keepErr(fmt.Errorf("open job history: %w", err))
	}
	readRecs, rerr := history.ReadJobHistory(jf)
	cerr := jf.Close()
	if err := errors.Join(rerr, cerr); err != nil {
		return keepErr(fmt.Errorf("read job history: %w", err))
	}
	if want := len(jobRec.snapshot()); len(readRecs) != want {
		return keepErr(fmt.Errorf("job history round-trip returned %d records, want %d", len(readRecs), want))
	}
	var metaCommits []history.Commit
	if mb := mr.byShard[shardmap.MetaID]; mb != nil {
		metaCommits = mb.commits
	}
	recov, err := history.RecoverJobHistory(readRecs, metaCommits, history.RecoverJobOptions{})
	if err != nil {
		return keepErr(fmt.Errorf("recover job history: %w", err))
	}
	for _, st := range recov.Starts {
		if st.Outcome == history.JobCallOutcomeOK && !st.JobID.IsSome() {
			return keepErr(fmt.Errorf("recovered OK StartJob call %d has no job_id", st.Invoke.CallID))
		}
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, err
		}
		return res, 1, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, err
	}
	return res, 1, nil
}
