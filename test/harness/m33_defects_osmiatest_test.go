//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/completedcheck"
	"github.com/osmiadb/osmia/test/harness/check/statscheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

const (
	m33TenantTypeID ids.TenantTypeID = 1
	m33TenantType                    = "h_tenant"
	m33Stream                        = "m33_s"
	m33Consumer                      = "m33_c"
	m33Table                         = "m33_t"
	m33GlobalTable                   = "m33_gt"
	m33PollInterval                  = 10 * time.Millisecond
	m33PollTries                     = 2000
)

var m33ClockStart = time.Date(2100, 1, 1, 10, 0, 0, 0, time.UTC)

type m33Env struct {
	dir     string
	dataDir string
	proc    *serverProcess
	ctl     *control
	rec     *recorder
	client  *serverClient
	sm      shardmap.Map
}

func runM33Scenario(
	ctx context.Context,
	root string,
	s Seed,
	defects []string,
	drive func(ctx context.Context, env *m33Env) (func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error, error),
) (*Result, int, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("m33-defect-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	keepErr := func(err error) (*Result, int, error) {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return keepErr(fmt.Errorf("make the directory of the removed WAL segments: %w", err))
	}
	sock, err := listenControl()
	if err != nil {
		return keepErr(err)
	}
	defer func() { _ = sock.close() }()

	initReqs := []controlRequest{
		{Op: "clock", Name: testport.OsClock, Set: m33ClockStart.UTC().Format(time.RFC3339Nano)},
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
		return keepErr(fmt.Errorf("m33 server exited before server_started: err=%w stderr=%s", werr, proc.stderr()))
	}
	client, err := newServerClient(proc.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = proc.waitOnly()
		return keepErr(err)
	}
	defer client.close()

	rec := &recorder{}
	env := &m33Env{
		dir:     dir,
		dataDir: dataDir,
		proc:    proc,
		ctl:     proc.control,
		rec:     rec,
		client:  client,
		sm:      shardmap.Default(),
	}

	checkFn, driveErr := drive(ctx, env)
	sigErr := proc.signal(syscall.SIGTERM)
	code, killed, waitErr := proc.wait()
	if killed || code != 0 {
		waitErr = errors.Join(waitErr, fmt.Errorf("m33 server exited code=%d killed=%t stderr=%s", code, killed, proc.stderr()))
	}
	if err := errors.Join(driveErr, sigErr, waitErr); err != nil {
		return keepErr(err)
	}

	rec.mu.Lock()
	res.History = append([]history.Event(nil), rec.events...)
	rec.mu.Unlock()
	res.SpaceWindows = rec.diskSpaceWindows()

	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "readback"))
	if err != nil {
		return keepErr(err)
	}
	_, layers, _, err := openStopAllChecked(dataDir, mr.byShard, false)
	if err != nil {
		return keepErr(err)
	}
	commitsByShard := make(map[ids.ShardID][]history.Commit, len(mr.byShard))
	for sid, sb := range mr.byShard {
		commitsByShard[sid] = sb.commits
	}
	ops, err := history.Ops(res.History)
	if err != nil {
		return keepErr(err)
	}
	f := checkcore.NewFindings(nil, nil)
	if checkFn != nil {
		if cerr := checkFn(ops, layers, commitsByShard, f); cerr != nil {
			return keepErr(cerr)
		}
	}
	res.Violations = f.Violations()
	res.Scenes.Add(f.Scenes())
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

func (e *m33Env) execCatalog(ctx context.Context, sqls ...string) error {
	steps := make([]*osmiav1.SqlStep, len(sqls))
	for i, s := range sqls {
		steps[i] = &osmiav1.SqlStep{Sql: s}
	}
	_, err := e.client.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	return err
}

func (e *m33Env) execSQL(ctx context.Context, w int, tenant, tag string, causal []history.CausalSettlement, sqls ...string) (opID int, resp *osmiav1.ExecuteTxResponse, err error) {
	hSteps := make([]history.Step, len(sqls))
	pSteps := make([]*osmiav1.SqlStep, len(sqls))
	for i, s := range sqls {
		hSteps[i] = history.Step{SQL: s}
		pSteps[i] = &osmiav1.SqlStep{Sql: s}
	}
	req := history.Request{
		EntryPoint: history.EntryGRPC,
		Life:       0,
		Tenant:     optString(tenant),
		Tag:        optString(tag),
		Body: history.ExecuteTxRequest{
			Steps:             hSteps,
			CausalSettlements: causal,
		},
	}
	opID, err = e.rec.request(w, req)
	if err != nil {
		return 0, nil, err
	}
	resp, err = e.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant: check.RequestTenant(tenant),
		Tag:    tag,
		Steps:  pSteps,
	})
	end := history.EndRequestEvent{Outcome: history.OK}
	if err != nil {
		o, code, reason, oerr := outcomeOf(err)
		if oerr != nil {
			return opID, nil, oerr
		}
		end = history.EndRequestEvent{
			Outcome: o,
			Code:    optString(code),
			Reason:  optString(reason),
			Error:   opt.Some(err.Error()),
		}
	}
	e.rec.answer(opID, w, end)
	return opID, resp, err
}

func (e *m33Env) queryRows(ctx context.Context, sql string) ([]map[string]history.Value, error) {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{Sql: sql})
	if err != nil {
		return nil, err
	}
	var cols []*osmiav1.Column
	var rows []*osmiav1.Row
	for first := true; ; first = false {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return nil, errors.Join(rerr, stream.Close())
		}
		if first {
			cols = part.GetColumns()
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return nil, err
	}
	sr, err := resultOf(uint64(len(rows)), 0, cols, rows)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]history.Value, len(sr.Rows))
	for i, row := range sr.Rows {
		m := make(map[string]history.Value, len(sr.Columns))
		for j, c := range sr.Columns {
			m[c.Name] = row[j]
		}
		out[i] = m
	}
	return out, nil
}

func (e *m33Env) openConsumerAndTake(ctx context.Context, consumer, tenant string, count int) ([]*osmiav1.DeliveredMessage, *consumerWorker, error) {
	cw := &consumerWorker{
		w:        0,
		consumer: consumer,
		rng:      rand.New(rand.NewPCG(0, 0)),
		rec:      e.rec,
		client:   e.client,
		markers:  consumerMarkers,
		acked:    map[string]int{},
		termed:   map[string]int{},
	}
	if err := cw.open(ctx); err != nil {
		return nil, nil, err
	}
	var got []*osmiav1.DeliveredMessage
	for i := 0; len(got) < count; i++ {
		msg, ok, ended := cw.conn.take()
		switch {
		case ok:
			cw.conn.credit(1)
			got = append(got, msg)
			continue
		case ended:
			_ = cw.closeConn()
			return nil, nil, fmt.Errorf("consume stream ended after %d of %d deliveries", len(got), count)
		case i == m33PollTries:
			_ = cw.closeConn()
			return nil, nil, fmt.Errorf("consume stream delivered %d of %d after %d polls", len(got), count, m33PollTries)
		}
		<-clock.NewTimer(clock.Real{}, m33PollInterval).C()
	}
	return got, cw, nil
}

func m33SetupConsumer(ctx context.Context, e *m33Env) error {
	return e.execCatalog(ctx,
		"CREATE TENANT TYPE "+m33TenantType+" AS STRING",
		"CREATE STREAM "+m33Stream+" (g "+m33TenantType+", type STRING, payload BYTES) TENANT KEY (g) WITH (max_size = '4 MiB')",
		"CREATE CONSUMER "+m33Consumer+" ON "+m33Stream+" WITH (max_inflight_per_tenant = 8, ack_wait = '30 seconds', max_deliver = 3, retry_delay_min = '1 second', retry_delay_max = '2 seconds', completed_max_age = '60 seconds', completed_max_size = '1 MiB')",
	)
}

func m33EmitTo(ctx context.Context, e *m33Env, target, tenant, payload string) (string, error) {
	resp, err := e.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant: check.RequestTenant(tenant),
		Steps: []*osmiav1.SqlStep{{
			Sql: "EMIT INTO " + target + " (type, payload) VALUES ($t, $p) RETURNING _event_id",
			Params: map[string]*osmiav1.Value{
				"t": {Kind: &osmiav1.Value_StringValue{StringValue: "m33"}},
				"p": {Kind: &osmiav1.Value_BytesValue{BytesValue: []byte(payload)}},
			},
		}},
	})
	if err != nil {
		return "", err
	}
	if len(resp.GetResults()) != 1 || len(resp.GetResults()[0].GetRows().GetRows()) != 1 {
		return "", fmt.Errorf("unexpected emit response: %+v", resp)
	}
	return resp.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue(), nil
}

func m33Emit(ctx context.Context, e *m33Env, tenant string, payload string) (string, error) {
	return m33EmitTo(ctx, e, m33Stream, tenant, payload)
}

func m33ParseUUID16(s string) ([16]byte, error) {
	compact := strings.ReplaceAll(s, "-", "")
	b, err := hex.DecodeString(compact)
	if err != nil || len(b) != 16 {
		return [16]byte{}, fmt.Errorf("invalid UUID %q", s)
	}
	return [16]byte(b), nil
}

func TestRunFaultsCompletedSkipsUnderDiskFull(t *testing.T) {
	checkDefect(t, testport.CompletedSkipsUnderDiskFull, ofViolation("EV-12", "without writing a 0x02"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runM33Scenario(ctx, root, s, defects, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
			if err := m33SetupConsumer(ctx, e); err != nil {
				return nil, err
			}
			const tenant = "m33-df-t0"
			if _, err := m33Emit(ctx, e, tenant, "ev-df"); err != nil {
				return nil, err
			}
			msgs, cw, err := e.openConsumerAndTake(ctx, m33Consumer, tenant, 1)
			if err != nil {
				return nil, err
			}
			defer func() { _ = cw.closeConn() }()

			stop, err := readDiskWriteStopBytes(ctx, e.proc.addr, authIdentity{})
			if err != nil {
				return nil, err
			}
			var ds diskSpaceController
			winIdx, err := ds.setFull(e.ctl, e.rec, 0, stop/2, stop)
			if err != nil {
				return nil, err
			}
			ackSQL := fmt.Sprintf("ACK ON %s '%s'", m33Consumer, msgs[0].GetReceipt())
			if _, _, err := e.execSQL(ctx, 0, tenant, "m33.df.ack", nil, ackSQL); err != nil {
				return nil, err
			}
			if err := ds.clearToHigh(e.ctl, e.rec, winIdx, stop); err != nil {
				return nil, err
			}
			return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
				return completedcheck.Check(completedcheck.Input{
					ShardMap:       e.sm,
					LayersByShard:  layers,
					CommitsByShard: commits,
					Ops:            ops,
					Findings:       f,
				})
			}, nil
		})
	})
}

func m33SetupQueue(ctx context.Context, e *m33Env) error {
	return e.execCatalog(ctx,
		"CREATE TENANT TYPE "+m33TenantType+" AS STRING",
		"CREATE QUEUE "+m33Consumer+" (g "+m33TenantType+", type STRING, payload BYTES) TENANT KEY (g) WITH (max_size = '4 MiB', max_inflight_per_tenant = 8, ack_wait = '30 seconds', max_deliver = 3, retry_delay_min = '1 second', retry_delay_max = '2 seconds', completed_max_age = '60 seconds', completed_max_size = '1 MiB')",
	)
}

func TestRunFaultsCompletedSkipsUnderDiskFullQueue(t *testing.T) {
	checkDefect(t, testport.CompletedSkipsUnderDiskFull, ofViolation("EV-12", "without writing a 0x02"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runM33Scenario(ctx, root, s, defects, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
			if err := m33SetupQueue(ctx, e); err != nil {
				return nil, err
			}
			const tenant = "m33-df-q0"
			if _, err := m33EmitTo(ctx, e, m33Consumer, tenant, "ev-df-q"); err != nil {
				return nil, err
			}
			msgs, cw, err := e.openConsumerAndTake(ctx, m33Consumer, tenant, 1)
			if err != nil {
				return nil, err
			}
			defer func() { _ = cw.closeConn() }()

			stop, err := readDiskWriteStopBytes(ctx, e.proc.addr, authIdentity{})
			if err != nil {
				return nil, err
			}
			var ds diskSpaceController
			winIdx, err := ds.setFull(e.ctl, e.rec, 0, stop/2, stop)
			if err != nil {
				return nil, err
			}
			ackSQL := fmt.Sprintf("ACK ON %s '%s'", m33Consumer, msgs[0].GetReceipt())
			if _, _, err := e.execSQL(ctx, 0, tenant, "m33.df.q.ack", nil, ackSQL); err != nil {
				return nil, err
			}
			if err := ds.clearToHigh(e.ctl, e.rec, winIdx, stop); err != nil {
				return nil, err
			}
			return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
				return completedcheck.Check(completedcheck.Input{
					ShardMap:       e.sm,
					LayersByShard:  layers,
					CommitsByShard: commits,
					Ops:            ops,
					Findings:       f,
				})
			}, nil
		})
	})
}

// Stream retention removes the active state of each Consumer of a Stream.
// It deletes the visibility indexes of an event once, and keeps the position
// of an event that another Consumer holds in its dead letters. None of these
// removals settles a delivery.
func TestCompletedCheckRetention(t *testing.T) {
	NeedProcesses(t)
	seed, err := ResolveDefectSeed(*SeedFlag, NewSeed)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		term bool
	}{
		{name: "two_consumers_in_flight"},
		{name: "one_dead_letter_one_in_flight", term: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, _, err := runM33Scenario(Context(t), t.TempDir(), seed, nil, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
				consumers := []string{m33Consumer, m33Consumer + "2"}
				sqls := []string{
					"CREATE TENANT TYPE " + m33TenantType + " AS STRING",
					"CREATE STREAM " + m33Stream + " (g " + m33TenantType + ", type STRING, payload BYTES) TENANT KEY (g) WITH (max_size = '4 MiB', max_age = '1 minute')",
				}
				for _, c := range consumers {
					sqls = append(sqls, "CREATE CONSUMER "+c+" ON "+m33Stream+" WITH (max_inflight_per_tenant = 8, ack_wait = '1 hour', max_deliver = 3)")
				}
				if err := e.execCatalog(ctx, sqls...); err != nil {
					return nil, err
				}
				const tenant = "m33-ret-t0"
				if _, err := m33Emit(ctx, e, tenant, "ev-ret"); err != nil {
					return nil, err
				}
				var receipts []string
				for _, c := range consumers {
					msgs, cw, err := e.openConsumerAndTake(ctx, c, tenant, 1)
					if err != nil {
						return nil, err
					}
					t.Cleanup(func() { _ = cw.closeConn() })
					receipts = append(receipts, msgs[0].GetReceipt())
				}
				want := uint64(len(consumers))
				if tc.term {
					if _, _, err := e.execSQL(ctx, 0, tenant, "m33.ret.term", nil, fmt.Sprintf("TERM ON %s '%s'", consumers[0], receipts[0])); err != nil {
						return nil, err
					}
					want--
				}
				if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (10 * time.Minute).String()}); err != nil {
					return nil, err
				}
				for i := 0; ; i++ {
					rows, err := e.queryRows(ctx, "SELECT * FROM system.consumer_stats")
					if err != nil {
						return nil, err
					}
					var dropped uint64
					for _, r := range rows {
						if v := r["dropped_unconsumed_count"].Uint64; v != nil {
							dropped += *v
						}
					}
					if dropped >= want {
						break
					}
					if i == m33PollTries {
						return nil, fmt.Errorf("retention dropped %d of %d events after %d polls", dropped, want, m33PollTries)
					}
					<-clock.NewTimer(clock.Real{}, m33PollInterval).C()
				}
				return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
					return completedcheck.Check(completedcheck.Input{
						ShardMap:       e.sm,
						LayersByShard:  layers,
						CommitsByShard: commits,
						Ops:            ops,
						Findings:       f,
					})
				}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range res.Violations {
				t.Errorf("check=%q invariant=%q msg=%q", v.Check, v.Invariant, v.Message)
			}
		})
	}
}

func TestRunFaultsCompletedWrongSizeBytes(t *testing.T) {
	checkDefect(t, testport.CompletedWrongSizeBytes, ofViolation("EV-9", "counts mismatch"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runM33Scenario(ctx, root, s, defects, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
			if err := m33SetupConsumer(ctx, e); err != nil {
				return nil, err
			}
			const tenant = "m33-sz-t0"
			if _, err := m33Emit(ctx, e, tenant, "ev-sz"); err != nil {
				return nil, err
			}
			msgs, cw, err := e.openConsumerAndTake(ctx, m33Consumer, tenant, 1)
			if err != nil {
				return nil, err
			}
			defer func() { _ = cw.closeConn() }()
			ackSQL := fmt.Sprintf("ACK ON %s '%s'", m33Consumer, msgs[0].GetReceipt())
			if _, _, err := e.execSQL(ctx, 0, tenant, "m33.sz.ack", nil, ackSQL); err != nil {
				return nil, err
			}
			return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
				return completedcheck.Check(completedcheck.Input{
					ShardMap:       e.sm,
					LayersByShard:  layers,
					CommitsByShard: commits,
					Ops:            ops,
					Findings:       f,
				})
			}, nil
		})
	})
}

func TestRunFaultsCausedByDropsFirstSettlement(t *testing.T) {
	checkDefect(t, testport.CausedByDropsFirstSettlement, ofViolation("EV-11", "has _caused_by"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runM33Scenario(ctx, root, s, defects, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
			if err := m33SetupConsumer(ctx, e); err != nil {
				return nil, err
			}
			const tenant = "m33-cb-t0"
			if _, err := m33Emit(ctx, e, tenant, "ev-1"); err != nil {
				return nil, err
			}
			if _, err := m33Emit(ctx, e, tenant, "ev-2"); err != nil {
				return nil, err
			}
			msgs, cw, err := e.openConsumerAndTake(ctx, m33Consumer, tenant, 2)
			if err != nil {
				return nil, err
			}
			defer func() { _ = cw.closeConn() }()
			causal := []history.CausalSettlement{
				{EventID: msgs[0].GetEventId(), Action: history.SettleAck, Target: m33Consumer, Tenant: tenant},
				{EventID: msgs[1].GetEventId(), Action: history.SettleAck, Target: m33Consumer, Tenant: tenant},
			}
			opID, resp, err := e.execSQL(ctx, 0, tenant, "m33.cb.batch", causal,
				fmt.Sprintf("ACK ON %s '%s'", m33Consumer, msgs[0].GetReceipt()),
				fmt.Sprintf("ACK ON %s '%s'", m33Consumer, msgs[1].GetReceipt()),
				"EMIT INTO "+m33Stream+" (type, payload) VALUES ('m33.out', x'01') RETURNING _event_id",
			)
			if err != nil {
				return nil, err
			}
			emittedStr := resp.GetResults()[2].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
			emittedID, err := m33ParseUUID16(emittedStr)
			if err != nil {
				return nil, err
			}
			return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
				commitOps := map[checkcore.CommitRef]int{}
				for sid, cs := range commits {
					for _, cm := range cs {
						entry, derr := logentry.DecodeEntry(cm.LSN, cm.Data)
						if derr != nil {
							continue
						}
						for _, m := range entry.Mutations {
							sa, ok := m.(logentry.StreamAppend)
							if !ok {
								continue
							}
							for _, raw := range sa.Events {
								ev, eerr := logentry.DecodeStreamEvent(raw)
								if eerr == nil && ev.EventID == emittedID {
									commitOps[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}] = opID
								}
							}
						}
					}
				}
				if len(commitOps) == 0 {
					return fmt.Errorf("could not locate committed StreamAppend for emitted event %s", emittedStr)
				}
				return completedcheck.Check(completedcheck.Input{
					ShardMap:       e.sm,
					LayersByShard:  layers,
					CommitsByShard: commits,
					Ops:            ops,
					CommitOps:      commitOps,
					Findings:       f,
				})
			}, nil
		})
	})
}

func TestRunFaultsKillQueryReportsChangedAfterCommit(t *testing.T) {
	checkDefect(t, testport.KillQueryReportsChangedAfterCommit, ofViolation("TX-2", "KILL QUERY reported Changed=true for committed operation"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runM33Scenario(ctx, root, s, defects, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
			if err := e.execCatalog(ctx, "CREATE TABLE "+m33GlobalTable+" (id INT64, PRIMARY KEY (id))"); err != nil {
				return nil, err
			}
			if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: true}); err != nil {
				return nil, err
			}
			const targetTag = "m33.kill.target"
			var targetOpID int
			var txErr error
			txWorker := testworkers.Start(1, func(int) error {
				targetOpID, _, txErr = e.execSQL(ctx, 0, "", targetTag, nil, "INSERT INTO "+m33GlobalTable+" (id) VALUES (1)")
				return nil
			})
			if _, err := e.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Disk), Name: testport.CommitApplyHold, Count: 1}); err != nil {
				_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: false})
				_ = txWorker.Wait()
				return nil, err
			}
			rows, err := e.queryRows(ctx, "SELECT id, tag FROM system.queries")
			if err != nil {
				_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: false})
				_ = txWorker.Wait()
				return nil, err
			}
			var qid string
			for _, r := range rows {
				if r["tag"].String != nil && *r["tag"].String == targetTag && r["id"].UUID != nil {
					qid = *r["id"].UUID
					break
				}
			}
			if qid == "" {
				_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: false})
				_ = txWorker.Wait()
				return nil, fmt.Errorf("system.queries missing held transaction tag %q: %+v", targetTag, rows)
			}
			killOpID, err := e.rec.request(1, history.Request{
				EntryPoint: history.EntryGRPC,
				Tag:        opt.Some("m33.kill.ctrl"),
				Body: history.ControlRequest{
					SQL:            "KILL QUERY '" + qid + "'",
					KillTargetUUID: opt.Some(qid),
				},
			})
			if err != nil {
				_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: false})
				_ = txWorker.Wait()
				return nil, err
			}
			var killResp *osmiav1.ControlResponse
			var killErr error
			killWorker := testworkers.Start(1, func(int) error {
				killResp, killErr = e.client.db.Control(ctx, &osmiav1.ControlRequest{
					Sql: "KILL QUERY '" + qid + "'",
				})
				return nil
			})
			if _, err := e.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Disk), Name: testport.CommitApplyHold, Count: 2}); err != nil {
				_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: false})
				_ = killWorker.Wait()
				_ = txWorker.Wait()
				return nil, err
			}
			if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.CommitApplyHold, On: false}); err != nil {
				_ = killWorker.Wait()
				_ = txWorker.Wait()
				return nil, err
			}
			if err := errors.Join(txWorker.Wait(), killWorker.Wait(), txErr, killErr); err != nil {
				return nil, err
			}
			e.rec.answer(killOpID, 1, history.EndRequestEvent{
				Outcome: history.OK,
				Control: opt.Some(history.ControlResult{
					Changed: opt.Some(killResp.GetChanged()),
					Count:   opt.Some(killResp.GetCount()),
				}),
			})
			return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
				return statscheck.Check(statscheck.Input{
					ShardMap:       e.sm,
					LayersByShard:  layers,
					CommitsByShard: commits,
					Ops:            ops,
					KillAttempts: []statscheck.KillAttempt{{
						TargetOp:   targetOpID,
						TargetUUID: qid,
						TargetTag:  opt.Some(targetTag),
						KillOp:     killOpID,
					}},
					Findings: f,
				})
			}, nil
		})
	})
}

func TestRunFaultsTenantStatsRevivesAfterPurge(t *testing.T) {
	checkDefect(t, testport.TenantStatsRevivesAfterPurge, ofViolation("TN-2", "revived at LSN"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runM33Scenario(ctx, root, s, defects, func(ctx context.Context, e *m33Env) (func([]history.Op, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit, *checkcore.Findings) error, error) {
			if err := e.execCatalog(ctx,
				"CREATE TENANT TYPE "+m33TenantType+" AS STRING",
				"CREATE TABLE "+m33Table+" (g "+m33TenantType+", id INT64, PRIMARY KEY (g, id)) TENANT KEY (g)",
			); err != nil {
				return nil, err
			}
			const purgeTenant = "m33-purge-t0"
			purgeShard := e.sm.ShardForTenant(m33TenantTypeID, purgeTenant)
			var keepTenant string
			for i := range 1000 {
				cand := fmt.Sprintf("m33-keep-%d", i)
				if e.sm.ShardForTenant(m33TenantTypeID, cand) == purgeShard {
					keepTenant = cand
					break
				}
			}
			if keepTenant == "" {
				return nil, errors.New("could not find sibling tenant on same shard")
			}
			if _, _, err := e.execSQL(ctx, 0, purgeTenant, "m33.ts.seed", nil, "INSERT INTO "+m33Table+" (id) VALUES (1)"); err != nil {
				return nil, err
			}
			if _, _, err := e.execSQL(ctx, 0, purgeTenant, "m33.ts.purge", nil, "PURGE TENANT FORCE"); err != nil {
				return nil, err
			}
			if _, _, err := e.execSQL(ctx, 0, keepTenant, "m33.ts.keep", nil, "INSERT INTO "+m33Table+" (id) VALUES (1)"); err != nil {
				return nil, err
			}
			beforeResp, err := e.ctl.do(controlRequest{Op: "scene", Name: testport.TenantStatsFlushed})
			if err != nil {
				return nil, err
			}
			var before uint64
			if beforeResp.Count != nil {
				before = *beforeResp.Count
			}
			if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (65 * time.Second).String()}); err != nil {
				return nil, err
			}
			flushed := false
			for i := range m33PollTries {
				resp, err := e.ctl.do(controlRequest{Op: "scene", Name: testport.TenantStatsFlushed})
				if err != nil {
					return nil, err
				}
				if resp.Count != nil && *resp.Count > before {
					flushed = true
					break
				}
				if i > 0 && i%100 == 0 {
					if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (30 * time.Second).String()}); err != nil {
						return nil, err
					}
				}
				<-clock.NewTimer(clock.Real{}, m33PollInterval).C()
			}
			if !flushed {
				return nil, errors.New("tenant_stats_flushed scene did not fire after clock advance")
			}
			return func(ops []history.Op, layers map[ids.ShardID]history.Model, commits map[ids.ShardID][]history.Commit, f *checkcore.Findings) error {
				tag := keys.TenantStats.Tag()
				var (
					found    bool
					purgeTN  keyspace.Tenant
					purgeSID ids.ShardID
					purgeLSN logentry.LSN
				)
				for sid, cs := range commits {
					for _, cm := range cs {
						entry, derr := logentry.DecodeEntry(cm.LSN, cm.Data)
						if derr != nil {
							continue
						}
						for _, m := range entry.Mutations {
							dr, ok := m.(logentry.TableDeleteRange)
							if !ok || len(dr.Lower) < len(tag) || !bytes.Equal(dr.Lower[:len(tag)], tag) {
								continue
							}
							tn, rest, perr := keyspace.DecodeTenantStatsPrefix(dr.Lower)
							if perr != nil || len(rest) != 0 {
								continue
							}
							tid, has := tn.ID()
							if !has || tid != purgeTenant {
								continue
							}
							wantSpan, serr := keyspace.TenantStatsSpan(tn.Scope())
							if serr != nil || !bytes.Equal(dr.Lower, wantSpan.Start) || !bytes.Equal(dr.Upper, wantSpan.End) {
								continue
							}
							found, purgeTN, purgeSID, purgeLSN = true, tn, sid, cm.LSN
						}
					}
				}
				if !found {
					return fmt.Errorf("could not locate tenant_stats purge range delete for %q across %d shards", purgeTenant, len(commits))
				}
				return statscheck.Check(statscheck.Input{
					ShardMap:       e.sm,
					LayersByShard:  layers,
					CommitsByShard: commits,
					Ops:            ops,
					PurgedTenants: []statscheck.PurgedTenant{{
						Tenant:   purgeTN,
						TenantID: purgeTenant,
						ShardID:  purgeSID,
						PurgeLSN: opt.Some(purgeLSN),
					}},
					Findings: f,
				})
			}, nil
		})
	})
}
