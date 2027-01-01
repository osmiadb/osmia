package harness

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The files of a serial run, in its directory, next to the data directory
// "data" and the output of its server.
const (
	// fileSerialSteps holds the steps of the serial run with the answers of
	// its server, one on each line.
	fileSerialSteps = "steps.jsonl"
)

// checkSerial runs the serial run of the run whose history and commits c
// checked, and checks it with CheckSerial and CheckSerialState. state is the
// content of the Table / State layer of the run at its last stop. The
// serial run keeps its data directory, its steps, and the output of its
// server in the new directory dir.
//
// checkSerial returns an error when it cannot run the serial run, which is a
// defect in the harness or in its environment.
func checkSerial(ctx context.Context, dir string, c *check.TxChecker, state history.Model, authSeed opt.Val[uint64], auth authIdentity, layout sqlmodel.TenantLayout) ([]history.Violation, error) {
	steps, vs, err := c.SerialPlan()
	if vs != nil {
		return vs, nil
	}
	if err != nil {
		return nil, fmt.Errorf("plan the serial run: %w", err)
	}
	dbIdentity, err := databaseIdentityFromModel(state)
	if err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the serial run: %w", err)
	}
	dataDir := filepath.Join(dir, "data")
	if ident, ok := dbIdentity.Get(); ok {
		if err := seedDatabaseHistory(dataDir, ident); err != nil {
			return nil, fmt.Errorf("give the serial run the database history: %w", err)
		}
	}
	stop, err := runServerLife(ctx, dir, 0, dataDir, authSeed, func(addr string) error {
		return sendSerial(ctx, addr, auth, c.SerialRequest, steps)
	})
	if err != nil {
		return nil, fmt.Errorf("the serial run: %w", err)
	}
	if err := writeFile(filepath.Join(dir, fileSerialSteps), func(w *bufio.Writer) error {
		for _, s := range steps {
			b, err := json.Marshal(s)
			if err != nil {
				return fmt.Errorf("encode the step of operation %d: %w", s.Op, err)
			}
			if _, err := w.Write(append(b, '\n')); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	vs = check.CheckSerial(c.Ops(), steps)
	if sv := check.CheckStop(stop, nil); len(sv) > 0 {
		// The server stopped by itself, so its state does not hold every
		// step.
		for k := range sv {
			sv[k].Message = "the server of the serial run: " + sv[k].Message
		}
		return append(vs, sv...), nil
	}
	_, serialByShard, err := openStopAll(dataDir, nil)
	if err != nil {
		return append(vs, history.Violation{Check: history.CheckNameSerial, Invariant: "TX-1", Message: fmt.Sprintf("the state that the server of the serial run kept at its stop does not open: %v", err)}), nil
	}
	serial, mergeVs := check.MergeShardLayers(serialByShard)
	vs = append(vs, mergeVs...)
	return append(vs, check.CheckSerialState(state, serial, layout)...), nil
}

// databaseIdentityFromModel decodes the run's persisted DatabaseHistory and
// stamp SigningKey from state as one validated stamp.Identity when present.
func databaseIdentityFromModel(m history.Model) (opt.Val[stamp.Identity], error) {
	rawID, hasID := m.Tables[string(keyspace.DatabaseIdKey())]
	rawKey, hasKey := m.Tables[string(keyspace.StampSigningKeyKey())]
	if !hasID && !hasKey {
		return opt.None[stamp.Identity](), nil
	}
	if hasID != hasKey {
		return opt.None[stamp.Identity](), fmt.Errorf("run state has inconsistent database_id (%v) and stamp_signing_key (%v)", hasID, hasKey)
	}
	dh, err := ids.DatabaseHistoryFromBytes([]byte(rawID))
	if err != nil {
		return opt.None[stamp.Identity](), fmt.Errorf("decode database history from run state: %w", err)
	}
	sk, err := stamp.DecodeSigningKey([]byte(rawKey))
	if err != nil {
		return opt.None[stamp.Identity](), fmt.Errorf("decode stamp signing key from run state: %w", err)
	}
	ident, err := stamp.NewIdentity(dh, sk)
	if err != nil {
		return opt.None[stamp.Identity](), fmt.Errorf("build stamp identity from run state: %w", err)
	}
	return opt.Some(ident), nil
}

// seedDatabaseHistory makes the new data directory dataDir hold identity as
// the database history and stamp signing key of its database, so that a server
// that starts on it keeps both and does not make new ones. A page token is
// valid only under the database history that made it. The directory gets the
// state of a restore: the state of Meta holds the entry that writes both keys,
// and the CommitLog starts after that entry.
func seedDatabaseHistory(dataDir string, identity stamp.Identity) error {
	if !identity.Valid() {
		return errors.New("seed database history: stamp identity is invalid")
	}
	// A data directory whose CommitLog has a shard must have the directory of
	// every shard.
	for _, sid := range node.AllShardIDs() {
		if err := os.MkdirAll(node.ShardDir(dataDir, sid), 0o755); err != nil {
			return fmt.Errorf("make the directory of the shard %q: %w", sid, err)
		}
	}
	raw := identity.History().Bytes()
	rawKey := identity.SigningKey().Bytes()
	const lsn = logentry.LSN(1)
	entry, err := logentry.EncodeEntry(logentry.Entry{
		LSN: lsn,
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
		},
	})
	if err != nil {
		return fmt.Errorf("encode the entry of the database history: %w", err)
	}
	m, err := statemachine.Open(vfs.OS{}, node.ShardDir(dataDir, shardmap.MetaID), statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clock.Real{}},
	})
	if err != nil {
		return fmt.Errorf("open the state of Meta: %w", err)
	}
	err = m.Apply(lsn, entry)
	if err == nil {
		err = m.Checkpoint()
	}
	if err = errors.Join(err, m.Close()); err != nil {
		return fmt.Errorf("write the database history to the state of Meta: %w", err)
	}
	return commitlog.Seed(vfs.OS{}, filepath.Join(dataDir, node.WALDir), []commitlog.SeedShard{{ShardID: shardmap.MetaID, AppliedLSN: lsn}})
}

// sendSerial sends the request that request returns for each step to the
// server at addr, one after the other, through the entry point of the
// request, and keeps the answer in the step. It returns an error only when it
// cannot send a request, which is a defect in the harness.
func sendSerial(ctx context.Context, addr string, auth authIdentity, request func(check.SerialStep) history.Request, steps []check.SerialStep) error {
	clients := map[string]*serverClient{}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()
	for k := range steps {
		// The serial run sends each transaction once, and so with no
		// idempotency key.
		req := request(steps[k])
		req.MinCatalogVersion = opt.None[string]()
		req.Body = req.Match(history.RequestBodyCases[history.RequestBody]{
			ExecuteTx: func(b history.ExecuteTxRequest) history.RequestBody {
				b.Key, b.TTLSeconds = opt.None[string](), opt.None[int64]()
				return b
			},
			Query: func(b history.QueryRequest) history.RequestBody { return b },
			Transaction: func(b history.TransactionRequest) history.RequestBody {
				b.Key, b.TTLSeconds = opt.None[string](), opt.None[int64]()
				return b
			},
			Control: func(b history.ControlRequest) history.RequestBody { return b },
		})
		c, ok := clients[req.EntryPoint]
		if !ok {
			var err error
			if c, err = newServerClient(addr, req.EntryPoint, auth); err != nil {
				return err
			}
			clients[req.EntryPoint] = c
		}
		res, err := c.send(ctx, &req)
		if err == nil {
			steps[k].Response = res
			continue
		}
		steps[k].Error = err.Error()
		if ce, ok := errors.AsType[*connect.Error](err); ok {
			steps[k].Code = ce.Code().String()
			if steps[k].Reason, err = reasonOf(ce); err != nil {
				return err
			}
		}
	}
	return nil
}
