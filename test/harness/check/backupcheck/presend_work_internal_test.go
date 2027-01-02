package backupcheck

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func buildEventPreSendWorkFixture(t *testing.T, n int) (PreSendInput, *statemachine.Machine) {
	t.Helper()
	t0 := time.Date(2026, 6, 1, 9, 30, 0, 0, time.UTC)
	layout := sqlmodel.DefaultTenantLayout()
	src, _, srcShard, _ := workload.BackupTenantPair(layout)
	baseTypeID := layout.Base()
	tenantType := types.NominalOf(types.NominalTarget{
		ID:       ids.ObjectID(baseTypeID),
		Schema:   catalog.PublicName,
		Name:     "h_tenant",
		IsTenant: true,
	}, types.Of(types.String))
	evDef := catalog.NewEvent(99)
	evDef.Columns = []catalog.Column{
		{ID: 1, Name: "g", Type: tenantType},
		{ID: 2, Name: "type", Type: types.Of(types.String)},
		{ID: 3, Name: "payload", Type: types.Of(types.Bytes)},
	}
	evDef.MaxColumnID = 3
	evDef.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: baseTypeID})

	descVal, err := catalog.EncodeDescriptor(evDef)
	if err != nil {
		t.Fatal(err)
	}
	nameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindEvent, ID: evDef.ID})
	if err != nil {
		t.Fatal(err)
	}
	catMuts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(evDef.ID), Value: descVal},
		logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, workload.BackupEvent), Value: nameVal},
	}
	entries := []PreSendEntry{{
		Shard: shardmap.MetaID,
		Time:  backupfmt.UnixNanos(t0.UnixNano()),
		Entry: logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(t0), Mutations: catMuts},
	}}
	m, err := statemachine.Open(vfs.NewMem(), "restored-ev-work", statemachine.Options{
		Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams: stream.Options{Timeline: stream.InspectMode{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	applyEnc := func(lsn logentry.LSN, ts time.Time, muts []logentry.Mutation) {
		enc, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(ts), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(lsn, enc); err != nil {
			t.Fatal(err)
		}
	}
	applyEnc(1, t0, catMuts)

	tn := layout.Keyspace(src)
	ops := make([]history.Op, 0, n)
	preSendByOp := map[int][]history.BackupPreSendRecord{}
	for i := range n {
		seq := ids.StreamSeq(i + 1)
		pos := ids.StreamPos(i)
		ts := t0.Add(time.Duration(i+1) * time.Millisecond)
		payload := []byte("bk-evlog-" + strings.Repeat("x", 8) + hex.EncodeToString([]byte{byte(i >> 8), byte(i)}))
		evCols, err := codec.EncodeEventColumns(evDef.Columns, []types.Value{
			types.StringValue(src),
			types.StringValue("bk.event"),
			types.BytesValue(string(payload)),
		})
		if err != nil {
			t.Fatal(err)
		}
		ev := logentry.StreamEvent{
			EventID:      [16]byte{byte(i >> 8), byte(i + 1)},
			Seq:          seq,
			EmittedAt:    ids.EpochMicrosOf(ts),
			VisibleAt:    ids.EpochMicrosOf(ts),
			HasTenant:    true,
			TenantTypeID: baseTypeID,
			Tenant:       src,
			Payload:      logentry.NewEventBytes(evCols),
		}
		rawEv, err := logentry.EncodeStreamEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		seqKey, err := eventkey.EventBySeqKey(evDef.ID, tn, seq)
		if err != nil {
			t.Fatal(err)
		}
		seqVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: pos, Size: uint32(ev.Size()), EmittedAt: ev.EmittedAt})
		muts := []logentry.Mutation{
			logentry.TablePut{Key: seqKey, Value: seqVal},
			logentry.StreamAppend{Stream: logentry.StreamID(evDef.ID), Position: logentry.StreamPos(pos), Events: [][]byte{rawEv}},
		}
		lsn := logentry.LSN(i + 2)
		entries = append(entries, PreSendEntry{
			Shard: srcShard,
			Time:  backupfmt.UnixNanos(ts.UnixNano()),
			Entry: logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(ts), Mutations: muts},
		})
		applyEnc(lsn, ts, muts)
		ops = append(ops, history.Op{ID: i, Ended: i + 1, Outcome: history.OK})
		preSendByOp[i] = []history.BackupPreSendRecord{{
			Index:  i,
			Op:     i,
			Action: history.BackupPreSendAction{Kind: history.BackupEventEmit{Tenant: src, Event: workload.BackupEvent, Payload: string(payload)}},
		}}
	}
	return PreSendInput{
		Prefix:   history.BackupPrefix{Ops: ops, PreSendByOp: preSendByOp},
		Layout:   layout,
		Entries:  entries,
		Restored: []*statemachine.Machine{m},
		Findings: checkcore.NewFindings(nil, nil),
	}, m
}

func TestWorkBackupCheckEventPreSendScaling(t *testing.T) {
	sizes := workmeter.Sizes{Small: 50, Large: 500}
	for _, tc := range []struct {
		name   string
		warmup bool
	}{
		{"cold", false},
		{"warm", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var small, large uint64
			workmeter.Check(t, "backupcheck_event_presend_"+tc.name, sizes, workmeter.Proportional{Factor: 11}, func(n int) uint64 {
				in, m := buildEventPreSendWorkFixture(t, n)
				defer func() { _ = m.Close() }()
				if tc.warmup {
					in.Findings = checkcore.NewFindings(nil, nil)
					if _, err := checkPreSendWithWork(in); err != nil {
						t.Fatal(err)
					}
				}
				in.Findings = checkcore.NewFindings(nil, nil)
				work, err := checkPreSendWithWork(in)
				if err != nil {
					t.Fatal(err)
				}
				if vs := in.Findings.Violations(); len(vs) != 0 {
					t.Fatalf("n=%d violations = %+v", n, vs)
				}
				switch n {
				case sizes.Small:
					small = work
				case sizes.Large:
					large = work
				}
				return work
			})
			if small == 0 {
				t.Fatalf("small (%d) recorded 0 work", sizes.Small)
			}
			if large < 5*small {
				t.Fatalf("large (%d) < 5 * small (%d)", large, small)
			}
		})
	}
}
