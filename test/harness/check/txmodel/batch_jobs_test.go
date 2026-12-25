package txmodel

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func newJobModelWithPendingTable(t *testing.T, jid ids.JobID) *Model {
	t.Helper()
	m := NewModel(sqlmodel.DefaultTenantLayout())
	tbl := catalog.NewTable(10)
	idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.PendingDDL = append(tbl.PendingDDL, catalog.PendingAddIndex{
		Header: catalog.PendingDDLHeader{
			JobID:   jid,
			Stage:   catalog.StageDeleteOnly,
			StopSeq: 1,
			Paused:  false,
		},
		IndexID: 1,
	})
	m.names["t"] = tbl.ID
	m.tables[tbl.ID] = tbl
	if err := m.buildCatalog(); err != nil {
		t.Fatal(err)
	}
	return m
}

func encodeTestJobRecord(t *testing.T, jid ids.JobID, status jobfmt.JobStatus) []byte {
	t.Helper()
	enc, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (id)",
		Status:        status,
		StartedAt:     1,
		ProcessedRows: 0,
		StopSeq:       1,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Credential: jobfmt.NoCredential{}, Roles: nil},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: 10, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return enc
}

func TestModelDecodeClassifiesJobKey(t *testing.T) {
	jid, err := ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x11})
	if err != nil {
		t.Fatal(err)
	}
	m := NewModel(sqlmodel.DefaultTenantLayout())
	key := keyspace.JobKey(jid)
	val := encodeTestJobRecord(t, jid, jobfmt.StatusKilled{FinishedAt: 100})

	putCh, err := m.Decode(logentry.Entry{LSN: 1, Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: val}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(putCh.Jobs) != 1 || len(putCh.Other) != 0 || len(putCh.Deletes) != 0 {
		t.Fatalf("Decode(job put): Jobs=%d Other=%d Deletes=%d, want 1/0/0", len(putCh.Jobs), len(putCh.Other), len(putCh.Deletes))
	}
	if putCh.NoDataOrCatalogEffects() {
		t.Fatal("Decode(job put): NoDataOrCatalogEffects() = true, want false")
	}
	if !putCh.HasNonStatsEffects() {
		t.Fatal("Decode(job put): HasNonStatsEffects() = false, want true")
	}
	if !putCh.HasNonConsumerUpkeepEffects() {
		t.Fatal("Decode(job put): HasNonConsumerUpkeepEffects() = false, want true")
	}

	delCh, err := m.Decode(logentry.Entry{LSN: 2, Mutations: []logentry.Mutation{logentry.TableDelete{Key: key}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(delCh.Jobs) != 1 || len(delCh.Other) != 0 || len(delCh.Deletes) != 0 {
		t.Fatalf("Decode(job delete): Jobs=%d Other=%d Deletes=%d, want 1/0/0", len(delCh.Jobs), len(delCh.Other), len(delCh.Deletes))
	}
	if delCh.NoDataOrCatalogEffects() || !delCh.HasNonStatsEffects() || !delCh.HasNonConsumerUpkeepEffects() {
		t.Fatalf("Decode(job delete): unexpected effect flags no=%t nonStats=%t nonUpkeep=%t",
			delCh.NoDataOrCatalogEffects(), delCh.HasNonStatsEffects(), delCh.HasNonConsumerUpkeepEffects())
	}
}

func TestCheckRowWritesJobKeyDropTableCascade(t *testing.T) {
	jid1, _ := ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x21})
	jid2, _ := ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x22})
	dropSpans := catalog.TableSpans(10)
	baseMuts := func(jobMuts ...logentry.Mutation) []logentry.Mutation {
		muts := []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "t")},
			logentry.TableDelete{Key: catalog.DescriptorKey(10)},
		}
		for _, sp := range dropSpans {
			muts = append(muts, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
		}
		return append(muts, jobMuts...)
	}
	runCheck := func(sql string, muts []logentry.Mutation) []string {
		t.Helper()
		m := newJobModelWithPendingTable(t, jid1)
		ch, err := m.Decode(logentry.Entry{LSN: 1, Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		b := NewBatchRun(BatchRunConfig{
			Model:        m,
			Changes:      ch,
			EventHist:    nil,
			Tenant:       "",
			SharedTables: nil,
			IDs:          nil,
			Numbers:      nil,
			Recorded:     nil,
			MissingName:  nil,
			EmitFails:    nil,
			EmitResult:   nil,
			DLQFails:     nil,
		})
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		if _, err := b.Run(parsed.Statement, nil); err != nil {
			t.Fatal(err)
		}
		var viols []string
		CheckRowWrites(b, ch, func(inv, format string, args ...any) {
			viols = append(viols, inv+": "+format)
		})
		return viols
	}

	killed1 := logentry.TablePut{Key: keyspace.JobKey(jid1), Value: encodeTestJobRecord(t, jid1, jobfmt.StatusKilled{FinishedAt: 123})}
	if viols := runCheck("DROP TABLE t CASCADE", baseMuts(killed1)); len(viols) != 0 {
		t.Fatalf("DROP TABLE CASCADE with killed pending job got violations: %v", viols)
	}

	if viols := runCheck("DROP TABLE t CASCADE", baseMuts()); len(viols) != 1 || !strings.HasPrefix(viols[0], "TX-2: does not write the job key") {
		t.Fatalf("DROP TABLE CASCADE without the job put = %v, want 1 TX-2 violation", viols)
	}

	running1 := logentry.TablePut{Key: keyspace.JobKey(jid1), Value: encodeTestJobRecord(t, jid1, jobfmt.StatusRunning{})}
	if viols := runCheck("DROP TABLE t CASCADE", baseMuts(running1)); len(viols) != 2 || !strings.Contains(viols[0], "TX-2") || !strings.Contains(viols[1], "does not write") {
		t.Fatalf("DROP TABLE CASCADE with RUNNING job put = %v, want 2 TX-2 violation", viols)
	}

	otherKilled := logentry.TablePut{Key: keyspace.JobKey(jid2), Value: encodeTestJobRecord(t, jid2, jobfmt.StatusKilled{FinishedAt: 123})}
	if viols := runCheck("DROP TABLE t CASCADE", baseMuts(otherKilled)); len(viols) != 2 || !strings.Contains(viols[0], "TX-2") || !strings.Contains(viols[1], "does not write") {
		t.Fatalf("DROP TABLE CASCADE with unexplained job put = %v, want 2 TX-2 violation", viols)
	}

	del1 := logentry.TableDelete{Key: keyspace.JobKey(jid1)}
	if viols := runCheck("DROP TABLE t CASCADE", baseMuts(del1)); len(viols) != 2 || !strings.Contains(viols[0], "TX-2") || !strings.Contains(viols[1], "does not write") {
		t.Fatalf("DROP TABLE CASCADE with job delete = %v, want 2 TX-2 violation", viols)
	}

	if viols := runCheck("DROP TABLE t", baseMuts(killed1)); len(viols) != 1 || !strings.Contains(viols[0], "TX-2") {
		t.Fatalf("DROP TABLE without CASCADE with job put = %v, want 1 TX-2 violation", viols)
	}
}
