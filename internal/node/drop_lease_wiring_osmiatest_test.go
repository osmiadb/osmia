//go:build osmiatest

package node

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func nodeObjectID(t *testing.T, n *Node, name string) ids.ObjectID {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !found {
		t.Fatalf("object %q lookup: found=%t err=%v", name, found, err)
	}
	target, err := catalog.DecodeNameTarget(raw)
	if err != nil {
		t.Fatal(err)
	}
	return target.ID
}

func nodeStoredLease(t *testing.T, n *Node, tableID ids.ObjectID, shardID ids.ShardID) ids.LeaseEpoch {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(keyspace.TableJobLeaseKey(tableID, shardID))
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return 0
	}
	ep, err := keyspace.DecodeTableJobLeaseEpoch(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func commitShardPuts(t *testing.T, n *Node, sh *shardUnit, puts ...logentry.TablePut) {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	snap := v.LSN()
	catVer := v.CatalogVersion()
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	writes := make([]commitrequest.Range, len(puts))
	muts := make([]logentry.Mutation, len(puts))
	for i, put := range puts {
		writes[i] = commitrequest.Point(put.Key)
		muts[i] = put
	}
	ans, err := shardAdjudicator{termAdjudicator{n: n, sh: sh}}.Commit(t.Context(), commitrequest.Request{
		Snapshot:           snap,
		BaseCatalogVersion: ids.CatalogVersion(catVer),
		Writes:             writes,
		Mutations:          muts,
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit shard %q puts = (%+v, %v)", sh.id, ans, err)
	}
	if !ans.Ticket.IsZero() {
		sh.currentAdj().Release(ans.Ticket)
	}
	if err := n.waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

func TestNodeDropCascadeKillsDualTableActiveDMLAndReleasesPartnerLease(t *testing.T) {
	testport.SetFault(testport.Clock, testport.DropSyncHold, true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, testport.DropSyncHold, false) })
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("close node: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE src (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
			{SQL: "CREATE TABLE dst (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil); err != nil {
			t.Fatalf("create tables: %v", err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}

		typeID := ids.TenantTypeID(nodeObjectID(t, n, "tk_string"))
		srcID := nodeObjectID(t, n, "src")
		dstID := nodeObjectID(t, n, "dst")
		shRef, err := n.router.ShardForTenant(typeID, "t1")
		if err != nil {
			t.Fatal(err)
		}
		tenantSh := n.byID[shRef.ID()]
		coord := queryprocessor.NewJobCoordinator(lead)

		epSrc, err := coord.AcquireTableJobLease(t.Context(), srcID, tenantSh.id)
		if err != nil {
			t.Fatal(err)
		}
		epDst, err := coord.AcquireTableJobLease(t.Context(), dstID, tenantSh.id)
		if err != nil {
			t.Fatal(err)
		}

		tn := keyspace.ForTenant(typeID, "t1")
		jid, err := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x77})
		if err != nil {
			t.Fatal(err)
		}
		activeKey, err := keyspace.ActiveDmlJobKey(tn, jid)
		if err != nil {
			t.Fatal(err)
		}
		payloadKey, err := keyspace.JobPayloadKey(tn, jid)
		if err != nil {
			t.Fatal(err)
		}
		cursorKey, err := keyspace.JobRowCursorKey(tn, jid)
		if err != nil {
			t.Fatal(err)
		}
		stmtKey, err := keyspace.JobStatementKey(tn, jid)
		if err != nil {
			t.Fatal(err)
		}
		termKey, err := keyspace.TenantJobKey(tn, jid)
		if err != nil {
			t.Fatal(err)
		}
		activeVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 3,
			StartedAt:     10,
			StopSeq:       1,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec: jobfmt.DMLJobSpec{
				Scope:         jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: typeID, ID: "t1"}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: max(epSrc, epDst)},
				Statement:     jobfmt.DMLInsertSelect{Source: srcID},
				TargetTableID: dstID,
				FrozenNow:     10,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		cursorVal, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 1, ProcessedRows: 17, PrimaryKey: []byte{1}})
		if err != nil {
			t.Fatal(err)
		}
		commitShardPuts(t, n, tenantSh,
			logentry.TablePut{Key: activeKey, Value: activeVal},
			logentry.TablePut{Key: payloadKey, Value: []byte("payload")},
			logentry.TablePut{Key: cursorKey, Value: cursorVal},
			logentry.TablePut{Key: stmtKey, Value: []byte("stmt")},
		)
		if _, err := coord.ReconcileShardTableJobLeases(t.Context(), tenantSh.id); err != nil {
			t.Fatalf("ReconcileShardTableJobLeases: %v", err)
		}

		// DROP TABLE src CASCADE with DropSyncHold on must kill 0x2a, preserve
		// 0x2b/03, write KILLED 0x28, and release surviving partner dst's 0x29.
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "DROP TABLE src CASCADE"},
		}, nil, nil); err != nil {
			t.Fatalf("DROP TABLE src CASCADE: %v", err)
		}

		v, err := tenantSh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		if _, found, gerr := v.Get(activeKey); gerr != nil || found {
			t.Fatalf("0x2a survived DROP CASCADE: found=%t err=%v", found, gerr)
		}
		if _, found, gerr := v.Get(payloadKey); gerr != nil || found {
			t.Fatalf("0x2b/01 payload survived DROP CASCADE: found=%t err=%v", found, gerr)
		}
		if _, found, gerr := v.Get(cursorKey); gerr != nil || found {
			t.Fatalf("0x2b/02 cursor survived DROP CASCADE: found=%t err=%v", found, gerr)
		}
		if _, found, gerr := v.Get(stmtKey); gerr != nil || !found {
			t.Fatalf("0x2b/03 statement lost on DROP CASCADE: found=%t err=%v", found, gerr)
		}
		rawTerm, found, gerr := v.Get(termKey)
		if gerr != nil || !found {
			t.Fatalf("0x28 terminal KILLED summary missing: found=%t err=%v", found, gerr)
		}
		termRec, err := jobfmt.DecodeJobRecord(rawTerm)
		if err != nil || termRec.State() != jobfmt.JobStateKilled || termRec.ProcessedRows != 17 {
			t.Fatalf("0x28 terminal record = (%+v, %v), want KILLED with ProcessedRows=17", termRec, err)
		}
		if got := nodeStoredLease(t, n, srcID, tenantSh.id); got != 0 {
			t.Fatalf("dropped src 0x29 lease survived: %d", got)
		}
		if got := nodeStoredLease(t, n, dstID, tenantSh.id); got != 0 {
			t.Fatalf("surviving partner dst 0x29 lease was not released: %d", got)
		}
	})
}

func TestNodeDropCascadeWithoutMetaJobWaitsForAllDataShards(t *testing.T) {
	testport.SetFault(testport.Clock, testport.DropSyncHold, true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, testport.DropSyncHold, false) })
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("close node: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TABLE solo_drop (id INT64, PRIMARY KEY (id))"},
		}, nil, nil); err != nil {
			t.Fatalf("create table: %v", err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "DROP TABLE solo_drop CASCADE"},
		}, nil, nil); err != nil {
			t.Fatalf("DROP TABLE solo_drop CASCADE: %v", err)
		}
		metaVer := n.meta.catalogVersion()
		for _, sh := range n.dataShards {
			if got := sh.catalogVersion(); got < metaVer {
				t.Fatalf("shard %q catalogVersion=%d < Meta %d when DROP TABLE CASCADE returned", sh.id, got, metaVer)
			}
		}
	})
}
