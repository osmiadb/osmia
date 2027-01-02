package idempotency

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

func TestPrivilegeTargetKindValuesPinned(t *testing.T) {
	cases := []struct {
		name string
		kind PrivilegeTargetKind
		want uint8
	}{
		{"PrivTargetAdmin", PrivTargetAdmin, 1},
		{"PrivTargetInstance", PrivTargetInstance, 2},
		{"PrivTargetSchema", PrivTargetSchema, 3},
		{"PrivTargetTenantType", PrivTargetTenantType, 4},
		{"PrivTargetTable", PrivTargetTable, 5},
		{"PrivTargetStream", PrivTargetStream, 6},
		{"PrivTargetQueue", PrivTargetQueue, 7},
		{"PrivTargetConsumer", PrivTargetConsumer, 8},
		{"PrivTargetSystemView", PrivTargetSystemView, 10},
		{"PrivTargetEvent", PrivTargetEvent, 11},
	}
	for _, tc := range cases {
		if uint8(tc.kind) != tc.want {
			t.Errorf("%s = %d, want %d", tc.name, tc.kind, tc.want)
		}
	}
}

func TestEncodePrivilegesGoldenBytes(t *testing.T) {
	entries := []PrivilegeEntry{
		AdminPrivilege(),
		InstancePrivilege(authz.PrivCreateSchema),
		SchemaPrivilege(authz.PrivCreate, 1),
		TenantTypePrivilege(authz.PrivAnyTenant, 2),
		ObjectPrivilege(PrivTargetTable, authz.PrivSelect, 1, 3),
		ObjectPrivilege(PrivTargetStream, authz.PrivEmit, 1, 4),
		ObjectPrivilege(PrivTargetQueue, authz.PrivConsume, 1, 5),
		ObjectPrivilege(PrivTargetConsumer, authz.PrivRedrive, 1, 6),
		ObjectPrivilege(PrivTargetConsumer, authz.PrivPause, 1, 6),
		SystemViewPrivilege(systemviews.Tables),
	}
	got, err := EncodePrivileges(entries)
	if err != nil {
		t.Fatalf("EncodePrivileges: %v", err)
	}
	want := []byte{
		10,   // count
		1, 0, // Admin
		2, 1, // Instance, PrivCreateSchema(1)
		3, 2, 1, // Schema, PrivCreate(2), schemaID=1
		4, 6, 2, // TenantType, PrivAnyTenant(6), tenantTypeID=2
		5, 10, 1, 3, // Table, PrivSelect(10), schemaID=1, objID=3
		6, 16, 1, 4, // Stream, PrivEmit(16), schemaID=1, objID=4
		7, 19, 1, 5, // Queue, PrivConsume(19), schemaID=1, objID=5
		8, 21, 1, 6, // Consumer, PrivRedrive(21), schemaID=1, objID=6
		8, 22, 1, 6, // Consumer, PrivPause(22), schemaID=1, objID=6
		10, 10, 6, 't', 'a', 'b', 'l', 'e', 's', // SystemView, PrivSelect(10), "tables"
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("EncodePrivileges = %v\nwant             = %v", got, want)
	}
}

func TestDecodeRecordRejectsRetiredPrivilege20(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	var sum [sha256.Size]byte
	pos := commitrequest.CommitPos{LSN: 1, CatalogVersion: 1, ShardMapEpoch: 1}
	cases := []struct {
		name string
		priv []byte
	}{
		{"instance", []byte{1, 2, 20}},
		{"schema", []byte{1, 3, 20, 1}},
		{"tenant_type", []byte{1, 4, 20, 2}},
		{"table", []byte{1, 5, 20, 1, 3}},
		{"stream", []byte{1, 6, 20, 1, 4}},
		{"queue", []byte{1, 7, 20, 1, 5}},
		{"consumer", []byte{1, 8, 20, 1, 6}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := recordMarkWithSum([]byte("k"), RecordOfExecuteTx, false, sum, sum, time.Hour, tc.priv, []byte("ok"))
			raw := m.FillCommitPos(now, pos, opt.None[[]byte]())
			if r, err := DecodeRecord(raw); err == nil {
				t.Fatalf("DecodeRecord accepted retired privilege byte 20 for %s: %+v", tc.name, r)
			}
		})
	}
}

func TestDecodeRecordRejectsRetiredPrivilege23AndTargetKind9(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	var sum [sha256.Size]byte
	pos := commitrequest.CommitPos{LSN: 1, CatalogVersion: 1, ShardMapEpoch: 1}
	cases := []struct {
		name string
		priv []byte
	}{
		{"priv23_instance", []byte{1, 2, 23}},
		{"priv23_schema", []byte{1, 3, 23, 1}},
		{"priv23_tenant_type", []byte{1, 4, 23, 2}},
		{"priv23_table", []byte{1, 5, 23, 1, 3}},
		{"priv23_stream", []byte{1, 6, 23, 1, 4}},
		{"priv23_queue", []byte{1, 7, 23, 1, 5}},
		{"priv23_consumer", []byte{1, 8, 23, 1, 6}},
		{"priv23_event", []byte{1, 11, 23, 1, 8}},
		{"target9_priv10", []byte{1, 9, 10, 1, 7}},
		{"target9_priv23", []byte{1, 9, 23, 1, 7}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := recordMarkWithSum([]byte("k"), RecordOfExecuteTx, false, sum, sum, time.Hour, tc.priv, []byte("ok"))
			raw := m.FillCommitPos(now, pos, opt.None[[]byte]())
			if r, err := DecodeRecord(raw); err == nil {
				t.Fatalf("DecodeRecord accepted retired entry for %s: %+v", tc.name, r)
			}
		})
	}
}
