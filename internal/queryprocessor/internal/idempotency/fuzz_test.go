package idempotency

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecodeIdempotencyRecord(f *testing.F) {
	now := time.Unix(1000, 0).UTC()
	exp := now.Add(time.Hour)
	var sum [sha256.Size]byte
	sum[0] = 0x42
	posNone := commitrequest.CommitPos{LSN: 7, CatalogVersion: 3, ShardMapEpoch: 1}
	posZero := commitrequest.CommitPos{LSN: 8, RefLSN: opt.Some(logentry.LSN(0)), CatalogVersion: 3, ShardMapEpoch: 1}
	posSome := commitrequest.CommitPos{LSN: 9, RefLSN: opt.Some(logentry.LSN(4)), CatalogVersion: 5, ShardMapEpoch: 2}

	makeSeed := func(kind RecordKind, fenced bool, pos commitrequest.CommitPos, privs []PrivilegeEntry, resp string) []byte {
		pb, err := EncodePrivileges(privs)
		if err != nil {
			f.Fatalf("EncodePrivileges: %v", err)
		}
		m := recordMarkWithSum([]byte("k"), kind, fenced, sum, sum, time.Hour, pb, []byte(resp))
		return m.FillCommitPos(now, pos, opt.None[[]byte]())
	}
	f.Add(makeSeed(RecordOfExecuteTx, false, posNone, nil, "ok"))
	f.Add(makeSeed(RecordOfExecuteCatalogTx, false, posZero, nil, "cat"))
	f.Add(makeSeed(RecordOfTransaction, true, posSome, []PrivilegeEntry{
		AdminPrivilege(),
		InstancePrivilege(authz.PrivCreateSchema),
		SchemaPrivilege(authz.PrivCreate, 1),
		TenantTypePrivilege(authz.PrivAnyTenant, 2),
		ObjectPrivilege(PrivTargetTable, authz.PrivSelect, 1, 3),
		ObjectPrivilege(PrivTargetStream, authz.PrivEmit, 1, 4),
		ObjectPrivilege(PrivTargetQueue, authz.PrivConsume, 1, 5),
		ObjectPrivilege(PrivTargetConsumer, authz.PrivRedrive, 1, 6),
		ObjectPrivilege(PrivTargetSchedule, authz.PrivTrigger, 1, 7),
		SystemViewPrivilege(systemviews.Tables),
	}, "resp"))

	// Seed commitPos without privs (0x20 only).
	posOnly := make([]byte, 0, recordHeader+commitrequest.CommitPosBytes+2)
	posOnly = append(posOnly, byte(RecordOfExecuteTx)|recordCommitPosBit)
	posOnly = append(posOnly, sum[:]...)
	posOnly = binary.BigEndian.AppendUint64(posOnly, uint64(now.UnixNano()))
	posOnly = binary.BigEndian.AppendUint64(posOnly, uint64(exp.UnixNano()))
	posOnly = commitrequest.AppendCommitPos(posOnly, posSome)
	posOnly = append(posOnly, "ok"...)
	f.Add(posOnly)

	legacy := make([]byte, recordHeader+2)
	legacy[0] = byte(RecordOfExecuteTx)
	binary.BigEndian.PutUint64(legacy[1+sha256.Size:], uint64(now.UnixNano()))
	binary.BigEndian.PutUint64(legacy[1+sha256.Size+commitrequest.LeaderTimeBytes:], uint64(exp.UnixNano()))
	copy(legacy[recordHeader:], "ok")
	f.Add(legacy)
	f.Add([]byte(nil))
	f.Add([]byte{byte(RecordOfExecuteTx) | recordPrivilegesBit})
	f.Add([]byte{byte(RecordOfExecuteTx) | recordCommitPosBit})
	f.Add([]byte{byte(RecordOfExecuteCatalogTx) | recordCommitPosBit | recordPrivilegesBit | recordFencedBit, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var r Record
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			r, err = DecodeRecord(data)
		})
		if err != nil {
			return
		}
		privs, recorded := r.Privileges.Get()
		pos, hasPos := r.CommitPos.Get()
		if !recorded || !hasPos {
			if !recorded && len(privs) != 0 {
				t.Fatalf("legacy record without 0x40 produced %d privileges", len(privs))
			}
			return
		}
		pb, err := EncodePrivileges(privs)
		if err != nil {
			t.Fatalf("EncodePrivileges on decoded record failed: %v", err)
		}
		ttl := r.Expires.Sub(r.Committed)
		m := recordMarkWithSum([]byte("k"), r.Kind, r.Fenced, r.Fence, r.Hash, ttl, pb, r.Response)
		reencoded := m.FillCommitPos(r.Committed, pos, opt.None[[]byte]())
		got, err := DecodeRecord(reencoded)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		gotPrivs, gotRecorded := got.Privileges.Get()
		gotPos, gotHasPos := got.CommitPos.Get()
		if got.Kind != r.Kind || got.Fenced != r.Fenced || !gotRecorded || !gotHasPos || gotPos != pos || got.Fence != r.Fence || got.Hash != r.Hash || !bytes.Equal(got.Response, r.Response) || len(gotPrivs) != len(privs) {
			t.Fatalf("round-trip mismatch: got %+v, want %+v", got, r)
		}
		for i := range privs {
			if gotPrivs[i] != privs[i] {
				t.Fatalf("privilege %d mismatch: got %+v, want %+v", i, gotPrivs[i], privs[i])
			}
		}
	})
}
