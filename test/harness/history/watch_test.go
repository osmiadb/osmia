package history

import (
	"bytes"
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestWatchHistoryRoundTripAndTruncatedCrashPrefix(t *testing.T) {
	dbHist, err := ids.NewDatabaseHistory(
		mustTestDatabaseID(t, "019512ef-0000-7000-8000-000000000001"),
		2,
		mustTestHistoryID(t, "0123456789abcdef0123456789abcdef"),
	)
	if err != nil {
		t.Fatal(err)
	}
	rawWM1, err := watermark.Encode(watermark.Token{
		DatabaseHistory: dbHist,
		Partition:       keyspace.ForTenant(1, "t0"),
		Pos: watermark.Pos{
			LSN:            12,
			RefLSN:         opt.Some[logentry.LSN](7),
			CatalogVersion: 3,
			ShardMapEpoch:  1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec1, err := DecodeWatchWatermark(rawWM1)
	if err != nil {
		t.Fatal(err)
	}
	rawWM2, err := watermark.Encode(watermark.Token{
		DatabaseHistory: dbHist,
		Partition:       keyspace.ForTenant(1, "t0"),
		Pos: watermark.Pos{
			LSN:            14,
			RefLSN:         opt.Some[logentry.LSN](7),
			CatalogVersion: 3,
			ShardMapEpoch:  1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec2, err := DecodeWatchWatermark(rawWM2)
	if err != nil {
		t.Fatal(err)
	}

	t0 := time.Date(2100, 1, 1, 12, 0, 0, 0, time.UTC)
	recs := []WatchRecord{
		{
			Seq:        0,
			PrefixMark: 1,
			Kind: WatchInvokeRecord{
				WatchID:   10,
				Worker:    0,
				Protocol:  WatchProtocolGRPC,
				Tenant:    opt.Some(TenantRef{Type: "public.tk_string", ID: "t0"}),
				TokenName: opt.Some("watcher_static"),
				JWT: JWTCredential{
					TokenIssuerID:    opt.Some[uint64](9),
					IssuerGeneration: opt.Some[uint64](1),
					TokenIssuerName:  opt.Some("issuer_a"),
					Subject:          opt.Some("sub-1"),
					BoundTenant:      opt.Some(TenantRef{Type: "public.tk_string", ID: "t0"}),
				},
				FenceTokenRef:     opt.Some("fence-sha256:abcd"),
				SQL:               "SELECT id, qty FROM items WHERE id = $p1 ORDER BY id",
				Params:            []Value{Int64Value(1)},
				Tag:               opt.Some("watch.items"),
				PageSize:          opt.Some[uint32](10),
				AfterWatermarkRaw: opt.Some(rawWM1),
				AfterWatermark:    opt.Some(dec1),
				SentAt:            opt.Some(t0),
			},
		},
		{
			Seq:        1,
			PrefixMark: 2,
			Kind: WatchFrameRecord{
				WatchID:      10,
				Worker:       0,
				FrameSeq:     0,
				State:        WatchFrameWatching,
				WatermarkRaw: opt.Some(rawWM1),
				Watermark:    opt.Some(dec1),
				ObservedAt:   opt.Some(t0.Add(time.Millisecond)),
			},
		},
		{
			Seq:        2,
			PrefixMark: 3,
			Kind: WatchFrameRecord{
				WatchID:      10,
				Worker:       0,
				FrameSeq:     1,
				State:        WatchFrameChanged,
				WatermarkRaw: opt.Some(rawWM2),
				Watermark:    opt.Some(dec2),
				ObservedAt:   opt.Some(t0.Add(2 * time.Millisecond)),
			},
		},
		{
			Seq:        3,
			PrefixMark: 4,
			Kind: WatchEndRecord{
				WatchID:         10,
				Worker:          0,
				Outcome:         OK,
				Metadata:        map[string]string{"note": "done"},
				ClientCancelled: true,
				EndedAt:         opt.Some(t0.Add(3 * time.Millisecond)),
			},
		},
		{
			Seq:        4,
			PrefixMark: 5,
			Kind: WatermarkReadRecord{
				ReadID:          20,
				Worker:          0,
				Method:          MethodQuery,
				Protocol:        WatchProtocolHTTPJSON,
				SourceWatchID:   opt.Some(10),
				Tenant:          opt.Some(TenantRef{Type: "public.tk_string", ID: "t0"}),
				SQL:             "SELECT id, qty FROM items WHERE id = $p1",
				Params:          []Value{Int64Value(1)},
				PageSize:        opt.Some[uint32](10),
				PageToken:       opt.Some("0"),
				MinWatermarkRaw: rawWM2,
				MinWatermark:    opt.Some(dec2),
				SentAt:          opt.Some(t0.Add(4 * time.Millisecond)),
			},
		},
		{
			Seq:        5,
			PrefixMark: 6,
			Kind: WatermarkReadEndRecord{
				ReadID:  20,
				Worker:  0,
				Outcome: OK,
				Columns: []string{"id", "qty"},
				Rows:    [][]Value{{Int64Value(1), Int64Value(99)}},
				EndedAt: opt.Some(t0.Add(5 * time.Millisecond)),
			},
		},
	}

	var buf bytes.Buffer
	if err := WriteWatchHistory(&buf, recs); err != nil {
		t.Fatal(err)
	}
	got, err := ReadWatchHistory(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(recs) {
		t.Fatalf("len(got) = %d, want %d", len(got), len(recs))
	}
	inv, ok := got[0].Kind.(WatchInvokeRecord)
	if !ok {
		t.Fatalf("got[0].Kind = %T, want WatchInvokeRecord", got[0].Kind)
	}
	if inv.Protocol != WatchProtocolGRPC || inv.AfterWatermarkRaw != opt.Some(rawWM1) {
		t.Fatalf("invoke mismatch: %+v", inv)
	}
	if aw, has := inv.AfterWatermark.Get(); !has || aw.DatabaseID != dbHist.DatabaseID() || aw.HistoryNumber != 2 || aw.HistoryID != dbHist.HistoryID() || aw.LSN != 12 || aw.RefLSN != opt.Some[logentry.LSN](7) || aw.TenantID != "t0" {
		t.Fatalf("decoded after_watermark mismatch: (%+v, %t)", aw, has)
	}
	if b, err := json.Marshal(dec1); err != nil {
		t.Fatalf("marshal DecodedWatermark: %v", err)
	} else if !bytes.Contains(b, []byte(`"history_number":2`)) || !bytes.Contains(b, []byte(`"history_id":"0123456789abcdef0123456789abcdef"`)) {
		t.Fatalf("marshaled DecodedWatermark missing history fields: %s", b)
	}
	if _, err := json.Marshal(DecodedWatermark{DatabaseID: dbHist.DatabaseID()}); err == nil {
		t.Fatal("expected error when marshaling DecodedWatermark with zero HistoryID")
	}
	if gotRead, ok := got[4].Kind.(WatermarkReadRecord); !ok || gotRead.Method != MethodQuery || gotRead.Protocol != WatchProtocolHTTPJSON {
		t.Fatalf("got[4].Kind mismatch: %+v", got[4].Kind)
	}
	if gotEnd, ok := got[3].Kind.(WatchEndRecord); !ok || !gotEnd.ClientCancelled {
		t.Fatalf("got[3].Kind = %+v, want WatchEndRecord with ClientCancelled=true", got[3].Kind)
	}

	// Simulate crash mid-flight right after CHANGED frame (mark 3): pre-send
	// invoke + frames remain intact while WatchEndRecord (mark 4) is omitted.
	prefix := TruncateWatchPrefix(got, 3)
	if len(prefix) != 3 {
		t.Fatalf("len(prefix) = %d, want 3", len(prefix))
	}
	var pbuf bytes.Buffer
	if err := WriteWatchHistory(&pbuf, prefix); err != nil {
		t.Fatal(err)
	}
	pdec, err := ReadWatchHistory(&pbuf)
	if err != nil {
		t.Fatal(err)
	}
	if len(pdec) != 3 {
		t.Fatalf("len(pdec) = %d, want 3", len(pdec))
	}
	for _, r := range pdec {
		if _, isEnd := r.Kind.(WatchEndRecord); isEnd {
			t.Fatalf("truncated crash prefix unexpectedly contains WatchEndRecord: %+v", r)
		}
	}

	// Reject unknown fields and invalid variant tags.
	var bad WatchRecord
	if err := json.Unmarshal([]byte(`{"seq":0,"prefix_mark":1,"kind":"watch_invoke","protocol":"grpc","sql":"SELECT 1","extra":true}`), &bad, json.RejectUnknownMembers(true)); err == nil {
		t.Fatal("expected error for unknown member in WatchRecord")
	}
	if err := json.Unmarshal([]byte(`{"seq":0,"prefix_mark":1,"kind":"bogus"}`), &bad); err == nil {
		t.Fatal("expected error for unknown kind in WatchRecord")
	}
	if err := json.Unmarshal([]byte(`{"seq":0,"prefix_mark":1,"kind":"watch_invoke","protocol":"udp","sql":"SELECT 1"}`), &bad); err == nil {
		t.Fatal("expected error for invalid protocol in WatchRecord")
	}
}

func mustTestDatabaseID(t *testing.T, s string) ids.DatabaseID {
	t.Helper()
	id, err := ids.ParseDatabaseID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustTestHistoryID(t *testing.T, s string) ids.HistoryID {
	t.Helper()
	id, err := ids.ParseHistoryID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
