package checkcore

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestHistoryIndexAdmitted(t *testing.T) {
	parsed, perr := syntax.Parse("INSERT INTO marker (id) VALUES ($p1)")
	if perr != nil {
		t.Fatal(perr)
	}
	markerReq := func(key string, marker int64) *history.Request {
		return &history.Request{
			Body: history.ExecuteTxRequest{
				Key:        opt.Some(key),
				TTLSeconds: opt.Some[int64](3600),
				Steps: []history.Step{{
					SQL:    "INSERT INTO marker (id) VALUES ($p1)",
					Params: []history.Value{{Int64: new(marker)}},
				}},
			},
		}
	}
	probeReq := func(key string) *history.Request {
		return &history.Request{
			Body: history.ExecuteTxRequest{
				Key:        opt.Some(key),
				TTLSeconds: opt.Some[int64](3600),
				Probe:      opt.Some(history.KeyReuseExecuteTxProbe()),
				Steps: []history.Step{{
					SQL:    "INSERT INTO marker (id) VALUES ($p1)",
					Params: []history.Value{{Int64: new(int64(77))}},
				}},
			},
		}
	}

	cases := []struct {
		name string
		hi   *HistoryIndex
		idem *IdempotencyIndex
		idx  int
		want bool
	}{
		{
			name: "nil_history",
			hi:   nil,
			idx:  0,
			want: false,
		},
		{
			name: "negative_index",
			hi:   &HistoryIndex{Ops: []history.Op{{Outcome: history.OK}}},
			idx:  -1,
			want: false,
		},
		{
			name: "out_of_range_index",
			hi:   &HistoryIndex{Ops: []history.Op{{Outcome: history.OK}}},
			idx:  1,
			want: false,
		},
		{
			name: "ok_without_commit",
			hi:   &HistoryIndex{Ops: []history.Op{{Outcome: history.OK}}},
			idx:  0,
			want: true,
		},
		{
			name: "fail_with_commit_and_empty_idem",
			hi: &HistoryIndex{
				Ops:       []history.Op{{Outcome: history.Fail, Code: "unavailable"}},
				Committed: map[int][]logentry.LSN{0: {10}},
			},
			idem: &IdempotencyIndex{},
			idx:  0,
			want: false,
		},
		{
			name: "unknown_without_commit",
			hi:   &HistoryIndex{Ops: []history.Op{{Outcome: history.Unknown}}},
			idx:  0,
			want: false,
		},
		{
			name: "unknown_with_commit_and_empty_idem",
			hi: &HistoryIndex{
				Ops:       []history.Op{{Outcome: history.Unknown}},
				Committed: map[int][]logentry.LSN{0: {10}},
			},
			idem: &IdempotencyIndex{},
			idx:  0,
			want: true,
		},
		{
			name: "unknown_ungrouped_single_send_committed",
			hi: &HistoryIndex{
				Ops:       []history.Op{{Outcome: history.Unknown}},
				Committed: map[int][]logentry.LSN{0: {10}},
			},
			idem: &IdempotencyIndex{Group: []int{-1}, Marker: []int64{0}},
			idx:  0,
			want: true,
		},
		{
			name: "unknown_in_group_with_ok_sender",
			hi: &HistoryIndex{
				Ops: []history.Op{
					{Request: markerReq("k1", 42), Outcome: history.OK},
					{Request: markerReq("k1", 42), Outcome: history.Unknown},
				},
				Statements: [][]syntax.Statement{{parsed.Statement}, {parsed.Statement}},
				Committed:  map[int][]logentry.LSN{0: {10}, 1: {10}},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0, 0},
				Groups: []KeyGroup{{Ops: []int{0, 1}, Marker: 42}},
				Marker: []int64{42, 42},
			},
			idx:  1,
			want: false,
		},
		{
			name: "unknown_in_group_with_fail_sender",
			hi: &HistoryIndex{
				Ops: []history.Op{
					{Request: markerReq("k1", 42), Outcome: history.Fail},
					{Request: markerReq("k1", 42), Outcome: history.Unknown},
				},
				Statements: [][]syntax.Statement{{parsed.Statement}, {parsed.Statement}},
				Committed:  map[int][]logentry.LSN{0: {10}, 1: {10}},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0, 0},
				Groups: []KeyGroup{{Ops: []int{0, 1}, Marker: 42}},
				Marker: []int64{42, 42},
			},
			idx:  1,
			want: true,
		},
		{
			name: "unknown_in_group_with_two_unknowns",
			hi: &HistoryIndex{
				Ops: []history.Op{
					{Request: markerReq("k1", 42), Outcome: history.Unknown},
					{Request: markerReq("k1", 42), Outcome: history.Unknown},
				},
				Statements: [][]syntax.Statement{{parsed.Statement}, {parsed.Statement}},
				Committed:  map[int][]logentry.LSN{0: {10}, 1: {10}},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0, 0},
				Groups: []KeyGroup{{Ops: []int{0, 1}, Marker: 42}},
				Marker: []int64{42, 42},
			},
			idx:  1,
			want: false,
		},
		{
			name: "unknown_lone_in_group_sent_marker",
			hi: &HistoryIndex{
				Ops:        []history.Op{{Request: markerReq("k1", 42), Outcome: history.Unknown}},
				Statements: [][]syntax.Statement{{parsed.Statement}},
				Committed:  map[int][]logentry.LSN{0: {10}},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0},
				Groups: []KeyGroup{{Ops: []int{0}, Marker: 42}},
				Marker: []int64{42},
			},
			idx:  0,
			want: true,
		},
		{
			name: "unknown_lone_in_group_nil_statements",
			hi: &HistoryIndex{
				Ops:       []history.Op{{Request: markerReq("k1", 42), Outcome: history.Unknown}},
				Committed: map[int][]logentry.LSN{0: {10}},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0},
				Groups: []KeyGroup{{Ops: []int{0}, Marker: 42}},
				Marker: []int64{42},
			},
			idx:  0,
			want: false,
		},
		{
			name: "unknown_multi_commit_assigned_to_self",
			hi: &HistoryIndex{
				Ops: []history.Op{
					{Request: markerReq("k1", 42), Outcome: history.OK},
					{Request: markerReq("k1", 42), Outcome: history.Unknown},
				},
				Statements:    [][]syntax.Statement{{parsed.Statement}, {parsed.Statement}},
				Committed:     map[int][]logentry.LSN{0: {10, 20}, 1: {10, 20}},
				CommitOp:      map[logentry.LSN]int{10: 0, 20: 1},
				MultiAssigned: map[logentry.LSN]bool{10: true, 20: true},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0, 0},
				Groups: []KeyGroup{{Ops: []int{0, 1}, Marker: 42}},
				Marker: []int64{42, 42},
			},
			idx:  1,
			want: true,
		},
		{
			name: "unknown_multi_commit_unassigned",
			hi: &HistoryIndex{
				Ops: []history.Op{
					{Request: markerReq("k1", 42), Outcome: history.OK},
					{Request: markerReq("k1", 42), Outcome: history.Unknown},
				},
				Statements: [][]syntax.Statement{{parsed.Statement}, {parsed.Statement}},
				Committed:  map[int][]logentry.LSN{0: {10, 20}, 1: {10, 20}},
				CommitOp:   map[logentry.LSN]int{10: 0, 20: 0},
			},
			idem: &IdempotencyIndex{
				Group:  []int{0, 0},
				Groups: []KeyGroup{{Ops: []int{0, 1}, Marker: 42}},
				Marker: []int64{42, 42},
			},
			idx:  1,
			want: false,
		},
		{
			name: "unknown_reuse_probe_shared_marker",
			hi: &HistoryIndex{
				Ops: []history.Op{
					{Request: probeReq("p1"), Outcome: history.OK},
					{Request: probeReq("p1"), Outcome: history.Unknown},
				},
				Statements: [][]syntax.Statement{{parsed.Statement}, {parsed.Statement}},
				Committed:  map[int][]logentry.LSN{0: {10}, 1: {10}},
			},
			idem: &IdempotencyIndex{
				Group:  []int{-1, -1},
				Marker: []int64{77, 77},
			},
			idx:  1,
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.hi.Admitted(tc.idem, tc.idx); got != tc.want {
				t.Fatalf("Admitted(%d) = %v, want %v", tc.idx, got, tc.want)
			}
		})
	}
}
