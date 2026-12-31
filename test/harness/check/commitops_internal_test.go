package check

import (
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestTxCheckerCommitOpsGivesTheSendsThatCanHaveCommitted(t *testing.T) {
	key := workload.ReclaimMarkerKey(1)
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(1_700_000_000, 0)), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: append(prefix, key...), Value: []byte("v")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var ops []history.Op
	for i, outcome := range []history.Outcome{history.Fail, history.Unknown, history.Unknown} {
		ops = append(ops, history.Op{ID: i, Invoked: 2 * i, Ended: 2*i + 1, Outcome: outcome, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some(key)}}})
	}
	c, err := CheckRunTransactions(ops, []history.Commit{{LSN: 1, Data: data}}, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := c.CommitOps(1)
	if !ok || !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("CommitOps = (%v, %t), want ([1 2], true)", got, ok)
	}
}
