package check

import (
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The writes, the deletes, and the ranges of the keys of EMIT ASYNC INTO,
// and the writes of the state of the operational controls, go to the
// changes of the outbox of an entry in their order, and to no other
// change: the checks of the batches take no such key for a write that no
// statement made. The serial state leaves them out, as the serial run does
// not make them.
func TestTheKeysOfTheOutboxAreChangesOfTheOutbox(t *testing.T) {
	a := keyspace.ForTenant(7, "a")
	g := outboxkey.OutboxGroup{Src: a, Dst: keyspace.NoTenant(), Target: 9}
	must := func(k []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	payloads := outboxkey.OutboxPayloadGroupSpan(5)
	retired := outboxkey.RetiredDedupGroupSpan(5)
	muts := []logentry.Mutation{
		logentry.TablePut{Key: must(outboxkey.OutboxEntryKey(g, outboxkey.OutboxPos{SourceLSN: 1})), Value: []byte("e")},
		logentry.TablePut{Key: must(outboxkey.OutboxPayloadKey(5, g, outboxkey.OutboxPos{SourceLSN: 1})), Value: []byte("p")},
		logentry.TablePut{Key: outboxkey.OutboxShardStatsKey(), Value: []byte("s")},
		logentry.TablePut{Key: must(outboxkey.InboxDedupEventKey(a, [16]byte{1})), Value: []byte("i")},
		logentry.TableDelete{Key: must(outboxkey.OutboxGroupKey(g))},
		logentry.TableDelete{Key: must(outboxkey.RetiredDedupKey(5, a, [16]byte{1}))},
		logentry.TablePut{Key: keyspace.ControlStateKey(), Value: []byte{}},
		logentry.TableDeleteRange{Lower: payloads.Start, Upper: payloads.End},
		logentry.TableDeleteRange{Lower: retired.Start, Upper: retired.End},
	}
	ch, err := txmodel.NewModel(sqlmodel.DefaultTenantLayout()).Decode(logentry.Entry{LSN: 1, Mutations: muts})
	if err != nil {
		t.Fatal(err)
	}
	if len(ch.Outbox) != len(muts) {
		t.Fatalf("the changes of the outbox are %d mutations, want the %d of the entry", len(ch.Outbox), len(muts))
	}
	for i, m := range ch.Outbox {
		if !sameMutation(m, muts[i]) {
			t.Fatalf("the change %d of the outbox is %#v, want %#v", i, m, muts[i])
		}
	}
	if len(ch.Other) != 0 || len(ch.Deletes) != 0 || len(ch.Ranges) != 0 || len(ch.Events) != 0 || len(ch.CState) != 0 {
		t.Fatalf("the entry made changes other than of the outbox: other %d, deletes %d, ranges %d, events %d, consumers %d", len(ch.Other), len(ch.Deletes), len(ch.Ranges), len(ch.Events), len(ch.CState))
	}
	if ch.NoDataOrCatalogEffects() {
		t.Fatal("an entry that changed the outbox has no effects")
	}

	m := history.Model{Tables: map[string]string{}}
	for _, mut := range muts {
		if p, ok := mut.(logentry.TablePut); ok {
			m.Tables[string(p.Key)] = string(p.Value)
		}
	}
	s, vs := decodeState(m, sqlmodel.DefaultTenantLayout())
	if len(vs) > 0 || len(s.other) != 0 {
		t.Fatalf("the serial state of the keys of the outbox has the violations %v and the other keys %d, want none", vs, len(s.other))
	}
}

// sameMutation reports whether two mutations of the kinds that hold byte
// slices are equal.
func sameMutation(a, b logentry.Mutation) bool {
	switch a := a.(type) {
	case logentry.TablePut:
		b, ok := b.(logentry.TablePut)
		return ok && string(a.Key) == string(b.Key) && string(a.Value) == string(b.Value)
	case logentry.TableDelete:
		b, ok := b.(logentry.TableDelete)
		return ok && string(a.Key) == string(b.Key)
	case logentry.TableDeleteRange:
		b, ok := b.(logentry.TableDeleteRange)
		return ok && string(a.Lower) == string(b.Lower) && string(a.Upper) == string(b.Upper)
	}
	return false
}
