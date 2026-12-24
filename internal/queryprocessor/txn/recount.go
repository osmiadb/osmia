package txn

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// Recount counts the writes and the record of the reads of t again from
// their content, with the rules of the account, and fails when the account
// of t counts other sizes. Only tests call it: after the operations of a
// transaction, it finds a change of the content that the account missed.
func (t *Tx) Recount() error {
	var writes, reads int64
	for k, w := range t.writes.writes {
		writes += account.WriteSize([]byte(k), w.value)
	}
	for k := range t.writes.bitmaps {
		writes += int64(len(k) + bitmap.ChunkBitmapEncodedBytes)
	}
	if rec, ok := t.idem.mark.Get(); ok {
		writes += int64(len(rec.Key) + rec.EncodedLen())
	}
	writes += t.events.bytes
	for _, u := range t.alloc.counterOrder {
		writes += int64(len(u.mark.Key) + counterSize(u.mark))
	}
	for _, r := range t.occ.reads.reads {
		reads += r.size()
	}
	if writes != t.acct.Writes() || reads != t.acct.ReadRecord() {
		return fmt.Errorf("the account counts %d bytes of writes and %d bytes of the record of the reads, and the content has %d and %d bytes", t.acct.Writes(), t.acct.ReadRecord(), writes, reads)
	}
	settled := collectCausedBy(t.events.ops)
	emits := countCausedEmits(t.events.ops)
	if len(settled) != t.events.caused.settledDistinct || len(settled) != len(t.events.caused.settledSeen) || emits != t.events.caused.causedEmits {
		return fmt.Errorf("caused_by tracker has settledDistinct=%d settledSeen=%d causedEmits=%d, want %d %d %d",
			t.events.caused.settledDistinct, len(t.events.caused.settledSeen), t.events.caused.causedEmits,
			len(settled), len(settled), emits)
	}
	for _, id := range settled {
		if _, ok := t.events.caused.settledSeen[id]; !ok {
			return fmt.Errorf("caused_by tracker settledSeen missing settled event %x", id)
		}
	}
	return nil
}
