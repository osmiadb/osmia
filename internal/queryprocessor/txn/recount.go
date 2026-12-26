package txn

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// BitmapChunkWriteSize returns the write-byte charge for editing a forward
// bitmap chunk key of length keyLen.
func BitmapChunkWriteSize(keyLen int) int64 {
	return int64(keyLen + bitmap.ChunkBitmapEncodedBytes)
}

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
	settled := collectCausedBy(t.events.ops, 0)
	emits := countCausedEmits(t.events.ops)
	causedByBytes := int64(len(settled)) * int64(emits) * causedByWireBytes
	writes += t.events.bytes + causedByBytes
	for _, u := range t.alloc.counterOrder {
		writes += int64(len(u.mark.Key) + counterSize(u.mark))
	}
	for _, r := range t.occ.reads.reads {
		reads += r.size()
	}
	reads += t.occ.rebuildSize()
	if writes != t.acct.Writes() || reads != t.acct.ReadRecord() {
		return fmt.Errorf("the account counts %d bytes of writes and %d bytes of the record of the reads, and the content has %d and %d bytes", t.acct.Writes(), t.acct.ReadRecord(), writes, reads)
	}
	if len(settled) != len(t.events.caused.settledSeen) || emits != t.events.emits {
		return fmt.Errorf("caused_by tracker has settledSeen=%d emits=%d, want %d %d",
			len(t.events.caused.settledSeen), t.events.emits, len(settled), emits)
	}
	for _, id := range settled {
		if _, ok := t.events.caused.settledSeen[id]; !ok {
			return fmt.Errorf("caused_by tracker settledSeen missing settled event %x", id)
		}
	}
	return nil
}
