package consumerkey

import (
	"bytes"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

func TestConsumerShardKeyMatchesNoTenantPrefix(t *testing.T) {
	for _, cid := range []ids.ObjectID{0, 1, 0x0102030405060708, math.MaxUint64} {
		for _, mark := range []byte{consumerShardMetaMark, consumerDLQAgeMark, consumerWaitDueMark, consumerSeekMark, 0xff} {
			got := consumerShardKey(cid, mark)
			want, err := consumerKey(cid, keyspace.NoTenant(), mark)
			if err != nil {
				t.Fatalf("consumerKey(%d, NoTenant, %#x): %v", cid, mark, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("consumerShardKey(%d, %#x) = %x, want %x", cid, mark, got, want)
			}
		}
	}
}
