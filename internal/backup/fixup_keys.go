package backup

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// clearedOnClone marks the key kinds that FixupClone range-deletes on Meta,
// Global, and every tenant shard before seeding the cloned commit log. Static
// tokens (0x0f), external JWT issuers (0x10), and token hashes (0x11) are true
// so a clone never carries credentials from its source. Roles (0x0d), grants
// (0x0e), control_state (0x23), database_id (0x24), job/descriptor/lease kinds,
// and all other key kinds are false.
// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var clearedOnClone = keys.NewTable(keys.Cases[bool]{
	TableRow:          false,
	IndexEntry:        false,
	UniqueEntry:       false,
	AutoIncrement:     false,
	IdempotencyKey:    false,
	Job:               false,
	StatementStats:    false,
	Descriptor:        false,
	Name:              false,
	IdCounter:         false,
	ConsumerState:     false,
	Role:              false,
	Grant:             false,
	Token:             true,
	Issuer:            true,
	TokenHash:         true,
	ClusterState:      false,
	StreamEnd:         false,
	ColumnarPart:      false,
	ColumnarWatermark: false,
	ShardMap:          false,
	RowIdCounter:      false,
	RowIdMap:          false,
	ColumnarMark:      false,
	StreamEvent:       false,
	StreamMeta:        false,
	ScheduleState:     false,
	TenantFence:       false,
	OutboxMeta:        false,
	OutboxPayload:     false,
	InboxDedup:        false,
	RetiredDedup:      false,
	ControlState:      false,
	DatabaseId:        false,
	TenantStats:       false,
	JobProgress:       false,
	TenantJob:         false,
	TableJobLease:     false,
	ActiveDmlJob:      false,
	JobData:           false,
	RowCell:           false,
	StampSigningKey:   false,
	EventEntry:        false,
	EventMeta:         false,
})

// authClearMutations returns one TableDeleteRange per key kind marked true in
// clearedOnClone, in key-list order.
func authClearMutations() []logentry.Mutation {
	var muts []logentry.Mutation
	for _, k := range keys.Kinds() {
		if clearedOnClone.Get(k) {
			muts = append(muts, logentry.TableDeleteRange{Lower: k.Tag(), Upper: k.End()})
		}
	}
	return muts
}
