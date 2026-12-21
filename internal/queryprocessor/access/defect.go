package access

import "github.com/osmiadb/osmia/internal/testkit/testport"

// defectStreamIgnoresTenant gives an event no tenant, whatever the tenant ID
// of the transaction, and makes a read of one tenant read the events of every
// tenant of its shard.
const defectStreamIgnoresTenant = "stream_ignores_tenant"

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }
