package catalog

import "github.com/osmiadb/osmia/internal/gen/defs/systemviews"

// SystemViewBuilt reports whether this server reads the system view v. A
// statement that names a view that the server does not build fails with
// UNIMPLEMENTED before it runs.
func SystemViewBuilt(v systemviews.View) bool {
	switch v {
	case systemviews.Server,
		systemviews.Schemas, systemviews.Types, systemviews.Tables, systemviews.TableTenants,
		systemviews.Columns, systemviews.Indexes, systemviews.Links, systemviews.Constraints,
		systemviews.Streams, systemviews.StreamTenants,
		systemviews.Consumers, systemviews.ConsumerTenants, systemviews.Inflight:
		return true
	}
	return false
}
