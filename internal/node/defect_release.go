//go:build !osmiatest

package node

import "github.com/osmiadb/osmia/internal/format/logentry"

// rewrittenRows returns nothing: the release build has no defect switches.
func rewrittenRows(*shardUnit, []logentry.Mutation) ([]logentry.Mutation, error) { return nil, nil }
