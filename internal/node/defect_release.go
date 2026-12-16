//go:build !osmiatest

package node

import "github.com/osmiadb/osmia/internal/format/logentry"

// The release build has no defect switch. Each function stands for a
// function of the test-only build that breaks a promise when its switch is
// on, and does nothing.

func rewrittenRows(*shardUnit, []logentry.Mutation) ([]logentry.Mutation, error) { return nil, nil }

func reverseBatch(*outboxBatch) {}
