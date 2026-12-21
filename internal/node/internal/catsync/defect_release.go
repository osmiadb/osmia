//go:build !osmiatest

package catsync

import "github.com/osmiadb/osmia/internal/format/logentry"

func rewrittenRows(Shard, []logentry.Mutation) ([]logentry.Mutation, error) { return nil, nil }
