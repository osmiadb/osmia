//go:build !osmiatest

package rowwrite

import "github.com/osmiadb/osmia/internal/queryprocessor/account"

func recordRebuildRowsCall()       {}
func recordRebuildCellBytes(int64) {}
func rebuildCellLimit() int64      { return account.MemoryMax }
